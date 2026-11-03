package xc

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"log"
	"math/rand/v2"
	"time"

	"github.com/pkg/errors"
)

const (
	commandRetries     = 2
	lostCommandTimeout = 10
)

// noAckBackoff is the pause before resending a command nobody
// acknowledged: 0.5 s, then 1.5 s, plus up to 0.25 s of jitter so
// commands that failed together don't collide again.
var noAckBackoff = func(retry int) time.Duration {
	base := []time.Duration{500 * time.Millisecond, 1500 * time.Millisecond}[min(retry, 1)]
	return base + time.Duration(rand.Int64N(int64(250*time.Millisecond)))
}

// Run starts the event loop, dispatching TX and CONFIG commands,
// and returning the results to the requesters.
func (i *Interface) Run(ctx context.Context, conn io.ReadWriter) error {
	input := make(chan []byte)
	ctx, cancel := context.WithCancel(ctx)

	out := prependLength{conn}

	go func() {
		defer cancel()
		buf := make([]byte, 256)
		for {
			if n, err := conn.Read(buf); err != nil {
				log.Printf("read failed: %+v", errors.WithStack(err))
				return
			} else if n > 0 {
				if l := int(buf[0]); l > 1 && l <= n {
					// Copy: buf is reused by the next Read while the
					// event loop may still be processing this message.
					msg := make([]byte, l-1)
					copy(msg, buf[1:l])
					input <- msg
				} else {
					log.Printf("Ignoring unexpected input [%s]", hex.EncodeToString(buf[:n]))
				}
			}
		}
	}()

	var txWaiters waithandler
	var configWaiter, extendedWaiter chan []byte
	var extendedRequest, configRequest []byte

	defer func() {
		txWaiters.Close()
		if configWaiter != nil {
			configWaiter <- nil
		}
		if extendedWaiter != nil {
			extendedWaiter <- nil
		}
	}()

	for {
		select {
		case o := <-i.setupChan:
			i.devices = o.devices
			i.datapoints = o.datapoints
			o.done <- true

		case o := <-i.txCommandChan:
			// Send TX command
			seq, waiters := txWaiters.Add(o.responseCh)
			tx := append(o.command, byte(seq<<4))
			if i.verbose {
				log.Printf("TX (seq %x, %d parallel): [%s] ",
					seq, waiters, hex.EncodeToString(tx))
			}
			if _, err := out.Write(tx); err != nil {
				return errors.WithStack(err)
			}

		case o := <-i.configCommandChan:
			// Send CONFIG command
			configWaiter = o.responseCh
			configRequest = o.command
			if i.verbose {
				log.Printf("CONFIG: [%s]", hex.EncodeToString(o.command))
			}
			if _, err := out.Write(o.command); err != nil {
				return errors.WithStack(err)
			}

		case o := <-i.extendedCommandChan:
			// Send EXTENDED command
			extendedWaiter = o.responseCh
			extendedRequest = o.command
			if i.verbose {
				log.Printf("EXTENDED: [%s]", hex.EncodeToString(o.command))
			}
			if _, err := out.Write(o.command); err != nil {
				return errors.WithStack(err)
			}

		case in := <-input:
			switch in[0] {
			case MCI_PT_RX:
				if i.verbose {
					log.Printf("RX: [%s]", hex.EncodeToString(in))
				}

				if err := i.safeRx(ctx, in[1:]); err != nil {
					if errors.Is(err, errMsgNotHandled) {
						log.Printf("Message not handled [%s]",
							hex.EncodeToString(in))
					} else {
						return err
					}
				}
			case MCI_PT_STATUS:
				if i.verbose {
					log.Printf("STATUS: [%s]", hex.EncodeToString(in))
				}

				switch in[1] {
				case MCI_STT_ERROR:
					seqPos := 3

					switch in[2] {
					case MCI_STS_UNKNOWN:
						// Older CKOZ-00/03 interfaces reject unsupported CONFIG
						// types with ERR_T_TYPE. Other unknown errors retain the
						// EXTENDED route, even when both requests are pending.
						if len(in) > 3 && in[3] == ERR_T_TYPE && configWaiter != nil {
							configWaiter <- in[1:]
							configWaiter = nil
						} else if extendedWaiter != nil {
							extendedWaiter <- in[1:]
							extendedWaiter = nil
						}
					case MCI_STS_GENERAL:
						seqPos = 4
						fallthrough
					default:
						txWaiters.Resume(in[1:], int(in[seqPos]>>4))
					}
				case MGW_STT_OK:
					switch in[2] {
					case STATUS_OK_MRF:
						// Every OK_MRF completes the command. Previously only
						// NOINFO, ACK_DIRECT and ACK_ROUTED did, so other ack
						// types waited 10 s and were resent twice.
						if in[4] == STATUS_DATA_OKMRF_DPREMOVED {
							log.Printf("CI reports the datapoint for TX seq %x was removed from its actuator", in[3]>>4)
						}
						txWaiters.Resume(in[1:], int(in[3]>>4))
					case STATUS_OK_CONFIG:
						// doesn't matter what we return here
						if !configReplyMatches(configRequest, in) {
							log.Printf("Ignoring stale config reply [%s]", hex.EncodeToString(in))
						} else if configWaiter != nil {
							configWaiter <- in[2:]
							configWaiter = nil
						}
					}
				case MCI_STT_TIMEACCOUNT:
					switch in[2] {
					case STATUS_DATA:
						log.Printf("Timeaccount %d%%", in[3])
					case STATUS_IS_0:
						log.Printf("Timeaccount zero, no more transmission possible")
					case STATUS_LESS_10:
						log.Printf("Timeaccount fell below 10%%")
					case STATUS_MORE_15:
						log.Printf("Timeaccount climbed above 15%%")
					}
				case MGW_STT_SERIAL,
					MGW_STT_RELEASE,
					MGW_STT_SEND_OK_MRF,
					MCI_STT_COUNTER_RX,
					MCI_STT_COUNTER_TX:
					if !configReplyMatches(configRequest, in) {
						log.Printf("Ignoring stale config reply [%s]", hex.EncodeToString(in))
					} else if configWaiter != nil {
						configWaiter <- in[2:]
						configWaiter = nil
					}
				default:
					log.Printf("<- %s", hex.EncodeToString(in))
				}
			case MCI_PT_EXTENDED:
				if i.verbose {
					log.Printf("EPROM: [%s]", hex.EncodeToString(in))
				}

				switch in[1] {
				case MCI_ET_DPL_CHANGED:
					go func() {
						if err := i.RequestDPL(ctx); err != nil {
							log.Println(err)
						} else {
							i.handler.DPLChanged()
						}
					}()

				case MCI_ET_REPLY, MCI_ET_SEND_DPL:
					if !extendedReplyMatches(extendedRequest, in) {
						// A late or duplicated reply to an earlier request; handing it
						// to the current waiter would splice wrong bytes into the DPL.
						log.Printf("Ignoring stale extended reply [%s]", hex.EncodeToString(in))
					} else if extendedWaiter != nil {
						extendedWaiter <- in[1:]
						extendedWaiter = nil
					}

				case MCI_ET_STL_CHANGED, MCI_ET_SEND_STL:
					log.Printf("Status list messages currently ignored: %02x", in[1])

				default:
					log.Printf("Unknown extended message received: %02x", in[1])
				}

			default:
				log.Printf("Unknown message received: %s", hex.EncodeToString(in))
			}

		case <-txWaiters.OldestExpiring(lostCommandTimeout):
			log.Println("TX message was silently lost, likely never sent")
			txWaiters.ResumeOldest([]byte{MCI_STT_ERROR, MCI_STS_NO_ACK})

		case <-ctx.Done():
			log.Println("Exiting")
			return nil
		}
	}
}

func (i *Interface) sendTxCommand(ctx context.Context, command []byte) ([]byte, error) {
	if err := i.txSemaphore.Acquire(ctx, 1); err != nil {
		return nil, errors.WithStack(err)
	}
	defer i.txSemaphore.Release(1)

	for retry := 0; ; retry++ {
		waitCh := make(chan []byte, 1)
		i.txCommandChan <- request{append([]byte{byte(MCI_PT_TX)}, command...), waitCh}
		res := <-waitCh

		if len(res) > 0 {
			switch res[0] {
			case MCI_STT_ERROR:
				err := errorMessage(res[1:])
				if retryableError(err) && retry < commandRetries {
					log.Printf("TX command failed, retrying (%d/%d): %v",
						retry+1, commandRetries, err)
					if errors.Is(err, ErrNoAck) {
						// Often a collision with other traffic (several
						// automations firing at once); back off before
						// trying again instead of resending at once.
						select {
						case <-ctx.Done():
							return nil, errors.WithStack(ctx.Err())
						case <-time.After(noAckBackoff(retry)):
						}
					}
					continue
				}
				return nil, errors.WithStack(err)
			case MGW_STT_OK:
				return res[1:], nil
			}
		}

		return nil, errors.WithStack(ErrTerminal)
	}
}

func (i *Interface) sendConfigCommand(command []byte) ([]byte, error) {
	i.configMutex.Lock()
	defer i.configMutex.Unlock()

	for {
		waitCh := make(chan []byte, 1)
		i.configCommandChan <- request{append([]byte{byte(MCI_PT_CONFIG)}, command...), waitCh}

		select {
		case res := <-waitCh:
			if len(res) == 0 {
				return nil, errors.WithStack(ErrTerminal)
			}
			if res[0] == MCI_STT_ERROR {
				return nil, errors.WithStack(errorMessage(res[1:]))
			}

			return res, nil
		case <-time.After(5 * time.Second):
			log.Println("Stick didn't respond after five seconds, retrying command")
		}
	}
}

func (i *Interface) sendExtendedCommand(command []byte) ([]byte, error) {
	for {
		waitCh := make(chan []byte, 1)
		i.extendedCommandChan <- request{append([]byte{byte(MCI_PT_EXTENDED)}, command...), waitCh}

		select {
		case res := <-waitCh:
			if len(res) < 2 {
				return nil, errors.WithStack(ErrTerminal)
			}

			if res[0] == MCI_STT_ERROR {
				return nil, errors.WithStack(errorMessage(res[1:]))
			}
			return res, nil

		case <-time.After(5 * time.Second):
			log.Println("Stick didn't respond after five seconds, retrying command")
		}
	}
}

// extendedReplyMatches reports whether an EXTENDED reply answers the
// outstanding request. req and reply both start with MCI_PT_EXTENDED.
// Replies to MCI_ET_RD echo the requested address in bytes 2-5.
func extendedReplyMatches(req, reply []byte) bool {
	if len(req) < 2 || len(reply) < 2 {
		return false
	}
	switch req[1] {
	case MCI_ET_REQU_DPL:
		return reply[1] == MCI_ET_SEND_DPL
	case MCI_ET_RD:
		return reply[1] == MCI_ET_REPLY &&
			len(req) >= 6 && len(reply) >= 6 &&
			bytes.Equal(req[2:6], reply[2:6])
	}
	return false
}

// configReplyMatches reports whether a STATUS reply answers the
// outstanding CONFIG request. req is [MCI_PT_CONFIG, type, mode] and
// reply starts with [MCI_PT_STATUS, stt, ...]. Get requests are answered
// with the matching data status (RELEASE also echoes the mode); set
// requests with STATUS_OK_CONFIG.
func configReplyMatches(req, reply []byte) bool {
	if len(req) < 3 || len(reply) < 3 {
		return false
	}
	confType, mode := req[1], req[2]
	stt := reply[1]

	if stt == MGW_STT_OK {
		return reply[2] == STATUS_OK_CONFIG && !configHasDataReply(confType)
	}

	switch confType {
	case CONF_SERIAL:
		return stt == MGW_STT_SERIAL
	case CONF_RELEASE:
		return stt == MGW_STT_RELEASE && reply[2] == mode
	case CONF_COUNTER_RX:
		return stt == MCI_STT_COUNTER_RX
	case CONF_COUNTER_TX:
		return stt == MCI_STT_COUNTER_TX
	case CONF_SEND_OK_MRF:
		return stt == MGW_STT_SEND_OK_MRF
	}
	return false
}

// configHasDataReply reports whether a CONFIG type is answered with a
// data status rather than STATUS_OK_CONFIG.
func configHasDataReply(confType byte) bool {
	switch confType {
	case CONF_SERIAL, CONF_RELEASE, CONF_COUNTER_RX, CONF_COUNTER_TX:
		return true
	}
	return false
}
