package xc

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"log"
)

func (i *Interface) rx(ctx context.Context, data []byte) error {
	// Datapoint, event, then at least the value, RSSI and battery bytes.
	if len(data) < 2 {
		return errMsgNotHandled
	}
	if data[1] == RX_EVENT_STATUS_EXT {
		return i.extendedStatus(data[2:])
	}
	if len(data) < 10 {
		log.Printf("Short RX message from datapoint %d (%d bytes)", data[0], len(data))
		return errMsgNotHandled
	}

	if dp, found := i.datapoints[data[0]]; found {
		return dp.rx(ctx, i.handler, data[1:])
	}

	log.Printf("Received message from unknown datapoint %d", data[0])
	return errMsgNotHandled
}

func (i *Interface) extendedStatus(data []byte) error {
	// Data type, unknown byte, 4-byte serial, device type, subtype.
	if len(data) < 8 {
		log.Printf("Short extended status message (%d bytes)", len(data))
		return errMsgNotHandled
	}
	switch data[0] {
	case RX_DATA_TYPE_SERIAL_NUMBER:
		serial := int(binary.LittleEndian.Uint32(data[2:6]))
		if device, found := i.devices[serial]; found {
			if len(data[6:]) == 3 {
				// Short form some NG actuators send (e.g. answering a
				// status request): only signal, battery and sequence.
				device.shortStatus(i.handler, data[6:])
				return nil
			}
			return device.extendedStatus(i.handler, data[6:])
		} else {
			log.Printf("Received extended status message from unknown device %d", serial)
			return errMsgNotHandled
		}
	default:
		log.Println("Unhandled extended status message")
		return errMsgNotHandled
	}
}

// safeRx decodes one RX frame, turning a decoder panic on a malformed or
// unknown frame into a logged, unhandled message instead of a crash.
func (i *Interface) safeRx(ctx context.Context, data []byte) (err error) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("Decoder panic on RX [%s]: %v", hex.EncodeToString(data), r)
			err = errMsgNotHandled
		}
	}()
	return i.rx(ctx, data)
}
