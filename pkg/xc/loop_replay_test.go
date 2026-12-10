package xc

import (
	"bytes"
	"encoding/binary"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

// stickResponder answers like a CKOZ-00/14: the config handshake with
// replies captured from a real stick (serial changed to 1234567), every
// TX with OK_MRF for its sequence number, and EEPROM reads from img.
type stickResponder struct {
	img  map[uint32]byte
	base uint32

	// If set, every staleEvery-th EEPROM read is answered with the
	// previous reply first, as a late duplicate arriving after the next
	// request has gone out (seen on real hardware).
	staleEvery int
	lastRead   []byte

	// Hooks to misbehave; each returns the frames to send instead of the
	// normal reply.
	onTX     func(frame []byte) [][]byte
	onConfig func(frame []byte, reply []byte) [][]byte

	reads atomic.Int32
}

func (s *stickResponder) eeprom(addr uint32, n int) []byte {
	out := make([]byte, n)
	for k := range out {
		out[k] = s.img[addr+uint32(k)]
	}
	return out
}

func (s *stickResponder) respond(frame []byte) [][]byte {
	switch frame[0] {
	case MCI_PT_CONFIG:
		var reply []byte
		switch {
		case bytes.Equal(frame, []byte{0xb2, 0x1b, 0x10}):
			reply = []byte{0xc3, 0x1b, 0x10, 0x00, 0x82, 0x00, 0x00}
		case bytes.Equal(frame, []byte{0xb2, 0x1b, 0x00}):
			reply = []byte{0xc3, 0x1b, 0x00, 0x02, 0x0b, 0x02, 0x05}
		case bytes.Equal(frame, []byte{0xb2, 0x0e, 0x00}):
			reply = []byte{0xc3, 0x0e, 0x00, 0x00, 0x12, 0xd6, 0x87}
		default: // set commands
			reply = []byte{0xc3, 0x1c, 0x05, 0x00, 0x00, 0x00, 0x00}
		}
		if s.onConfig != nil {
			return s.onConfig(frame, reply)
		}
		return [][]byte{reply}

	case MCI_PT_TX:
		if s.onTX != nil {
			return s.onTX(frame)
		}
		return [][]byte{okMRF(frame)}

	case MCI_PT_EXTENDED:
		var reply []byte
		switch frame[1] {
		case MCI_ET_REQU_DPL:
			reply = []byte{0xd1, MCI_ET_SEND_DPL, 0, 0, 0, 0, 8, 0}
			binary.LittleEndian.PutUint32(reply[2:6], s.base)
			reply = append(reply, s.eeprom(s.base, 8)...)
		case MCI_ET_RD:
			addr := binary.LittleEndian.Uint32(frame[2:6])
			reply = append([]byte{0xd1, MCI_ET_REPLY}, frame[2:8]...)
			reply = append(reply, s.eeprom(addr, 10)...)
		}
		n := int(s.reads.Add(1))
		frames := [][]byte{reply}
		if s.staleEvery > 0 && n%s.staleEvery == 0 && s.lastRead != nil {
			frames = [][]byte{s.lastRead, reply}
		}
		s.lastRead = reply
		return frames
	}
	return nil
}

// okMRF is the CI's acknowledgement for a TX frame.
func okMRF(tx []byte) []byte {
	return []byte{0xc3, MGW_STT_OK, STATUS_OK_MRF, tx[len(tx)-1], 0x00, 0x00, 0x00}
}

func TestReplayHandshake(t *testing.T) {
	s := &stickResponder{
		// Answer the serial request with a stale release reply first.
		onConfig: func(frame, reply []byte) [][]byte {
			if frame[1] == CONF_SERIAL {
				return [][]byte{{0xc3, 0x1b, 0x00, 0x02, 0x0b, 0x02, 0x05}, reply}
			}
			return [][]byte{reply}
		},
	}
	i, _, _ := running(t, &recordingHandler{}, s.respond, nil)

	hw, rf, fw, err := i.Revision()
	if err != nil || hw != 0 || rf != 130 || fw != 0 {
		t.Errorf("Revision() = %d, %d, %d, %v; want 0, 130, 0", hw, rf, fw, err)
	}
	rfRel, fwRel, err := i.Release()
	if err != nil || rfRel != 2.11 || fwRel != 2.05 {
		t.Errorf("Release() = %.2f, %.2f, %v; want 2.11, 2.05", rfRel, fwRel, err)
	}
	serial, err := i.Serial()
	if err != nil || serial != 1234567 {
		t.Errorf("Serial() = %d, %v; want 1234567 (stale reply must be ignored)", serial, err)
	}
	if err := i.SetOKMRF(); err != nil {
		t.Errorf("SetOKMRF() = %v", err)
	}
	if err := i.SetRfSeqNo(); err != nil {
		t.Errorf("SetRfSeqNo() = %v", err)
	}
}

func TestReplaySwitchCommand(t *testing.T) {
	s := &stickResponder{}
	var dp *Datapoint
	_, stick, ctx := running(t, &recordingHandler{}, s.respond, func(i *Interface) {
		dp = addDatapoint(i, 14, 14, DT_CSAx_01, 0)
	})

	if _, err := dp.Switch(ctx, true); err != nil {
		t.Fatalf("Switch() = %v", err)
	}
	frames := stick.frames()
	if len(frames) != 1 {
		t.Fatalf("sent %d frames, want 1", len(frames))
	}
	if got := frames[0][:4]; !bytes.Equal(got, []byte{MCI_PT_TX, 14, MCI_TE_SWITCH, MCI_TED_ON}) {
		t.Errorf("TX frame = %x", frames[0])
	}
}

// Every ack type must complete the command at once, not after the 10 s
// lost-command timeout and two resends.
func TestReplayAckTypes(t *testing.T) {
	for _, ack := range []byte{0x00, 0x10, 0x20, 0x30, 0x40, 0x80} {
		s := &stickResponder{onTX: func(frame []byte) [][]byte {
			r := okMRF(frame)
			r[4] = ack
			return [][]byte{r}
		}}
		var dp *Datapoint
		_, stick, ctx := running(t, &recordingHandler{}, s.respond, func(i *Interface) {
			dp = addDatapoint(i, 14, 14, DT_CSAx_01, 0)
		})
		start := time.Now()
		if _, err := dp.Switch(ctx, true); err != nil {
			t.Errorf("ack %#x: Switch() = %v", ack, err)
		}
		if d := time.Since(start); d > time.Second {
			t.Errorf("ack %#x: took %s", ack, d)
		}
		if n := len(stick.frames()); n != 1 {
			t.Errorf("ack %#x: sent %d frames, want 1", ack, n)
		}
	}
}

// The DPL must load correctly even when the stick answers some reads
// twice, which used to shift every later reply by one request.
func TestReplayDPLWithDuplicateReplies(t *testing.T) {
	cache := syntheticDPL("15.11.2026 23:11:57")
	s := &stickResponder{
		img:        cache.image(),
		base:       cache.Base,
		staleEvery: 3,
	}
	i, _, ctx := running(t, &recordingHandler{}, s.respond, nil)

	if err := i.RequestDPL(ctx); err != nil {
		t.Fatal(err)
	}
	dp := i.Datapoint(5)
	if dp == nil {
		t.Fatal("datapoint 5 missing")
	}
	if got := dp.fullname(); got != "Kjøkken (Lys)" {
		t.Errorf("name = %q, want %q", got, "Kjøkken (Lys)")
	}
}

// An actuator that misses the first status request is asked again.
func TestReplayStatusSweepRetry(t *testing.T) {
	old := statusReplyGrace
	statusReplyGrace = 100 * time.Millisecond
	t.Cleanup(func() { statusReplyGrace = old })

	var asked14 atomic.Int32
	s := &stickResponder{}
	s.onTX = func(frame []byte) [][]byte {
		replies := [][]byte{okMRF(frame)}
		if frame[2] != MCI_TE_REQUEST {
			return replies
		}
		switch frame[1] {
		case 14: // answers only the second request
			if asked14.Add(1) == 2 {
				replies = append(replies, []byte{0xc1, 14, 0x70, 0, 1, 0, 0, 0, 0, 0x39, 0x10, 0})
			}
		case 20: // answers at once
			replies = append(replies, []byte{0xc1, 20, 0x70, 0, 0, 0, 0, 0, 0, 0x39, 0x10, 0})
		}
		return replies
	}
	h := &recordingHandler{}
	i, _, ctx := running(t, h, s.respond, func(i *Interface) {
		addDatapoint(i, 14, 14, DT_CSAx_01, 0)
		addDatapoint(i, 20, 20, DT_CSAx_01, 0)
		addDatapoint(i, 21, 3000, DT_CTEU_02, 0) // sensor: never asked
	})

	i.RequestAllStatus(ctx, time.Millisecond)

	if n := asked14.Load(); n != 2 {
		t.Errorf("datapoint 14 asked %d times, want 2", n)
	}
	want := []string{"StatusBool 14 true", "StatusBool 20 false"}
	got := h.lines()
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("callbacks = %q, want %q", got, want)
	}
}

// A command nobody acknowledged is resent after a pause, not at once.
func TestReplayNoAckBackoff(t *testing.T) {
	old := noAckBackoff
	noAckBackoff = func(int) time.Duration { return 100 * time.Millisecond }
	t.Cleanup(func() { noAckBackoff = old })

	var sent atomic.Int32
	s := &stickResponder{onTX: func(frame []byte) [][]byte {
		if sent.Add(1) == 1 {
			// MCI_STT_ERROR / MCI_STS_NO_ACK for this sequence number.
			return [][]byte{{0xc3, MCI_STT_ERROR, MCI_STS_NO_ACK, frame[len(frame)-1], 0, 0, 0}}
		}
		return [][]byte{okMRF(frame)}
	}}
	var dp *Datapoint
	_, stick, ctx := running(t, &recordingHandler{}, s.respond, func(i *Interface) {
		dp = addDatapoint(i, 40, 40, DT_CDAx_01, 0)
	})

	start := time.Now()
	if _, err := dp.Dim(ctx, 100); err != nil {
		t.Fatalf("Dim() = %v", err)
	}
	if d := time.Since(start); d < 100*time.Millisecond {
		t.Errorf("resent after %s, want a pause of at least 100ms", d)
	}
	if n := len(stick.frames()); n != 2 {
		t.Errorf("sent %d frames, want 2", n)
	}
}

func TestNoAckBackoffDefault(t *testing.T) {
	for retry, min := range []time.Duration{500 * time.Millisecond, 1500 * time.Millisecond} {
		for range 20 {
			d := noAckBackoff(retry)
			if d < min || d >= min+250*time.Millisecond {
				t.Fatalf("noAckBackoff(%d) = %s, want [%s, %s)", retry, d, min, min+250*time.Millisecond)
			}
		}
	}
}

// An actuator that only answers the third request is still reached.
func TestReplayStatusSweepSecondRetry(t *testing.T) {
	old := statusReplyGrace
	statusReplyGrace = 50 * time.Millisecond
	t.Cleanup(func() { statusReplyGrace = old })

	var asked atomic.Int32
	s := &stickResponder{}
	s.onTX = func(frame []byte) [][]byte {
		replies := [][]byte{okMRF(frame)}
		if frame[2] == MCI_TE_REQUEST && asked.Add(1) == 3 {
			replies = append(replies, []byte{0xc1, 14, 0x70, 0, 1, 0, 0, 0, 0, 0x39, 0x10, 0})
		}
		return replies
	}
	h := &recordingHandler{}
	i, _, ctx := running(t, h, s.respond, func(i *Interface) {
		addDatapoint(i, 14, 14, DT_CSAx_01, 0)
	})
	i.RequestAllStatus(ctx, time.Millisecond)

	if n := asked.Load(); n != 3 {
		t.Errorf("asked %d times, want 3", n)
	}
	if got := h.lines(); len(got) != 1 || got[0] != "StatusBool 14 true" {
		t.Errorf("callbacks = %q", got)
	}
}

// A reply that arrives after its pass's grace period (routed replies
// from weak actuators take seconds) still counts: the actuator is not
// reported silent and not asked a third time.
func TestReplayStatusSweepLateReply(t *testing.T) {
	old := statusReplyGrace
	statusReplyGrace = 50 * time.Millisecond
	t.Cleanup(func() { statusReplyGrace = old })

	var stick *fakeStick
	var asked14 atomic.Int32
	s := &stickResponder{}
	s.onTX = func(frame []byte) [][]byte {
		if frame[2] == MCI_TE_REQUEST && frame[1] == 14 && asked14.Add(1) == 1 {
			// Answer the first request only, after this pass's grace
			// period but before the retry pass asks again.
			time.AfterFunc(55*time.Millisecond, func() {
				stick.inject([]byte{0xc1, 14, 0x70, 0, 1, 0, 0, 0, 0, 0x39, 0x10, 0})
			})
		}
		return [][]byte{okMRF(frame)}
	}
	h := &recordingHandler{}
	i, st, ctx := running(t, h, s.respond, func(i *Interface) {
		addDatapoint(i, 10, 10, DT_CSAx_01, 0) // never answers, asked first
		addDatapoint(i, 14, 14, DT_CSAx_01, 0)
	})
	stick = st

	i.RequestAllStatus(ctx, 30*time.Millisecond)

	if n := asked14.Load(); n != 2 {
		t.Errorf("datapoint 14 asked %d times, want 2 (its late reply should count)", n)
	}
	if got := h.lines(); len(got) != 1 || got[0] != "StatusBool 14 true" {
		t.Errorf("callbacks = %q", got)
	}
}

// A command repeated while the first is still in progress joins it
// instead of being sent again afterwards.
func TestReplaySameCommandJoinsInFlight(t *testing.T) {
	release := make(chan struct{})
	s := &stickResponder{onTX: func(frame []byte) [][]byte {
		<-release
		return [][]byte{okMRF(frame)}
	}}
	var dp *Datapoint
	_, stick, ctx := running(t, &recordingHandler{}, s.respond, func(i *Interface) {
		dp = addDatapoint(i, 24, 24, DT_CSAx_01, 0)
	})

	errs := make(chan error, 2)
	go func() { _, err := dp.Switch(ctx, false); errs <- err }()
	time.Sleep(100 * time.Millisecond)
	go func() { _, err := dp.Switch(ctx, false); errs <- err }()
	time.Sleep(100 * time.Millisecond)
	close(release)

	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("Switch() = %v", err)
		}
	}
	if n := len(stick.frames()); n != 1 {
		t.Errorf("sent %d frames, want 1: %x", n, stick.frames())
	}
}

// After a command goes unacknowledged even with retries, the device is
// reported unreachable and later commands are tried once, until the
// device is heard from again.
func TestReplayUnreachableDevice(t *testing.T) {
	old := noAckBackoff
	noAckBackoff = func(int) time.Duration { return time.Millisecond }
	t.Cleanup(func() { noAckBackoff = old })

	var answer atomic.Bool
	s := &stickResponder{onTX: func(frame []byte) [][]byte {
		if answer.Load() {
			return [][]byte{{0xc3, MGW_STT_OK, STATUS_OK_MRF, frame[len(frame)-1], STATUS_DATA_OKMRF_ACK_DIRECT, 0, 0}}
		}
		return [][]byte{{0xc3, MCI_STT_ERROR, MCI_STS_NO_ACK, frame[len(frame)-1], 0, 0, 0}}
	}}
	h := &recordingHandler{}
	var dp *Datapoint
	_, stick, ctx := running(t, h, s.respond, func(i *Interface) {
		dp = addDatapoint(i, 24, 5733583, DT_CSAx_01, 0)
	})

	if _, err := dp.Switch(ctx, false); err == nil {
		t.Fatal("first Switch() succeeded, want no-ack error")
	}
	if n := len(stick.frames()); n != 1+commandRetries {
		t.Errorf("first command sent %d frames, want %d", n, 1+commandRetries)
	}
	if _, err := dp.Switch(ctx, false); err == nil {
		t.Fatal("second Switch() succeeded, want no-ack error")
	}
	if n := len(stick.frames()); n != 2+commandRetries {
		t.Errorf("second command sent %d more frames, want 1", n-1-commandRetries)
	}

	// The actuator reports its status: reachable again, retries back on.
	stick.inject([]byte{0xc1, 24, 0x70, 0, 0, 0, 0, 0, 0, 0x39, 0x10, 0})
	for deadline := time.Now().Add(2 * time.Second); dp.device.unreachable(); {
		if time.Now().After(deadline) {
			t.Fatal("still unreachable after hearing from the device")
		}
		time.Sleep(10 * time.Millisecond)
	}

	answer.Store(true)
	if _, err := dp.Switch(ctx, true); err != nil {
		t.Fatalf("Switch() = %v", err)
	}

	want := []string{"Reachable 5733583 false", "Reachable 5733583 true"}
	if got := h.reachability(); !reflect.DeepEqual(got, want) {
		t.Errorf("reachability = %q, want %q", got, want)
	}
}

func TestAcknowledged(t *testing.T) {
	for ack, want := range map[byte]bool{
		STATUS_DATA_OKMRF_NOINFO:     false,
		STATUS_DATA_OKMRF_ACK_DIRECT: true,
		STATUS_DATA_OKMRF_ACK_ROUTED: true,
		STATUS_DATA_OKMRF_ACK:        true,
		STATUS_DATA_OKMRF_ACK_BM:     true,
		STATUS_DATA_OKMRF_DPREMOVED:  false,
	} {
		if got := acknowledged(ack); got != want {
			t.Errorf("acknowledged(%#x) = %v, want %v", ack, got, want)
		}
	}
}
