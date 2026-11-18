package xc

import (
	"bytes"
	"encoding/binary"
	"fmt"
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

	// Replaces the normal config reply when set.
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
		return [][]byte{{0xc3, MGW_STT_OK, STATUS_OK_MRF, frame[len(frame)-1], 0x10, 0x00, 0x00}}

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

// syntheticDPL lays out a minimal EXT2 datapoint list in EEPROM the way
// the stick stores it: one switching actuator on datapoint 5.
func syntheticDPL() (img map[uint32]byte, base uint32) {
	base = 0x80010000
	extHdrOff := base + 0x100
	textOff := base + 0x400
	img = make(map[uint32]byte)
	put := func(addr uint32, b []byte) {
		for k, v := range b {
			img[addr+uint32(k)] = v
		}
	}

	basic := make([]byte, 16)
	basic[0] = DPL_TYPE_EXT2
	basic[9] = 1    // one entry
	basic[11] = 120 // extended header size
	binary.LittleEndian.PutUint32(basic[12:16], extHdrOff)

	entry := make([]byte, 16)
	binary.LittleEndian.PutUint16(entry[0:2], 5)
	binary.LittleEndian.PutUint32(entry[2:6], 1234)
	binary.LittleEndian.PutUint16(entry[6:8], uint16(DT_CSAx_01))
	entry[11] = 64 // extended entry size

	text := []byte{1, 0, 6, 'B', 'a', 'd'}

	extHdr := make([]byte, 120)
	copy(extHdr, "15.11.2026 23:11:57")
	binary.LittleEndian.PutUint16(extHdr[114:116], uint16(len(text)))
	binary.LittleEndian.PutUint32(extHdr[116:120], textOff)

	extEntry := make([]byte, 64)
	copy(extEntry, "Kitchen (Light)")

	put(base, append(basic, entry...))
	put(extHdrOff, append(extHdr, extEntry...))
	put(textOff, text)
	return img, base
}

func TestReplayHandshakeIgnoresStaleReply(t *testing.T) {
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

// The DPL must load correctly even when the stick answers some reads
// twice, late; this used to shift every later reply by one request and
// garble datapoint names.
func TestReplayDPLWithLateDuplicateReplies(t *testing.T) {
	img, base := syntheticDPL()
	s := &stickResponder{img: img, base: base, staleEvery: 3}
	i, _, ctx := running(t, &recordingHandler{}, s.respond, nil)

	if err := i.RequestDPL(ctx); err != nil {
		t.Fatal(err)
	}
	dp := i.Datapoint(5)
	if dp == nil {
		t.Fatal("datapoint 5 missing")
	}
	if got := dp.fullname(); got != "Kitchen (Light)" {
		t.Errorf("name = %q, want %q", got, "Kitchen (Light)")
	}
}

// Frames arriving back to back must each be decoded intact; the reader
// used to hand the event loop a slice of a buffer it was already
// overwriting with the next frame.
func TestReplayBackToBackFrames(t *testing.T) {
	h := &recordingHandler{}
	_, stick, _ := running(t, h, nil, func(i *Interface) {
		addDatapoint(i, 19, 19, DT_CDAx_01, 0)
	})

	const n = 50
	for v := 1; v <= n; v++ {
		stick.inject([]byte{0xc1, 19, 0x70, 0, byte(v), 0, 0, 0, 0, 0x3a, 0x10, 0})
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(h.lines()) >= n {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	var got []string
	for _, c := range h.calls {
		if len(c) > 11 && c[:11] == "StatusValue" {
			got = append(got, c)
		}
	}
	if len(got) != n {
		t.Fatalf("decoded %d of %d frames", len(got), n)
	}
	for v := 1; v <= n; v++ {
		if want := fmt.Sprintf("StatusValue 19 %d", v); got[v-1] != want {
			t.Fatalf("frame %d decoded as %q, want %q", v, got[v-1], want)
		}
	}
}
