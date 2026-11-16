package xc

import (
	"bytes"
	"encoding/binary"
	"path/filepath"
	"testing"
)

const testBase = 0x80010000

// syntheticDPL builds a minimal EXT2 datapoint list with one switching
// actuator on datapoint 5, laid out the way the stick's EEPROM is.
func syntheticDPL(timestamp string) *dplCache {
	const extHdrOff = testBase + 0x100
	const textOff = testBase + 0x400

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
	copy(extHdr, timestamp)
	binary.LittleEndian.PutUint16(extHdr[114:116], uint16(len(text)))
	binary.LittleEndian.PutUint32(extHdr[116:120], textOff)

	extEntry := make([]byte, 64)
	copy(extEntry, []byte("Kj\xf8kken (Lys)")) // Windows-1252 ø

	return &dplCache{
		Version: dplCacheVersion,
		Base:    testBase,
		Segments: []dplSegment{
			{testBase, append(basic, entry...)},
			{extHdrOff, append(extHdr, extEntry...)},
			{textOff, text},
		},
	}
}

func TestDPLCacheRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "dpl-1.json")
	if err := syntheticDPL("15.11.2026 23:11:57").save(path); err != nil {
		t.Fatal(err)
	}
	cache, err := loadDPLCache(path)
	if err != nil {
		t.Fatal(err)
	}

	i := &Interface{}
	_, dps, err := i.dplReader(&imageReader{img: cache.image(), base: cache.Base})
	if err != nil {
		t.Fatal(err)
	}
	dp := dps[5]
	if dp == nil {
		t.Fatal("datapoint 5 missing")
	}
	if got := dp.fullname(); got != "Kjøkken (Lys)" {
		t.Errorf("name = %q, want %q", got, "Kjøkken (Lys)")
	}
	if dp.Device().SerialNumber() != 1234 {
		t.Errorf("serial = %d, want 1234", dp.Device().SerialNumber())
	}
}

func TestDPLHeadersDetectRewrite(t *testing.T) {
	headers := func(c *dplCache) []byte {
		h, err := dplHeaders(&imageReader{img: c.image(), base: c.Base})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	a := headers(syntheticDPL("15.11.2026 23:11:57"))
	b := headers(syntheticDPL("15.11.2026 23:11:57"))
	c := headers(syntheticDPL("16.11.2026 08:00:00"))
	if !bytes.Equal(a, b) {
		t.Error("identical lists should have identical headers")
	}
	if bytes.Equal(a, c) {
		t.Error("a rewritten list (new timestamp) should have different headers")
	}
}

func TestImageReaderMiss(t *testing.T) {
	r := &imageReader{img: map[uint32]byte{}, base: testBase}
	if _, err := r.Read(make([]byte, 4)); err != errDPLCacheMiss {
		t.Errorf("err = %v, want errDPLCacheMiss", err)
	}
}
