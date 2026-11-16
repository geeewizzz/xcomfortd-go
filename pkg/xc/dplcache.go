package xc

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"os"
	"path/filepath"

	"github.com/pkg/errors"
)

// The DPL cache stores every EEPROM byte read while parsing the datapoint
// list, keyed by EEPROM address. At startup the basic header and the
// extended header (which begins with the time MRF last wrote the list) are
// read from the stick and compared with the cache; if they match, the list
// is parsed from the cache instead of being read 10 bytes at a time.

const dplCacheVersion = 1

type dplSegment struct {
	Addr uint32 `json:"addr"`
	Data []byte `json:"data"`
}

type dplCache struct {
	Version  int          `json:"version"`
	Base     uint32       `json:"base"` // address of the DPL start
	Segments []dplSegment `json:"segments"`
}

// SetDPLCache enables caching of the EEPROM datapoint list in path.
func (i *Interface) SetDPLCache(path string) {
	i.dplCachePath = path
}

func (c *dplCache) image() map[uint32]byte {
	img := make(map[uint32]byte)
	for _, s := range c.Segments {
		for n, b := range s.Data {
			img[s.Addr+uint32(n)] = b
		}
	}
	return img
}

func loadDPLCache(path string) (*dplCache, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c dplCache
	if err := json.Unmarshal(data, &c); err != nil {
		return nil, errors.WithStack(err)
	}
	if c.Version != dplCacheVersion || len(c.Segments) == 0 {
		return nil, errors.New("unsupported DPL cache")
	}
	return &c, nil
}

func (c *dplCache) save(path string) error {
	data, err := json.Marshal(c)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return errors.WithStack(err)
	}
	// Write atomically so a crash never leaves a truncated cache.
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(os.Rename(tmp, path))
}

// recorder collects the EEPROM replies seen by a stickDplReader.
type recorder struct {
	cache dplCache
}

func (r *recorder) record(addr uint32, data []byte, start bool) {
	if start {
		r.cache.Base = addr
	}
	r.cache.Segments = append(r.cache.Segments,
		dplSegment{addr, append([]byte(nil), data...)})
}

// imageReader serves a cached EEPROM image with the same addressing as
// stickDplReader: position 0 means the start of the DPL, other positions
// are absolute EEPROM addresses.
type imageReader struct {
	img      map[uint32]byte
	base     uint32
	position uint32
}

func (r *imageReader) Read(p []byte) (int, error) {
	pos := r.position
	if pos == 0 {
		pos = r.base
	}
	n := 0
	for n < len(p) {
		b, ok := r.img[pos+uint32(n)]
		if !ok {
			break
		}
		p[n] = b
		n++
	}
	if n == 0 {
		return 0, errDPLCacheMiss
	}
	r.position = pos + uint32(n)
	return n, nil
}

func (r *imageReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		r.position = uint32(offset)
	case io.SeekCurrent:
		r.position += uint32(offset)
	}
	return int64(r.position), nil
}

var errDPLCacheMiss = errors.New("DPL cache does not cover the requested address")

// dplHeaders reads the basic and extended DPL headers from in, returning
// them concatenated. They change whenever MRF rewrites the list.
func dplHeaders(in io.ReadSeeker) ([]byte, error) {
	basic := make([]byte, 16)
	if _, err := io.ReadFull(in, basic); err != nil {
		return nil, errors.WithStack(err)
	}
	if basic[0] != DPL_TYPE_EXT2 {
		return nil, ErrUnknownDPLFormat
	}
	ext := make([]byte, int(basic[11]))
	if _, err := in.Seek(int64(binary.LittleEndian.Uint32(basic[12:16])), io.SeekStart); err != nil {
		return nil, errors.WithStack(err)
	}
	if _, err := io.ReadFull(in, ext); err != nil {
		return nil, errors.WithStack(err)
	}
	return append(basic, ext...), nil
}

// cachedDPL returns a reader over the cached list if the stick's headers
// still match it, or nil if the cache is missing or stale.
func (i *Interface) cachedDPL() (io.ReadSeeker, string) {
	cache, err := loadDPLCache(i.dplCachePath)
	if err != nil {
		if os.IsNotExist(errors.Cause(err)) {
			return nil, "no cache yet"
		}
		return nil, err.Error()
	}

	stick, err := dplHeaders(&stickDplReader{i: i})
	if err != nil {
		return nil, "reading headers from stick: " + err.Error()
	}

	img := cache.image()
	cached, err := dplHeaders(&imageReader{img: img, base: cache.Base})
	if err != nil {
		return nil, "cache incomplete"
	}
	if !bytes.Equal(stick, cached) {
		return nil, "datapoint list on the stick has changed"
	}

	return &imageReader{img: img, base: cache.Base}, ""
}
