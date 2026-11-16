package xc

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"time"
)

type stickDplReader struct {
	i        *Interface
	position uint32
	rec      *recorder // optional; collects replies for the DPL cache
}

func (d *stickDplReader) Read(p []byte) (n int, err error) {
	var data []byte
	start := d.position == 0
	if start {
		if data, err = d.i.sendExtendedCommand([]byte{MCI_ET_REQU_DPL, 0, 0, 0, 0, 0, 0}); err != nil {
			return 0, err
		}
		if data[0] != MCI_ET_SEND_DPL {
			return 0, errUnexpectedReponse
		}
	} else {
		address := []byte{0, 0, 0, 0, 10, 0}
		binary.LittleEndian.PutUint32(address, d.position)
		if data, err = d.i.sendExtendedCommand(append([]byte{MCI_ET_RD}, address...)); err != nil {
			return 0, err
		}
		if data[0] != MCI_ET_REPLY {
			return 0, errUnexpectedReponse
		}
	}

	copied := copy(p, data[7:])
	addr := binary.LittleEndian.Uint32(data[1:5])
	d.position = addr + uint32(copied)
	if d.rec != nil {
		d.rec.record(addr, data[7:7+copied], start)
	}

	return copied, nil
}

func (d *stickDplReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		d.position = uint32(offset)
	case io.SeekCurrent:
		d.position += uint32(offset)
	default:
	}
	return int64(d.position), nil
}

func (i *Interface) RequestDPL(ctx context.Context) error {
	start := time.Now()

	if i.verbose {
		log.Println("Reading datapoints list from eprom")
	}

	i.extendedMutex.Lock()
	defer i.extendedMutex.Unlock()

	var devs map[int]*Device
	var dps map[byte]*Datapoint
	var err error
	source := "eprom"

	if i.dplCachePath != "" {
		if cached, why := i.cachedDPL(); cached != nil {
			if devs, dps, err = i.dplReader(cached); err == nil {
				source = "cache " + i.dplCachePath
			} else {
				log.Printf("Cached datapoint list unusable (%v); reading from eprom", err)
			}
		} else {
			log.Printf("Not using datapoint cache: %s; reading from eprom", why)
		}
	}

	if source == "eprom" {
		rec := &recorder{cache: dplCache{Version: dplCacheVersion}}
		devs, dps, err = i.dplReader(&stickDplReader{i: i, rec: rec})
		if err == nil && i.dplCachePath != "" {
			if serr := rec.cache.save(i.dplCachePath); serr != nil {
				log.Printf("Could not save datapoint cache: %v", serr)
			}
		}
	}
	if err != nil {
		if errors.Is(err, ErrUnknown) {
			log.Printf("Warning: CI doesn't support extended commands, " +
				"cannot read datapoints from eprom. Must use file instead.")
			return nil
		}
		return err
	}

	done := make(chan bool, 1)
	i.setupChan <- datapoints{devs, dps, done}

	log.Printf("Read datapoint list from %s in %s", source, time.Since(start))

	select {
	case <-ctx.Done():
	case <-done:
	}

	return nil
}
