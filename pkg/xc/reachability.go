package xc

import (
	"log"
	"sync/atomic"
	"time"
)

// Reachability of a device, as last observed.
const (
	reachUnknown int32 = iota
	reachYes
	reachNo
)

// heard records that the device sent something, which also proves it
// is reachable.
func (d *Device) heard(h Handler) {
	atomic.StoreInt64(&d.lastHeard, time.Now().UnixNano())
	d.setReachable(h, true)
}

// acked records that the device acknowledged a command.
func (d *Device) acked(h Handler) {
	d.setReachable(h, true)
}

// noAck records a command the device never acknowledged, even after
// retrying. One is enough to call it unreachable: each command was
// already sent up to three times.
func (d *Device) noAck(h Handler) {
	d.setReachable(h, false)
}

// unreachable reports whether the device's last command went
// unacknowledged and nothing has been heard from it since.
func (d *Device) unreachable() bool {
	return d.reach.Load() == reachNo
}

// Reachable reports whether the device answered the last time it was
// asked (known is false until it has been heard from or commanded).
func (d *Device) Reachable() (reachable, known bool) {
	switch d.reach.Load() {
	case reachYes:
		return true, true
	case reachNo:
		return false, true
	}
	return false, false
}

func (d *Device) setReachable(h Handler, ok bool) {
	want := reachNo
	if ok {
		want = reachYes
	}
	old := d.reach.Swap(want)
	if old == want {
		return
	}
	switch {
	case !ok:
		log.Printf("Device %d (%s) is not acknowledging commands; marking it unreachable and not retrying until it is heard from again",
			d.serialNumber, d.Name())
	case old == reachNo:
		log.Printf("Device %d (%s) is reachable again", d.serialNumber, d.Name())
	}
	if h != nil {
		h.Reachable(d, ok)
	}
}

// HasStatusChannel reports whether the device is an actuator whose
// output can be commanded and asked for its state.
func (d *Device) HasStatusChannel() bool {
	for _, dp := range d.datapoints {
		if dp.IsStatusChannel() {
			return true
		}
	}
	return false
}
