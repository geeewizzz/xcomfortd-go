package xc

import (
	"context"
	"log"
	"sort"
	"time"
)

// RequestStatus asks a mains-powered actuator to report its current
// state. The answer arrives as a regular status (or extended status)
// message and is published through the Handler like any other update.
func (d *Datapoint) RequestStatus(ctx context.Context) ([]byte, error) {
	return d.device.iface.sendTxCommand(ctx, []byte{d.number, MCI_TE_REQUEST, MCI_TED_DUMMY})
}

// IsStatusChannel reports whether the datapoint is an actuator output
// whose state can be requested.
func (d *Datapoint) IsStatusChannel() bool {
	if d.number == 0 {
		return false
	}
	switch d.Type() {
	case STATUS_BOOL, STATUS_PERCENT, STATUS_SHUTTER:
		return true
	}
	return false
}

// RequestAllStatus requests the state of every actuator output, one at a
// time and spaced by interval, so the RF time account isn't drained.
// Failures are logged and skipped. It returns when all requests have been
// sent or ctx is cancelled.
func (i *Interface) RequestAllStatus(ctx context.Context, interval time.Duration) {
	var dps []*Datapoint
	i.ForEachDatapoint(func(dp *Datapoint) error {
		if dp.IsStatusChannel() {
			dps = append(dps, dp)
		}
		return nil
	})
	sort.Slice(dps, func(a, b int) bool { return dps[a].number < dps[b].number })

	start := time.Now()
	failed := 0
	for n, dp := range dps {
		if n > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(interval):
			}
		}
		if _, err := dp.RequestStatus(ctx); err != nil {
			failed++
			log.Printf("Status request for datapoint %d (%s) failed: %v",
				dp.number, dp.fullname(), err)
		}
	}

	log.Printf("Requested status from %d actuators (%d failed) in %s",
		len(dps), failed, time.Since(start).Round(time.Second))
}
