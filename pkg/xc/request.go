package xc

import (
	"context"
	"log"
	"sort"
	"strings"
	"time"
)

// statusReplyGrace is how long to wait after the last request before
// deciding which actuators stayed silent.
var statusReplyGrace = 3 * time.Second

// statusRetries is how many more times silent actuators are asked.
const statusRetries = 2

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
// Actuators that haven't answered once all requests are out are asked
// again, up to statusRetries times. Failures are logged and skipped. It returns when done or when
// ctx is cancelled.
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

	silent := i.requestStatusPass(ctx, dps, interval)
	retried := len(silent)
	for pass := 1; pass <= statusRetries && len(silent) > 0 && ctx.Err() == nil; pass++ {
		log.Printf("No status reply from %d actuators, asking again (%d/%d)",
			len(silent), pass, statusRetries)
		silent = i.requestStatusPass(ctx, silent, interval)
	}
	if ctx.Err() != nil {
		return
	}

	log.Printf("Requested status from %d actuators in %s: %d answered, %d after retrying, %d silent",
		len(dps), time.Since(start).Round(time.Second),
		len(dps)-retried, retried-len(silent), len(silent))

	if len(silent) > 0 {
		names := make([]string, len(silent))
		for n, dp := range silent {
			names[n] = dp.fullname()
		}
		log.Printf("Still no status from: %s (likely out of the CI's direct range)",
			strings.Join(names, ", "))
	}
}

// requestStatusPass sends one request to each datapoint and returns those
// whose device sent nothing between its request and statusReplyGrace after
// the last request.
func (i *Interface) requestStatusPass(ctx context.Context, dps []*Datapoint, interval time.Duration) []*Datapoint {
	asked := make([]time.Time, len(dps))

	for n, dp := range dps {
		if n > 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(interval):
			}
		}
		asked[n] = time.Now()
		if _, err := dp.RequestStatus(ctx); err != nil {
			log.Printf("Status request for datapoint %d (%s) failed: %v",
				dp.number, dp.fullname(), err)
		}
	}

	select {
	case <-ctx.Done():
		return nil
	case <-time.After(statusReplyGrace):
	}

	var silent []*Datapoint
	for n, dp := range dps {
		if !dp.device.heardSince(asked[n]) {
			silent = append(silent, dp)
		}
	}
	return silent
}
