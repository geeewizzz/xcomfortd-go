package xc

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeStick is an io.ReadWriter standing in for a CI. Each frame the
// event loop writes is passed (without its length byte) to respond, and
// the frames it returns are queued for the loop to read, length-prefixed
// as the USB stick does.
type fakeStick struct {
	respond func(frame []byte) [][]byte

	mu      sync.Mutex
	written [][]byte

	out    chan []byte
	closed chan struct{}
	once   sync.Once
}

func newFakeStick(respond func(frame []byte) [][]byte) *fakeStick {
	return &fakeStick{
		respond: respond,
		out:     make(chan []byte, 64),
		closed:  make(chan struct{}),
	}
}

func (f *fakeStick) Write(p []byte) (int, error) {
	frame := append([]byte(nil), p[1:]...) // drop length byte
	f.mu.Lock()
	f.written = append(f.written, frame)
	f.mu.Unlock()
	if f.respond != nil {
		for _, r := range f.respond(frame) {
			f.inject(r)
		}
	}
	return len(p), nil
}

// inject queues an unsolicited frame (type byte first, no length byte).
func (f *fakeStick) inject(frame []byte) {
	select {
	case f.out <- append([]byte{byte(len(frame) + 1)}, frame...):
	case <-f.closed:
	}
}

func (f *fakeStick) Read(p []byte) (int, error) {
	select {
	case frame := <-f.out:
		return copy(p, frame), nil
	case <-f.closed:
		return 0, io.EOF
	}
}

func (f *fakeStick) close() { f.once.Do(func() { close(f.closed) }) }

func (f *fakeStick) frames() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]byte(nil), f.written...)
}

// recorder handler: every callback becomes one line, for easy asserts.
type recordingHandler struct {
	mu    sync.Mutex
	calls []string
}

func (h *recordingHandler) add(format string, args ...any) {
	h.mu.Lock()
	h.calls = append(h.calls, fmt.Sprintf(format, args...))
	h.mu.Unlock()
}

// lines returns the recorded calls, sorted, without RSSI and battery
// updates, which accompany almost every message.
func (h *recordingHandler) lines() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, c := range h.calls {
		if !strings.HasPrefix(c, "Rssi") && !strings.HasPrefix(c, "Battery") &&
			!strings.HasPrefix(c, "Reachable") {
			out = append(out, c)
		}
	}
	sort.Strings(out)
	return out
}

func (h *recordingHandler) StatusValue(dp *Datapoint, v int) {
	h.add("StatusValue %d %d", dp.Number(), v)
}
func (h *recordingHandler) StatusBool(dp *Datapoint, on bool) {
	h.add("StatusBool %d %v", dp.Number(), on)
}
func (h *recordingHandler) StatusShutter(dp *Datapoint, s ShutterStatus) {
	h.add("StatusShutter %d %s", dp.Number(), s)
}
func (h *recordingHandler) Event(dp *Datapoint, e Event) { h.add("Event %d %s", dp.Number(), e) }
func (h *recordingHandler) Wheel(dp *Datapoint, v any)   { h.add("Wheel %d %v", dp.Number(), v) }
func (h *recordingHandler) Valve(dp *Datapoint, p int)   { h.add("Valve %d %d", dp.Number(), p) }
func (h *recordingHandler) ValueEvent(dp *Datapoint, e Event, v any) {
	h.add("ValueEvent %d %s %v", dp.Number(), e, v)
}
func (h *recordingHandler) Value(dp *Datapoint, v any) { h.add("Value %d %v", dp.Number(), v) }
func (h *recordingHandler) Battery(d *Device, p int)   { h.add("Battery %d %d", d.SerialNumber(), p) }
func (h *recordingHandler) Power(d *Device, v any)     { h.add("Power %d %v", d.SerialNumber(), v) }
func (h *recordingHandler) InternalTemperature(d *Device, c int) {
	h.add("InternalTemperature %d %d", d.SerialNumber(), c)
}
func (h *recordingHandler) Rssi(d *Device, r int) { h.add("Rssi %d %d", d.SerialNumber(), r) }
func (h *recordingHandler) DPLChanged()           { h.add("DPLChanged") }
func (h *recordingHandler) Reachable(d *Device, ok bool) {
	h.add("Reachable %d %v", d.SerialNumber(), ok)
}

// reachability returns only the Reachable callbacks, in order.
func (h *recordingHandler) reachability() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, c := range h.calls {
		if strings.HasPrefix(c, "Reachable") {
			out = append(out, c)
		}
	}
	return out
}

// running starts the event loop against a fake stick and stops it when
// the test ends.
func running(t *testing.T, h Handler, respond func([]byte) [][]byte, setup func(*Interface)) (*Interface, *fakeStick, context.Context) {
	t.Helper()
	i := &Interface{}
	i.Init(h, false)
	if setup != nil {
		setup(i)
	}
	stick := newFakeStick(respond)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	done := make(chan struct{})
	go func() {
		i.Run(ctx, stick)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		stick.close()
		<-done
	})
	return i, stick, ctx
}

// addDatapoint registers a datapoint directly, bypassing the DPL.
func addDatapoint(i *Interface, number byte, serial int, dt DeviceType, channel int) *Datapoint {
	dev, ok := i.devices[serial]
	if !ok {
		dev = &Device{serialNumber: serial, deviceType: dt, iface: i}
		i.devices[serial] = dev
	}
	dp := &Datapoint{device: dev, number: number, channel: channel, mode: 1}
	dev.datapoints = append(dev.datapoints, dp)
	i.datapoints[number] = dp
	return dp
}
