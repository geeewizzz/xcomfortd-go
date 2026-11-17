package xc

import (
	"log"
	"strconv"
	"sync/atomic"
	"time"
)

// Device represents an xComfort device
type Device struct {
	deviceType   DeviceType
	subtype      byte
	subtypeKnown bool
	serialNumber int
	name         string
	rssi         SignalStrength
	battery      BatteryState
	iface        *Interface
	datapoints   []*Datapoint

	// Unix nanoseconds of the last message from this device. Written by
	// the event loop, read by status requests, so accessed atomically.
	lastHeard int64
}

func (d *Device) IsSwitchingActuator() bool {
	return d.deviceType == DT_CSAx_01 ||
		d.deviceType == DT_CSAU_0101 ||
		d.deviceType == DT_CBEU_0201
}

func (d *Device) IsHeatingActuator() bool {
	return d.deviceType == DT_CHAX_010x
}

func (d *Device) IsDimmingActuator() bool {
	return d.deviceType == DT_CDAx_01 ||
		d.deviceType == DT_CDAx_01NG ||
		d.deviceType == DT_CAAE_01
}

func (d *Device) IsShutter() bool {
	return d.deviceType == DT_CJAU_0101 ||
		d.deviceType == DT_CJAU_0102 ||
		d.deviceType == DT_CJAU_0104
}

func (d *Device) IsBatteryOperated() bool {
	return d.deviceType == DT_CTAA_01 ||
		d.deviceType == DT_CTAA_02 ||
		d.deviceType == DT_CTAA_04 ||
		d.deviceType == DT_CRCA_000x ||
		d.deviceType == DT_CTEU_02 ||
		d.deviceType == DT_CBEU_0202 ||
		d.deviceType == DT_CHSZ_1201 ||
		d.deviceType == DT_CHSZ_02 ||
		d.deviceType == DT_CHSZ_01 ||
		d.deviceType == DT_CHSZ_1203 ||
		d.deviceType == DT_CHSZ_1204 ||
		d.deviceType == DT_CRCA_00 ||
		d.deviceType == DT_CBMA_02 ||
		d.deviceType == DT_CHVZ_01 ||
		d.deviceType == DT_CRCA_00xx ||
		d.deviceType == DT_CDWA_013x
}

// ReportsPower reports whether the device is known to measure power.
// For NG switches and dimmers that depends on the model (subtype), which
// is only known after the first extended status message.
func (d *Device) ReportsPower() bool {
	switch {
	case d.IsHeatingActuator():
		return true
	case d.deviceType == DT_CDAx_01NG:
		return d.subtypeKnown && dimmerHasMetering(d.subtype)
	case d.deviceType == DT_CSAU_0101:
		return d.subtypeKnown && switchHasMetering(d.subtype)
	}
	return false
}

// MayReportPower reports whether the device type has models that measure
// power, so whether ReportsPower can still change once the model is known.
func (d *Device) MayReportPower() bool {
	return d.deviceType == DT_CDAx_01NG || d.deviceType == DT_CSAU_0101
}

// ModelKnown reports whether an extended status has told us the model.
func (d *Device) ModelKnown() bool {
	return d.subtypeKnown
}

func (d *Device) Type() DeviceType {
	return d.deviceType
}

func (d *Device) SerialNumber() int {
	return d.serialNumber
}

func (d *Device) Name() string {
	if d.name == "" {
		return strconv.Itoa(d.SerialNumber())
	}
	return d.name
}

func matchingString(a, b string) string {
	c := []rune(a)
	d := []rune(b)

	length := min(len(c), len(d))
	for i := range length {
		if c[i] != d[i] {
			return string(c[:i])
		}
	}

	return string(c[:length])
}

func (d *Device) setName(name string) {
	if d.name == "" {
		d.name = name
	} else {
		d.name = matchingString(d.name, name)
	}
}

func (d *Device) setRssi(h Handler, rssi SignalStrength) {
	atomic.StoreInt64(&d.lastHeard, time.Now().UnixNano())
	d.rssi = rssi
	h.Rssi(d, int(rssi))
}

func (d *Device) setBattery(h Handler, battery BatteryState) {
	d.battery = battery
	h.Battery(d, battery.percentage())
}

func (d *Device) extendedStatus(h Handler, data []byte) error {
	if d.deviceType != DeviceType(data[0]) {
		log.Printf("received non matching device type in extended status message %d, expected %d\n", data[0], d.deviceType)
		return errMsgNotHandled
	}

	// Minimum payload (after device type and subtype) each decoder reads.
	// Actuators answering a status request sometimes send shorter ESM
	// frames, which used to index out of range and crash the daemon.
	need := 0
	switch {
	case d.IsDimmingActuator():
		need = 9
	case d.IsSwitchingActuator(), d.IsHeatingActuator():
		need = 7
	case d.IsShutter():
		need = 2
	}
	if len(data)-2 < need {
		log.Printf("Short extended status message from device %d (%d of %d payload bytes); ignoring",
			d.serialNumber, len(data)-2, need)
		return errMsgNotHandled
	}

	atomic.StoreInt64(&d.lastHeard, time.Now().UnixNano())
	d.subtype = data[1]
	d.subtypeKnown = true
	switch {
	case d.IsDimmingActuator():
		d.extendedStatusDimmer(h, data[2:])
	case d.IsSwitchingActuator():
		d.extendedStatusSwitch(h, data[2:])
	case d.IsHeatingActuator():
		d.extendedStatusHeatingActuator(h, data[2:])
	case d.IsShutter():
		d.extendedStatusShutter(h, data[2:])
	default:
		log.Printf("Device type: %s", d.deviceType)
		log.Printf("extended status message from unhandled device %d", data[0])
		return errMsgNotHandled
	}

	return nil
}

// heardSince reports whether the device has sent anything since t.
func (d *Device) heardSince(t time.Time) bool {
	return atomic.LoadInt64(&d.lastHeard) >= t.UnixNano()
}

// shortStatus handles the short extended status form: signal strength,
// battery state and RF sequence, without output status.
func (d *Device) shortStatus(h Handler, data []byte) {
	d.setRssi(h, SignalStrength(data[0]))
	d.setBattery(h, BatteryState(data[1]&0x1f))
	if d.iface != nil && d.iface.verbose {
		log.Printf("Device %d sent short status (battery %s, signal %s)",
			d.serialNumber, d.battery, d.rssi)
	}
}
