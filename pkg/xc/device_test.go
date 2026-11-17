package xc

import "testing"

func TestReportsPowerByModel(t *testing.T) {
	cases := []struct {
		name         string
		dt           DeviceType
		subtype      byte
		known, power bool
	}{
		{"NG dimmer, model unknown", DT_CDAx_01NG, 0, false, false},
		{"NG dimmer CDAU 01/04", DT_CDAx_01NG, CDAU_0104, true, false},
		{"NG dimmer CDAU 01/04-E", DT_CDAx_01NG, CDAU_0104_E, true, true},
		{"NG switch CSAU 01/01-16", DT_CSAU_0101, CSAU_0101_16, true, false},
		{"NG switch CSAU 01/01-16IE", DT_CSAU_0101, CSAU_0101_16IE, true, true},
		{"heating actuator", DT_CHAX_010x, 0, false, true},
		{"old dimmer", DT_CDAx_01, 0, false, false},
	}
	for _, c := range cases {
		d := &Device{deviceType: c.dt, subtype: c.subtype, subtypeKnown: c.known}
		if got := d.ReportsPower(); got != c.power {
			t.Errorf("%s: ReportsPower() = %v, want %v", c.name, got, c.power)
		}
	}
}
