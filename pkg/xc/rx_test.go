package xc

import (
	"context"
	"reflect"
	"testing"
)

// RX frames captured from a CKOZ-00/14 stick (type byte first, no length
// byte). Device serials inside extended status frames are replaced with
// 1000-1002.
func TestRXGolden(t *testing.T) {
	cases := []struct {
		name  string
		frame string
		want  []string
	}{
		{"old switch on", "c10e70000100000000391003",
			[]string{"StatusBool 14 true"}},
		{"old switch off", "c114700000000000003f1009",
			[]string{"StatusBool 20 false"}},
		{"old dimmer level", "c113700062000000003a1002",
			[]string{"StatusValue 19 98"}},
		{"NG dimmer extended status on", "c100733900e80300004d00029e00210000003f1005",
			[]string{"InternalTemperature 1000 33", "StatusValue 17 61"}},
		{"NG dimmer extended status off", "c100733900e80300004d000100000d0000003e1003",
			[]string{"InternalTemperature 1000 13", "StatusValue 17 0"}},
		{"CSAU extended status on", "c100733900e90300004a04201d00000000003d2900a50000000000411008",
			[]string{"InternalTemperature 1001 29", "StatusBool 30 true"}},
		{"room controller temperature and wheel", "c10162170000e200de3e220d",
			[]string{"ValueEvent 1 value 22.6", "Wheel 1 22.2"}},
		{"room controller humidity", "c109620400425b999a3e220d",
			[]string{"ValueEvent 9 value 54.9"}},
		{"temperature input", "c11562030000ff00004e2504",
			[]string{"ValueEvent 21 value 25.5"}},

		// Frames that used to crash the daemon must now be ignored.
		{"short CSAU extended status (seen after a status request)", "c11e733900ea0300004a100f", nil},
		{"truncated RX", "c10162", nil},
		{"truncated extended status", "c1007339", nil},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := &recordingHandler{}
			i := &Interface{}
			i.Init(h, false)
			addDatapoint(i, 14, 14, DT_CSAx_01, 0)
			addDatapoint(i, 20, 20, DT_CSAx_01, 0)
			addDatapoint(i, 19, 19, DT_CDAx_01, 0)
			addDatapoint(i, 17, 1000, DT_CDAx_01NG, 0)
			addDatapoint(i, 30, 1001, DT_CSAU_0101, 0)
			addDatapoint(i, 31, 1002, DT_CSAU_0101, 0)
			addDatapoint(i, 1, 2000, DT_CRCA_00xx, 0)
			addDatapoint(i, 9, 2000, DT_CRCA_00xx, 1)
			addDatapoint(i, 21, 3000, DT_CTEU_02, 0)

			frame := mustHex(t, c.frame)
			_ = i.safeRx(context.Background(), frame[1:]) // errors are fine; panics are not

			if got := h.lines(); !reflect.DeepEqual(got, c.want) {
				t.Errorf("callbacks:\n got  %q\n want %q", got, c.want)
			}
		})
	}
}
