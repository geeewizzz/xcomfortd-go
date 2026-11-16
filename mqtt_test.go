package main

import "testing"

func TestParseSwitchPayload(t *testing.T) {
	cases := []struct {
		payload string
		on, ok  bool
	}{
		{"true", true, true},
		{"ON", true, true},
		{" on\n", true, true},
		{"1", true, true},
		{"false", false, true},
		{"OFF", false, true},
		{"0", false, true},
		{"", false, false},
		{"toggle", false, false},
		{"50", false, false},
	}
	for _, c := range cases {
		on, ok := parseSwitchPayload([]byte(c.payload))
		if on != c.on || ok != c.ok {
			t.Errorf("parseSwitchPayload(%q) = (%v, %v), want (%v, %v)", c.payload, on, ok, c.on, c.ok)
		}
	}
}
