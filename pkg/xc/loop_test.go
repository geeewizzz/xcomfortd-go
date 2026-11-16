package xc

import (
	"encoding/hex"
	"testing"
)

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Frames below are taken from verbose logs of a CKOZ-00/14 stick.

func TestConfigReplyMatches(t *testing.T) {
	cases := []struct {
		name       string
		req, reply string
		want       bool
	}{
		{"revision", "b21b10", "c31b1000820000", true},
		{"release", "b21b00", "c31b00020b0205", true},
		{"serial", "b20e00", "c30e000074126e", true},
		{"set ok_mrf", "b20401", "c31c0500000000", true},
		{"set rfseqno", "b21e01", "c31c0500000000", true},
		{"release answered with revision", "b21b00", "c31b1000820000", false},
		{"serial answered with release", "b20e00", "c31b00020b0205", false},
		{"get answered with ok_config", "b20e00", "c31c0500000000", false},
		{"set answered with serial", "b20401", "c30e000074126e", false},
		{"no request outstanding", "", "c31c0500000000", false},
	}
	for _, c := range cases {
		var req []byte
		if c.req != "" {
			req = mustHex(t, c.req)
		}
		if got := configReplyMatches(req, mustHex(t, c.reply)); got != c.want {
			t.Errorf("%s: configReplyMatches(%s, %s) = %v, want %v", c.name, c.req, c.reply, got, c.want)
		}
	}
}

func TestExtendedReplyMatches(t *testing.T) {
	cases := []struct {
		name       string
		req, reply string
		want       bool
	}{
		{"dpl start", "d120000000000000", "d12100000180080002082d2efa6a2e1e", true},
		{"read", "d110960801800a00", "d111960801800a0000000000000000000000", true},
		{"duplicate of previous read", "d110960801800a00", "d1118c0801800a0000000000000000000000", false},
		{"read answered with dpl start", "d110960801800a00", "d12100000180080002082d2efa6a2e1e", false},
		{"dpl start answered with read", "d120000000000000", "d111960801800a0000000000000000000000", false},
	}
	for _, c := range cases {
		if got := extendedReplyMatches(mustHex(t, c.req), mustHex(t, c.reply)); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}
