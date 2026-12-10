package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/karloygard/xcomfortd-go/pkg/xc"
)

// relayWithFile loads a datapoint list in MRF's TXT format:
// datapoint, name, serial, device type, channel, mode, sensor, -, -.
func relayWithFile(t *testing.T, lines ...string) *MqttRelay {
	t.Helper()
	path := filepath.Join(t.TempDir(), "dpl.txt")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r := &MqttRelay{clientId: "xcomfort"}
	r.Init(r, false)
	if err := r.ReadFile(path); err != nil {
		t.Fatal(err)
	}
	return r
}

type published map[string]string

func (p published) fn(topic, addMsg, removeMsg string) { p[topic] = addMsg }

func TestDiscoveryAvailabilityAndPower(t *testing.T) {
	r := relayWithFile(t,
		"17\tBod (Lys)\t1000\t77\t0\t1\t0\t\t", // NG dimmer, model not yet known
		"14\tTerrasse\t14\t16\t0\t1\t0\t\t",    // old switch
	)

	p := published{}
	if err := r.ForEachDevice(func(d *xc.Device) error {
		return createDeviceDiscoveryMessages("homeassistant", r.clientId, d, p.fn)
	}); err != nil {
		t.Fatal(err)
	}
	if err := r.ForEachDatapoint(func(dp *xc.Datapoint) error {
		return createDpDiscoveryMessages("homeassistant", r.clientId, dp, p.fn)
	}); err != nil {
		t.Fatal(err)
	}

	if len(p) == 0 {
		t.Fatal("no discovery messages")
	}
	for topic, msg := range p {
		if msg == "" {
			t.Errorf("%s: unexpected removal while the model is unknown", topic)
			continue
		}
		var cfg map[string]any
		if err := json.Unmarshal([]byte(msg), &cfg); err != nil {
			t.Fatalf("%s: %v", topic, err)
		}
		if cfg["availability_topic"] != "xcomfort/status" {
			t.Errorf("%s: availability_topic = %v", topic, cfg["availability_topic"])
		}
	}
	// Model unknown: neither announce nor remove a power sensor yet.
	if _, ok := p["homeassistant/sensor/xcomfort_1000_power/config"]; ok {
		t.Error("power sensor touched before the model is known")
	}
}

// Actuators get a diagnostic reachability sensor; sensors don't.
func TestDiscoveryReachableSensor(t *testing.T) {
	r := relayWithFile(t,
		"14\tTerrasse\t14\t16\t0\t1\t0\t\t", // switching actuator
		"21\tKnapp\t3000\t2\t0\t1\t0\t\t",   // push button
	)

	p := published{}
	if err := r.ForEachDevice(func(d *xc.Device) error {
		return createDeviceDiscoveryMessages("homeassistant", r.clientId, d, p.fn)
	}); err != nil {
		t.Fatal(err)
	}

	msg, ok := p["homeassistant/binary_sensor/xcomfort_14_reachable/config"]
	if !ok {
		t.Fatalf("no reachable sensor for the actuator; got %v", keys(p))
	}
	var cfg map[string]any
	if err := json.Unmarshal([]byte(msg), &cfg); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{
		"state_topic":     "xcomfort/14/reachable",
		"device_class":    "connectivity",
		"entity_category": "diagnostic",
		"unique_id":       "14_reachable",
	} {
		if cfg[k] != want {
			t.Errorf("%s = %v, want %s", k, cfg[k], want)
		}
	}
	if _, ok := p["homeassistant/binary_sensor/xcomfort_3000_reachable/config"]; ok {
		t.Error("reachable sensor announced for a push button")
	}
}

func keys(p published) []string {
	var out []string
	for k := range p {
		out = append(out, k)
	}
	return out
}
