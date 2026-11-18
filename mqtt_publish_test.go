package main

import (
	"sync"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// stalledClient is an MQTT client whose Publish blocks, like paho does
// while the broker connection is stalled (up to its write timeout).
type stalledClient struct {
	mqtt.Client
	release chan struct{}
	mu      sync.Mutex
	topics  []string
}

func (c *stalledClient) Publish(topic string, qos byte, retained bool, payload interface{}) mqtt.Token {
	<-c.release
	c.mu.Lock()
	c.topics = append(c.topics, topic)
	c.mu.Unlock()
	return &mqtt.DummyToken{}
}

func TestPublishNeverBlocksOnStalledBroker(t *testing.T) {
	c := &stalledClient{release: make(chan struct{})}
	r := &MqttRelay{client: c, clientId: "xcomfort"}
	r.startPublisher()

	start := time.Now()
	for i := 0; i < publishQueueSize+10; i++ {
		r.publish("xcomfort/14/get/switch", true, "true")
	}
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Fatalf("publish blocked for %s while the broker was stalled", d)
	}
	if r.dropped.Load() == 0 {
		t.Error("overflow beyond the queue should be dropped, not block")
	}

	// Once the broker recovers, queued updates are sent.
	close(c.release)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		n := len(c.topics)
		c.mu.Unlock()
		if n >= publishQueueSize {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Error("queued updates were not sent after the broker recovered")
}
