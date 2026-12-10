package main

import (
	"context"
	"fmt"
	"log"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/karloygard/xcomfortd-go/pkg/xc"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

type MqttRelay struct {
	xc.Interface

	client mqtt.Client
	ctx    context.Context

	haDiscoveryPrefix     *string
	haDiscoveryAutoremove bool
	clientId              string

	// ready is set once the datapoint list is loaded and discovery sent;
	// only then is the bridge announced as online.
	ready atomic.Bool
	// Devices whose power sensor has been announced to Home Assistant.
	powerAnnounced sync.Map

	// State updates are queued here and sent by their own goroutine, so a
	// slow or stalled broker never blocks the CI event loop.
	out     chan outMessage
	dropped atomic.Int64
}

type outMessage struct {
	topic    string
	retained bool
	payload  string
}

// publishQueueSize bounds how many state updates wait for the broker.
const publishQueueSize = 2048

// startPublisher creates the publish queue and its sender goroutine.
func (r *MqttRelay) startPublisher() {
	r.out = make(chan outMessage, publishQueueSize)
	go func() {
		for m := range r.out {
			t := r.client.Publish(m.topic, 1, m.retained, m.payload)
			go func() {
				<-t.Done()
				if t.Error() != nil {
					log.Println(t.Error())
				}
			}()
		}
	}()
}

// availabilityTopic carries "online"/"offline" for every entity of a CI.
func availabilityTopic(clientId string) string {
	return clientId + "/status"
}

// MarkOnline announces the bridge as available, once startup is done.
func (r *MqttRelay) MarkOnline() {
	r.ready.Store(true)
	r.publish(availabilityTopic(r.clientId), true, "online")
}

func (r *MqttRelay) desiredTemperatureCallback(c mqtt.Client, msg mqtt.Message) {
	var dp int
	var value float32

	if _, err := fmt.Sscanf(msg.Topic(), fmt.Sprintf("%s/%%d/set/temperature", r.clientId), &dp); err != nil {
		log.Println(err)
		return
	}
	if _, err := fmt.Sscanf(string(msg.Payload()), "%f", &value); err != nil {
		log.Println(err)
		return
	}

	if datapoint := r.Datapoint(dp); datapoint != nil {
		log.Printf("MQTT message; topic: '%s', message: '%s'\n", msg.Topic(), string(msg.Payload()))

		if _, err := datapoint.DesiredTemperature(r.ctx, value); err != nil {
			log.Printf("WARNING: command for datapoint %d failed, state now unknown: %v", dp, err)
		} /*else {
			// Required?
			r.Temperature(datapoint, value)
		}*/
	} else {
		log.Printf("unknown datapoint %d\n", dp)
	}
}

func (r *MqttRelay) currentTemperatureCallback(c mqtt.Client, msg mqtt.Message) {
	var dp int
	var value float32

	if _, err := fmt.Sscanf(msg.Topic(), fmt.Sprintf("%s/%%d/set/current_temperature", r.clientId), &dp); err != nil {
		log.Println(err)
		return
	}
	if _, err := fmt.Sscanf(string(msg.Payload()), "%f", &value); err != nil {
		log.Println(err)
		return
	}

	if datapoint := r.Datapoint(dp); datapoint != nil {
		log.Printf("MQTT message; topic: '%s', message: '%s'\n", msg.Topic(), string(msg.Payload()))

		if _, err := datapoint.CurrentTemperature(r.ctx, value); err != nil {
			log.Printf("WARNING: command for datapoint %d failed, state now unknown: %v", dp, err)
		} else {
			topic := fmt.Sprintf("%s/%d/get/current_temperature", r.clientId, datapoint.Number())
			r.publish(topic, true, fmt.Sprint(value))
		}
	} else {
		log.Printf("unknown datapoint %d\n", dp)
	}
}

func (r *MqttRelay) asyncDesiredTemperatureCallback(c mqtt.Client, msg mqtt.Message) {
	var dp int
	var value float32

	if _, err := fmt.Sscanf(msg.Topic(), fmt.Sprintf("%s/%%d/set/async_temperature", r.clientId), &dp); err != nil {
		log.Println(err)
		return
	}
	if _, err := fmt.Sscanf(string(msg.Payload()), "%f", &value); err != nil {
		log.Println(err)
		return
	}

	if datapoint := r.Datapoint(dp); datapoint != nil {
		log.Printf("MQTT message; topic: '%s', message: '%s'\n", msg.Topic(), string(msg.Payload()))

		datapoint.AsyncDesiredTemperature(value)
	} else {
		log.Printf("unknown datapoint %d\n", dp)
	}
}

func (r *MqttRelay) asyncCurrentTemperatureCallback(c mqtt.Client, msg mqtt.Message) {
	var dp int
	var value float32

	if _, err := fmt.Sscanf(msg.Topic(), fmt.Sprintf("%s/%%d/set/async_current_temperature", r.clientId), &dp); err != nil {
		log.Println(err)
		return
	}
	if _, err := fmt.Sscanf(string(msg.Payload()), "%f", &value); err != nil {
		log.Println(err)
		return
	}

	if datapoint := r.Datapoint(dp); datapoint != nil {
		log.Printf("MQTT message; topic: '%s', message: '%s'\n", msg.Topic(), string(msg.Payload()))

		datapoint.AsyncCurrentTemperature(value)
	} else {
		log.Printf("unknown datapoint %d\n", dp)
	}
}

func (r *MqttRelay) dimmerCallback(c mqtt.Client, msg mqtt.Message) {
	var dp, value int

	if _, err := fmt.Sscanf(msg.Topic(), fmt.Sprintf("%s/%%d/set/dimmer", r.clientId), &dp); err != nil {
		log.Println(err)
		return
	}
	if _, err := fmt.Sscanf(string(msg.Payload()), "%d", &value); err != nil {
		log.Println(err)
		return
	}

	if datapoint := r.Datapoint(dp); datapoint != nil {
		log.Printf("MQTT message; topic: '%s', message: '%s'\n", msg.Topic(), string(msg.Payload()))

		if _, err := datapoint.Dim(r.ctx, value); err != nil {
			log.Printf("WARNING: command for datapoint %d failed, state now unknown: %v", dp, err)
		} else {
			r.StatusValue(datapoint, value)
		}
	} else {
		log.Printf("unknown datapoint %d\n", dp)
	}
}

func (r *MqttRelay) switchCallback(c mqtt.Client, msg mqtt.Message) {
	var dp int

	if _, err := fmt.Sscanf(msg.Topic(), fmt.Sprintf("%s/%%d/set/switch", r.clientId), &dp); err != nil {
		log.Println(err)
		return
	}

	if datapoint := r.Datapoint(dp); datapoint != nil {
		log.Printf("MQTT message; topic: '%s', message: '%s'\n", msg.Topic(), string(msg.Payload()))

		on, ok := parseSwitchPayload(msg.Payload())
		if !ok {
			// Previously anything but "true" switched the load off, so
			// "ON" or "1" turned lights off.
			log.Printf("Ignoring unrecognised switch payload '%s' for datapoint %d", string(msg.Payload()), dp)
			return
		}

		if _, err := datapoint.Switch(r.ctx, on); err != nil {
			log.Printf("WARNING: command for datapoint %d failed, state now unknown: %v", dp, err)
		} else {
			r.StatusBool(datapoint, on)
		}
	} else {
		log.Printf("unknown datapoint %d\n", dp)
	}
}

func (r *MqttRelay) shutterCallback(c mqtt.Client, msg mqtt.Message) {
	var dp int

	if _, err := fmt.Sscanf(msg.Topic(), fmt.Sprintf("%s/%%d/set/shutter", r.clientId), &dp); err != nil {
		log.Println(err)
		return
	}

	if datapoint := r.Datapoint(dp); datapoint != nil {
		log.Printf("MQTT message; topic: '%s', message: '%s'\n", msg.Topic(), string(msg.Payload()))

		cmd := xc.ShutterClose
		status := xc.ShutterStateUnknown

		switch string(msg.Payload()) {
		case "close":
			status = xc.ShutterStateClosing
		case "open":
			cmd = xc.ShutterOpen
			status = xc.ShutterStateOpening
		case "stop":
			cmd = xc.ShutterStop
			status = xc.ShutterStateStopped
		case "stepopen":
			cmd = xc.ShutterStepOpen
		case "stepclose":
			cmd = xc.ShutterStepClose
		default:
			log.Printf("unknown shutter command %s\n", string(msg.Payload()))
			return
		}

		if _, err := datapoint.Shutter(r.ctx, cmd); err != nil {
			log.Printf("WARNING: command for datapoint %d failed, state now unknown: %v", dp, err)
		} else {
			r.StatusShutter(datapoint, status)
		}

	} else {
		log.Printf("unknown datapoint %d\n", dp)
	}
}

func (r *MqttRelay) StatusValue(datapoint *xc.Datapoint, value int) {
	topic := fmt.Sprintf("%s/%d/get/dimmer", r.clientId, datapoint.Number())
	// If zero, only set false to prevent erasing last value
	if value > 0 {
		r.publish(topic, true, fmt.Sprint(value))
	}
	r.StatusBool(datapoint, value > 0)
}

func (r *MqttRelay) Value(datapoint *xc.Datapoint, value interface{}) {
	topic := fmt.Sprintf("%s/%d/get/value", r.clientId, datapoint.Number())
	r.publish(topic, true, fmt.Sprint(value))
}

func (r *MqttRelay) StatusBool(datapoint *xc.Datapoint, on bool) {
	topic := fmt.Sprintf("%s/%d/get/switch", r.clientId, datapoint.Number())
	r.publish(topic, true, fmt.Sprint(on))
}

func (r *MqttRelay) StatusShutter(datapoint *xc.Datapoint, status xc.ShutterStatus) {
	topic := fmt.Sprintf("%s/%d/get/shutter", r.clientId, datapoint.Number())
	r.publish(topic, true, string(status))
}

func (r *MqttRelay) Event(datapoint *xc.Datapoint, event xc.Event) {
	topic := fmt.Sprintf("%s/%d/event", r.clientId, datapoint.Number())

	// Set retained=false when the device is a push button
	r.publish(topic, datapoint.Type() != xc.PUSHBUTTON, string(event))
}

func (r *MqttRelay) ValueEvent(datapoint *xc.Datapoint, event xc.Event, value interface{}) {
	topic := fmt.Sprintf("%s/%d/event/%s", r.clientId, datapoint.Number(), event)
	if value == nil {
		// No valid reading; Home Assistant MQTT sensors show "None" as unknown.
		r.publish(topic, true, "None")
		return
	}
	r.publish(topic, true, fmt.Sprint(value))
}

func (r *MqttRelay) Valve(datapoint *xc.Datapoint, position int) {
	topic := fmt.Sprintf("%s/%d/valve", r.clientId, datapoint.Number())
	r.publish(topic, true, strconv.Itoa(position))
	topic = fmt.Sprintf("%s/%d/state/mode", r.clientId, datapoint.Number())
	if position == 0 {
		r.publish(topic, true, "off")
	} else {
		r.publish(topic, true, "heat")
	}
}

func (r *MqttRelay) Wheel(datapoint *xc.Datapoint, value interface{}) {
	topic := fmt.Sprintf("%s/%d/wheel", r.clientId, datapoint.Number())
	r.publish(topic, true, fmt.Sprint(value))
}

func (r *MqttRelay) Battery(device *xc.Device, percentage int) {
	if !device.IsBatteryOperated() {
		// Mains-powered devices report state 16, which maps to 0 %.
		return
	}
	topic := fmt.Sprintf("%s/%d/battery", r.clientId, device.SerialNumber())
	r.publish(topic, true, fmt.Sprint(percentage))
}

func (r *MqttRelay) Rssi(device *xc.Device, rssi int) {
	topic := fmt.Sprintf("%s/%d/rssi", r.clientId, device.SerialNumber())
	// The CI reports signal as a positive number where lower is stronger
	// (about -dBm); publish it as dBm.
	r.publish(topic, true, fmt.Sprint(-rssi))
}

// reachableTopic carries ON/OFF: whether the actuator acknowledged its
// last command or has been heard from since.
func reachableTopic(clientId string, serial int) string {
	return fmt.Sprintf("%s/%d/reachable", clientId, serial)
}

func (r *MqttRelay) Reachable(device *xc.Device, reachable bool) {
	payload := "OFF"
	if reachable {
		payload = "ON"
	}
	r.publish(reachableTopic(r.clientId, device.SerialNumber()), true, payload)
}

func (r *MqttRelay) Power(device *xc.Device, value interface{}) {
	// The metering model is only known after the first extended status,
	// so announce the power sensor the first time a value arrives.
	if r.haDiscoveryPrefix != nil {
		if _, done := r.powerAnnounced.LoadOrStore(device.SerialNumber(), true); !done {
			if err := createDeviceDiscoveryMessages(*r.haDiscoveryPrefix, r.clientId, device, r.addDevice); err != nil {
				log.Println(err)
			}
		}
	}
	topic := fmt.Sprintf("%s/%d/power", r.clientId, device.SerialNumber())
	r.publish(topic, true, fmt.Sprint(value))
}

func (r *MqttRelay) InternalTemperature(device *xc.Device, temperature int) {
	topic := fmt.Sprintf("%s/%d/internal_temperature", r.clientId, device.SerialNumber())
	r.publish(topic, true, fmt.Sprint(temperature))
}

func (r *MqttRelay) DPLChanged() {
	log.Printf("DPL Changed")

	err := r.HADiscoveryRemove()
	if err == nil {
		err = r.HADiscoveryAdd()
	}

	if err != nil {
		log.Println(err)
	}
}

func (r *MqttRelay) Connect(ctx context.Context, clientId string, uri *url.URL, id int) error {
	opts := mqtt.NewClientOptions()
	broker := fmt.Sprintf("tcp://%s", uri.Host)

	if id > 0 {
		r.clientId = fmt.Sprintf("%s-%d", clientId, id)
	} else {
		r.clientId = clientId
	}
	log.Printf("Connecting to MQTT broker '%s' with id '%s'", broker, r.clientId)

	mqtt.ERROR = log.New(os.Stdout, "[ERROR] ", 0)
	mqtt.CRITICAL = log.New(os.Stdout, "[CRIT] ", 0)
	// mqtt.WARN is left off: it only logs harmless message-store noise.

	opts.AddBroker(broker).
		SetClientID(r.clientId).
		SetConnectRetry(true).
		SetOnConnectHandler(r.connected).
		SetConnectionLostHandler(r.connectionLost).
		SetKeepAlive(30*time.Second).
		// Notice a stalled broker sooner than the 30 s default.
		SetWriteTimeout(10*time.Second).
		// If the daemon dies or loses the broker, Home Assistant marks
		// all its entities unavailable.
		SetWill(availabilityTopic(r.clientId), "offline", 1, true).
		SetUsername(uri.User.Username())
	if password, set := uri.User.Password(); set {
		opts.SetPassword(password)
	}

	r.client = mqtt.NewClient(opts)
	r.startPublisher()
	t := r.client.Connect()
	go func() {
		<-t.Done()
		if t.Error() != nil {
			log.Println(t.Error())
		}
	}()

	r.ctx = ctx

	return nil
}

func (r *MqttRelay) Close() {
	t := r.client.Publish(availabilityTopic(r.clientId), 1, true, "offline")
	t.WaitTimeout(time.Second)
	r.client.Disconnect(1000)
}

func (r *MqttRelay) connected(c mqtt.Client) {
	subscriptions := map[string]func(c mqtt.Client, m mqtt.Message){
		"dimmer":                    r.dimmerCallback,
		"switch":                    r.switchCallback,
		"shutter":                   r.shutterCallback,
		"temperature":               r.desiredTemperatureCallback,
		"current_temperature":       r.currentTemperatureCallback,
		"async_temperature":         r.asyncDesiredTemperatureCallback,
		"async_current_temperature": r.asyncCurrentTemperatureCallback,
	}

	for k, c := range subscriptions {
		cb := c
		r.subscribe(fmt.Sprintf("%s/+/set/%s", r.clientId, k),
			func(c mqtt.Client, m mqtt.Message) { go cb(c, m) })
	}

	if r.haDiscoveryPrefix != nil {
		r.client.Subscribe(*r.haDiscoveryPrefix+"/status", 0,
			func(c mqtt.Client, m mqtt.Message) { go r.hassStatusCallback(m) })
	}

	if r.ready.Load() {
		// Reconnected after startup: the will has marked us offline.
		r.publish(availabilityTopic(r.clientId), true, "online")
	}

	log.Println("Connected to broker")
}

func (r *MqttRelay) connectionLost(c mqtt.Client, err error) {
	log.Printf("Lost connection with broker: %s", err)
}

// publish queues a message for the broker and returns at once. Called
// from the CI event loop, it must never wait for the network: the MQTT
// client can block for its whole write timeout while the broker stalls.
func (r *MqttRelay) publish(topic string, retained bool, msg string) {
	select {
	case r.out <- outMessage{topic, retained, msg}:
	default:
		// Broker gone for a long time; newer updates will follow.
		if n := r.dropped.Add(1); n == 1 || n%1000 == 0 {
			log.Printf("MQTT publish queue full, dropped %d updates", n)
		}
	}
}

func (r *MqttRelay) subscribe(topic string, callback mqtt.MessageHandler) {
	t := r.client.Subscribe(topic, 1, callback)
	go func() {
		<-t.Done()
		if t.Error() != nil {
			log.Println(t.Error())
		}
	}()
}

// parseSwitchPayload accepts the usual MQTT on/off spellings, ignoring
// case and surrounding whitespace. ok is false for anything else.
func parseSwitchPayload(payload []byte) (on, ok bool) {
	switch strings.ToLower(strings.TrimSpace(string(payload))) {
	case "true", "on", "1":
		return true, true
	case "false", "off", "0":
		return false, true
	}
	return false, false
}
