package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/pkg/errors"
	"github.com/urfave/cli/v2"
)

const (
	dpFilenameEnvVar = "DATAPOINT_FILENAME"
	mqttServerEnvVar = "MQTT_SERVER"

	appVersion = "0.74-dev"

	// Gap between startup status requests, to spare the RF time account.
	statusRequestInterval = 300 * time.Millisecond
)

func main() {
	app := cli.NewApp()

	app.Version = appVersion
	app.Usage = "an xComfort daemon"
	app.Flags = []cli.Flag{
		&cli.BoolFlag{
			Name:  "legacy-ckoz03",
			Usage: "Skip unsupported RF sequence-number notifications on CKOZ-00/03 RF revisions below 9.0",
		},
		&cli.StringSliceFlag{
			Name:    "file",
			Aliases: []string{"f"},
			EnvVars: []string{dpFilenameEnvVar},
			Usage:   "Datapoint file exported from MRF software. Pass once for a single shared file (all interfaces load the same data, original behaviour), or once per --host in the same order to give each ECI its own scoped datapoint file (recommended for multi-ECI setups, avoids datapoint-number collisions across floors/gateways).",
		},
		&cli.StringFlag{
			Name:    "client-id",
			Aliases: []string{"i"},
			Value:   "xcomfort",
			Usage:   "MQTT client id",
		},
		&cli.StringFlag{
			Name:    "server",
			Aliases: []string{"s"},
			EnvVars: []string{mqttServerEnvVar},
			Usage:   "MQTT server (format tcp://username:password@host:port)",
		},
		&cli.BoolFlag{
			Name:  "verbose",
			Usage: "More logging",
		},
		&cli.BoolFlag{
			Name:    "eprom",
			Aliases: []string{"e"},
			Usage:   "Read datapoints from eprom",
		},
		&cli.BoolFlag{
			Name:    "hadiscovery",
			Aliases: []string{"hd"},
			Usage:   "Enable Home Assistant MQTT Discovery",
		},
		&cli.StringFlag{
			Name:    "hadiscoveryprefix",
			Aliases: []string{"hp"},
			Value:   "homeassistant",
			Usage:   "Home Assistant discovery prefix",
		},
		&cli.BoolFlag{
			Name:    "hadiscoveryremove",
			Aliases: []string{"hr"},
			Usage:   "Home Assistant discovery autoremove",
		},
		&cli.BoolFlag{
			Name:  "hidapi",
			Usage: "Use hidapi for usb communication",
		},
		&cli.StringSliceFlag{
			Name:  "host",
			Usage: "Host names/IP addresses of ECI",
		},
		&cli.DurationFlag{
			Name:    "status-interval",
			Usage:   "Also ask every actuator for its state this often, e.g. 3h (0 = only at startup)",
			EnvVars: []string{"STATUS_INTERVAL"},
		},
		&cli.StringFlag{
			Name:    "dpl-cache",
			Usage:   "Directory to cache the eprom datapoint list in (speeds up restarts)",
			EnvVars: []string{"DPL_CACHE"},
		},
		&cli.BoolFlag{
			Name:    "request-status",
			Aliases: []string{"rs"},
			Usage:   "Ask every actuator for its current state at startup",
			EnvVars: []string{"REQUEST_STATUS"},
		},
	}
	app.Action = openDevices

	if err := app.Run(os.Args); err != nil {
		log.Fatalf("%+v", err)
	}
}

func openDevices(c *cli.Context) (err error) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		defer cancel()

		sigs := make(chan os.Signal, 1)
		signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)

		select {
		case <-sigs:
		case <-ctx.Done():
		}
	}()

	log.SetOutput(logRedacter{log.Writer()})

	if c.Bool("verbose") {
		log.Printf("Starting %s, version %s", c.App.Name, c.App.Version)
	}

	var devices []io.ReadWriteCloser

	if c.Bool("hidapi") {
		devices, err = openHidDevices()
	} else {
		var done func() error
		devices, done, err = openUsbDevices(ctx)
		defer done()
	}
	defer func() {
		for i := range devices {
			devices[i].Close()
		}
	}()
	if err != nil {
		return err
	}

	d, err := openEciDevices(ctx, c.StringSlice("host"))
	devices = append(devices, d...)
	if err != nil {
		return err
	}

	if len(devices) == 0 {
		log.Println("No devices found")
		return nil
	}

	var wg sync.WaitGroup
	var failed atomic.Int32
	for i := range devices {
		dev := devices[i]
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			if err := run(ctx, dev, c, id); err != nil {
				// Only this CI stops; the others keep running.
				log.Printf("CI %d stopped: %+v", id, err)
				failed.Add(1)
			}
		}(i)
	}

	wg.Wait()

	if n := int(failed.Load()); n == len(devices) {
		return errors.Errorf("all %d CIs failed", n)
	}
	return nil
}

func run(ctx context.Context, conn io.ReadWriteCloser,
	cliContext *cli.Context, id int) error {

	relay := &MqttRelay{}

	relay.Init(relay, cliContext.Bool("verbose"))

	if file := datapointFileFor(cliContext, id); file != "" {
		if err := relay.ReadFile(file); err != nil {
			return err
		}
	}

	url, err := url.Parse(cliContext.String("server"))
	if err != nil {
		return errors.WithStack(err)
	}

	if cliContext.Bool("hadiscovery") {
		relay.SetupHADiscovery(cliContext.String("hadiscoveryprefix"),
			cliContext.Bool("hadiscoveryremove"))
	}

	if err := relay.Connect(ctx, cliContext.String("client-id"), url, id); err != nil {
		return err
	}
	defer relay.Close()

	ciCtx, cancelCI := context.WithCancel(ctx)
	defer cancelCI()

	startupErr := make(chan error, 1)
	go func() {
		err := startup(ciCtx, relay, cliContext)
		switch {
		case err != nil && ciCtx.Err() != nil:
			// Stopped (e.g. the add-on was restarted) while still
			// starting up; the error is just the interrupted command.
			log.Printf("CI %d: stopped during startup", id)
			err = nil
		case err != nil:
			// End only this CI; other CIs keep running.
			log.Printf("CI %d: startup failed: %+v", id, err)
			cancelCI()
		}
		startupErr <- err
	}()

	defer relay.HADiscoveryRemove()

	if err := relay.Run(ciCtx, conn); err != nil {
		return err
	}
	// Run returned cleanly, so either the process is shutting down or
	// startup failed and cancelled this CI; report which.
	select {
	case err := <-startupErr:
		return err
	case <-ctx.Done():
		return nil
	}
}

// startup runs the CI handshake, loads the datapoint list and announces
// the devices. Any error is returned instead of exiting the process.
func startup(ctx context.Context, relay *MqttRelay, cliContext *cli.Context) error {
	// Some sanity checking
	hwrev, rfrev, fwrev, err := relay.Revision()
	if err != nil {
		return err
	}
	log.Printf("CI HW/RF/FW revision: %d, %.1f, %d",
		hwrev, float32(rfrev)/10, fwrev)
	if rfrev < 90 {
		log.Println("This software may not work well with RF Revision < 9.0")
	}

	rf, fw, err := relay.Release()
	if err != nil {
		return err
	}
	log.Printf("CI RF/Firmware release: %.2f, %.2f", rf, fw)

	serial, err := relay.Serial()
	if err != nil {
		return err
	}
	log.Printf("CI serial number: %d", serial)

	if dir := cliContext.String("dpl-cache"); dir != "" {
		// One file per CI, so several sticks can share a directory.
		relay.SetDPLCache(filepath.Join(dir, fmt.Sprintf("dpl-%d.json", serial)))
	}

	if err := relay.SetOKMRF(); err != nil {
		return err
	}
	if err := configureRFSequenceNotifications(rfrev, cliContext.Bool("legacy-ckoz03"), relay.SetRfSeqNo); err != nil {
		return err
	}

	if cliContext.Bool("eprom") {
		if err := relay.RequestDPL(ctx); err != nil {
			return err
		}
	}

	if err := relay.HADiscoveryAdd(); err != nil {
		return err
	}
	relay.MarkOnline()

	if cliContext.Bool("request-status") {
		// Older actuators only report on change; without this their
		// state stays unknown until someone touches them.
		relay.RequestAllStatus(ctx, statusRequestInterval)

		// The replies told us each NG device's model, which decides
		// whether it gets a power sensor.
		if err := relay.HADiscoveryAdd(); err != nil {
			return err
		}
	}

	if every := cliContext.Duration("status-interval"); every > 0 {
		// Old actuators don't route their status, so a missed message
		// leaves Home Assistant out of sync until the next change.
		go func() {
			t := time.NewTicker(every)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					relay.RequestAllStatus(ctx, statusRequestInterval)
					// Devices may have reported their model since the
					// last discovery; this adds or removes their power
					// sensors accordingly.
					if err := relay.HADiscoveryAdd(); err != nil {
						log.Printf("Re-sending discovery failed: %v", err)
					}
				}
			}
		}()
	}

	return nil
}

// datapointFileFor selects which datapoint file interface #id should load.
//
// Historically a single --file value was shared by every interface (USB
// stick and/or every ECI host). That works fine for single-interface setups,
// but silently corrupts multi-ECI setups: the small datapoint number in an
// MRF-exported file (column 1, used as the map[byte]*Datapoint key in
// pkg/xc/readers.go) is only unique *within* one physical ECI/stick's own
// export - each floor/gateway's export restarts numbering at 1. Concatenating
// several ECIs' exports into one merged file and loading that same full file
// into every interface means later entries silently overwrite earlier ones
// with the same datapoint number, identically in every interface regardless
// of which physical ECI it is actually connected to. In practice this causes
// most devices on some ECIs (whichever floors' entries got overwritten in the
// merge) to never be recognised: incoming RF packets carrying that ECI's own
// locally-valid datapoint number get looked up against the wrong (colliding)
// entry, or against no entry at all, and are silently dropped/misrouted -
// with no connection error, since the TCP/handshake layer is unaffected.
//
// Passing --file once per --host (in the same order) gives each interface
// only its own, correctly-scoped file, eliminating the collision entirely.
// Passing --file exactly once keeps the original shared-file behaviour
// unchanged, for backward compatibility with single-interface setups.
func datapointFileFor(cliContext *cli.Context, id int) string {
	files := cliContext.StringSlice("file")

	switch len(files) {
	case 0:
		return ""
	case 1:
		return files[0]
	default:
		if id < len(files) {
			return files[id]
		}
		log.Printf("WARNING: no datapoint file provided for interface %d "+
			"(only %d --file values given for more devices/hosts) - this "+
			"interface will have no known datapoints", id, len(files))
		return ""
	}
}

func configureRFSequenceNotifications(rfRevision int, legacyCKOZ03 bool, enable func() error) error {
	if legacyCKOZ03 && rfRevision < 90 {
		log.Println("Legacy CKOZ-00/03: skipping unsupported SEND_RFSEQNO")
		return nil
	}
	return enable()
}
