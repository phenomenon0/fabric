// Command fabric-worker runs one node's worker (BLUEPRINT §6): it dials the
// coordinator's bus, advertises what it can do, and serves assignments until
// it is stopped.
//
// It owns nothing. The ledger is fabricd's; this process holds only leases and
// the resource ledger for what it is actually running (Invariant II), so
// killing it loses at most the work in flight and the coordinator reaps that
// on its own clock.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/oklog/ulid/v2"

	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/internal/fp"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/worker"
)

// adapter is one capability plus the code that runs it. Adapters are named on
// the command line so a node serves what its operator says it serves and not
// whatever happens to be linked in: an ollama node and a rendering node run the
// same binary.
type adapter struct {
	cap *fabricv0.Capability
	h   worker.Handler
}

// ponytail: one built-in adapter. §11's real ones (ollama, comfy, shell, fleet)
// are separate packages that register here, and none of them exists yet;
// shipping an empty registry with a plugin loader would be scaffolding for
// code that has not been written. echo is what makes an end-to-end run
// checkable from a terminal.
var adapters = map[string]func() adapter{
	"echo": func() adapter {
		var env *fabricv0.Envelope
		return adapter{
			cap: &fabricv0.Capability{
				Name:       "echo",
				Requires:   &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 100}},
				Idempotent: true,
				RequestFp:  fp.FingerprintOf(env),
				ReplyFp:    fp.FingerprintOf(env),
			},
			h: func(_ context.Context, req []byte) ([]byte, error) { return req, nil },
		}
	},
}

// pick resolves the -adapters list. A name that is not in the registry is
// fatal, and so is a list that resolves to nothing: a worker with no
// capabilities comes up, heartbeats, and is never placed on, so the operator
// who fat-fingered the flag sees a healthy process serving nothing rather than
// an error. §6's advert is the contract, and an empty one is not a worker.
func pick(names string) ([]adapter, error) {
	var out []adapter
	for _, name := range strings.Split(names, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		newAdapter, ok := adapters[name]
		if !ok {
			return nil, fmt.Errorf("unknown adapter %q", name)
		}
		out = append(out, newAdapter())
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no adapters in %q; this worker would advertise nothing and never be placed on", names)
	}
	return out, nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fabric-worker:", err)
		os.Exit(1)
	}
}

func run() error {
	host, _ := os.Hostname()
	var (
		url   = flag.String("nats", "nats://127.0.0.1:4222", "coordinator's NATS URL")
		node  = flag.String("node", host, "node name; the worker id is <node>/<boot>")
		cellN = flag.String("cell", "home", "cell name (§9.2 subject prefix)")
		creds = flag.String("creds", "", "NATS credentials file (§9.4); empty means no auth")
		names = flag.String("adapters", "echo", "comma-separated adapters to serve")
		maxc  = flag.Uint("max-concurrency", 4, "most tasks to run at once")
	)
	flag.Parse()
	log := slog.Default()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	b, err := natsbus.Open(ctx, natsbus.Config{Cell: *cellN, URL: *url, Creds: *creds})
	if err != nil {
		return err
	}
	defer b.Close()

	// The boot id is what makes a restarted node a different worker: its old
	// leases belong to a worker that no longer exists and must be reaped, not
	// inherited by the process that took its name.
	boot := ulid.MustNewDefault(time.Now()).String()
	w := worker.New(worker.Config{
		Bus: b, Cell: *cellN, ID: *node + "/" + boot, Node: *node, BootID: boot,
		// ponytail: capacity is CPU only, derived from the machine. §8.3's
		// vram_gb and the rest need a probe per resource kind and a flag to
		// override it; a node with a GPU declares it when adapters/ollama
		// exists to use it.
		Total:          map[string]int64{"cpu_milli": int64(runtime.NumCPU()) * 1000},
		MaxConcurrency: uint32(*maxc),
		// One ticker drives both the advert and the renew, so it runs at the
		// faster of the two numbers: §6's heartbeat every 5 s against a 15 s
		// bucket TTL. Renewing at 5 s instead of 10 s is one extra batched
		// request per worker per tick and still satisfies §16.
		Interval: worker.HeartbeatEvery,
		Now:      time.Now,
		Log:      log,
	})
	chosen, err := pick(*names)
	if err != nil {
		return err
	}
	for _, a := range chosen {
		if err := w.Register(a.cap, a.h); err != nil {
			return err
		}
	}
	if err := w.Serve(ctx); err != nil {
		return err
	}
	defer w.Close()

	log.Info("fabric-worker: serving", "node", *node, "boot", boot, "url", *url, "adapters", *names)
	<-ctx.Done()
	log.Info("fabric-worker: stopping")
	return nil
}
