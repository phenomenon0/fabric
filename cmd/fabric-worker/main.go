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
	"strconv"
	"strings"
	"syscall"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/adapters/llamaswap"
	"github.com/phenomenon0/fabric/adapters/openai"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// opts is what the adapters read off the command line. It is a struct rather
// than a closure over the flag pointers so pick's registry stays a plain map
// that a test can drive without parsing flags.
type opts struct {
	swapURL  string
	swapConf string
	oaiURL   string
	oaiName  string
	oaiVRAM  int64
}

// adapters is the registry -adapters names. An adapter registers itself
// against the Fabric; it is not a cap+handler pair, because §8.2's llama-swap
// adapter advertises one capability per model and republishes the set on a
// residency ticker — a shape a single (cap, handler) tuple cannot hold.
//
// ponytail: three entries. §11's others (comfy, shell, fleet) are separate
// packages that will register the same way; an empty registry with a plugin
// loader would be scaffolding for code nobody has written.
var adapters = map[string]func(context.Context, *fabric.Fabric, opts) error{
	"echo": func(_ context.Context, f *fabric.Fabric, _ opts) error {
		return fabric.Provide(f, fabric.Capability{
			Name:       "echo",
			Requires:   fabric.Resources{"cpu_milli": 100},
			Idempotent: true,
		}, func(_ context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
			return in, nil
		})
	},
	"llamaswap": func(ctx context.Context, f *fabric.Fabric, o opts) error {
		return llamaswap.Register(ctx, f, llamaswap.Config{URL: o.swapURL, ConfigPath: o.swapConf})
	},
	"openai": func(ctx context.Context, f *fabric.Fabric, o opts) error {
		return openai.Register(ctx, f, openai.Config{URL: o.oaiURL, Server: o.oaiName, VRAM: o.oaiVRAM})
	},
}

// pick resolves the -adapters list to registry names, in the order given. A
// name that is not in the registry is fatal, and so is a list that resolves to
// nothing: a worker with no capabilities comes up, heartbeats, and is never
// placed on, so the operator who fat-fingered the flag sees a healthy process
// serving nothing rather than an error. §6's advert is the contract, and an
// empty one is not a worker.
func pick(names string) ([]string, error) {
	var out []string
	for _, name := range strings.Split(names, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if _, ok := adapters[name]; !ok {
			return nil, fmt.Errorf("unknown adapter %q", name)
		}
		out = append(out, name)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no adapters in %q; this worker would advertise nothing and never be placed on", names)
	}
	return out, nil
}

// units are the suffixes -resources accepts. Binary only: every resource the
// blueprint names in bytes (§8.3's vram_bytes) is a hardware quantity, and a
// card advertised as 24GB when it has 24GiB is a reservation that fits on
// paper and OOMs on the node.
var units = map[string]int64{
	"": 1, "Ki": 1 << 10, "Mi": 1 << 20, "Gi": 1 << 30, "Ti": 1 << 40,
	"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "TiB": 1 << 40,
}

// parseResources reads "vram_bytes=24GiB,cpu_milli=8000" into §4.1's map.
//
// It exists because capacity a node does not declare is capacity placement
// cannot use: §8's filter reads a key missing from Total as zero, so a GPU node
// with no vram_bytes is refused every llm.generate on the machine it is meant
// to serve. Nothing probes the card — reading VRAM means cgo or shelling out to
// nvidia-smi, and on this fleet llama-swap is the arbiter anyway (Invariant
// XI); the operator who wrote the unit file knows the number.
func parseResources(s string) (fabric.Resources, error) {
	out := fabric.Resources{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if !ok || k == "" || v == "" {
			return nil, fmt.Errorf("resource %q is not key=value", part)
		}
		digits := strings.IndexFunc(v, func(r rune) bool { return r < '0' || r > '9' })
		suffix := ""
		if digits >= 0 {
			v, suffix = v[:digits], v[digits:]
		}
		mul, known := units[suffix]
		if !known {
			return nil, fmt.Errorf("resource %q: unknown unit %q (want one of Ki/Mi/Gi/Ti[B])", part, suffix)
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("resource %q: %w", part, err)
		}
		out[k] = n * mul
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
		url      = flag.String("nats", "nats://127.0.0.1:4222", "coordinator's NATS URL")
		node     = flag.String("node", host, "node name; the worker id is <node>/<boot>")
		cellN    = flag.String("cell", "home", "cell name (§9.2 subject prefix)")
		creds    = flag.String("creds", "", "NATS credentials file (§9.4); empty means no auth")
		names    = flag.String("adapters", "echo", "comma-separated adapters to serve (echo, llamaswap, openai)")
		maxc     = flag.Uint("max-concurrency", 4, "most tasks to run at once")
		resFlag  = flag.String("resources", "", "extra capacity, e.g. vram_bytes=24GiB,disk_bytes=200GiB")
		swapURL  = flag.String("llama-swap", "", "llama-swap base URL (default http://127.0.0.1:8080)")
		swapConf = flag.String("llama-swap-config", "", "llama-swap config.yaml (default ~/.config/llama-swap/config.yaml)")
		oaiURL   = flag.String("openai.base", "", "OpenAI-compatible server base URL, e.g. http://127.0.0.1:8090")
		// Empty, not "openai": openai.Register owns the fallback, and a default
		// written in both places is one value with two definitions.
		oaiName = flag.String("openai.server", "", "name that server goes by in the advert's server attr (default \"openai\")")
		// Same spelling as -resources, through the same parser: this is the
		// same quantity, and a knob that took 16GiB in one flag and raw bytes
		// in its sibling is a parse error at best and a 1.6 GiB over-book at
		// worst. Empty means unknown (§15's mlx row runs on unified memory,
		// where there is no separate pool to book).
		oaiVRAM = flag.String("openai.vram", "", "VRAM to reserve per call, e.g. 16GiB; empty = unknown (unified memory)")
	)
	flag.Parse()
	log := slog.Default()

	chosen, err := pick(*names)
	if err != nil {
		return err
	}
	// ponytail: CPU is the only capacity derived from the machine; everything
	// else comes from -resources. A probe per resource kind is a package of
	// per-vendor code, and the number an operator types is the one they are
	// willing to have booked.
	total := fabric.Resources{"cpu_milli": int64(runtime.NumCPU()) * 1000}
	extra, err := parseResources(*resFlag)
	if err != nil {
		return err
	}
	for k, v := range extra {
		total[k] = v
	}

	var oaiBytes int64
	if *oaiVRAM != "" {
		r, err := parseResources("vram_bytes=" + *oaiVRAM)
		if err != nil {
			return fmt.Errorf("-openai.vram: %w", err)
		}
		oaiBytes = r["vram_bytes"]
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	b, err := natsbus.Open(ctx, natsbus.Config{Cell: *cellN, URL: *url, Creds: *creds})
	if err != nil {
		return err
	}
	defer b.Close()

	// No Store: this process is a worker and nothing else, so Open skips the
	// coordinator and the cell lease entirely (§13.1 — there is one coordinator
	// in a cell and it is fabricd's). Going through Open rather than
	// worker.New is what gives the adapters a *fabric.Fabric to register
	// against, and the worker its CAS for §11's spill.
	f, err := fabric.Open(ctx, fabric.Config{
		Node: *node, Cell: *cellN, Bus: b, Resources: total,
		MaxConcurrency: int(*maxc), Log: log,
	})
	if err != nil {
		return err
	}
	defer f.Close()

	o := opts{swapURL: *swapURL, swapConf: *swapConf,
		oaiURL: *oaiURL, oaiName: *oaiName, oaiVRAM: oaiBytes}
	for _, name := range chosen {
		if err := adapters[name](ctx, f, o); err != nil {
			return fmt.Errorf("adapter %s: %w", name, err)
		}
	}

	log.Info("fabric-worker: serving", "node", *node, "url", *url,
		"adapters", strings.Join(chosen, ","), "resources", total)
	<-ctx.Done()
	log.Info("fabric-worker: stopping")
	return nil
}
