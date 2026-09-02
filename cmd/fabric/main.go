// Command fabric is the operator's window onto a running cell.
//
// ponytail: `workers` only. `submit` and `watch` need a task lane on the bus —
// §9.2 names fabric.<cell>.task.submit and nothing subscribes it yet, because
// phase 1 built Submit as a call into the coordinator's own store. Adding a
// remote submit path here would be inventing that lane a phase early and
// guessing at its admission and idempotency behaviour; `fabric workers` needs
// only what already exists, which is why it is the one subcommand that ships.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fabric:", err)
		os.Exit(1)
	}
}

func run() error {
	fs := flag.NewFlagSet("fabric", flag.ExitOnError)
	url := fs.String("nats", "nats://127.0.0.1:4222", "coordinator's NATS URL")
	cellN := fs.String("cell", "home", "cell name (§9.2 subject prefix)")
	creds := fs.String("creds", "", "NATS credentials file (§9.4); empty means no auth")
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: fabric [flags] workers")
		fs.PrintDefaults()
	}
	if err := fs.Parse(os.Args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 1 || fs.Arg(0) != "workers" {
		fs.Usage()
		return fmt.Errorf("expected one subcommand: workers")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	b, err := natsbus.Open(ctx, natsbus.Config{Cell: *cellN, URL: *url, Creds: *creds})
	if err != nil {
		return err
	}
	defer b.Close()

	// The KV watch replays what is in FABRIC_WORKERS and then follows it; there
	// is no "list" on bus.Bus because nothing inside the fabric wants one — the
	// coordinator subscribes for good. So this collects the replay for a beat
	// and prints it, which is what a CLI snapshot of a live keyspace is.
	// A slice under a mutex, not a buffered channel: a channel needs a size,
	// and any size is a fleet this silently truncates — `fabric workers` on the
	// 65th node would print 64 of them and say nothing about the rest.
	var (
		mu  sync.Mutex
		ads []*fabricv0.Advert
	)
	sub, err := b.Watch(bus.KeyWorkers(*cellN), func(_ string, val []byte, gone bool) {
		if gone {
			return
		}
		var ad fabricv0.Advert
		if proto.Unmarshal(val, &ad) != nil {
			return
		}
		mu.Lock()
		ads = append(ads, &ad)
		mu.Unlock()
	})
	if err != nil {
		return err
	}
	defer sub.Unsubscribe()

	// The replay is not an event this can wait for the end of — the watch just
	// keeps following — so the snapshot is what arrived in a beat.
	time.Sleep(300 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	sort.Slice(ads, func(i, j int) bool { return ads[i].GetWorkerId() < ads[j].GetWorkerId() })

	if len(ads) == 0 {
		fmt.Println("no live workers")
		return nil
	}
	for _, ad := range ads {
		names := make([]string, 0, len(ad.GetCaps()))
		for _, c := range ad.GetCaps() {
			names = append(names, c.GetName())
		}
		fmt.Printf("%s\tnode=%s\tmax=%d\tdraining=%t\tcaps=%s\ttotal=%v\n",
			ad.GetWorkerId(), ad.GetNode(), ad.GetMaxConcurrency(), ad.GetDraining(),
			strings.Join(names, ","), ad.GetTotal().GetUnits())
	}
	return nil
}
