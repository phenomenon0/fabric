// Command fabricd is the coordinator (BLUEPRINT §9.3): the SQLite ledger, the
// scheduler, and the embedded NATS server every worker dials.
//
// One process, one ledger. §13.1's failover is not built — there is no standby
// and no WAL shipping — but the fence it rests on is: fabricd holds
// FABRIC_CELLS/coord.<cell> by CAS and stamps the epoch it won onto every
// Assign, so a second fabricd on the same bus cannot quietly place work
// alongside this one.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/cell"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fabricd:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		db    = flag.String("db", "fabric.db", "SQLite ledger path")
		host  = flag.String("host", "0.0.0.0", "address the embedded NATS server listens on")
		port  = flag.Int("port", 4222, "port the embedded NATS server listens on")
		cellN = flag.String("cell", "home", "cell name (§9.2 subject prefix)")
		creds = flag.String("creds", "", "NATS credentials file (§9.4); empty means no auth")
	)
	flag.Parse()
	log := slog.Default()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	st, err := store.Open(*db)
	if err != nil {
		return err
	}
	defer st.Close()

	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: *cellN, Creds: *creds, Host: *host, Port: *port,
		// JetStream state next to the ledger: the two are one node's state and
		// backing up one without the other is backing up neither.
		StoreDir: filepath.Join(filepath.Dir(*db), "jetstream"),
	})
	if err != nil {
		return err
	}
	defer b.Close()

	// The owner is host-and-boot, not just host: two fabricd started in
	// sequence on the same machine are two leaders, and the epoch has to move
	// between them.
	hostname, _ := os.Hostname()
	owner := hostname + "/" + store.NewID(time.Now())
	lease, err := cell.Claim(ctx, b, bus.KeyCoord(*cellN), owner, cell.LeaseTTL, time.Now)
	if err != nil {
		return fmt.Errorf("coordinator lease: %w", err)
	}

	co := sched.New(sched.Config{
		Store: st, Bus: b, Cell: *cellN, Now: time.Now,
		Interval: sched.CycleEvery, CoordEpoch: lease.Epoch(), Log: log,
	})
	if err := co.Start(ctx); err != nil {
		return err
	}
	defer co.Close()

	go renew(ctx, lease, stop, log)
	log.Info("fabricd: serving", "url", b.URL(), "db", *db, "cell", *cellN, "coord_epoch", lease.Epoch())
	<-ctx.Done()
	log.Info("fabricd: stopping")
	return nil
}

// renew keeps the leadership lease alive and stops the process if it is lost.
// Continuing without it would be the split brain the epoch exists to prevent —
// this fabricd would keep writing its own SQLite while every worker refused
// its Assigns with STALE_COORDINATOR, which is a silent outage.
func renew(ctx context.Context, l *cell.Lease, stop context.CancelFunc, log *slog.Logger) {
	t := time.NewTicker(cell.RenewEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := l.Renew(ctx); err != nil {
				log.Error("fabricd: leadership lost", "err", err)
				stop()
				return
			}
		}
	}
}
