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
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/phenomenon0/fabric"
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
		db = flag.String("db", "fabric.db", "SQLite ledger path")
		// Loopback by default. §9.4's v0 trust boundary is Tailscale
		// membership, and until `fabric enroll` mints credentials the embedded
		// server has no auth at all: anything that can reach the port gets full
		// JetStream admin — it can write coord.<cell> and forge a higher
		// coord_epoch, or publish on any worker's assign subject. A routable
		// address is therefore something an operator asks for by name
		// (-host 100.108.6.13, §9.3), not a default.
		host  = flag.String("host", "127.0.0.1", "address the embedded NATS server listens on")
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
	owner := hostname + "/" + ulid.MustNewDefault(time.Now()).String()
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

	// Losing leadership is an exit, and it has to be an exit the shell can see:
	// a coordinator that keeps running with a dead lease is the split brain the
	// epoch exists to prevent, and reporting success on the way out would let a
	// supervisor treat it as a clean shutdown and not restart it.
	lost := make(chan error, 1)
	go renew(ctx, lease, lost, log)
	log.Info("fabricd: serving", "url", b.URL(), "db", *db, "cell", *cellN, "coord_epoch", lease.Epoch())
	select {
	case <-ctx.Done():
		// Hand the lease back rather than letting it time out. Without this a
		// restart waits out the full LeaseTTL before it can claim coord.<cell>
		// again, so every deploy is a 30 s outage. WithoutCancel because ctx is
		// the signal context and is already dead by the time we get here.
		if err := lease.Release(context.WithoutCancel(ctx)); err != nil {
			log.Warn("fabricd: releasing leadership lease", "err", err)
		}
		log.Info("fabricd: stopping")
		return nil
	case err := <-lost:
		return err
	}
}

// renew keeps the leadership lease alive and reports on lost when it is gone.
// Continuing without it would be the split brain the epoch exists to prevent —
// this fabricd would keep writing its own SQLite while every worker refused
// its Assigns with STALE_COORDINATOR, which is a silent outage.
//
// Only a lease that is actually gone ends the process. §16 renews at a third of
// the TTL precisely so two round trips can fail without losing leadership; a
// bus hiccup that killed the coordinator on the first missed renewal would make
// the timing margin the spec asked for unreachable.
// fatal decides whether a failed renewal ends this coordinator. A takeover
// does, immediately: somebody else holds coord.<cell> and every worker will
// refuse this instance's Assigns. A transient failure does not until the lease
// this process still holds has actually run out — which is the only reason §16
// renews at a third of the TTL.
func fatal(err error, until, now time.Time) bool {
	return errors.Is(err, fabric.ErrLeaseLost) || !now.Before(until)
}

func renew(ctx context.Context, l *cell.Lease, lost chan<- error, log *slog.Logger) {
	t := time.NewTicker(cell.RenewEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			err := l.Renew(ctx)
			if err == nil {
				continue
			}
			if !fatal(err, l.Until(), time.Now()) {
				log.Warn("fabricd: renew failed, lease still held", "err", err, "until", l.Until())
				continue
			}
			log.Error("fabricd: leadership lost", "err", err)
			lost <- fmt.Errorf("leadership lost: %w", err)
			return
		}
	}
}
