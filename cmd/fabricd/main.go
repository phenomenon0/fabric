// Command fabricd is the coordinator (BLUEPRINT §9.3): the SQLite ledger, the
// scheduler, and the embedded NATS server every worker dials.
//
// One process, one ledger, and §13.1's three mechanisms over it: fabricd holds
// FABRIC_CELLS/coord.<cell> by CAS (rule 1), stamps the epoch it won onto every
// Assign so a second fabricd on the same bus cannot quietly place work
// alongside this one (rule 2), and — with -replicate — ships that ledger to the
// bus's object store and restores from it on takeover (rule 3), so the standby
// rule 1 elects inherits the cell's state instead of an empty database.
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
	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/cell"
	"github.com/phenomenon0/fabric/enroll"
	"github.com/phenomenon0/fabric/replica"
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
		cfg config
		db  = flag.String("db", "fabric.db", "SQLite ledger path")
		// Loopback by default. §9.4's v0 trust boundary is Tailscale
		// membership, and without -auth the embedded server has no auth at
		// all: anything that can reach the port gets full JetStream admin — it
		// can write coord.<cell> and forge a higher coord_epoch, or publish on
		// any worker's assign subject. A routable address is therefore
		// something an operator asks for by name (-host 100.108.6.13, §9.3),
		// not a default, and -auth is what makes asking for one safe.
		host  = flag.String("host", "127.0.0.1", "address the embedded NATS server listens on")
		port  = flag.Int("port", 4222, "port the embedded NATS server listens on")
		cellN = flag.String("cell", "home", "cell name (§9.2 subject prefix)")
		creds = flag.String("creds", "", "NATS credentials file (§9.4); empty means no auth")
		// §9.4 turned on. Without it the embedded server runs with no auth at
		// all — anything that can reach the port gets full JetStream admin, so
		// it can forge a higher coord_epoch on coord.<cell> or publish on any
		// worker's assign subject. With it, the server starts operator-trusted
		// against the host's own authority (<db-dir>/auth, the directory
		// `fabric enroll` already writes), and the coordinator dials it with a
		// user it signs for itself at boot.
		//
		// Off by default because turning it on makes every worker without a
		// .creds file unable to connect, which is a migration, not a flag.
		auth = flag.Bool("auth", false, "run the embedded server operator-trusted, self-minting the coordinator's credentials under <db-dir>/auth (§9.4)")
		// §13.1 rule 1: a standby fabricd watches FABRIC_CELLS/coord.<cell> and
		// takes over when the leader's lease expires. It can only watch a key it
		// can reach, and two coordinators on one bus cannot both own the port
		// that bus listens on — so a standby has to join a server it does not
		// host. Empty keeps the default: embed a server on -host/-port, which is
		// the single-coordinator deployment every phase before 8 runs.
		natsURL = flag.String("nats", "", "join an existing NATS server at this URL instead of embedding one (§13.1 standby)")
		// Exposed because a leader that renews rarely is the only shape of
		// partitioned leader a test can actually build: SIGSTOP cuts a
		// coordinator off from the KV and its workers alike, so the interval
		// is what decides how long it goes on believing it still leads after
		// the standby has taken over. 0 keeps cell.RenewEvery, which is what
		// every deployment wants.
		renew = flag.Duration("renew", 0, "how often to renew leadership; 0 means the §16 default")
		// Replay is the resume path (runlog IS the ledger), so a task's journal
		// length is its RTO — but only a FINALIZED task's journal is safe to
		// drop, and after that the rows are audit trail, not recovery state.
		// How long that trail must be kept is an operator's policy, so 0 (keep
		// forever) stays the default and the sweep does not run at all.
		keep = flag.Duration("event-retention", 0, "prune the journal of tasks finalized longer ago than this; 0 keeps every row")
		// §13.1 rule 3: the store is replicated, not shared. On this interval
		// the leader ships a snapshot of the ledger to the bus's object store,
		// and a coordinator restores from it on takeover — which is what makes
		// the standby rule 1 elects something other than an empty database.
		//
		// Off by default because replication only means anything when the
		// object store outlives the machine being replicated away from, i.e.
		// with -nats pointing at a server this coordinator does not host. A
		// single embedded fabricd shipping to itself would pay the snapshot
		// and survive nothing.
		replicate = flag.Duration("replicate", 0, "ship a ledger snapshot to the bus this often, and restore from one on takeover (§13.1); 0 disables replication")
	)
	flag.Parse()
	cfg = config{db: *db, host: *host, port: *port, cell: *cellN, creds: *creds, auth: *auth, natsURL: *natsURL, renew: *renew, keep: *keep, replicate: *replicate}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return serve(ctx, stop, cfg, slog.Default())
}

// config is what serve needs. It is separate from the flags so the test can
// drive the whole shutdown shape — the thing §13.1's "loses the lease ⇒ exit"
// actually is — rather than the one pure predicate inside it.
type config struct {
	db, host, cell, creds string
	// natsURL, when set, makes this coordinator a client of an existing server
	// rather than the host of a new one. host and port are then unused.
	natsURL string
	port    int
	// auth starts the embedded server in §9.4's operator-trusted mode and
	// self-mints the coordinator's own credentials from the host authority.
	auth bool
	// renew is how often leadership is renewed; 0 means cell.RenewEvery. The
	// test sets it so a takeover is observed in milliseconds instead of a
	// third of the lease.
	renew time.Duration
	// keep is how long a finalized task's journal is retained; 0 keeps it
	// forever. See the -event-retention flag.
	keep time.Duration
	// replicate is the ledger snapshot interval; 0 disables both shipping and
	// restore-on-takeover. See the -replicate flag.
	replicate time.Duration
}

func serve(ctx context.Context, stop func(), cfg config, log *slog.Logger) error {
	// The coordinator mints every subject in §9.2 from this one name, and it
	// never reaches fabric.Open — where the same guard runs for an embedder —
	// because fabricd builds the scheduler directly. `-cell '*'` would put this
	// coordinator on every cell's task lane at once, and §13's cell is the
	// isolation boundary.
	if err := bus.CheckToken("-cell", cfg.cell); err != nil {
		return err
	}
	bcfg := natsbus.Config{Cell: cfg.cell, Creds: cfg.creds}
	if cfg.auth {
		// A joiner hosts no server, so it has nothing to put in operator-trusted
		// mode — and its own host authority is not the one the leader trusts.
		// An authenticated standby is enrolled like a worker: given a .creds
		// file minted on the coordinator host and shipped to it (§A.2.2).
		if cfg.natsURL != "" {
			return errors.New("-auth starts the embedded server; a -nats joiner is given its credentials with -creds")
		}
		a, credsPath, err := enroll.Coordinator(cfg.cell, cfg.db)
		if err != nil {
			return fmt.Errorf("boot self-mint: %w", err)
		}
		bcfg.ServerAuth = a.ServerAuth()
		// -creds wins: an operator who names a file is telling us this
		// coordinator's identity comes from somewhere other than the self-mint.
		if bcfg.Creds == "" {
			bcfg.Creds = credsPath
		}
		log.Info("bus auth enabled", "auth_dir", filepath.Join(filepath.Dir(cfg.db), "auth"), "creds", bcfg.Creds)
	}
	if cfg.natsURL != "" {
		// A joiner hosts nothing, so it declares no StoreDir: the JetStream
		// state belongs to the server that owns it, and a second directory
		// beside a second ledger would be a second opinion about the same
		// streams.
		bcfg.URL = cfg.natsURL
	} else {
		bcfg.Host, bcfg.Port = cfg.host, cfg.port
		// JetStream state next to the ledger: the two are one node's state and
		// backing up one without the other is backing up neither.
		bcfg.StoreDir = filepath.Join(filepath.Dir(cfg.db), "jetstream")
	}
	b, err := natsbus.Open(ctx, bcfg)
	if err != nil {
		return err
	}
	defer b.Close()

	// The owner is host-and-boot, not just host: two fabricd started in
	// sequence on the same machine are two leaders, and the epoch has to move
	// between them.
	hostname, _ := os.Hostname()
	owner := hostname + "/" + ulid.MustNewDefault(time.Now()).String()
	lease, err := claimLeadership(ctx, b, bus.KeyCoord(cfg.cell), owner, cell.LeaseTTL, time.Now, log)
	if err != nil {
		// Being told to stop while still waiting for leadership is a clean
		// shutdown, and the exit code has to say so. The lost-lease path below
		// exits non-zero on purpose, so that a supervisor restarts a deposed
		// coordinator; the same distinction run backwards means a standby —
		// which is what every fabricd is for its first seconds, and what one
		// joining a healthy cell stays as — must not report failure when an
		// operator stops it. Without this, `systemctl stop` on a standby left
		// the unit in `failed`, and every "is anything broken" check on the
		// fleet answered yes for a shutdown that went exactly to plan.
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			log.Info("fabricd: stopping before taking leadership")
			return nil
		}
		return fmt.Errorf("coordinator lease: %w", err)
	}

	// Between winning the lease and opening the ledger, and nowhere else.
	// After, because a standby that restored while the old leader still held
	// the lease would be copying a file that is still being written to; before,
	// because Restore replaces that file on disk and a store already holding it
	// open would keep serving the rows that used to be there.
	if cfg.replicate > 0 {
		p, err := replica.Restore(ctx, b, b, cfg.cell, cfg.db, log)
		if err != nil {
			// Refusing to start is the point. A coordinator that shrugs off a
			// failed restore comes up leading the cell with whatever stale or
			// empty ledger is on its own disk, and starts reaping and
			// re-placing against it — which is the split brain the epoch
			// prevents, arrived at through the back door.
			return fmt.Errorf("restoring the replicated ledger: %w", err)
		}
		if p == nil {
			log.Info("fabricd: no newer replica to restore", "db", cfg.db)
		}
	}
	st, err := store.Open(cfg.db)
	if err != nil {
		return err
	}
	defer st.Close()

	co := sched.New(sched.Config{
		Store: st, Bus: b, Cell: cfg.cell, Now: time.Now,
		Interval: sched.CycleEvery, CoordEpoch: lease.Epoch(), EventRetention: cfg.keep, Log: log,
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
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		renew(ctx, lease, cfg.renew, lost, log)
	}()
	if cfg.replicate > 0 {
		// Shipping is started after the scheduler, not before: the first
		// snapshot should contain whatever the takeover's REAP wrote, so that
		// a coordinator failing over twice in a row does not lose the first
		// takeover's decisions.
		//
		// Its errors reach the same channel as a lost renewal, because they
		// mean the same thing. replica.Ship only returns when the pointer has
		// moved to a higher epoch, which is another coordinator leading — the
		// renewal will reach that conclusion too, within a TTL, and this just
		// gets there sooner.
		go func() {
			if err := replica.Ship(ctx, b, b, cfg.cell, cfg.db, lease.Epoch(), cfg.replicate, log); err != nil {
				select {
				case lost <- err:
				default:
				}
			}
		}()
	}
	log.Info("fabricd: serving", "url", b.URL(), "db", cfg.db, "cell", cfg.cell, "coord_epoch", lease.Epoch())
	select {
	case <-ctx.Done():
		// Wait for the renew goroutine before handing the lease back. Both see
		// ctx.Done, but a renewal already on the wire would land *after* the
		// release and write a live `until` at the same revision — Release reads
		// that as a lost CAS and reports success, and the restart that follows
		// gets ErrHeld for a full TTL. Which is the outage the release exists
		// to prevent.
		<-renewed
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
		// Cancel the signal context on the way out. Every defer above is
		// written against a dead ctx — co.Close() waits for the cycle goroutine
		// that only ctx stops — so returning with it still live deadlocks in
		// Close and this process never exits at all. Which is exactly the split
		// brain the fence is for: no exit code, no restart, and a deposed
		// coordinator still running placement passes.
		stop()
		return err
	}
}

// claimRetry is how often a challenger re-tries the coordinator lease while
// FABRIC_CELLS/coord.<cell> still names a live owner. §13 rule 1 says a losing
// Spawn "watches and retries when the key expires" — applied to the
// coordinator itself, because §13.1 makes fabricd a Cell too. A single Claim
// attempt (what this used to be) turns an ordinary restart into a fatal error
// for up to LeaseTTL: kill -9 skips Release, so the dead process's record
// still names it as owner with `until` up to 30 s in the future, and the next
// fabricd on the same db file exited immediately with "lease held by another
// owner" instead of waiting the few seconds it actually needed.
const claimRetry = 500 * time.Millisecond

// claimLeadership retries cell.Claim while it reports ErrHeld, and gives up on
// any other error or on ctx. It is the only caller of cell.Claim in this
// package, so there is exactly one way fabricd acquires leadership, whether
// that succeeds on the first try (an empty or already-expired key) or the
// tenth (a predecessor whose lease has not yet run out).
func claimLeadership(ctx context.Context, kv bus.KV, key, owner string, ttl time.Duration, now func() time.Time, log *slog.Logger) (*cell.Lease, error) {
	logged := false
	for {
		l, err := cell.Claim(ctx, kv, key, owner, ttl, now)
		if err == nil {
			return l, nil
		}
		if !errors.Is(err, cell.ErrHeld) {
			return nil, err
		}
		if !logged {
			log.Info("fabricd: coordinator lease held by another owner, waiting for it to expire", "key", key)
			logged = true
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(claimRetry):
		}
	}
}

// renew keeps the leadership lease alive and reports on lost when it is gone.
// Continuing without it would be the split brain the epoch exists to prevent —
// this fabricd would keep writing its own SQLite while every worker refused
// its Assigns with STALE_COORDINATOR, which is a silent outage.
//
// Only a lease that is actually gone ends the process (cell.Fatal): §16 renews
// at a third of the TTL precisely so two round trips can fail without losing
// leadership, and a bus hiccup that killed the coordinator on the first missed
// renewal would make the timing margin the spec asked for unreachable.
func renew(ctx context.Context, l *cell.Lease, every time.Duration, lost chan<- error, log *slog.Logger) {
	if every <= 0 {
		every = cell.RenewEvery
	}
	t := time.NewTicker(every)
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
			if !cell.Fatal(err, l.Until(), time.Now()) {
				log.Warn("fabricd: renew failed, lease still held", "err", err, "until", l.Until())
				continue
			}
			log.Error("fabricd: leadership lost", "err", err)
			lost <- fmt.Errorf("leadership lost: %w", err)
			return
		}
	}
}
