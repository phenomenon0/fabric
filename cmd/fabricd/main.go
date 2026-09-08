// Command fabricd is the coordinator (BLUEPRINT §9.3): the scheduler and its
// SQLite store. Default mode embeds NATS; protected -journal mode joins an
// external quorum and treats SQLite as a replayable indexed projection.
//
// One process, one ledger, and §13.1's three mechanisms over it: fabricd holds
// FABRIC_CELLS/coord.<cell> by CAS (rule 1), stamps the epoch it won onto every
// Assign so a second fabricd on the same bus cannot quietly place work
// alongside this one (rule 2), and — with -replicate — ships that ledger to the
// bus's object store and restores from it on takeover (rule 3), so the standby
// rule 1 elects inherits the cell's state instead of an empty database.
//
// With -parent, this cell is also §13.2's federation child: fabricd Attaches
// its own store and coordinator to a second worker.Worker registered on the
// PARENT cell's bus (adapters/cell.Register), so the parent's coordinator can
// place work on this whole cell exactly as it would on any single node.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/phenomenon0/fabric"
	celladapter "github.com/phenomenon0/fabric/adapters/cell"
	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/cell"
	"github.com/phenomenon0/fabric/enroll"
	"github.com/phenomenon0/fabric/replica"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/transitionlog"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fabricd:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		cfg              config
		journal          = flag.Bool("journal", false, "use quorum-backed operational journal and replayable SQLite projection (requires external three-server NATS)")
		journalProvision = flag.Bool("journal-provision", false, "explicitly provision absent protected storage buckets and journal")
		journalImport    = flag.Bool("journal-import", false, "explicitly import this quiesced ledger as the empty journal's genesis")
		journalSync      = flag.Bool("journal-sync-always-attested", false, "attest all three independent NATS hosts use persistent storage and sync_interval: always")
		db               = flag.String("db", "fabric.db", "SQLite ledger path")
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
		// §13.2: empty means "no federation", the default for every cell that
		// is not itself a device with a parent to report up to. Named, not
		// inferred: nothing about a cell's own config says whether it has a
		// parent, and guessing wrong either silently strands a device's
		// capabilities inside its own cell or federates one that was never
		// meant to be reachable from the parent's coordinator.
		httpAddr = flag.String("http", "127.0.0.1:4280", "loopback address for §22's control surface (status/describe/explain/call/approve); empty disables it")
		tape     = flag.String("tape", "", "agentd base URL to forward finalized tasks to; \"auto\" uses AGENTD_URL/AGENTGO_PORT; empty disables it")
		parent   = flag.String("parent", "", "parent cell name (§13.2); empty disables federation")
		// Defaults to -creds because the common case is one operator identity
		// enrolled for both hops; named separately because the parent and
		// child cells are not guaranteed to share an authority, and a bridge
		// device commonly enrolls once per cell it touches.
		parentCreds = flag.String("parent-creds", "", "NATS credentials file for the parent bus (§9.4); empty means -creds")
		// The §13.2 envelope: what this whole cell is allowed to advertise
		// upward, independent of what any single member node declares.
		// Through fabric.ParseResources so an operator types the same
		// "vram_bytes=24GiB" units -resources already accepts on
		// cmd/fabric-worker, not a second syntax to learn.
		parentResFlag = flag.String("parent-resources", "", "capacity this cell advertises to -parent, e.g. cpu_milli=4000,vram_bytes=24GiB")
		// ---- F10 gateway composition (gateway.go) ----
		// Wire the authority chain into the daemon: a grant authority, the
		// durable send-ledger directory and the registry roster the gateway
		// adapter's effect path is composed from. Unset = no composition (the
		// adapter's effects fail closed, as before). These flags are inert on a
		// coordinator that hosts no adapter: they validate and materialize the
		// composition (grants resolvable, ledger dir prepared, roster synced)
		// so the pieces are ready to hand to the gateway adapter on a node
		// that runs it.
		gatewayAuthority = flag.String("gateway-authority", "", "grant authority for the gateway effect path: dev (operator grant directory) or store-backed (journaled store grants/leases via the coordinator's protected store)")
		gatewayGrants    = flag.String("gateway-grants-dir", "", "directory of coordinator-written grant documents (dev authority): grants/<id>.json, revocations/<id>")
		gatewayLedger    = flag.String("gateway-ledger-dir", "", "directory for the durable send ledger; effects fail closed without one")
		gatewayLedgerID  = flag.String("gateway-ledger-identity", "", "pinned send-ledger installation identity (empty self-mints on first open)")
		gatewayEnforcer  = flag.String("gateway-enforcer", "", "this gateway's audience_enforcer_id (default enforcer-halgw)")
		gatewayRoster    = flag.String("gateway-roster-file", "", "DEV registry feed: JSON array of registry observations (validated static roster)")
		gatewayRegistry  = flag.String("gateway-registry-dir", "", "persist the registry projection under this directory (empty keeps it in memory)")
		// ---- Phase-7 placement evidence composition (evidence.go) ----
		// Wire the broker evidence engine into placement: the durable sink is
		// the coordinator's OWN protected journal store (one journal store, the
		// evidence_events table in it — a second ledger would be a second
		// opinion about the same outcomes), so -evidence-store, when named,
		// must equal -db. -evidence-arm-journal is the stable path operator
		// arm/disarm markers persist to (FNDW11-04: an arm survives a
		// restart); -placement-evidence-activate is the operator gate that arms
		// once a comparison window has recorded. All three require -journal.
		evidenceStore = flag.String("evidence-store", "", "SQLite file the placement-evidence table lives in; must name the same store -db opens (one journal store)")
		evidenceArm   = flag.String("evidence-arm-journal", "", "stable path the placement-evidence engine journals arm markers to (default: placement-evidence.arm.jsonl beside the store)")
		placementAct  = flag.Bool("placement-evidence-activate", false, "arm the placement-evidence engine once a comparison window records; requires -journal")
		// The scrape surface. Empty by default and documented with a loopback
		// example for the same reason -host is 127.0.0.1: this endpoint has no
		// auth of its own and exposes queue depths and node names, so binding
		// it anywhere reachable is something an operator asks for by name.
		metrics = flag.String("metrics", "", "serve Prometheus metrics on this address, e.g. 127.0.0.1:9100; empty starts no listener")
	)
	flag.Parse()
	parentRes, err := fabric.ParseResources(*parentResFlag)
	if err != nil {
		return fmt.Errorf("-parent-resources: %w", err)
	}
	pc := *parentCreds
	if pc == "" {
		pc = *creds
	}
	cfg = config{
		journal: *journal, journalProvision: *journalProvision, journalImport: *journalImport, journalSync: *journalSync,
		db: *db, host: *host, port: *port, cell: *cellN, creds: *creds, auth: *auth, httpAddr: *httpAddr,
		tape:    tapeURL(*tape),
		natsURL: *natsURL, renew: *renew, keep: *keep, replicate: *replicate,
		parent: *parent, parentCreds: pc, parentRes: parentRes,
		gateway: GatewayConfig{
			AuthorityMode: *gatewayAuthority, GrantsDir: *gatewayGrants,
			LedgerDir: *gatewayLedger, LedgerIdentity: *gatewayLedgerID,
			EnforcerID: *gatewayEnforcer, RosterFile: *gatewayRoster,
			RegistryDir: *gatewayRegistry,
		},
		evidence: EvidenceConfig{
			Store: *evidenceStore, ArmJournal: *evidenceArm, Activate: *placementAct,
		},
		metrics: *metrics,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Delegated to the exported app entrypoint (app.go) so the same Run
	// surface the tests drive programmatically is the one main starts.
	return Run(ctx, stop, cfg, slog.Default())
}

// config is what serve needs. It is separate from the flags so the test can
// drive the whole shutdown shape — the thing §13.1's "loses the lease ⇒ exit"
// actually is — rather than the one pure predicate inside it.
type config struct {
	journal, journalProvision, journalImport, journalSync bool
	db, host, cell, creds                                 string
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
	// httpAddr is §22's control surface. Loopback only (serveHTTP refuses
	// anything else) and bearer-token authenticated, because it is the only
	// path to Submit from outside the process: fabric.Open would race this
	// coordinator for its own lease, so a CLI cannot write the ledger.
	httpAddr string
	// tape is L4: the agentd base URL finalized tasks are forwarded to, empty
	// when nothing is being recorded. Off by default because a coordinator that
	// posts to a daemon nobody asked for is a surprise, not observability.
	tape string
	// parent is the §13.2 parent cell name; empty disables federation.
	// parentCreds is its NATS credentials file (defaults to creds, see -parent-
	// creds). parentRes is the capacity envelope this cell advertises upward
	// (see -parent-resources), parsed here rather than in serve so a test can
	// hand it a config literal directly, the same way it hands renew/keep/
	// replicate typed durations rather than flag strings.
	parent, parentCreds string
	parentRes           fabric.Resources
	// gateway is the F10 composition (gateway.go): the grant authority, send
	// ledger and registry roster for the gateway effect path. The zero value
	// installs nothing and changes no behavior.
	gateway GatewayConfig
	// evidence is the Phase-7 placement-evidence composition (evidence.go):
	// the engine rides the coordinator's protected journal store when any
	// evidence option is set. The zero value installs nothing and leaves
	// placement exactly as it was before Phase 7.
	evidence EvidenceConfig
	// metrics is the address the scrape listener binds; empty starts none.
	// See the -metrics flag.
	metrics string
}

// coordinatorCredentialRenewEvery renews the self-minted coordinator JWT well
// before its expiry. The credential writer atomically replaces the signed JWT
// while retaining the user nkey, so nats.go's configured private inbox prefix
// remains valid when the server drops the old, expired connection.
const coordinatorCredentialRenewEvery = enroll.CredentialTTL / 2

func serve(ctx context.Context, stop func(), cfg config, log *slog.Logger) error {
	// Own cancellation even when startup fails before the main select. Every
	// component must be quiesced before its deferred Close waits for it.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// F10 composition (gateway.go): Validate is the single config gate and
	// runs before anything else (before the bus opens); ComposeGateway runs
	// after the store handle exists below. Store-backed over a journal-less
	// store, incoherent options and unknown modes fail closed here.
	if err := cfg.gateway.Validate(); err != nil {
		return err
	}
	if cfg.journal && (cfg.natsURL == "" || !cfg.journalSync || cfg.replicate > 0) {
		return errors.New("-journal requires external -nats and -journal-sync-always-attested; asynchronous -replicate cannot be combined with protected mode")
	}
	if !cfg.journal && (cfg.journalProvision || cfg.journalImport || cfg.journalSync) {
		return errors.New("journal options require -journal")
	}
	// Phase-7 evidence composition (evidence.go): single config gate, run
	// before the bus opens like the gateway gate. Any -evidence-* option
	// requires the protected journal store and must not name a second one.
	if err := cfg.evidence.Validate(cfg.db, cfg.journal); err != nil {
		return err
	}
	// The coordinator mints every subject in §9.2 from this one name, and it
	// never reaches fabric.Open — where the same guard runs for an embedder —
	// because fabricd builds the scheduler directly. `-cell '*'` would put this
	// coordinator on every cell's task lane at once, and §13's cell is the
	// isolation boundary.
	if err := bus.CheckToken("-cell", cfg.cell); err != nil {
		return err
	}
	if cfg.parent != "" {
		if err := bus.CheckToken("-parent", cfg.parent); err != nil {
			return err
		}
		// Self-federation would put this cell's own advert in its own
		// FABRIC_WORKERS bucket, so its own coordinator would place tasks on
		// itself through the bridge — a loop, not federation.
		if cfg.parent == cfg.cell {
			return fmt.Errorf("-parent %q is the same as -cell: a cell cannot be its own parent", cfg.parent)
		}
	}
	bcfg := natsbus.Config{Cell: cfg.cell, Creds: cfg.creds}
	if cfg.journal {
		bcfg.DurableReplicas = 3
		bcfg.ProvisionStorage = cfg.journalProvision
	}
	if cfg.auth {
		// A joiner hosts no server, so it has nothing to put in operator-trusted
		// mode — and its own host authority is not the one the leader trusts.
		// An authenticated standby is enrolled like a worker: given a .creds
		// file minted on the coordinator host and shipped to it (§A.2.2).
		if cfg.natsURL != "" {
			return errors.New("-auth starts the embedded server; a -nats joiner is given its credentials with -creds")
		}
		// -parent's second natsbus.Open dials this same embedded server as a
		// second principal (D3); §9.4's operator-trusted mode has no path for
		// a coordinator to mint itself credentials to its own server twice
		// over, and the deployment that actually wants an auth'd federated
		// child embedding its own server is not one this change implements.
		if cfg.parent != "" {
			return errors.New("-auth together with -parent is not supported: that is the \"child embeds its own auth'd server\" topology, which this change does not implement")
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
	var credentialRenewal <-chan error
	if cfg.auth && cfg.creds == "" {
		credentialRenewal = renewCoordinatorCredentials(ctx, cfg.cell, cfg.db, coordinatorCredentialRenewEvery, log)
	}

	// D3: a second *Bus, scoped Cell: cfg.parent, because natsbus Bus.bucket()
	// (bus/nats/nats.go:792) checks every KV key's prefix against the one
	// cell name this Bus was opened with — one connection cannot serve both
	// cells' FABRIC_WORKERS/FABRIC_CELLS namespaces no matter how many
	// physical NATS servers are involved. Same physical server as b either
	// way: cfg.natsURL when b joined one, b.URL() when b just embedded one
	// (which is also what lets a single test process run both fabricd's).
	var parentBus *natsbus.Bus
	if cfg.parent != "" {
		parentURL := cfg.natsURL
		if parentURL == "" {
			parentURL = b.URL()
		}
		parentBus, err = natsbus.Open(ctx, natsbus.Config{URL: parentURL, Cell: cfg.parent, Creds: cfg.parentCreds})
		if err != nil {
			return fmt.Errorf("dialing parent cell %q: %w", cfg.parent, err)
		}
		defer parentBus.Close()
	}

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
	// Recovery can exceed a lease TTL. Renew from acquisition, not from the
	// first scheduler pass, and cancel replay immediately on authority loss.
	lost, renewed := maintainLeadership(ctx, cancel, lease, cfg.renew, log)
	defer func() {
		cancel()
		<-renewed
		if err := lease.Release(context.WithoutCancel(ctx)); err != nil {
			log.Warn("fabricd: releasing leadership lease", "err", err)
		}
	}()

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
	var st *store.Store
	if cfg.journal {
		journal, openErr := b.OpenTransitionLog(ctx, transitionlog.Config{Stream: "FABRIC_JOURNAL_" + cfg.cell, SubjectPrefix: "fabric." + cfg.cell + ".journal", Provision: cfg.journalProvision, SyncAlwaysAttested: cfg.journalSync})
		if openErr != nil {
			return fmt.Errorf("opening operational journal: %w", openErr)
		}
		head, headErr := journal.Head(ctx)
		if headErr != nil {
			return headErr
		}
		_, err = journal.Append(ctx, transitionlog.Record{Version: transitionlog.Version, CommandID: "term:" + owner, Term: lease.Epoch(), ExpectedSequence: head.Sequence, Kind: transitionlog.KindTerm})
		if err != nil {
			return fmt.Errorf("establishing journal authority: %w", err)
		}
		st, err = store.OpenJournal(ctx, cfg.db, store.JournalConfig{Log: journal, Term: lease.Epoch(), Import: cfg.journalImport, VerifyArtifacts: b.ArtifactVerifier()})
	} else {
		st, err = store.Open(cfg.db)
	}
	if err != nil {
		return err
	}
	defer st.Close()
	// F10 composition (gateway.go): install the authority chain once the
	// protected store handle exists — store-backed mode resolves journaled
	// grant/lease records from it (dev mode ignores the handle). Validate ran
	// before the bus opened; compose fails closed here on mode/store
	// mismatches (e.g. store-backed over a local, non-journal store).
	if gw, err := ComposeGateway(ctx, st, cfg.gateway, log); err != nil {
		return err
	} else if gw != nil {
		// Composition installed; a future status surface reads it.
		_ = gw
	}
	// Phase-7 evidence composition (evidence.go): construct the engine over
	// the coordinator's own journal store once the protected handle exists.
	// nil when no evidence option was given (pre-Phase-7 placement unchanged).
	placementEvidence := ComposeEvidence(st, cfg.evidence, cfg.db, log)
	if cfg.tape != "" {
		if err := st.EnableTapeRetention(); err != nil {
			return err
		}
	}
	if cfg.journal {
		if err := lease.Renew(ctx); err != nil {
			return fmt.Errorf("leadership after journal recovery: %w", err)
		}
	}

	co := sched.New(sched.Config{
		Store: st, Bus: b, Cell: cfg.cell, Now: time.Now,
		Interval: sched.CycleEvery, CoordEpoch: lease.Epoch(), EventRetention: cfg.keep, Log: log,
		PlacementEvidence:         placementEvidence,
		PlacementEvidenceActivate: cfg.evidence.Activate,
	})
	if err := co.Start(ctx); err != nil {
		return err
	}
	defer func() { cancel(); co.Close() }()

	// Registered after co.Close so defer LIFO shuts the listener down FIRST:
	// a scrape in flight is mid-read of the store's read pool, and closing the
	// coordinator out from under it would race the pools away.
	if cfg.metrics != "" {
		srv, err := serveMetrics(cfg.metrics, co, log)
		if err != nil {
			return err
		}
		defer func() {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), metricsShutdownGrace)
			defer cancel()
			if err := srv.Shutdown(ctx); err != nil {
				log.Warn("fabricd: shutting down the metrics listener", "err", err)
			}
		}()
	}

	// Losing leadership is an exit, and it has to be an exit the shell can see:
	// a coordinator that keeps running with a dead lease is the split brain the
	// epoch exists to prevent, and reporting success on the way out would let a
	// supervisor treat it as a clean shutdown and not restart it.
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

	if cfg.httpAddr != "" {
		// Attach for the same reason federation does: this process holds the
		// lease and built st/co directly, so fabric.Open would CAS-claim its
		// own key and lose to itself (fabric.go's Attach doc).
		local, err := fabric.Attach(ctx, fabric.Config{Cell: cfg.cell, Store: cfg.db, Bus: b, Now: time.Now, Log: log}, st, co, lease.Epoch())
		if err != nil {
			return fmt.Errorf("attaching %s for the control surface: %w", cfg.cell, err)
		}
		defer func() { cancel(); local.Close() }()
		shutdown, err := serveHTTP(ctx, cfg.httpAddr, local, st, filepath.Join(filepath.Dir(cfg.db), "http.token"), log)
		if err != nil {
			return fmt.Errorf("control surface: %w", err)
		}
		defer shutdown()
	}

	if cfg.tape != "" {
		wait, err := serveTape(ctx, st, tapeCursorPath(cfg.db), cfg.tape, log)
		if err != nil {
			return fmt.Errorf("tape: %w", err)
		}
		defer func() { cancel(); wait() }()
	}

	if cfg.parent != "" {
		// Attach, not Open: this process already holds cfg.cell's coordinator
		// lease and built st/co directly (D3's "fabricd already has all
		// four" — fabric.go's Attach doc). fabric.Open would CAS-claim the
		// same lease a second time and lose to itself.
		child, err := fabric.Attach(ctx, fabric.Config{Cell: cfg.cell, Store: cfg.db, Bus: b, Now: time.Now, Log: log}, st, co, lease.Epoch())
		if err != nil {
			return fmt.Errorf("attaching %s for federation: %w", cfg.cell, err)
		}
		defer func() { cancel(); child.Close() }()
		bridge, err := celladapter.Register(ctx, celladapter.Config{
			Parent: cfg.parent, Cell: cfg.cell, Node: hostname,
			Bus: parentBus, Child: child, Resources: cfg.parentRes, Log: log,
		})
		if err != nil {
			return fmt.Errorf("registering %s as a worker of %s: %w", cfg.cell, cfg.parent, err)
		}
		// Registered before the store, closed before it too (defer LIFO):
		// tearing the bridge and its Attach'd Fabric down while st/co are
		// still open lets Close's own in-flight relay finish landing its
		// last AwaitBytes instead of reading from a closed store.
		defer func() { cancel(); bridge.Close() }()
		log.Info("fabricd: federated", "cell", cfg.cell, "parent", cfg.parent)
	}
	select {
	case <-ctx.Done():
		<-renewed
		select {
		case err := <-lost:
			stop()
			return err
		default:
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
	case err := <-credentialRenewal:
		// Continuing to place work with a coordinator credential that cannot be
		// renewed turns a bounded credential lifetime into a delayed outage.
		// Exit now so the supervisor surfaces the authority failure while the
		// lease is released by the normal context shutdown path.
		stop()
		return fmt.Errorf("renew coordinator credentials: %w", err)
	}
}

// maintainLeadership covers recovery as well as serving. A failed fence
// cancels the owner context before any later startup stage can publish work.
func maintainLeadership(ctx context.Context, cancel context.CancelFunc, lease *cell.Lease, every time.Duration, log *slog.Logger) (chan error, <-chan struct{}) {
	lost := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		failure := make(chan error, 1)
		renew(ctx, lease, every, failure, log)
		select {
		case err := <-failure:
			lost <- err
			cancel()
		default:
		}
	}()
	return lost, done
}

// metricsShutdownGrace bounds the wait for in-flight scrapes on the way out.
// Short on purpose: a scrape is a handful of indexed reads off the read pool,
// so anything still running at this point is a client that stopped reading,
// and the shutdown path already has a lease to hand back.
const metricsShutdownGrace = 2 * time.Second

// serveMetrics starts the scrape listener and returns it for shutdown. It
// listens synchronously so a taken port is a startup error the operator sees,
// not a goroutine logging into the void while fabricd claims to be serving.
func serveMetrics(addr string, co *sched.Coordinator, log *slog.Logger) (*http.Server, error) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		if err := co.WriteMetrics(w); err != nil {
			// WriteMetrics does every read before writing a byte, so an error
			// here means nothing was written and a 500 is still honest.
			http.Error(w, "collecting metrics", http.StatusInternalServerError)
			log.Warn("fabricd: collecting metrics", "err", err)
		}
	})
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("-metrics %s: %w", addr, err)
	}
	// A listener with no header timeout is a slowloris parking spot, and this
	// one runs inside the coordinator process.
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Warn("fabricd: metrics listener", "err", err)
		}
	}()
	log.Info("fabricd: metrics", "addr", ln.Addr().String())
	return srv, nil
}

// renewCoordinatorCredentials keeps fabricd's self-minted credential from
// becoming a permanent JWT or expiring under a long-running coordinator. The
// file is read again by nats.UserCredentials on reconnect; a caller-provided
// -creds remains externally managed and deliberately does not enter this loop.
func renewCoordinatorCredentials(ctx context.Context, cell, db string, every time.Duration, log *slog.Logger) <-chan error {
	failures := make(chan error, 1)
	if every <= 0 {
		every = coordinatorCredentialRenewEvery
	}
	go func() {
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if _, _, err := enroll.Coordinator(cell, db); err != nil {
					failures <- err
					return
				}
				log.Info("renewed coordinator credentials", "valid_for", enroll.CredentialTTL)
			}
		}
	}()
	return failures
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
