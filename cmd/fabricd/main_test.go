package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/bus"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/cell"
	"github.com/phenomenon0/fabric/enroll"
)

// TestLosingLeadershipExitsTheProcess drives the whole shutdown shape §13.1
// asks for, not the predicate inside it: a fabricd that is deposed has to
// *return*, with an error a supervisor can see. The parts that make that hard
// are all outside the predicate — the coordinator's cycle goroutine only stops
// when the context does, so returning with the signal context still live
// deadlocks in co.Close() and the deposed process keeps running placement
// passes forever with no exit code and no restart. Which is the split brain the
// fence exists to prevent, arrived at through the fence itself.
func TestLosingLeadershipExitsTheProcess(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()

	exit := make(chan error, 1)
	go func() {
		exit <- serve(ctx, stop, config{
			db: filepath.Join(dir, "fabric.db"), host: "127.0.0.1", port: port, cell: "home",
			// A renewal every 200 ms: the takeover below is still noticed in
			// milliseconds instead of a third of a 30 s lease, but the CAS
			// window between two renewals is wide enough that a Get→Update
			// round trip fits inside it. At 20 ms it did not, under -race with
			// every other package building in parallel: the revision moved
			// under every attempt for the whole 15 s and the suite went red on
			// a coordinator that was behaving perfectly.
			renew: 200 * time.Millisecond,
		}, quiet())
	}()

	// A second client on the same bus, standing in for the fabricd that comes
	// up on another host — or, in the failure this actually guards, the same
	// one restarted while this process still thinks it leads.
	b := dial(t, port)
	defer b.Close()
	key := bus.KeyCoord("home")

	// Take coord.home by CAS, exactly as cell.Claim does after an expiry. The
	// retry is not a poll for readiness: the leader is renewing every 200 ms, so
	// the revision moves under us and losing the race means trying the next one.
	deadline := time.Now().Add(15 * time.Second)
	var took bool
	var tries int
	var lastErr error // the last Get or Update failure, so a deadline can say which it lost to
	for !took && time.Now().Before(deadline) {
		tries++
		e, err := b.Get(ctx, key)
		if err != nil {
			// Not there yet: the coordinator has not claimed it.
			lastErr = err
			time.Sleep(10 * time.Millisecond)
			continue
		}
		var cur bus.CellRecord
		if err := json.Unmarshal(e.Value, &cur); err != nil {
			t.Fatal(err)
		}
		val, _ := json.Marshal(bus.CellRecord{
			Owner: "another-fabricd", Epoch: cur.Epoch + 1, Until: time.Now().Add(30 * time.Second),
		})
		if _, err := b.Update(ctx, key, val, e.Revision); err == nil {
			took = true
		} else if !errors.Is(err, bus.ErrConflict) {
			t.Fatal(err)
		} else {
			lastErr = err
		}
	}
	if !took {
		// Naming the count and the last error is the difference between a
		// future flake that can be chased and one that cannot: "the key never
		// appeared" and "every CAS lost to the renewal" are different bugs and
		// the bare message told them apart in neither direction.
		t.Fatalf("never got coord.home away from the running coordinator in %d attempts; last failure: %v",
			tries, lastErr)
	}

	select {
	case err := <-exit:
		if !errors.Is(err, fabric.ErrLeaseLost) {
			t.Fatalf("serve returned %v, want LEASE_LOST: a supervisor has to be able to tell a deposed coordinator from a clean stop", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("a deposed coordinator never exited; it is still placing work with an epoch every worker refuses")
	}
}

// TestClaimLeadershipWaitsOutADeadOwnersLease is stage R3's actual gap: kill
// -9 skips cell.Lease.Release, so a restarted fabricd's first cell.Claim reads
// a record that still names the dead process as owner with `until` in the
// future. Before this test existed, that single Claim returned ErrHeld and
// serve() gave up immediately — a coordinator restarted seconds after a crash
// exited 1 instead of coming back up once the dead lease actually expired.
func TestClaimLeadershipWaitsOutADeadOwnersLease(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)
	ctx := t.Context()

	// An embedded server of its own, standing in for the one a live fabricd
	// would have started — this test is about the retry loop above cell.Claim,
	// not about serve()'s whole lifecycle (that is TestLosingLeadershipExitsTheProcess).
	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: port,
		StoreDir: filepath.Join(dir, "jetstream"),
	})
	if err != nil {
		t.Fatalf("embedded bus: %v", err)
	}
	t.Cleanup(func() { b.Close() })

	key := bus.KeyCoord("home")
	until := time.Now().Add(300 * time.Millisecond)
	// Captured once, before the retry loop runs, so the check below compares
	// against a fixed point in time rather than time.Until(until) re-evaluated
	// after claimLeadership has already returned — which by construction is
	// always <= 0 the moment claimLeadership succeeds, making the check
	// unconditionally true regardless of whether the wait actually happened.
	minWait := time.Until(until)
	ghost, _ := json.Marshal(bus.CellRecord{Owner: "ghost/dead-boot", Epoch: 7, Until: until})
	if _, err := b.Create(ctx, key, ghost); err != nil {
		t.Fatalf("seeding the dead owner's record: %v", err)
	}

	start := time.Now()
	got := make(chan *cell.Lease, 1)
	errs := make(chan error, 1)
	go func() {
		l, err := claimLeadership(ctx, b, key, "new-fabricd", cell.LeaseTTL, time.Now, quiet())
		if err != nil {
			errs <- err
			return
		}
		got <- l
	}()

	select {
	case err := <-errs:
		t.Fatalf("claimLeadership gave up while the dead owner's lease could still be recovered "+
			"once it expired: %v", err)
	case l := <-got:
		if l.Epoch() != 8 {
			t.Fatalf("claimed epoch %d, want 8 (the ghost's 7, plus 1 — a takeover, not a fresh key)", l.Epoch())
		}
		if took := time.Since(start); took < minWait {
			t.Fatalf("claimed the lease after %s, before the dead owner's record (expiring at +%s) had "+
				"actually expired: two owners could both believe they hold coord.home",
				took, minWait)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("claimLeadership never claimed the lease even after the dead owner's record expired; " +
			"a real restart within LeaseTTL of a kill -9 would exit instead of coming back up")
	}
}

// freePort picks a port the embedded server can have. The test needs to know it
// in advance because it dials the same server as a second client, and asking
// the OS for one (Port: -1) would leave the URL only in the log line.
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func dial(t *testing.T, port int) *natsbus.Bus {
	t.Helper()
	url := "nats://127.0.0.1:" + strconv.Itoa(port)
	deadline := time.Now().Add(15 * time.Second)
	for {
		b, err := natsbus.Open(t.Context(), natsbus.Config{URL: url, Cell: "home"})
		if err == nil {
			return b
		}
		if time.Now().After(deadline) {
			t.Fatalf("dialling the coordinator's bus: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// TestAuthTurnsTheEmbeddedServerOn is §A.5's first bullet, closed: the
// mechanism was complete and tested and fabricd never constructed a
// ServerAuth, so a real deployment embedded a no-auth server no matter what
// the appendix said. `-auth` is the switch, and this asserts the two things
// that make it real rather than decorative.
//
// One: the server refuses an anonymous client. That is the whole point — with
// no auth, anything that reaches the port gets full JetStream admin and can
// forge a higher coord_epoch on coord.<cell>.
//
// Two: a worker enrolled *after* the coordinator booted can connect. That is
// not a formality. `fabric enroll` and the boot self-mint are two separate
// entries into the same host authority, and if they minted two accounts the
// server would refuse every worker on the host that enrolled it — the failure
// mode where auth "works" and the fleet is simply dark.
func TestAuthTurnsTheEmbeddedServerOn(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "fabric.db")
	port := freePort(t)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()

	exit := make(chan error, 1)
	go func() {
		exit <- serve(ctx, stop, config{
			db: db, host: "127.0.0.1", port: port, cell: "home", auth: true,
			renew: 200 * time.Millisecond,
		}, quiet())
	}()

	// The boot self-mint is the coordinator's first act, so its own creds file
	// appearing means the host authority exists for enroll to reuse.
	authDir := filepath.Join(dir, "auth")
	coordCreds := filepath.Join(authDir, "coordinator.creds")
	waitFile(t, coordCreds, exit)
	if fi, err := os.Stat(coordCreds); err != nil {
		t.Fatal(err)
	} else if fi.Mode().Perm() != 0o600 {
		t.Fatalf("coordinator.creds mode = %v, want 0600: a credential is a secret", fi.Mode().Perm())
	}

	// A worker enrolled against the same ledger dir, as an operator would.
	creds, err := enroll.CLI("nodeA", "home", db)
	if err != nil {
		t.Fatalf("enroll: %v", err)
	}
	url := "nats://127.0.0.1:" + strconv.Itoa(port)
	var wb *natsbus.Bus
	deadline := time.Now().Add(15 * time.Second)
	for {
		wb, err = natsbus.Open(ctx, natsbus.Config{URL: url, Cell: "home", Creds: creds})
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("an enrolled worker could not reach its own coordinator: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	defer wb.Close()

	// Three: the enrolled worker can actually *serve*. Connecting is not
	// serving, and for one release it was the whole of what this test checked —
	// which is how the fleet shipped unable to work under the flag that was
	// supposed to secure it. `fabric enroll` mints permissions for a worker id,
	// §5.2's id is "<node>.<boot_id>", and the boot half is a ULID the worker
	// process mints at startup: an operator enrolling a node cannot name it, so
	// the enrollment covers every boot of the node ("nodeA.*") or it covers no
	// live worker at all. The connection succeeds either way — the account is
	// the same — and the refusals arrive asynchronously on the worker's error
	// handler, so nothing short of watching for the advert catches it.
	//
	// The advert is the one assertion that covers all three subjects a worker
	// needs: the KV key it announces on, and the assign and cancel lanes it
	// subscribes before announcing.
	f, err := fabric.Open(ctx, fabric.Config{Node: "nodeA", Cell: "home", Bus: wb, MaxConcurrency: 1, Log: quiet()})
	if err != nil {
		t.Fatalf("opening an enrolled worker: %v", err)
	}
	defer f.Close()

	// The observer is the coordinator, not the worker: FABRIC_WORKERS is the
	// coordinator's keyspace, and §A.2.3's worker table grants an advert write
	// and no consumer over that bucket. Watching from wb would have this test
	// demand a permission no worker has a reason to hold.
	ob, err := natsbus.Open(ctx, natsbus.Config{URL: url, Cell: "home", Creds: coordCreds})
	if err != nil {
		t.Fatalf("opening the coordinator's own creds: %v", err)
	}
	defer ob.Close()

	seen := make(chan string, 8)
	sub, err := ob.Watch(bus.KeyWorkers("home"), func(key string, _ []byte, gone bool) {
		if !gone {
			seen <- key
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	select {
	case <-seen:
	case <-time.After(15 * time.Second):
		t.Fatal("an enrolled worker never announced: its minted permissions do not cover the id it runs under")
	}

	// The server is demonstrably up and serving that account, so an anonymous
	// connection failing now is a refusal, not a race with startup.
	if b, err := natsbus.Open(ctx, natsbus.Config{URL: url, Cell: "home"}); err == nil {
		b.Close()
		t.Fatal("an anonymous client connected to an -auth server: the embedded server is still open to anything that reaches the port")
	}
}

// TestAuthOnAJoinerIsRefused: -auth self-mints from *this* host's authority,
// which is not the one the leader trusts. A standby is enrolled and handed a
// .creds file like any other principal, so asking for both is a mistake worth
// naming rather than a silently ignored flag.
func TestAuthOnAJoinerIsRefused(t *testing.T) {
	err := serve(t.Context(), func() {}, config{
		db: filepath.Join(t.TempDir(), "fabric.db"), cell: "home",
		natsURL: "nats://127.0.0.1:4222", auth: true,
	}, quiet())
	if err == nil || !strings.Contains(err.Error(), "-creds") {
		t.Fatalf("serve(-auth -nats) = %v, want an error pointing at -creds", err)
	}
}

// TestParentSameAsCellIsRefused is D3 misapplied: -parent naming this cell's
// own -cell would put the cell's advert in its own FABRIC_WORKERS bucket, so
// its own coordinator would place tasks on itself through the bridge instead
// of ever reaching a real parent — a loop, not federation, and one worth
// refusing at startup rather than diagnosing in a cell that appears to serve
// itself.
func TestParentSameAsCellIsRefused(t *testing.T) {
	err := serve(t.Context(), func() {}, config{
		db: filepath.Join(t.TempDir(), "fabric.db"), cell: "home", parent: "home",
	}, quiet())
	if err == nil || !strings.Contains(err.Error(), "-parent") {
		t.Fatalf("serve(-cell home -parent home) = %v, want an error pointing at -parent", err)
	}
}

// TestAuthWithParentIsRefused: -parent's second natsbus.Open dials this same
// embedded server as a second principal (D3), and §9.4's operator-trusted
// mode has no path for a coordinator to mint itself credentials to its own
// server twice over — that is the "child embeds its own auth'd server"
// topology this change does not implement. Silently ignoring -parent under
// -auth would ship a cell that heartbeats and never federates, with no error
// anywhere near the flag that caused it.
func TestAuthWithParentIsRefused(t *testing.T) {
	err := serve(t.Context(), func() {}, config{
		db: filepath.Join(t.TempDir(), "fabric.db"), cell: "home", parent: "up", auth: true,
	}, quiet())
	if err == nil || !strings.Contains(err.Error(), "-parent") {
		t.Fatalf("serve(-auth -parent) = %v, want an error pointing at -parent", err)
	}
}

// waitFile blocks until path exists, failing loudly if serve returns first —
// otherwise a coordinator that died at boot shows up as a timeout on a file.
func waitFile(t *testing.T, path string, exit <-chan error) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		select {
		case err := <-exit:
			t.Fatalf("fabricd exited before writing %s: %v", filepath.Base(path), err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never appeared", path)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestStoppingAStandbyIsACleanExit is the mirror of
// TestLosingLeadershipExitsTheProcess, and the two are one contract read in
// both directions. That test pins the non-zero exit: a deposed coordinator
// must look like a failure so `Restart=on-failure` brings it back
// (deploy/systemd/fabricd.service). This one pins the zero: a fabricd that has
// not yet taken leadership — every process for its first seconds, and a joiner
// standing by on a healthy cell for as long as it stands by — must exit clean
// when an operator stops it.
//
// It matters because the supervisor reads only the exit code. Reporting
// failure for a deliberate stop puts the unit in `failed` after every ordinary
// `systemctl stop`, so "is anything wrong on this node" answers yes for a
// shutdown that went to plan — and the signal that a *real* deposed leader
// gives is then indistinguishable from routine noise. This was live: the unit
// file's own first run left fabricd-test in `failed` after a clean stop.
func TestStoppingAStandbyIsACleanExit(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()

	// The server the standby will join, and the holder of coord.home. The
	// record outlives this test, so serve() below can never win the lease and
	// stays in claimLeadership's retry loop — which is the standby state we
	// are stopping it out of.
	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: port,
		StoreDir: filepath.Join(dir, "jetstream"),
	})
	if err != nil {
		t.Fatalf("embedded bus: %v", err)
	}
	t.Cleanup(func() { b.Close() })

	key := bus.KeyCoord("home")
	held, _ := json.Marshal(bus.CellRecord{
		Owner: "another-fabricd", Epoch: 3, Until: time.Now().Add(10 * time.Minute),
	})
	if _, err := b.Create(ctx, key, held); err != nil {
		t.Fatalf("seeding the live owner's record: %v", err)
	}

	exit := make(chan error, 1)
	go func() {
		// A joiner (-nats), so it uses the server above rather than embedding
		// a second one on the same port.
		exit <- serve(ctx, stop, config{
			db: filepath.Join(dir, "fabric.db"), natsURL: "nats://127.0.0.1:" + strconv.Itoa(port),
			cell: "home", renew: 200 * time.Millisecond,
		}, quiet())
	}()

	// Give it long enough to be standing by. Everything serve() does before
	// claimLeadership — open the ledger, dial the bus — is milliseconds, and
	// claimRetry is 500 ms, so a second in it is well past the first ErrHeld.
	// An early exit here is its own failure: a standby that gives up is the
	// bug TestClaimLeadershipWaitsOutADeadOwnersLease guards.
	select {
	case err := <-exit:
		t.Fatalf("serve returned %v while coord.home was still held by a live owner; "+
			"a standby is supposed to wait for the lease, not give up", err)
	case <-time.After(time.Second):
	}

	stop() // the SIGTERM `systemctl stop` sends
	select {
	case err := <-exit:
		if err != nil {
			t.Fatalf("serve returned %v for a signalled standby, want nil: a supervisor reads only the "+
				"exit code, and a non-zero one leaves the unit in `failed` after every deliberate stop, "+
				"which is exactly the state a genuinely deposed coordinator has to be distinguishable from",
				err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("a signalled standby never exited; `systemctl stop` would block until TimeoutStopSec ran out and SIGKILLed it")
	}
}
