package cell

// The federation matrix: rather than one hand-written test per interesting
// combination, the factors below are crossed, the illegal combinations are
// filtered out, and the expected outcome of each survivor is DERIVED by
// solve() from the rules §13.2 and §5 already state. Adding a factor adds a
// row to solve(), not N new tests — and a rule that is wrong is wrong in one
// place, loudly, for every scenario that depends on it.
//
// The point is that solve() is a claim about the design, written down as code.
// Every case in it cites the decision it encodes. If federation ever stops
// behaving the way the blueprint says, one of these rows stops holding.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/worker"
)

// ---- X: the factors -------------------------------------------------------

type where int

const (
	onParent where = iota // the parent serves it itself: the control arm
	inChild               // only the child serves it, so the bridge is the only route
)

type effect int

const (
	idempotent effect = iota
	nonIdempotent
)

type gate int

const (
	ungated    gate = iota
	humanGated      // Risk/SideEffect that worker.NeedsApproval refuses to auto-run
)

type fault int

const (
	noFault       fault = iota
	bridgeDrops         // the bridge dies mid-flight; the CHILD never notices
	childCellDies       // the child's coordinator dies under a running attempt
)

type scenario struct {
	where  where
	effect effect
	gate   gate
	fault  fault
}

// legal drops the combinations that cannot happen rather than asserting
// something vacuous about them: a fault in the bridge is not a fact about a
// task the parent serves itself, and a capability that is never advertised
// upward is never placed, so there is nothing running for a fault to hit.
func (s scenario) legal() bool {
	if s.where == onParent && s.fault != noFault {
		return false
	}
	if s.gate == humanGated && s.fault != noFault {
		return false
	}
	return true
}

func (s scenario) String() string {
	return fmt.Sprintf("%s/%s/%s/%s",
		[]string{"onParent", "inChild"}[s.where],
		[]string{"idempotent", "nonIdempotent"}[s.effect],
		[]string{"ungated", "humanGated"}[s.gate],
		[]string{"noFault", "bridgeDrops", "childCellDies"}[s.fault])
}

// matrix is the cross product, minus the illegal cells.
func matrix() []scenario {
	var out []scenario
	for _, w := range []where{onParent, inChild} {
		for _, e := range []effect{idempotent, nonIdempotent} {
			for _, g := range []gate{ungated, humanGated} {
				for _, f := range []fault{noFault, bridgeDrops, childCellDies} {
					if s := (scenario{w, e, g, f}); s.legal() {
						out = append(out, s)
					}
				}
			}
		}
	}
	return out
}

// ---- Y: solved, not written down per case ---------------------------------

type outcome struct {
	submitErr error // the sentinel Submit itself must return; nil means it must be accepted
	completes bool  // Await returns a result inside the window
	childRows int   // rows in the CHILD ledger carrying this delegation's key
	runs      int   // times the child's handler actually executed
}

// solve is the design, as a function. Each case names the decision it encodes.
func solve(s scenario) outcome {
	switch {
	// D5: a capability §14 would gate is deliberately never folded into the
	// advert the bridge publishes upward, because the parent's task was
	// already approved once to reach the bridge and would block a second time
	// inside the child with nobody able to resolve it. So the parent has no
	// provider at all and SubmitRaw refuses at the fingerprint.
	case s.where == inChild && s.gate == humanGated:
		return outcome{submitErr: fabric.ErrNoWorker}

	// §14 on the parent's own worker: the row IS accepted, and then waits for
	// a human that this test never sends. "Does not complete" is the assertion.
	case s.gate == humanGated:
		return outcome{completes: false}

	// The control arm. No bridge involved, so no child rows at all.
	case s.where == onParent:
		return outcome{completes: true, runs: 1}

	case s.fault == noFault:
		return outcome{completes: true, childRows: 1, runs: 1}

	// §5 fires at BOTH levels, and this test is what taught us so. The bridge
	// folds the child's capability upward verbatim, Idempotent: false and all,
	// so the PARENT's own row is non-idempotent too. Whichever lease lapses —
	// the bridge's on the parent task, or the child worker's on the delegation
	// — Reap sees an interrupted attempt whose effects it cannot verify and
	// blocks it for a human instead of re-placing it. So a federated
	// non-idempotent capability is at-most-once across the boundary, and the
	// parent never gets as far as re-relaying.
	case s.effect == nonIdempotent && s.fault != noFault:
		return outcome{completes: false, childRows: 1, runs: 1}

	// D1, the decision this whole design stakes a claim on. The bridge died;
	// the child did not. The parent reaps and re-places the SAME task id, the
	// new bridge relays it under the same "parent:<cell>/<id>" key, and that
	// key finds the row the first relay already made. One row, and the effect
	// runs once even though the delegation was relayed twice. An epoch in the
	// key — the design that was rejected — would give 2 rows and 2 runs here.
	case s.fault == bridgeDrops:
		return outcome{completes: true, childRows: 1, runs: 1}

	// The child's coordinator died under a running attempt, so the child's own
	// lease lapses and the child's Reap decides what happens next. Idempotent:
	// safe to re-place, so the same row runs a second attempt.
	case s.effect == idempotent:
		return outcome{completes: true, childRows: 1, runs: 2}

	// §5 / store.Reap: a NON-idempotent attempt that was interrupted has
	// unverified effects, so it is routed to blocked with
	// INTERRUPTED_NON_IDEMPOTENT instead of being re-placed. It never runs
	// again and the parent's delegation never comes back on its own.
	default:
		return outcome{completes: false, childRows: 1, runs: 1}
	}
}

// ---- the runner -----------------------------------------------------------

const (
	workFor     = 3 * time.Second  // long enough for a fault to land mid-flight
	awaitWindow = 75 * time.Second // a parent reap is WorkerTTL(15s) + a sched cycle
	gatedWindow = 6 * time.Second  // a gated task only has to NOT finish
)

func TestTheFederationMatrix(t *testing.T) {
	for _, s := range matrix() {
		t.Run(s.String(), func(t *testing.T) {
			t.Parallel()
			runScenario(t, s)
		})
	}
}

func runScenario(t *testing.T, s scenario) {
	want := solve(s)
	window := awaitWindow
	if !want.completes && want.submitErr == nil {
		window = gatedWindow
	}
	ctx, cancel := context.WithTimeout(context.Background(), window+30*time.Second)
	defer cancel()

	var runs atomic.Int32
	entered := make(chan struct{}, 16)
	handler := func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		runs.Add(1)
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-time.After(workFor):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return &fabricv0.Envelope{Id: "served-" + in.GetId()}, nil
	}

	capab := fabric.Capability{
		Name:       "matrix.work",
		Idempotent: s.effect == idempotent,
		Requires:   fabric.Resources{"cpu_milli": 1000},
		Risk:       fabric.RiskReadOnly,
		SideEffect: fabric.SideEffectNone,
	}
	if s.gate == humanGated {
		capab.Risk, capab.SideEffect = fabric.RiskDangerous, fabric.SideEffectDestructive
	}

	parentDir, childDir := t.TempDir(), t.TempDir()
	parentBus, childBus := inproc.New(), inproc.New()
	parent := openAt(t, ctx, "omen", "up", parentDir, parentBus)

	var childDB string
	var child *fabric.Fabric
	var bridge *worker.Worker
	if s.where == onParent {
		if err := fabric.Provide(parent, capab, handler); err != nil {
			t.Fatalf("provide on parent: %v", err)
		}
	} else {
		childDB = filepath.Join(childDir, "fabric.db")
		child = openAt(t, ctx, "leaf", "down", childDir, childBus)
		if err := fabric.Provide(child, capab, handler); err != nil {
			t.Fatalf("provide on child: %v", err)
		}
		bridge = registerBridge(t, ctx, parentBus, child)
	}

	id, err := fabric.Submit(ctx, parent, "matrix.work", &fabricv0.Envelope{Id: "req"})
	if want.submitErr != nil {
		if !errors.Is(err, want.submitErr) {
			t.Fatalf("Submit err = %v, want %v\n  %s", err, want.submitErr, why(s))
		}
		return
	}
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}

	// Inject the fault once the child's handler is actually running.
	if s.fault != noFault {
		select {
		case <-entered:
		case <-time.After(30 * time.Second):
			t.Fatal("the handler never started, so the fault had nothing to interrupt")
		}
		time.Sleep(300 * time.Millisecond)
		switch s.fault {
		case bridgeDrops:
			bridge.Close()
			// A new bridge, exactly as a restarted fabricd would be: a fresh
			// worker id, no memory of the delegation it is about to re-relay.
			bridge = registerBridge(t, ctx, parentBus, child)
		case childCellDies:
			child.Close()
			child = openAt(t, ctx, "leaf", "down", childDir, childBus)
			if err := fabric.Provide(child, capab, handler); err != nil {
				t.Fatalf("re-provide on child: %v", err)
			}
			bridge.Close()
			bridge = registerBridge(t, ctx, parentBus, child)
		}
	}

	aCtx, aCancel := context.WithTimeout(ctx, window)
	defer aCancel()
	out, err := fabric.Await[*fabricv0.Envelope](aCtx, parent, id)

	if !want.completes {
		if err == nil {
			t.Fatalf("Await returned %q, but this task must not complete\n  %s", out.GetId(), why(s))
		}
		checkChild(t, s, want, childDB, &runs)
		return
	}
	if err != nil {
		t.Fatalf("Await: %v\n  %s", err, why(s))
	}
	if got := out.GetId(); got != "served-req" {
		t.Fatalf("result id = %q, want %q", got, "served-req")
	}
	checkChild(t, s, want, childDB, &runs)
}

func checkChild(t *testing.T, s scenario, want outcome, childDB string, runs *atomic.Int32) {
	t.Helper()
	if got := int(runs.Load()); got != want.runs {
		t.Errorf("handler ran %d time(s), want %d\n  %s", got, want.runs, why(s))
	}
	if childDB == "" {
		return
	}
	n, maxAttempt := delegationRows(t, childDB)
	if n != want.childRows {
		t.Errorf("child ledger has %d row(s) for this delegation, want %d (attempt=%d)\n  %s",
			n, want.childRows, maxAttempt, why(s))
	}
}

// delegationRows counts the CHILD rows carrying a federated key. Read straight
// out of the file rather than through the live *Store: the assertion is about
// what was durably written, and a second handle proves it is on disk and not
// just in the coordinator's head.
func delegationRows(t *testing.T, path string) (rows, maxAttempt int) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatalf("open child ledger: %v", err)
	}
	defer db.Close()
	if err := db.QueryRow(
		`SELECT COUNT(*), COALESCE(MAX(attempt),0) FROM tasks WHERE idempotency_key LIKE 'parent:%'`,
	).Scan(&rows, &maxAttempt); err != nil {
		t.Fatalf("count delegated rows: %v", err)
	}
	return rows, maxAttempt
}

func openAt(t *testing.T, ctx context.Context, node, cellName, dir string, b bus.Bus) *fabric.Fabric {
	t.Helper()
	f, err := fabric.Open(ctx, fabric.Config{
		Node: node, Cell: cellName, Bus: b,
		Store: filepath.Join(dir, "fabric.db"), Objects: filepath.Join(dir, "objects"),
		Resources: fabric.Resources{"cpu_milli": 4000}, Log: quietLog(),
	})
	if err != nil {
		t.Fatalf("open %s: %v", cellName, err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}

func registerBridge(t *testing.T, ctx context.Context, parentBus bus.Bus, child *fabric.Fabric) *worker.Worker {
	t.Helper()
	w, err := Register(ctx, Config{
		Parent: "up", Cell: "down", Node: "bridge",
		Bus: parentBus, Child: child,
		Resources: fabric.Resources{"cpu_milli": 4000}, MaxConcurrency: 4, Log: quietLog(),
	})
	if err != nil {
		t.Fatalf("register bridge: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	return w
}

// why quotes the rule solve() used, so a failure reads as "this decision no
// longer holds" instead of "some number changed".
func why(s scenario) string {
	switch {
	case s.where == inChild && s.gate == humanGated:
		return "D5: a §14-gated capability is never advertised upward, so the parent has no provider"
	case s.gate == humanGated:
		return "§14: a gated task is accepted and then waits for a human"
	case s.where == onParent:
		return "control arm: the parent serves it itself, no bridge involved"
	case s.fault == noFault:
		return "§13.2: one delegation, one child row, one run"
	case s.effect == nonIdempotent:
		return "§5 at both levels: the bridge folds Idempotent:false upward, so an interrupted delegation is blocked (INTERRUPTED_NON_IDEMPOTENT), never re-placed"
	case s.fault == bridgeDrops:
		return "D1: the key is parent:<cell>/<id> with NO epoch, so a second relay finds the first row"
	default:
		return "§5: an interrupted idempotent attempt is re-placed on the same row"
	}
}
