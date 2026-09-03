package fabric_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// openRisky is a fabric whose only capability is one §14 gates: a reboot is
// destructive and cannot be undone. ran counts how many times the handler
// actually executed, which is the only thing that proves an approval gate
// works — a task that is "blocked" in the table but whose side effect already
// happened is not gated at all.
func openRisky(t *testing.T) (*fabric.Fabric, *atomic.Int64) {
	return openClassified(t, fabric.RiskHighWrite, fabric.SideEffectDestructive)
}

func openClassified(t *testing.T, risk fabric.Risk, se fabric.SideEffect) (*fabric.Fabric, *atomic.Int64) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f, err := fabric.Open(ctx, fabric.Config{
		Node:      "omen",
		Store:     filepath.Join(t.TempDir(), "fabric.db"),
		Resources: fabric.Resources{"cpu_milli": 4000},
		Log:       slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })

	var ran atomic.Int64
	err = fabric.Provide(f, fabric.Capability{
		Name: "system.reboot", Idempotent: true,
		Risk: risk, SideEffect: se,
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		ran.Add(1)
		return &fabricv0.Envelope{Id: in.GetId()}, nil
	})
	if err != nil {
		t.Fatalf("provide: %v", err)
	}
	return f, &ran
}

// §14: the gate is a state, not a wrapper. A capability the advert classifies
// as high-risk or destructive is submitted straight into `blocked`, so the
// admission cycle never sees it as work — and the handler cannot have run
// before the human answered, which is the entire point of the feature.
//
// Both answers are exercised because they are different edges (§5.1): approve
// puts the task back into the queue's own gates, reject finalizes it so the
// caller sitting in Await is told rather than left waiting forever.
func TestADestructiveCapabilityWaitsForAHumanBeforeItRuns(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, ran := openRisky(t)

	id, err := fabric.Submit(ctx, f, "system.reboot", &fabricv0.Envelope{Id: "ipad-b"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	st, err := fabric.Status(f, id)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if st.State != "blocked" || st.BlockReason != fabric.BlockApprovalRequired {
		t.Fatalf("state = %q / %q, want blocked / %s: a destructive capability that lands in "+
			"pending is one admission tick away from having already happened",
			st.State, st.BlockReason, fabric.BlockApprovalRequired)
	}
	if n := ran.Load(); n != 0 {
		t.Fatalf("handler ran %d times before anyone approved", n)
	}

	// The block is on the journal, so an operator's console that attached
	// after the submit still sees what it is waiting for.
	evs, err := fabric.Watch(ctx, f, id)
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	var types []string
	for e := range evs {
		types = append(types, e.Type)
		if e.Type == "BLOCKED" {
			break
		}
	}
	if len(types) == 0 || types[len(types)-1] != "BLOCKED" {
		t.Fatalf("journal = %v, want it to end in BLOCKED", types)
	}

	if err := fabric.Resume(ctx, f, id); err != nil {
		t.Fatalf("approve: %v", err)
	}
	out, err := fabric.Await[*fabricv0.Envelope](ctx, f, id)
	if err != nil {
		t.Fatalf("await after approval: %v", err)
	}
	if out.GetId() != "ipad-b" {
		t.Errorf("result id = %q, want ipad-b", out.GetId())
	}
	if n := ran.Load(); n != 1 {
		t.Errorf("handler ran %d times, want exactly 1: an approval releases the task once", n)
	}
	// The answer is a one-shot. A console that retries its approve must not
	// find a second task to run.
	var ferr *fabric.Error
	if err := fabric.Resume(ctx, f, id); !errors.As(err, &ferr) || ferr.Code != "NOT_FOUND" {
		t.Errorf("second resume = %v, want NOT_FOUND", err)
	}

	// The other answer.
	no, err := fabric.Submit(ctx, f, "system.reboot", &fabricv0.Envelope{Id: "ipad-c"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if err := fabric.Reject(ctx, f, no, "the wall is live"); err != nil {
		t.Fatalf("reject: %v", err)
	}
	_, err = fabric.Await[*fabricv0.Envelope](ctx, f, no)
	if !errors.As(err, &ferr) || ferr.Code != "CANCELLED" {
		t.Fatalf("await on a rejected task = %v, want a CANCELLED fabric.Error", err)
	}
	if !strings.Contains(ferr.Message, "the wall is live") {
		t.Errorf("rejection says %q; the caller has to be told why a human said no", ferr.Message)
	}
	if n := ran.Load(); n != 1 {
		t.Errorf("handler ran %d times, want still 1: a rejected task must never execute", n)
	}
}

// The gate is the advert's classification, not a flag on the submit: a
// capability nobody classified is not silently treated as dangerous, or every
// task in a fabric whose adapters predate §14 would sit behind a human.
func TestAnUnclassifiedCapabilityIsNotGated(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := open(t)

	id, err := fabric.Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "hello"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if st, err := fabric.Status(f, id); err != nil || st.State == "blocked" {
		t.Fatalf("status = %+v (err %v), want a task that is not blocked", st, err)
	}
	if _, err := fabric.Await[*fabricv0.Envelope](ctx, f, id); err != nil {
		t.Fatalf("await: %v; an unclassified capability that needs approval never runs", err)
	}
}

// §14's gate fails closed on a value it does not recognise, on both axes. Risk
// and side_effect are free-form strings on the wire (worker.proto), so a peer
// on a newer build — or a typo in an adapter — is how an unknown value actually
// arrives, and the rung most likely to be added later is a dangerous one. If
// either axis fell through to "not gated", the capability whose classification
// this build cannot read would be the one that runs unsupervised.
func TestACapabilityClassifiedInWordsThisBuildDoesNotKnowIsGated(t *testing.T) {
	for _, tc := range []struct {
		name string
		risk fabric.Risk
		se   fabric.SideEffect
	}{
		{"unknown risk", fabric.Risk("catastrophic"), fabric.SideEffectNone},
		{"unknown side effect", fabric.RiskLowWrite, fabric.SideEffect("irreversible")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			f, ran := openClassified(t, tc.risk, tc.se)

			id, err := fabric.Submit(ctx, f, "system.reboot", &fabricv0.Envelope{Id: "ipad-b"})
			if err != nil {
				t.Fatalf("submit: %v", err)
			}
			st, err := fabric.Status(f, id)
			if err != nil {
				t.Fatalf("status: %v", err)
			}
			if st.State != "blocked" || st.BlockReason != fabric.BlockApprovalRequired {
				t.Fatalf("state = %q / %q, want blocked / %s: a classification this build "+
					"cannot read is the case §14's fail-closed rule exists for",
					st.State, st.BlockReason, fabric.BlockApprovalRequired)
			}
			if n := ran.Load(); n != 0 {
				t.Fatalf("handler ran %d times for a capability nobody approved", n)
			}
		})
	}
}

// §15.2 puts system.reboot and every other destructive verb on `Do`, never on
// Submit — so a gate that only runs at Submit protects nothing in the mapping
// it was written for. Do has no task row, so there is no `blocked` state to
// wait in and nobody to ask: the honest answer is a refusal at the worker,
// where the classification already is.
func TestADestructiveCapabilityCannotBeRunAsACommand(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, ran := openRisky(t)

	_, err := fabric.Do[*fabricv0.Envelope](ctx, f, "system.reboot", &fabricv0.Envelope{Id: "ipad-b"})
	var ferr *fabric.Error
	if !errors.As(err, &ferr) || ferr.Code != "BLOCKED" {
		t.Fatalf("Do on a destructive capability = %v, want a BLOCKED fabric.Error", err)
	}
	if n := ran.Load(); n != 0 {
		t.Fatalf("handler ran %d times: an unapproved reboot happened, which is the whole "+
			"thing §14 exists to stop", n)
	}
	// And the hint does NOT send the caller to Submit. §15.2 puts these verbs
	// on the Command lane because they are at-most-once, and Invariant XII
	// forbids the retrying lane for them — advising it is advising the one
	// thing the invariant rules out. The honest hint names the lane that does
	// not exist yet (§21, phase 4 round 3).
	if !strings.Contains(ferr.Hint, "no approval lane exists for Commands") {
		t.Errorf("hint = %q; a caller refused here has to be told what is missing", ferr.Hint)
	}
	if strings.Contains(ferr.Hint, "ubmit") {
		t.Errorf("hint = %q; it points a destructive Command at Submit, which Invariant XII "+
			"forbids for exactly these verbs", ferr.Hint)
	}
}

// §14's other gate: the one a handler calls on itself. The Submit-time gate
// reads the advert and can only judge a capability that is dangerous by nature;
// `tool.bash` is not — `ls` and `rm -rf /` are the same capability, and which
// one this is is only knowable once the arguments are in the handler's hands
// (hermes-agent's DANGEROUS_PATTERNS). Without RequireApproval a runtime that
// discovers mid-run that it needs a person has two options, both wrong: do it
// anyway, or fail the attempt — and failing it retries, discovers the same
// thing, and burns max_attempts without ever asking anyone.
//
// The counter is the whole test. A task sitting in `blocked` whose side effect
// already happened is not gated; the reason `effects` is checked before the
// approval and after it is that those are the two ways this can be wrong.
func TestAHandlerParksItsOwnTaskWhenTheCallIsDangerous(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	fctx, fcancel := context.WithCancel(context.Background())
	f, err := fabric.Open(fctx, fabric.Config{
		Node:      "omen",
		Store:     filepath.Join(t.TempDir(), "fabric.db"),
		Resources: fabric.Resources{"cpu_milli": 1000},
		Log:       slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		fcancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close(); fcancel() })

	var effects, dangerousEntries atomic.Int64
	var asked sync.Map // task id -> the approval has already been requested
	// The capability reserves the node's whole CPU budget, which is how the
	// release is observed below: while this task is parked, a second one can
	// only be placed and run if the park handed the capacity back — on the
	// coordinator's side (the row left leased|running, which is the sum
	// Reserved() takes) and on the worker's (the attempt ended, so its ledger
	// entry is gone and the next Assign fits).
	err = fabric.Provide(f, fabric.Capability{
		Name: "tool.bash", Idempotent: true,
		Requires:   fabric.Resources{"cpu_milli": 1000},
		Risk:       fabric.RiskLowWrite,
		SideEffect: fabric.SideEffectReversible,
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		if !strings.HasPrefix(in.GetId(), "rm -rf") {
			return &fabricv0.Envelope{Id: in.GetId()}, nil
		}
		dangerousEntries.Add(1)
		// A real runtime reads its own journal to know the approval was
		// granted (agentd's approval:<requestID> row survives the epoch
		// change); in one process a map is the same fact. Without it the
		// resumed attempt asks again and the task parks forever, which is the
		// bug this remembering exists to avoid.
		if _, seen := asked.LoadOrStore(fabric.CallID(ctx), true); !seen {
			return nil, fabric.RequireApproval(ctx, "DANGEROUS_PATTERN: "+in.GetId())
		}
		effects.Add(1)
		return &fabricv0.Envelope{Id: in.GetId()}, nil
	})
	if err != nil {
		t.Fatalf("provide: %v", err)
	}

	id, err := fabric.Submit(ctx, f, "tool.bash", &fabricv0.Envelope{Id: "rm -rf /srv"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	st := waitBlocked(ctx, t, f, id)
	if want := "DANGEROUS_PATTERN: rm -rf /srv"; st.BlockReason != want {
		t.Errorf("block_reason = %q, want %q: the human is shown the handler's own reason, "+
			"not a generic one", st.BlockReason, want)
	}
	if n := effects.Load(); n != 0 {
		t.Fatalf("the dangerous command ran %d times before anyone approved it", n)
	}

	// §14: nothing holds VRAM while a human thinks. Both tasks need the node's
	// entire cpu_milli, so this one can only be placed and run if the parked
	// task is no longer counted against the node — which is the guarantee, and
	// is why a park that merely journalled a BLOCKED row and left the attempt
	// running would fail here rather than look fine.
	safe, err := fabric.Submit(ctx, f, "tool.bash", &fabricv0.Envelope{Id: "ls"})
	if err != nil {
		t.Fatalf("submit safe: %v", err)
	}
	if _, err := fabric.Await[*fabricv0.Envelope](ctx, f, safe); err != nil {
		t.Fatalf("a task submitted while another is parked never ran (%v): the park did not "+
			"hand its reservation back, so the node is held for the length of a conversation", err)
	}

	if err := fabric.Resume(ctx, f, id); err != nil {
		t.Fatalf("approve: %v", err)
	}
	out, err := fabric.Await[*fabricv0.Envelope](ctx, f, id)
	if err != nil {
		t.Fatalf("await after approval: %v", err)
	}
	if out.GetId() != "rm -rf /srv" {
		t.Errorf("result id = %q, want the command that was approved", out.GetId())
	}
	if n := effects.Load(); n != 1 {
		t.Errorf("the dangerous command ran %d times, want exactly 1: an approval releases "+
			"the task once", n)
	}
	if n := dangerousEntries.Load(); n != 2 {
		t.Errorf("the handler entered %d times, want 2 (the attempt that asked, and the one "+
			"the approval released)", n)
	}
	// The approval is a one-shot, exactly as it is for the Submit-time gate:
	// both write the same BLOCKED key, so one Resume answers either.
	var ferr *fabric.Error
	if err := fabric.Resume(ctx, f, id); !errors.As(err, &ferr) || ferr.Code != "NOT_FOUND" {
		t.Errorf("second resume = %v, want NOT_FOUND", err)
	}
}

// waitBlocked polls until the task is parked. The park is asynchronous — the
// handler is running on the worker when it asks — so there is no edge to
// synchronise on from here except the row itself.
func waitBlocked(ctx context.Context, t *testing.T, f *fabric.Fabric, id fabric.TaskID) fabric.TaskStatus {
	t.Helper()
	for {
		st, err := fabric.Status(f, id)
		if err != nil {
			t.Fatalf("status: %v", err)
		}
		if st.State == "blocked" {
			return st
		}
		if st.State == "succeeded" || st.State == "failed" || st.State == "cancelled" {
			t.Fatalf("task reached %q without ever parking: a handler that asked for a human "+
				"and was finalized anyway is the gate failing open", st.State)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("task never parked (last state %q)", st.State)
		case <-time.After(20 * time.Millisecond):
		}
	}
}
