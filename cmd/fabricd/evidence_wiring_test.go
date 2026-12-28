package main

// evidence_wiring_test.go proves the fabricd Phase-7 evidence composition
// wiring (evidence.go + main.go serve): with the evidence flags set the
// coordinator builds the engine over its own journal store, the arm journal is
// persisted at a stable path beside the store, the operator gate arms once a
// comparison window records, Status/Explain are reachable over the
// coordinator, and a restart over the same store + journal keeps
// armed-before-restart visible while inactive; with no flags the coordinator
// is the pre-Phase-7 nil path (PlacementEvidenceStatus disabled, Explain
// unavailable, no engine at all).
//
// Deterministic: a journal-backed store over an in-proc memory log (the same
// shape store/evidence tests use), a coordinator with Interval 0 driven by
// CycleNow, and no NATS, worker process or wall-clock assertion.

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus/inproc"
	"github.com/phenomenon0/fabric/resourcebroker/evidence"
	"github.com/phenomenon0/fabric/sched"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/transitionlog"
)

// evidenceOpenJournal opens a journal-backed store (evidence events require
// one) over an in-proc memory log with one term barrier — the durable shape
// fabricd -journal gives the engine.
func evidenceOpenJournal(t *testing.T) (*store.Store, string) {
	t.Helper()
	db := filepath.Join(t.TempDir(), "fabric.db")
	l := transitionlog.NewMemory()
	h, err := l.Head(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append(context.Background(), transitionlog.Record{
		Version: 1, CommandID: "evidence-wiring-term", Term: 1,
		ExpectedSequence: h.Sequence, Kind: transitionlog.KindTerm,
	}); err != nil {
		t.Fatal(err)
	}
	st, err := store.OpenJournal(context.Background(), db,
		store.JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatal(err)
	}
	return st, db
}

// evidenceCoordinator starts one coordinator over st with the engine attached
// (activate wiring mirrors serve()'s sched.Config) and Interval 0 so the test
// drives every cycle with CycleNow.
func evidenceCoordinator(t *testing.T, st *store.Store, ev *evidence.Store, activate bool) (*sched.Coordinator, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	co := sched.New(sched.Config{
		Store: st, Bus: inproc.New(), Cell: "home", Now: time.Now,
		Interval: 0, CoordEpoch: 1, Log: quiet(),
		PlacementEvidence:         ev,
		PlacementEvidenceActivate: activate,
	})
	if err := co.Start(ctx); err != nil {
		cancel()
		t.Fatal(err)
	}
	return co, cancel
}

func evidenceCandidate() evidence.Candidate {
	return evidence.Candidate{
		Key:      evidence.Key{Provider: "node-a", Contract: evidence.Contract{Capability: "llm.generate", Model: "m@1", Runtime: "ctx=1024"}},
		Baseline: 60,
	}
}

// TestEvidenceWiringArmsAcrossCompositionRestart: boot with the activate flag
// (arm journal defaulted beside the store) → engine present and armed-journaled,
// inactive until a comparison window records; a cycle after one window arms it
// (marker persisted to the arm journal); a restart over the same store + arm
// journal keeps armedBeforeRestart = true and inactive until a fresh window
// re-arms; Status and Explain are reachable over the coordinator throughout.
func TestEvidenceWiringArmsAcrossCompositionRestart(t *testing.T) {
	st, db := evidenceOpenJournal(t)
	cfg := EvidenceConfig{Activate: true} // store + arm journal default beside -db
	if err := cfg.Validate(db, true); err != nil {
		t.Fatalf("evidence wiring: validate: %v", err)
	}
	armPath := defaultArmJournalPath(db)

	// First boot: engine over the coordinator's journal store.
	ev := ComposeEvidence(st, cfg, db, quiet())
	if ev == nil {
		t.Fatal("evidence wiring: no engine composed with the activate flag set")
	}
	if s := ev.Status(); !s.ArmJournaled || s.Active || s.ArmedBeforeRestart {
		t.Fatalf("evidence wiring: engine status at boot = %+v, want journaled, inactive, no pre-restart arm", s)
	}
	if _, err := os.Stat(armPath); err == nil {
		t.Fatalf("evidence wiring: arm journal %s exists before any arm", armPath)
	}
	co1, cancel1 := evidenceCoordinator(t, st, ev, cfg.Activate)
	st1 := co1.PlacementEvidenceStatus()
	if !st1.Enabled || st1.Active {
		t.Fatalf("evidence wiring: coordinator status = %+v, want enabled, inactive (shadow baseline)", st1)
	}
	// Explain is reachable over the composition; an unfed key is neutral.
	if ex, ok := co1.PlacementExplain(evidenceCandidate(), time.Now()); !ok || ex.Guardrail != evidence.GuardrailNoEvidence {
		t.Fatalf("evidence wiring: PlacementExplain = %+v ok=%v, want no_evidence", ex, ok)
	}

	// Placements stay baseline until a comparison window records: even with
	// the gate set, a cycle before any window must not arm.
	if err := co1.CycleNow(context.Background()); err != nil {
		t.Fatalf("evidence wiring: cycle before window: %v", err)
	}
	if s := ev.Status(); s.Active {
		t.Fatal("evidence wiring: engine armed before any comparison window")
	}

	// One comparison window, then the next cycle arms the gate and persists
	// the arm marker through the same exported Activate the boot flag drives.
	ev.RecordComparison([]string{"k1"}, []string{"k1"})
	if err := co1.CycleNow(context.Background()); err != nil {
		t.Fatalf("evidence wiring: cycle after window: %v", err)
	}
	if s := co1.PlacementEvidenceStatus(); !s.Active || s.Revision < 1 || s.ComparisonWindows != 1 {
		t.Fatalf("evidence wiring: status after window+cycle = %+v, want active, revision >= 1, 1 window", s)
	}
	b, err := os.ReadFile(armPath)
	if err != nil {
		t.Fatalf("evidence wiring: arm journal unreadable after arm: %v", err)
	}
	if !strings.Contains(string(b), `"op":"arm"`) {
		t.Fatalf("evidence wiring: arm journal does not carry the arm marker: %q", b)
	}
	co1.Close()
	cancel1()

	// Restart over the same store and arm journal: fresh engine, registry and
	// in-memory gate empty; the persisted arm marker is surfaced as
	// armed-before-restart, inactive.
	ev2 := ComposeEvidence(st, cfg, db, quiet())
	if s := ev2.Status(); s.ArmedBeforeRestart != true || s.Active || !s.ArmJournaled {
		t.Fatalf("evidence wiring: restarted engine status = %+v, want armed-before-restart, inactive, journaled", s)
	}
	if s := ev2.Status(); !strings.Contains(s.Note, "armed-before-restart") {
		t.Fatalf("evidence wiring: restarted engine note = %q, want the armed-before-restart note", s.Note)
	}
	co2, cancel2 := evidenceCoordinator(t, st, ev2, cfg.Activate)
	if s := co2.PlacementEvidenceStatus(); !s.Enabled || s.Active {
		t.Fatalf("evidence wiring: restarted coordinator status = %+v, want enabled, inactive until a fresh window re-arms", s)
	}
	// A fresh window re-arms through the same feed path.
	ev2.RecordComparison([]string{"k1"}, []string{"k1"})
	if err := co2.CycleNow(context.Background()); err != nil {
		t.Fatalf("evidence wiring: cycle on restarted coordinator: %v", err)
	}
	if s := co2.PlacementEvidenceStatus(); !s.Active || s.Revision < 1 || s.ComparisonWindows != 1 {
		t.Fatalf("evidence wiring: restarted coordinator did not re-arm: %+v", s)
	}
	co2.Close()
	cancel2()
	_ = st.Close()
}

// TestEvidenceWiringNoFlagsIsLegacyNilSafe: no evidence config → ComposeEvidence
// returns nil and a coordinator built without an engine answers the Phase-7
// surfaces with the disabled/nil-safe rows — placement stays pre-Phase-7.
func TestEvidenceWiringNoFlagsIsLegacyNilSafe(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if ev := ComposeEvidence(st, EvidenceConfig{}, filepath.Join(t.TempDir(), "x.db"), quiet()); ev != nil {
		t.Fatalf("evidence wiring: ComposeEvidence with no flags returned an engine")
	}
	if err := (EvidenceConfig{}).Validate("db", false); err != nil {
		t.Fatalf("evidence wiring: disabled config validated with an error: %v", err)
	}
	co, cancel := evidenceCoordinator(t, st, nil, false)
	defer cancel()
	defer co.Close()
	if s := co.PlacementEvidenceStatus(); s.Enabled {
		t.Fatalf("evidence wiring: nil-engine coordinator reports enabled: %+v", s)
	}
	if ex, ok := co.PlacementExplain(evidenceCandidate(), time.Now()); ok {
		t.Fatalf("evidence wiring: nil-engine coordinator returned an explanation: %+v", ex)
	}
}

// TestEvidenceWiringValidateFailClosed pins the single config gate: any
// evidence option without the protected journal store, or an -evidence-store
// naming a second ledger, fails before anything is composed.
func TestEvidenceWiringValidateFailClosed(t *testing.T) {
	for _, c := range []struct {
		name    string
		cfg     EvidenceConfig
		db      string
		journal bool
		want    string
	}{
		{"activate without journal", EvidenceConfig{Activate: true}, "db", false, "-journal"},
		{"arm journal without journal", EvidenceConfig{ArmJournal: "arm.jsonl"}, "db", false, "-journal"},
		{"second store named", EvidenceConfig{Store: "other.db", Activate: true}, "db", true, "must name the coordinator's own journal store"},
		{"disabled is fine anywhere", EvidenceConfig{}, "db", false, ""},
		{"activate over the journal store", EvidenceConfig{Activate: true}, "db", true, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := c.cfg.Validate(c.db, c.journal)
			if c.want == "" {
				if err != nil {
					t.Fatalf("validate = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("validate = %v, want an error naming %q", err, c.want)
			}
		})
	}
}
