package main

// evidence_wiring_test.go proves the fabric-worker Phase-7 evidence
// composition wiring (evidence.go + main.go run): no evidence flags = legacy
// (no engine, llamaswap's Config.Evidence stays nil); -evidence-store and
// -placement-evidence-activate are refused with the precise reason (the worker
// owns no journal-backed projection and no placement gate); the accepted
// in-memory composition (-evidence-arm-journal) yields an engine whose arm
// journal is configured. All deterministic; no NATS, no worker boot.

import (
	"path/filepath"
	"strings"
	"testing"
)

// TestWorkerEvidenceNoFlagsIsLegacy pins the zero-value path: nothing is
// composed, so llamaswap keeps its historical nil Evidence wiring.
func TestWorkerEvidenceNoFlagsIsLegacy(t *testing.T) {
	var cfg workerEvidenceConfig
	if cfg.Enabled() {
		t.Fatal("zero evidence config reports enabled")
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("zero evidence config validates with an error: %v", err)
	}
	ev, err := composeWorkerEvidence(cfg)
	if err != nil || ev != nil {
		t.Fatalf("composeWorkerEvidence(zero) = %v, %v; want nil, nil", ev, err)
	}
}

// TestWorkerEvidenceRefusalsFailClosed: the durable-store and activation
// options name resources this process does not have; they are refused with the
// reason, never silently degraded to an in-memory engine the operator believed
// was durable (or a gate that does not exist here).
func TestWorkerEvidenceRefusalsFailClosed(t *testing.T) {
	for _, c := range []struct {
		name string
		cfg  workerEvidenceConfig
		want string
	}{
		{"durable store on a journal-less worker", workerEvidenceConfig{Store: "evidence.db"}, "refused on the worker"},
		{"placement gate on a worker", workerEvidenceConfig{Activate: true}, "coordinator"},
		{"both refused", workerEvidenceConfig{Store: "evidence.db", Activate: true}, "refused on the worker"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if err := c.cfg.Validate(); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("validate = %v, want an error naming %q", err, c.want)
			}
			if ev, err := composeWorkerEvidence(c.cfg); err == nil {
				t.Fatalf("composeWorkerEvidence(%+v) = %v, nil; want a refusal", c.cfg, ev)
			}
		})
	}
}

// TestWorkerEvidenceArmJournalComposesInMemory: the accepted worker shape — an
// in-memory engine for the llamaswap provider-outcome recorder with the arm
// journal configured — composes cleanly and reports the journal while
// inactive.
func TestWorkerEvidenceArmJournalComposesInMemory(t *testing.T) {
	cfg := workerEvidenceConfig{ArmJournal: filepath.Join(t.TempDir(), "arm.jsonl")}
	if !cfg.Enabled() {
		t.Fatal("arm-journal config reports disabled")
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	ev, err := composeWorkerEvidence(cfg)
	if err != nil {
		t.Fatalf("composeWorkerEvidence: %v", err)
	}
	if ev == nil {
		t.Fatal("composeWorkerEvidence returned nil for a configured arm journal")
	}
	if s := ev.Status(); !s.ArmJournaled || s.Active {
		t.Fatalf("engine status = %+v, want arm journaled, inactive", s)
	}
}
