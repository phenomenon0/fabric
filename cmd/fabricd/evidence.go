package main

// evidence.go wires the Phase-7 placement-evidence engine into the fabricd
// composition (the FNDW11-03/04 deferred integration: "production arm
// persistence needs the future cmd wiring to set Config.ArmJournal to a stable
// path next to the evidence store").
//
// One journal store. fabricd already opens the cell's protected journal store
// (-journal over the quorum log); the evidence_events table is a base schema
// table (schema rev 4) and store.AppendEvidenceEvent REFUSES journal-less
// projections (store.ErrEvidenceRequiresJournal), so the engine rides the
// coordinator's own store and no second ledger is ever opened. The evidence
// flags are therefore:
//
//	-evidence-store <path>            must name the same store -db opens (one
//	                                  journal store; the invariant is validated,
//	                                  not assumed)
//	-evidence-arm-journal <path>      stable path the engine appends operator
//	                                  arm/disarm markers to (default: beside the
//	                                  store, placement-evidence.arm.jsonl)
//	-placements-evidence-activate     operator arm gate; wired to
//	                                  sched.Config.PlacementEvidenceActivate
//
// No evidence flags = no engine = nil Config.PlacementEvidence = pre-Phase-7
// placement byte-identical (the sched feed's documented nil semantics).

import (
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"

	"github.com/phenomenon0/fabric/resourcebroker/evidence"
	"github.com/phenomenon0/fabric/store"
)

// EvidenceConfig is the -evidence-* flag surface of the coordinator. Zero =
// legacy (no engine constructed, no behavior change).
type EvidenceConfig struct {
	// Store names the SQLite file the evidence table lives in. Empty defaults
	// to the coordinator's own store (-db). Non-empty must EQUAL -db: evidence
	// rides the one journal store this process opens.
	Store string
	// ArmJournal is the engine's arm-state journal path (FNDW11-04). Empty
	// defaults to a stable path beside the store.
	ArmJournal string
	// Activate is the operator arm gate (-placement-evidence-activate): when
	// set, the sched feed arms the engine once a comparison window has
	// recorded (the engine itself refuses activation before that).
	Activate bool
}

// Enabled reports whether an evidence composition was requested at all.
func (c EvidenceConfig) Enabled() bool {
	return c.Store != "" || c.ArmJournal != "" || c.Activate
}

// Validate is the single config gate for the evidence composition, run before
// the bus opens (mirrors GatewayConfig.Validate). Any evidence option requires
// the coordinator's protected journal store, and -evidence-store, when named,
// must be that store — a second ledger would be a second opinion about the
// same outcomes, and a journal-less projection would refuse evidence writes at
// the first Record (store.ErrEvidenceRequiresJournal).
func (c EvidenceConfig) Validate(db string, journal bool) error {
	if !c.Enabled() {
		return nil
	}
	if !journal {
		return errors.New("-evidence-store/-evidence-arm-journal/-placement-evidence-activate require -journal: the evidence engine rides the coordinator's " +
			"protected journal store, and evidence events refuse journal-less projections (store.AppendEvidenceEvent)")
	}
	if c.Store != "" && c.Store != db {
		return fmt.Errorf("-evidence-store %q must name the coordinator's own journal store (-db %q): one journal store, the evidence table in it", c.Store, db)
	}
	return nil
}

// defaultArmJournalPath is the stable arm-state journal location beside the
// store: the operator's arm intent must survive a restart (FNDW11-04), so it
// lives on the same disk as the ledger, never in a temp dir.
func defaultArmJournalPath(db string) string {
	return filepath.Join(filepath.Dir(db), "placement-evidence.arm.jsonl")
}

// ComposeEvidence constructs the evidence engine over the coordinator's open
// journal store. Returns nil when no evidence composition was requested. The
// caller (serve) keeps the returned engine for the sched.Config it builds and
// owns no extra resources: the engine keeps no goroutines and its durable
// sink is the store the caller already closes.
func ComposeEvidence(st *store.Store, c EvidenceConfig, db string, log *slog.Logger) *evidence.Store {
	if !c.Enabled() {
		return nil
	}
	arm := c.ArmJournal
	if arm == "" {
		arm = defaultArmJournalPath(db)
	}
	ev := evidence.New(evidence.Config{EvidenceStore: st, ArmJournal: arm})
	if log != nil {
		log.Info("fabricd: placement evidence engine installed",
			"store", db, "arm_journal", arm, "activate", c.Activate)
	}
	return ev
}
