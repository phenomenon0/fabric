package main

// evidence.go wires the Phase-7 evidence engine into the fabric-worker
// composition (the FNDW11-03/04 deferred integration, worker side).
//
// The worker owns no journal-backed store: it dials the coordinator's bus and
// holds only leases and the resource ledger for what it is actually running
// (Invariant II). Evidence events REFUSE journal-less projections
// (store.ErrEvidenceRequiresJournal), and the one journal store in the cell
// belongs to fabricd — so the durable evidence sink cannot be duplicated onto
// a worker, and the honest production shape here is the engine the llamaswap
// provider-outcome recorder records into: an in-memory sink with an optional
// arm journal for forward-compat (an arm marker's persistence semantics are
// engine-owned and process-independent, so the path is honored when given).
// Durable evidence stays a coordinator concern (fabricd -evidence-store rides
// its protected journal store); the cross-process key unification that would
// let worker-recorded outcomes feed coordinator placement is the documented
// sched-feed deferral.
//
//	-evidence-store <path>           refused on the worker (see above): names a
//	                                 journal-backed projection this process
//	                                 cannot open
//	-evidence-arm-journal <path>     accepted; the engine persists arm markers
//	                                 here if it is ever activated
//	-placement-evidence-activate     refused on the worker: the placement gate
//	                                 lives on the coordinator
//
// No evidence flags = no engine = llamaswap's Config.Evidence stays nil = the
// existing wiring, unchanged.

import (
	"errors"

	"github.com/phenomenon0/fabric/resourcebroker/evidence"
)

// workerEvidenceConfig is the worker's -evidence-* flag surface. Zero =
// legacy (no engine, no behavior change).
type workerEvidenceConfig struct {
	Store      string
	ArmJournal string
	Activate   bool
}

// Enabled reports whether an evidence composition was requested at all.
func (c workerEvidenceConfig) Enabled() bool {
	return c.Store != "" || c.ArmJournal != "" || c.Activate
}

// Validate fails closed before any component is opened, mirroring the gateway
// discipline on this binary: options that need what a worker does not have are
// refused with the reason, never silently degraded.
func (c workerEvidenceConfig) Validate() error {
	if !c.Enabled() {
		return nil
	}
	if c.Store != "" {
		return errors.New("-evidence-store is refused on the worker: evidence events require a journal-backed projection (store.ErrEvidenceRequiresJournal), and the " +
			"one journal store in the cell belongs to the coordinator (fabricd -journal -evidence-store rides its protected store); run the durable evidence " +
			"engine there or drop -evidence-store for the in-memory provider-outcome recorder")
	}
	if c.Activate {
		return errors.New("-placement-evidence-activate is refused on the worker: the placement gate lives on the coordinator's scheduler (fabricd " +
			"-placement-evidence-activate); this process only records provider outcomes")
	}
	return nil
}

// composeWorkerEvidence constructs the worker's evidence engine: nil,nil when
// nothing was requested (legacy path). The returned engine is the in-memory
// sink handed to the llamaswap provider-outcome recorder.
func composeWorkerEvidence(cfg workerEvidenceConfig) (*evidence.Store, error) {
	if !cfg.Enabled() {
		return nil, nil
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	ec := evidence.Config{}
	if cfg.ArmJournal != "" {
		ec.ArmJournal = cfg.ArmJournal
	}
	return evidence.New(ec), nil
}
