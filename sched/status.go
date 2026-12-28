package sched

// Phase-8 operations-status rows the coordinator can truthfully report
// (grand-plan §5 Phase 8): node drains, stopped writes, active on-node
// sessions, dependency waits, and occupancy uncertainty. Rows that belong to
// other surfaces (device generations, action receipts, projection lag from
// adapters; registry observations) are deliberately absent — a coordinator
// that cannot see a fact must not render one.

import (
	"time"

	"github.com/phenomenon0/fabric/store"
)

// OpsStatus is one coordinator-truthful Phase-8 snapshot. Everything in it is
// either coordinator memory (drains, sessions) or a store row the coordinator
// actually owns (queues, workers, tasks), never a value borrowed from an
// adapter the coordinator cannot see.
type OpsStatus struct {
	Now time.Time
	// Drains is the node-drain ledger (Phase 8 drain; seed).
	Drains []NodeDrain
	// Sessions is the live on-node session registry (journey-7A): session id,
	// source node/generation and the job it is bound to.
	Sessions []SessionRow
	// StoppedWrites reports whether the journal writer is refusing appends
	// (store.Durability().WriteStopped) and how many nodes are drain-fenced.
	StoppedWrites bool
	FencedNodes   []string
	// DependencyWaits counts blocked tasks whose block reason is a dependency
	// park (a parent waiting on a delegated child), distinguished from a human
	// approval gate the same way the resumption machinery does.
	DependencyWaits int
	// OccupancyUncertainty reports, per node, where the broker's advertised
	// free number disagrees with what reservations imply (place.go's
	// conservativeFree input). Absent when the node advertises nothing.
	OccupancyUncertainty []NodeUncertainty
}

// SessionRow is one active on-node session, as the coordinator's registry sees
// it (the gateway's stream/recording sessions live on the adapter surface and
// are not claimed here).
type SessionRow struct {
	SessionID  string
	JobID      string
	Source     string
	Generation string
	Bindings   int
}

// NodeUncertainty is where reserved capacity and the broker's advertised free
// disagree for one node.
type NodeUncertainty struct {
	Node  string
	Units map[string]int64
}

// Ops reads the coordinator-truthful Phase-8 rows. It is a coordinator method
// because drains and sessions are coordinator state; it reads only the store
// rows the coordinator owns for the rest.
func (c *Coordinator) Ops(now time.Time) (OpsStatus, error) {
	out := OpsStatus{Now: now, Drains: c.DrainStatus()}
	durability, err := c.st.Durability()
	if err != nil {
		return out, err
	}
	out.StoppedWrites = durability.WriteStopped

	for _, d := range out.Drains {
		if d.Rejoined {
			continue
		}
		out.FencedNodes = append(out.FencedNodes, d.Node)
	}

	// Active on-node sessions come straight from the registry this coordinator
	// owns and gates; no adapter is involved.
	for _, s := range c.allSessions() {
		out.Sessions = append(out.Sessions, SessionRow{
			SessionID:  s.manifest.SessionID,
			JobID:      s.jobTaskID,
			Source:     s.manifest.SourceNode,
			Generation: s.manifest.SourceGeneration,
			Bindings:   len(s.manifest.Bindings),
		})
	}

	// Dependency waits are blocked rows whose reason the resumption machinery
	// itself parses as a dependency park.
	blocked, err := c.st.Blocked(500)
	if err != nil {
		return out, err
	}
	for _, t := range blocked {
		if _, ok := store.ParseDependencyBlockReason(t.BlockReason); ok {
			out.DependencyWaits++
		}
	}

	// Occupancy uncertainty: advertised free vs what the ledger has reserved,
	// per node, for nodes that advertise a free number at all.
	out.OccupancyUncertainty = c.occupancyUncertainty(now)
	return out, nil
}

func (c *Coordinator) occupancyUncertainty(now time.Time) []NodeUncertainty {
	ws, err := c.st.Workers()
	if err != nil {
		return nil
	}
	reserved, err := c.st.ReservedByNode()
	if err != nil {
		return nil
	}
	var out []NodeUncertainty
	for _, w := range ws {
		node := w.Node
		if node == "" {
			node = store.NodeOf(w.ID)
		}
		if w.Advert == nil || w.Advert.GetFree() == nil {
			continue
		}
		advertised := w.Advert.GetFree().GetUnits()
		units := map[string]int64{}
		disagree := false
		for k, v := range advertised {
			booked := reserved[node][k]
			derived := w.Total[k] - booked
			if derived < 0 {
				derived = 0
			}
			if v != derived {
				disagree = true
			}
			units[k] = derived - v // positive: ledger thinks freer than the broker claims
		}
		if disagree {
			out = append(out, NodeUncertainty{Node: node, Units: units})
		}
	}
	return out
}
