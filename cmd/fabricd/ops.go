package main

// ops.go is the Phase-8 operations control surface of the fabricd HTTP
// listener (grand-plan §5 Phase 8; the drain packet's required-change note:
// "fabricd HTTP/CLI should call fabric.OpsStatus/DrainNode when
// coordinator-attached").
//
// Three endpoints ride the coordinator-attached Fabric that serveHTTP already
// binds (the same Attach shape the /call surface uses):
//
//	GET  /ops                          -> fabric.OpsStatus (JSON)
//	POST /ops/nodes/{node}/drain       -> fabric.DrainNode (idempotent)
//	POST /ops/nodes/{node}/rejoin      -> fabric.RejoinNode
//
// Everything is coordinator-truthful: the rows come from the coordinator's
// drain ledger and the store rows the coordinator owns, never from an adapter
// it cannot see (sched/status.go). On a Fabric with no coordinator bound
// (routes called with a nil/worker-only fabric) every endpoint refuses with a
// precise "no coordinator" error instead of answering with invented rows.

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	fabric "github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/sched"
)

// opsErrStatus maps a Phase-8 operation refusal onto an HTTP status: a drain
// fence that needs a fresh observation (or names a node with no drain record)
// is a 409 conflict — the request is aimed at a state that has moved on —
// while a non-coordinator Fabric is a 400 (the surface exists but this
// process cannot serve it). Everything else is a 500 with the message.
func opsErrStatus(err error) int {
	if err == nil {
		return http.StatusOK
	}
	switch {
	case errors.Is(err, sched.ErrDrainNeedsFreshObservation), errors.Is(err, sched.ErrNodeNotDraining):
		return http.StatusConflict
	case strings.Contains(err.Error(), "no coordinator"):
		return http.StatusBadRequest
	default:
		return http.StatusInternalServerError
	}
}

// opsReply is the ops-surface variant of reply(): successful JSON, or the
// ops-specific error status with the message in the body.
func opsReply(w http.ResponseWriter, v any, err error) {
	if err != nil {
		fail(w, opsErrStatus(err), err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// opsStatusHandler serves the coordinator-truthful Phase-8 status snapshot.
func opsStatusHandler(f *fabric.Fabric) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		v, err := f.OpsStatus()
		opsReply(w, v, err)
	}
}

// opsDrainHandler drains one node (idempotent).
func opsDrainHandler(f *fabric.Fabric) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		d, err := f.DrainNode(r.Context(), r.PathValue("node"))
		opsReply(w, d, err)
	}
}

// opsRejoinHandler rejoins one drained node once a fresh worker observation
// exists.
func opsRejoinHandler(f *fabric.Fabric) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		d, err := f.RejoinNode(r.PathValue("node"))
		opsReply(w, d, err)
	}
}
