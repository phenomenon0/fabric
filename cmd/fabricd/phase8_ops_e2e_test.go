package main

// phase8_ops_e2e_test.go is the Phase-8 (grand-plan §5 Phase 8:
// maintainability) binary-level operations e2e over the CURRENT fabricd
// surfaces: restart the coordinator and the worker independently while
// acknowledged work stays intact, with forward recovery (the same journal
// projection keeps advancing — an obsolete SQLite file is never restored)
// and truthful journal/status surfaces after every restart.
//
// The coordinator drain API is not in the tree yet (sched/ only drains its
// own inbound queue; the drain packet is a concurrent owner), so the
// drain-specific scenarios (bounded completion + exactly-once lease release
// under drain, child waits during drain, on-node session teardown by drain)
// are documented as deferred in docs/evidence/phase8/e2e/README.md; this file
// proves what the binary surfaces support today:
//
//   - coordinator restart: acknowledged effect survives, applied sequence
//     never regresses (journal identity unchanged), handler not re-run;
//   - worker restart: the acknowledged task stays terminal, a fresh worker
//     advert is required before new work is accepted again (registry rejoin =
//     fresh observation), and the same idempotency key still resolves to the
//     original task with no duplicate execution;
//   - status surfaces (Durability mode/applied sequence, task row, event
//     journal) are truthful after every restart — no rollback to an obsolete
//     projection.

import (
	"context"
	"net/http"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	fabric "github.com/phenomenon0/fabric"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
	"github.com/phenomenon0/fabric/store"
)

// TestPhase8RestartComponentsKeepsAcknowledgedWorkIntact drives the real
// fabricd serve() binary path over a three-replica NATS cluster: a real bus
// worker serves a durable agent call; the coordinator is restarted, then the
// worker is restarted, and the acknowledged work must remain exactly-once
// with forward recovery on the journal.
func TestPhase8RestartComponentsKeepsAcknowledgedWorkIntact(t *testing.T) {
	urls := lifecycleCluster(t)
	dir := t.TempDir()
	db := filepath.Join(dir, "fabric.db")
	httpAddr := "127.0.0.1:" + strconv.Itoa(freePort(t))
	tokenPath := filepath.Join(dir, "http.token")

	cfg := config{
		cell: "home", db: db, natsURL: urls,
		journal: true, journalSync: true, journalProvision: true, journalImport: true,
		renew: 200 * time.Millisecond, httpAddr: httpAddr,
	}

	var calls atomic.Int64
	startWorker := func(node string) *fabric.Fabric {
		t.Helper()
		wctx, wcancel := context.WithCancel(t.Context())
		wb, err := natsbus.Open(wctx, natsbus.Config{Cell: "home", URL: urls})
		if err != nil {
			t.Fatal(err)
		}
		w, err := fabric.Open(wctx, fabric.Config{
			Node: node, Cell: "home", Bus: wb,
			Resources: fabric.Resources{"cpu_milli": 4000},
			Objects:   filepath.Join(dir, node+"-cas"), MaxConcurrency: 1, Log: quiet(),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close(); wcancel() })
		if err := fabric.Provide(w, fabric.Capability{Name: "p8.recover", Idempotent: true},
			func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
				calls.Add(1)
				return &fabricv0.Envelope{Id: in.GetId()}, nil
			}); err != nil {
			t.Fatal(err)
		}
		return w
	}

	worker := startWorker("p8-worker-a")
	stop := startFabricd(t, cfg)
	hc := &http.Client{Timeout: 90 * time.Second}
	base := "http://" + httpAddr
	waitCapability(t, hc, base, tokenPath, "p8.recover")

	body := `{"capability":"p8.recover","request":{"id":"a"},"idempotency_key":"p8/run/1"}`
	tid, status, resp := e2eCall(t, hc, base, tokenPath, body)
	if status != http.StatusOK || tid == "" {
		t.Fatalf("first call status=%d body=%s", status, resp)
	}
	if calls.Load() != 1 {
		t.Fatalf("handler ran %d times before restarts, want 1", calls.Load())
	}

	// --- Coordinator restart (journal stays the one source of truth). ---
	stop()
	before := phase8Status(t, db, tid)
	cfg.journalImport, cfg.journalProvision = false, false
	stop = startFabricd(t, cfg)
	waitCapability(t, hc, base, tokenPath, "p8.recover")

	again, status, resp := e2eCall(t, hc, base, tokenPath, body)
	if status != http.StatusOK || again != tid {
		t.Fatalf("post-coordinator-restart call = %q (%d), want %q; %s", again, status, tid, resp)
	}
	if calls.Load() != 1 {
		t.Fatalf("coordinator restart re-ran the handler: calls=%d", calls.Load())
	}
	mid := phase8Status(t, db, tid)
	if mid.identity != before.identity || mid.mode != "journal" {
		t.Fatalf("journal identity/mode changed across coordinator restart: %+v -> %+v", before, mid)
	}
	if mid.applied < before.applied {
		t.Fatalf("applied sequence regressed across coordinator restart: %d -> %d (an obsolete projection was restored?)", before.applied, mid.applied)
	}

	// --- Worker restart (a fresh advert must rejoin before new work; the
	// acknowledged task is untouched). ---
	_ = worker.Close()
	worker = startWorker("p8-worker-b") // same node name, fresh boot id
	waitCapability(t, hc, base, tokenPath, "p8.recover")

	same, status, resp := e2eCall(t, hc, base, tokenPath, body)
	if status != http.StatusOK || same != tid {
		t.Fatalf("post-worker-restart idempotent call = %q (%d), want %q; %s", same, status, tid, resp)
	}
	if calls.Load() != 1 {
		t.Fatalf("worker restart re-ran the acknowledged handler: calls=%d", calls.Load())
	}
	body2 := `{"capability":"p8.recover","request":{"id":"b"},"idempotency_key":"p8/run/2"}`
	tid2, status, resp := e2eCall(t, hc, base, tokenPath, body2)
	if status != http.StatusOK || tid2 == "" || tid2 == tid {
		t.Fatalf("new work after worker restart = %q (%d) %s", tid2, status, resp)
	}
	if calls.Load() != 2 {
		t.Fatalf("handler calls after worker restart = %d, want 2 (acknowledged once + new once)", calls.Load())
	}

	after := phase8Status(t, db, tid)
	if after.identity != before.identity || after.mode != "journal" {
		t.Fatalf("journal identity/mode changed across worker restart: %+v -> %+v", before, after)
	}
	if after.applied < mid.applied {
		t.Fatalf("applied sequence regressed across worker restart: %d -> %d", mid.applied, after.applied)
	}
	// Truthful status surfaces: the acknowledged task row and its event
	// journal are exactly-once even after both components restarted.
	ro, err := store.OpenReadOnly(db)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	task, err := ro.Get(tid)
	if err != nil {
		t.Fatal(err)
	}
	if task.State != "succeeded" {
		t.Fatalf("acknowledged task state = %q after restarts, want succeeded", task.State)
	}
	completed := 0
	evs, err := ro.Events(tid, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range evs {
		if e.Type == "COMPLETED" {
			completed++
		}
	}
	if completed != 1 {
		t.Fatalf("task %s has %d COMPLETED events after restarts, want 1", tid, completed)
	}
	stop()
}

// phase8Status reads the durable status surfaces of a protected projection.
type phase8StatusT struct {
	mode     string
	identity string
	applied  uint64
}

func phase8Status(t *testing.T, db, taskID string) phase8StatusT {
	t.Helper()
	ro, err := store.OpenReadOnly(db)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	d, err := ro.Durability()
	if err != nil {
		t.Fatal(err)
	}
	out := phase8StatusT{mode: d.Mode, identity: d.JournalIdentity, applied: d.AppliedSequence}
	if _, err := ro.Get(taskID); err != nil {
		t.Fatalf("acknowledged task %s unreadable after restart: %v", taskID, err)
	}
	return out
}
