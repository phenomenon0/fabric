package worker

// Advert-generation carry into assign + send-boundary stale-self recheck
// (wave-7): an Assign carries the advert generation (boot id) placement
// granted against; the worker records it and, before an effectful delegated
// send, rechecks its own current generation. A worker that "rebooted" into a
// newer generation refuses fail-closed with a LEASE_LOST-style code and sends
// nothing.

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// assignGeneration sends an Assign carrying the given worker_generation and
// waits for the ACK.
func assignGeneration(h *harness, task, payload, generation string) *fabricv0.AssignAck {
	h.t.Helper()
	b, err := proto.Marshal(&fabricv0.Assign{
		TaskId: task, Epoch: 1, CoordEpoch: 0,
		LeaseMs:  uint64(time.Hour / time.Millisecond),
		RunToken: "tok-" + task,
		Task:     &fabricv0.Envelope{Id: task, Capability: "gen.send", Payload: []byte(payload)},
		Reserve:  &fabricv0.Resources{Units: oneCPU},
		// The advert generation the coordinator observed at placement.
		WorkerGeneration: generation,
	})
	if err != nil {
		h.t.Fatal(err)
	}
	rb, err := h.b.Request(context.Background(), bus.SubjAssign("home", h.w.ID()), b, time.Second)
	if err != nil {
		h.t.Fatalf("assign %s: %v", task, err)
	}
	var ack fabricv0.AssignAck
	if err := proto.Unmarshal(rb, &ack); err != nil {
		h.t.Fatalf("ack %s: %v", task, err)
	}
	return &ack
}

// TestDelegateSendsUnderMatchingGeneration: when the grant's generation still
// matches the worker's current generation the effectful delegated send goes
// out exactly once (the harness worker is born under boot "boot", the same
// generation the coordinator assigned).
func TestDelegateSendsUnderMatchingGeneration(t *testing.T) {
	h := newHarness(t, oneCPU)
	var delegated atomic.Int32
	if _, err := h.b.Subscribe(bus.SubjDelegate("home", h.w.ID()), "coordinator", func(m bus.Msg) {
		delegated.Add(1)
		rep, err := proto.Marshal(&fabricv0.DelegateReply{ChildTaskId: "child-1", Done: true, Result: []byte("ok")})
		if err != nil {
			t.Errorf("marshal: %v", err)
			return
		}
		m.Reply(rep)
	}); err != nil {
		t.Fatal(err)
	}
	outcome := make(chan error, 1)
	if err := h.w.Register(&fabricv0.Capability{Name: "gen.send", Requires: &fabricv0.Resources{Units: oneCPU}}, func(ctx context.Context, req []byte) ([]byte, error) {
		_, err := DelegateBytes(ctx, "llm.generate", req, "turn-1")
		outcome <- err
		if err != nil {
			return nil, err
		}
		return []byte("done"), nil
	}); err != nil {
		t.Fatal(err)
	}
	if ack := assignGeneration(h, "T-match", "req", "boot"); !ack.GetAccepted() {
		t.Fatalf("assign refused: %v", ack.GetError())
	}
	h.waitDone()
	if err := <-outcome; err != nil {
		t.Fatalf("delegated send under a matching generation failed: %v", err)
	}
	if n := delegated.Load(); n != 1 {
		t.Fatalf("delegate round trips = %d, want 1", n)
	}
}

// TestStaleGenerationRefusesBeforeAnySend: between the grant and the send the
// worker "reboots" into a newer boot generation. The send-boundary recheck
// must refuse with LEASE_LOST before any request goes out — the worker cannot
// act under a stale placement grant (restart-between-assign-and-send).
func TestStaleGenerationRefusesBeforeAnySend(t *testing.T) {
	h := newHarness(t, oneCPU)
	var delegated atomic.Int32
	if _, err := h.b.Subscribe(bus.SubjDelegate("home", h.w.ID()), "coordinator", func(m bus.Msg) {
		delegated.Add(1)
		rep, err := proto.Marshal(&fabricv0.DelegateReply{ChildTaskId: "child-1"})
		if err != nil {
			t.Errorf("marshal: %v", err)
			return
		}
		m.Reply(rep)
	}); err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	outcome := make(chan error, 1)
	if err := h.w.Register(&fabricv0.Capability{Name: "gen.send", Requires: &fabricv0.Resources{Units: oneCPU}}, func(ctx context.Context, req []byte) ([]byte, error) {
		<-gate // hold until the test models the reboot
		_, err := DelegateBytes(ctx, "llm.generate", req, "turn-1")
		outcome <- err
		if err != nil {
			return nil, err
		}
		return []byte("done"), nil
	}); err != nil {
		t.Fatal(err)
	}
	if ack := assignGeneration(h, "T-stale", "req", "boot"); !ack.GetAccepted() {
		t.Fatalf("assign refused: %v", ack.GetError())
	}
	// The grant landed under generation "boot"; now the process restarts into
	// generation "boot-2" while the attempt is still alive (the stale-self
	// event this fence exists for).
	h.w.mu.Lock()
	h.w.genOverride = "boot-2"
	h.w.mu.Unlock()
	close(gate)
	h.waitDone()
	if err := <-outcome; err == nil || Code(err) != "LEASE_LOST" {
		t.Fatalf("send under a stale generation = %v, want a LEASE_LOST stale-self refusal", err)
	}
	if n := delegated.Load(); n != 0 {
		t.Fatalf("delegate round trips = %d, want 0: the stale worker must refuse before any send", n)
	}
}
