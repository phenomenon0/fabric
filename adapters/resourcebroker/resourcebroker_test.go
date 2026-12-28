package resourcebroker

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

func open(t *testing.T) *fabric.Fabric {
	t.Helper()
	f, err := fabric.Open(context.Background(), fabric.Config{
		Node: "gpu-host", Resources: fabric.Resources{"cpu_milli": 1000},
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func call(t *testing.T, f *fabric.Fabric, in *fabricv0.ResourceRequest) *fabricv0.ResourceReply {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err := fabric.Do[*fabricv0.ResourceReply](ctx, f, Cap, in)
	if err != nil {
		t.Fatalf("host.resource %s: %v", in.GetOperation(), err)
	}
	return out
}

func TestCommandUsesOneBrokerForEveryOperation(t *testing.T) {
	f := open(t)
	b, err := New(Config{Devices: map[string]int64{"gpu0": 100}, DefaultTTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if err := Register(f, b); err != nil {
		t.Fatal(err)
	}

	snapshot := call(t, f, &fabricv0.ResourceRequest{Operation: fabricv0.ResourceOperation_RESOURCE_OPERATION_SNAPSHOT})
	if len(snapshot.GetDevices()) != 1 || snapshot.GetDevices()[0].GetCapacityBytes() != 100 {
		t.Fatalf("initial snapshot = %#v, want gpu0 capacity 100", snapshot)
	}

	first := call(t, f, &fabricv0.ResourceRequest{Operation: fabricv0.ResourceOperation_RESOURCE_OPERATION_ACQUIRE,
		Acquire: &fabricv0.ResourceAcquire{Id: "load-1", Device: "gpu0", Model: "model", Bytes: 60, TtlMs: -1}})
	if first.GetAcquisition() != "cold_pending" || first.GetLease().GetId() != "load-1" {
		t.Fatalf("first acquire = %#v", first)
	}
	call(t, f, &fabricv0.ResourceRequest{Operation: fabricv0.ResourceOperation_RESOURCE_OPERATION_PIN, LeaseId: "load-1"})
	call(t, f, &fabricv0.ResourceRequest{Operation: fabricv0.ResourceOperation_RESOURCE_OPERATION_TOUCH, LeaseId: "load-1", TtlMs: -1})
	call(t, f, &fabricv0.ResourceRequest{Operation: fabricv0.ResourceOperation_RESOURCE_OPERATION_UNPIN, LeaseId: "load-1"})

	call(t, f, &fabricv0.ResourceRequest{Operation: fabricv0.ResourceOperation_RESOURCE_OPERATION_RECONCILE,
		Reconcile: &fabricv0.ResourceReconcile{Device: "gpu0", Residents: []*fabricv0.ResourceResident{{Model: "model", Bytes: 60}}}})
	second := call(t, f, &fabricv0.ResourceRequest{Operation: fabricv0.ResourceOperation_RESOURCE_OPERATION_ACQUIRE,
		Acquire: &fabricv0.ResourceAcquire{Id: "load-2", Device: "gpu0", Model: "model", Bytes: 60, TtlMs: -1}})
	if second.GetAcquisition() != "adopted_resident" {
		t.Fatalf("second acquire = %#v, want adopted resident", second)
	}

	oom := call(t, f, &fabricv0.ResourceRequest{Operation: fabricv0.ResourceOperation_RESOURCE_OPERATION_REPORT_OOM, Device: "gpu0", Model: "model"})
	if got := oom.GetInvalidatedLeaseIds(); len(got) != 2 || got[0] != "load-1" || got[1] != "load-2" {
		t.Fatalf("report oom invalidated %v, want both leases", got)
	}
	after := call(t, f, &fabricv0.ResourceRequest{Operation: fabricv0.ResourceOperation_RESOURCE_OPERATION_SNAPSHOT})
	if got := after.GetDevices()[0].GetUsedBytes(); got != 0 {
		t.Fatalf("used bytes after OOM = %d, want 0", got)
	}

	// Release is intentionally idempotent so a loader can clean up after a
	// report_oom race without needing a second state query.
	call(t, f, &fabricv0.ResourceRequest{Operation: fabricv0.ResourceOperation_RESOURCE_OPERATION_RELEASE, LeaseId: "load-1"})
}

func TestNewRejectsMissingCapacityAndRegisterRejectsNilBroker(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("New accepted no devices")
	}
	if err := Register(open(t), nil); err == nil {
		t.Fatal("Register accepted a nil broker")
	}
}
