package sched_test

// Wave-7 advert generation into assign: the coordinator's Assign must carry
// the advert generation (the chosen worker advert's boot id) that placement
// granted against, so the worker can recheck its own current generation at
// the send boundary.

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// TestAssignCarriesTheAdvertGenerationChosenAtPlacement: capture the Assign a
// real coordinator sends for a placed job and assert its worker_generation is
// the boot id of the advert placement matched (fx workers serve under
// BootID "boot").
func TestAssignCarriesTheAdvertGenerationChosenAtPlacement(t *testing.T) {
	f := newFx(t)
	a := f.addWorker("A", oneCPU, nil, true, false)

	captured := make(chan *fabricv0.Assign, 4)
	if _, err := f.bus.Subscribe(bus.SubjAssign("home", a.id), "capture", func(m bus.Msg) {
		var as fabricv0.Assign
		if err := proto.Unmarshal(m.Data, &as); err == nil {
			select {
			case captured <- &as:
			default:
			}
		}
	}); err != nil {
		t.Fatalf("capture subscribe: %v", err)
	}

	f.submit("gen-carry", true, 3)
	f.cycle()

	// The Assign is delivered synchronously on the in-process bus during the
	// cycle, so the capture is already buffered when CycleNow returns.
	deadline := time.After(5 * time.Second)
	for {
		select {
		case as := <-captured:
			if as.GetWorkerGeneration() != "boot" {
				t.Fatalf("assign worker_generation = %q, want the advert boot id \"boot\"", as.GetWorkerGeneration())
			}
			return
		case <-deadline:
			t.Fatal("no Assign was captured for the placed job")
		}
	}
}
