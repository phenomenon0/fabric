package fabric_test

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/phenomenon0/fabric"
	"github.com/phenomenon0/fabric/internal/telemetry"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// §10 says the propagator injects into Envelope.Trace on send and extracts on
// receive, and §17 row 2b asks for it across the Tailscale link. The property
// that matters is that a task is ONE trace: the submitter's span context has to
// survive the ledger — Submit and the handler are a placement cycle and a
// network hop apart — so that the work a worker does is a child of the caller's
// span rather than a root of its own. A trace that restarts at the worker is
// worse than no trace: it looks complete, and the two halves of a slow task
// cannot be joined afterwards, which is exactly the question "per-node tok/s"
// is asked to answer.
//
// The assertion is the W3C traceparent, because that is the artefact a second
// implementation and every collector agree on: same trace id, and the
// submitter's span as the parent.
func TestATaskCarriesTheSubmittersTraceToTheHandler(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := open(t)

	got := make(chan string, 1)
	err := fabric.Provide(f, fabric.Capability{
		Name: "test.traced", Idempotent: true, Requires: fabric.Resources{"cpu_milli": 1000},
	}, func(hctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		got <- telemetry.Inject(hctx)["traceparent"]
		return in, nil
	})
	if err != nil {
		t.Fatalf("provide: %v", err)
	}

	// A sampled span context with fixed ids, so the traceparent is a constant
	// this test can compare rather than something it has to parse back.
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10},
		SpanID:     trace.SpanID{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18},
		TraceFlags: trace.FlagsSampled,
	})
	traced := trace.ContextWithSpanContext(ctx, sc)
	want := telemetry.Inject(traced)["traceparent"]
	if want == "" {
		t.Fatal("the propagator injected no traceparent for a valid sampled span context")
	}

	id, err := fabric.Submit(traced, f, "test.traced", &fabricv0.Envelope{Id: "traced"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if _, err := fabric.Await[*fabricv0.Envelope](ctx, f, id); err != nil {
		t.Fatalf("await: %v", err)
	}
	select {
	case have := <-got:
		if have != want {
			t.Errorf("the handler ran under traceparent %q, want the submitter's %q: the task is two "+
				"traces, so nothing joins the time it spent queued to the time it spent generating",
				have, want)
		}
	case <-ctx.Done():
		t.Fatal("the handler never reported its traceparent")
	}
}

// The untraced submit is the common one, and it must not invent a trace: a
// worker that manufactured a span context would give every unrelated task the
// same parent, and the carrier is written into the ledger's trace_json on every
// row.
func TestAnUntracedSubmitCarriesNoTrace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := open(t)

	got := make(chan string, 1)
	err := fabric.Provide(f, fabric.Capability{
		Name: "test.untraced", Idempotent: true, Requires: fabric.Resources{"cpu_milli": 1000},
	}, func(hctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		got <- telemetry.Inject(hctx)["traceparent"]
		return in, nil
	})
	if err != nil {
		t.Fatalf("provide: %v", err)
	}
	id, err := fabric.Submit(ctx, f, "test.untraced", &fabricv0.Envelope{Id: "plain"})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if _, err := fabric.Await[*fabricv0.Envelope](ctx, f, id); err != nil {
		t.Fatalf("await: %v", err)
	}
	select {
	case have := <-got:
		if have != "" {
			t.Errorf("an untraced submit reached the handler under traceparent %q", have)
		}
	case <-ctx.Done():
		t.Fatal("the handler never reported its traceparent")
	}
}

// The Command lane carries the trace too, and it is the lane where a broken
// propagator is hardest to notice: Do is synchronous, so the caller's span is
// still open while the handler runs and a trace that restarts at the worker
// still renders as a complete-looking pair of traces. §10 gives the envelope
// its own carrier for exactly this, and it is a separate code path from the
// task lane's — the task's trace is written into the ledger row at Submit
// (fabric.go), the Command's onto the envelope at send (objects.go), and
// neither one exercises the other.
func TestACommandCarriesTheCallersTraceToTheHandler(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	f := open(t)

	got := make(chan string, 1)
	err := fabric.Provide(f, fabric.Capability{
		Name: "test.tracedcmd", Idempotent: true, Requires: fabric.Resources{"cpu_milli": 1000},
	}, func(hctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		got <- telemetry.Inject(hctx)["traceparent"]
		return in, nil
	})
	if err != nil {
		t.Fatalf("provide: %v", err)
	}

	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f, 0x30},
		SpanID:     trace.SpanID{0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38},
		TraceFlags: trace.FlagsSampled,
	})
	traced := trace.ContextWithSpanContext(ctx, sc)
	want := telemetry.Inject(traced)["traceparent"]
	if want == "" {
		t.Fatal("the propagator injected no traceparent for a valid sampled span context")
	}

	if _, err := fabric.Do[*fabricv0.Envelope](traced, f, "test.tracedcmd",
		&fabricv0.Envelope{Id: "cmd"}); err != nil {
		t.Fatalf("do: %v", err)
	}
	select {
	case have := <-got:
		if have != want {
			t.Errorf("the command handler ran under traceparent %q, want the caller's %q: the call "+
				"is two traces, so the time spent on the wire cannot be joined to the time spent working",
				have, want)
		}
	case <-ctx.Done():
		t.Fatal("the handler never reported its traceparent")
	}
}
