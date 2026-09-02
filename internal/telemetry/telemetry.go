// Package telemetry is §10's trace propagator, which §18 puts here: the W3C
// carrier is written into Envelope.Trace on send and read back out of it on
// receive, so a task submitted on omen and run on depths-mac is one trace and
// not two.
//
// It is the propagator and nothing else. §10 also asks for a span per handler
// (`tracer.Start(ctx, "fabric."+kind)`), and that is deliberately not here:
// without an exporter a span is a no-op object allocated per call, and the
// context this package carries is what a later SDK — or the caller's own,
// already installed one — needs in order to make those spans children of the
// submitter's rather than roots.
//
// ponytail: carrier only, no TracerProvider and no exporter setup. Add
// internal/telemetry.Setup when there is a collector to point it at; every
// span started after that is already correctly parented because of this file.
package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/propagation"
)

// prop is §10's composite, verbatim: traceparent/tracestate plus baggage. A
// package-level value rather than otel.GetTextMapPropagator() because the
// global is empty until somebody calls otel.SetTextMapPropagator, and a
// propagator that silently injects nothing is exactly the failure this file
// exists to make impossible.
var prop = propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})

// Inject is the carrier for ctx's span, or nil when the caller is not tracing.
// nil rather than an empty map so the ledger's trace_json stays '{}' for the
// overwhelmingly common untraced submit.
func Inject(ctx context.Context) map[string]string {
	c := propagation.MapCarrier{}
	prop.Inject(ctx, c)
	if len(c) == 0 {
		return nil
	}
	return c
}

// Extract puts the sender's span context back on ctx, so the work a worker
// does under it belongs to the caller's trace.
func Extract(ctx context.Context, carrier map[string]string) context.Context {
	if len(carrier) == 0 {
		return ctx
	}
	return prop.Extract(ctx, propagation.MapCarrier(carrier))
}
