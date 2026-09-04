// Package probe is BLUEPRINT §15's smoke adapter: `probe.echo`, the one
// capability every node in the fabric can serve.
//
// It is permanent, not a test fixture. A heterogeneous fleet — a 3090 behind
// llama-swap, an M3 Ultra behind mlx, a Pi 4 on the end of a USB gadget link,
// a headless x86 box on the tailnet — shares no capability at all beyond
// having a CPU, so without one common name there is no way to ask the whole
// fleet a question: whether §8 still spreads work across all of it, what a
// round trip to each node costs, or whether a node that came back after a kill
// is placeable again. Every one of those is answered by work that occupies a
// reservation for a known time and says which machine ran it, which is exactly
// what this is and all that it is.
//
// It is deliberately the *cheap* answer: one capability, no ticker, no probe
// of anything, nothing to be stale. Exactly one advertised attribute, `node`,
// so a submit can be aimed at a specific machine through §8's own filter
// (fabric.Attr("node", …)) rather than through a second addressing scheme;
// capability identity still contains no host (Invariant VI), because the
// identity is the name and the node is an attribute of the instance. The arch
// is on the *reply* and not on the advert: nothing filters or scores on it, so
// on the advert it would ride every worker's 5 s heartbeat to be read nowhere,
// while on the reply it is the executing machine's own statement of what it is.
package probe

import (
	"context"
	"runtime"
	"time"

	"github.com/phenomenon0/fabric"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// callTimeout is the advertised ceiling on one probe. Generous because
// sleep_ms is the caller's, and a probe that outlives its own advertised
// timeout would be reported as a wedged worker rather than as a caller asking
// for more than the capability offers.
const callTimeout = 2 * time.Minute

// cpuMilli is what one probe reserves. A whole core rather than a token
// amount: the reservation is the only thing this adapter contributes to §8.3's
// ledger, so it is what bounds concurrency on a small node — a Pi 4 advertising
// cpu_milli 4000 runs four probes at once and refuses the fifth, which is the
// property a spread test can actually check.
const cpuMilli = 1000

// Register advertises `probe.echo` on this node.
//
// The node name is read from the worker's own advert rather than taken as a
// parameter: §6 already decided what this node calls itself, and a second
// spelling on the command line is a second answer to "which machine ran this"
// — the one question the reply exists to answer.
// Cap is the one name this adapter serves. It is a constant so BLUEPRINT
// §15's table can be checked against it (cmd/fabric-worker's drift test)
// rather than trusted.
const Cap = "probe.echo"

func Register(f *fabric.Fabric) error {
	node := f.Advert().GetNode()
	arch := runtime.GOOS + "/" + runtime.GOARCH
	return fabric.Provide(f, fabric.Capability{
		Name:  Cap,
		Attrs: map[string]string{"node": node},
		// One core, so a node's advertised cpu_milli is the number of probes it
		// can hold at once.
		Requires: fabric.Resources{"cpu_milli": cpuMilli},
		// Echoing bytes back has nothing to undo, so a lost lease may be
		// re-run: that is what makes this safe to use in the reap tests, where
		// the whole point is that an attempt is thrown away and redone.
		Idempotent: true,
		Risk:       fabric.RiskReadOnly,
		SideEffect: fabric.SideEffectNone,
		Timeout:    callTimeout,
		// Cost stays zero: §8.5 prices metered capabilities, and a sleep on
		// hardware the fabric already owns is free.
	}, func(ctx context.Context, in *fabricv0.ProbeRequest) (*fabricv0.ProbeReply, error) {
		started := time.Now()
		if d := time.Duration(in.GetSleepMs()) * time.Millisecond; d > 0 {
			t := time.NewTimer(d)
			defer t.Stop()
			select {
			case <-t.C:
			case <-ctx.Done():
				// A cancelled probe is a refusal, not a short answer. The
				// context is cancelled when the lease is lost (§8.3) or the
				// caller hung up, and returning the reply anyway would report
				// a full occupancy that never happened — the exact measurement
				// this capability exists to make.
				return nil, ctx.Err()
			}
		}
		return &fabricv0.ProbeReply{
			Text: in.GetText(), Node: node, Arch: arch,
			TookMs: uint32(time.Since(started).Milliseconds()),
		}, nil
	})
}
