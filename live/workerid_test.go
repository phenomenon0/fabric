// This file carries no `live` build tag, unlike every other file in this
// package. That is the point: workerNode is the one piece of the live suite
// that can be wrong without any hardware, and it was — three call sites matched
// worker ids against the pre-dot separator, so the helpers they guard returned
// nothing and the assertions built on them passed by finding no rows to
// disagree with. A tagged test would have gone on not running. `go test ./live`
// runs this one.
package live

import (
	"strings"
	"testing"
)

// workerNode is the node half of §5.2's worker id, "<node>.<boot_id>". It cuts
// at the LAST dot, not the first: a node name may itself hold dots — the
// default is os.Hostname, and this fleet's Mac answers "Depths-Mac-Studio.local"
// — while a boot id is a ULID, which never does. Splitting at the first dot
// would report that node as "Depths-Mac-Studio" and quietly make every
// per-node assertion in these tests about a machine that does not exist.
func workerNode(worker string) string {
	if i := strings.LastIndex(worker, "."); i >= 0 {
		return worker[:i]
	}
	return worker
}

// TestWorkerNodeNamesTheMachineAndOnlyIt is the guard on the identity every
// per-node assertion in this suite is asked in terms of: "did this lease come
// off the node I killed", "was this node ever offered that capability". Those
// questions are only as true as the mapping from a worker id back to its node,
// and a mapping that answers "no" to everything makes each of them pass by
// having nothing to judge — which is exactly how the suite sat green through
// the separator change while the two flagship kill-a-node tests could not have
// worked.
//
// Both directions are load-bearing and they fail opposite ways. Miss a
// machine's own worker and the assertions go vacuous. Claim another machine's
// and a lease reaped off the wrong node reads as correct.
func TestWorkerNodeNamesTheMachineAndOnlyIt(t *testing.T) {
	const boot = "01K9ZQ2M3N4P5Q6R7S8T9V0W1X" // a ULID: no dots, ever

	// A node whose name holds dots is not exotic here — os.Hostname on this
	// fleet's Mac answers this — and cutting at the first dot loses it.
	for _, node := range []string{"pi", "omen", "fedora-1", "Depths-Mac-Studio.local"} {
		if got := workerNode(node + "." + boot); got != node {
			t.Errorf("workerNode(%q) = %q, want %q: this node's own workers are invisible to every "+
				"per-node filter in the suite, so the assertions over them have nothing to fail on",
				node+"."+boot, got, node)
		}
	}

	// And it does not widen. "pi" and "pi.local" are two machines; a prefix
	// test — which is what all three call sites used to do — cannot tell them
	// apart, and a lease reaped off pi.local would read as one reaped off the
	// pi that was killed.
	if workerNode("pi.local."+boot) == "pi" {
		t.Error(`workerNode maps pi.local's worker onto node "pi": a lease taken from a machine that ` +
			`was never killed would pass the "every reap came off the killed node" assertion`)
	}
}
