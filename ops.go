package fabric

// Phase-8 operations seams (grand-plan §5 Phase 8): node drain and the
// coordinator-truthful status rows, exposed on the coordinator-owned Fabric
// surface. Everything here requires a Fabric bound to a coordinator (Open with
// Config.Store, or Attach over the coordinator's own store); the offline
// inspection reads in control.go stay store-only and deliberately cannot see
// coordinator memory.

import (
	"context"
	"time"

	"github.com/phenomenon0/fabric/sched"
)

// errNoCoordinator is what a Phase-8 operation returns when the Fabric has no
// coordinator bound (a worker-only process cannot drain a node it does not
// schedule).
type errNoCoordinator struct{}

func (errNoCoordinator) Error() string {
	return "fabric: this node has no coordinator (Config.Store is empty); node drain and ops status need the coordinator"
}

var noCoordinator errNoCoordinator

// DrainNode asks the coordinator to drain one node: stop admitting new work to
// it, allow bounded completion, close its bounded on-node sessions (releasing
// binding leases exactly once) once it holds nothing, and fence it until a
// fresh worker observation rejoins it. Idempotent.
func (f *Fabric) DrainNode(ctx context.Context, node string) (sched.NodeDrain, error) {
	if f == nil || f.coord == nil {
		return sched.NodeDrain{}, noCoordinator
	}
	return f.coord.DrainNode(f.now(), node)
}

// RejoinNode rejoins a drained node once a fresh worker observation exists (a
// non-draining boot id that was not draining when the node was drained). It is
// the operator's explicit re-admission call; drainStep also rejoins
// automatically when the fresh worker is observed.
func (f *Fabric) RejoinNode(node string) (sched.NodeDrain, error) {
	if f == nil || f.coord == nil {
		return sched.NodeDrain{}, noCoordinator
	}
	return f.coord.RejoinNode(f.now(), node)
}

// OpsStatus is the Phase-8 status snapshot the coordinator can truthfully
// report: drains, active on-node sessions, stopped writes, dependency waits and
// occupancy uncertainty. Adapter-owned rows (device generations, action
// receipts, stream/recording sessions) are deliberately absent.
func (f *Fabric) OpsStatus() (sched.OpsStatus, error) {
	if f == nil || f.coord == nil {
		return sched.OpsStatus{}, noCoordinator
	}
	return f.coord.Ops(f.now())
}

// now is Fabric's clock; a nil Now defaults to time.Now in Open/Attach.
func (f *Fabric) now() time.Time {
	if f != nil && f.cfg.Now != nil {
		return f.cfg.Now()
	}
	return time.Now()
}
