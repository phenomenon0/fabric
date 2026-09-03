package bus_test

import (
	"strings"
	"testing"

	"github.com/phenomenon0/fabric/bus"
)

// Node and cell names are minted by an operator (-node defaults to os.Hostname,
// -cell to "home") and land inside subjects this package builds by
// concatenation, so what CheckToken refuses has to be exactly the set that
// changes who receives a message — no more and no less.
//
// No more, because the two rejected-for-safety names of the previous round were
// real machines: this fleet's Mac answers `hostname` with
// "Depths-Mac-Studio.local", so refusing a dot made `fabric-worker` with no
// -node a startup error on a node that had worked. A dot only adds a subject
// token, and both ends of every subject carrying these names build the
// identical literal, so an extra token matches an extra token.
//
// No less, because a wildcard does not: `-node '*'` subscribes
// fabric.home.at.*.cmd.<cap> and answers other nodes' pinned Do — the fan-out
// fabric.Prefer exists to prevent, and silent, since the caller still gets a
// plausible reply. In the cell token it is worse: §13's cell is the isolation
// boundary, and `-cell '*'` serves every cell's commands.
func TestCheckTokenRefusesOnlyTheNamesThatChangeWhoIsSubscribed(t *testing.T) {
	for _, c := range []struct {
		name string
		bad  bool
	}{
		{name: "omen"}, {name: "depths-mac"}, {name: "fedora-1"}, {name: "pi_4"},
		// A real node's real hostname, and the -node default there.
		{name: "Depths-Mac-Studio.local"},
		{name: "home"},
		{name: "", bad: true},
		{name: "*", bad: true},
		{name: ">", bad: true},
		{name: "two words", bad: true},
		// An empty subject token: NATS refuses the subscription, a long way
		// from the flag that caused it.
		{name: "a.", bad: true},
		{name: ".a", bad: true},
		{name: "a..b", bad: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := bus.CheckToken("-node", c.name)
			if c.bad && err == nil {
				t.Fatalf("CheckToken(%q) = nil; that name is a wildcard or an empty token in "+
					"fabric.<cell>.at.<node>.cmd.<cap>, so this worker would be handed messages "+
					"addressed to another name", c.name)
			}
			if !c.bad && err != nil {
				t.Fatalf("CheckToken(%q) = %v; that is a legal name on this fleet, and refusing it "+
					"makes a working node a startup error", c.name, err)
			}
			// The name is in the message either way: the operator's fix is to
			// change it, and an error that does not quote it names nothing.
			if err != nil && c.name != "" && !strings.Contains(err.Error(), c.name) {
				t.Errorf("CheckToken(%q) = %v, which does not quote the name that has to change", c.name, err)
			}
		})
	}
}
