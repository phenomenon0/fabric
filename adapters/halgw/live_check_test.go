//go:build live

package halgw

import (
	"context"
	"testing"

	"github.com/phenomenon0/fabric"
)

// TestLiveFleet runs against the halgw actually listening on this host. It is
// behind the `live` tag for the same reason live/ is: it needs a fielded
// gateway, and on a laptop with no fleet it would be a permanent red.
//
// It asserts the SHAPE, not the fleet: which pads are reachable is a fact about
// the network today (they are on 10.0.40.0/24 behind an unrestored route), and
// a test that demanded a reachable pad would be asserting the routing gap is
// closed rather than that this package reads halgw correctly.
func TestLiveFleet(t *testing.T) {
	f := openFabric(t)
	a, err := newAdapter(f, Config{Log: quiet()})
	if err != nil {
		t.Fatalf("newAdapter: %v", err)
	}
	if _, err := a.refresh(context.Background()); err != nil {
		t.Fatalf("GET /list: %v", err)
	}
	t.Logf("reachable endpoints: %d", len(a.eps))
	for _, e := range a.eps {
		t.Logf("  %s node=%s kind=%s service=%s", e.Name, e.Node, e.Kind, e.Service)
	}
	if err := a.provide(); err != nil && len(a.eps) > 0 {
		t.Fatalf("provide: %v", err)
	}
	for _, c := range f.Advert().GetCaps() {
		t.Logf("advert %s %v risk=%s side=%s", c.GetName(), c.GetAttrs(), c.GetRisk(), c.GetSideEffect())
	}
	// The one thing that must hold whatever the network is doing: a dangerous
	// verb is refused here, without a device, before anything is dispatched.
	if _, err := call(t, a, CapQuery, map[string]any{
		"endpoint": "hal://fleet/ipad-b/hal", "method": "system.reboot"}); err == nil {
		t.Fatal("live: device.query accepted system.reboot")
	}
	// And an unreachable pad names WHY, in §4.2's vocabulary rather than as a
	// bare socket error.
	_, err = call(t, a, CapQuery, map[string]any{
		"endpoint": "hal://fleet/ipad-b/hal", "method": "time.now"})
	var fe *fabric.Error
	if err != nil {
		if !asFabric(err, &fe) {
			t.Fatalf("live: %v is not a fabric.Error (Invariant VIII)", err)
		}
		t.Logf("time.now -> %s: %s", fe.Code, fe.Message)
	} else {
		t.Log("time.now succeeded: a pad is reachable")
	}
}
