package halgw

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestMinQuarantineWindowFloor(t *testing.T) {
	if MinQuarantineWindow != 5000*time.Millisecond {
		t.Fatalf("MinQuarantineWindow = %v, want 5000ms (G3 floor)", MinQuarantineWindow)
	}
}

// G1 — the L4 scenario (a): the legacy renderer lazily clears its holder when
// the lease elapses, and the mediating gateway must recheck the epoch /
// generation before treating the surface as reusable.
func TestG1RendererExpiryReuseRequiresGenerationRecheck(t *testing.T) {
	t0 := nowFixture
	// The renderer lease merely elapsed: this is NOT evidence of release.
	expired := RendererLease{Holder: "hub-old", ExpiresAt: t0.Add(-1 * time.Millisecond)}

	// A stranger whose grant is pinned to the pre-rotation generation (g1)
	// while the object has rotated to g7 must be refused even though the
	// renderer has expired (fixture stale-generation reuse negative).
	got := CheckRendererExpiryReuse(t0, expired, "mock-g1", "g7", false)
	if got.Allow || got.Reason != "stale-generation-reuse-refused" {
		t.Fatalf("stranger reuse = %+v, want stale-generation refusal", got)
	}

	// A live current-generation grant passes the G1 recheck (but G3 still
	// requires observed-stop admission before the replacement actually binds).
	got = CheckRendererExpiryReuse(t0, expired, "g7", "g7", true)
	if !got.Allow {
		t.Fatalf("current-generation holder reuse = %+v, want allow", got)
	}

	// Holder lease still live: no reuse at all.
	live := RendererLease{Holder: "hub-old", ExpiresAt: t0.Add(time.Minute)}
	got = CheckRendererExpiryReuse(t0, live, "g7", "g7", true)
	if got.Allow || got.Reason != "holder-lease-still-live" {
		t.Fatalf("live-holder reuse = %+v, want refusal", got)
	}

	// No observed generation to recheck against: refuse.
	got = CheckRendererExpiryReuse(t0, expired, "g7", "", true)
	if got.Allow || got.Reason != "no-observed-generation" {
		t.Fatalf("no-generation reuse = %+v, want refusal", got)
	}
}

// G2 — the ensemble steal predicate: steal only after verified staleness
// (holder unreachable AND lease expired AND no current grant); auto-steal is
// disabled during quiescence windows (the adapter never sends lease.steal).
func TestG2StaleForStealRequiresVerifiedStaleness(t *testing.T) {
	if ok, why := StaleForSteal(StealProbe{}); ok || why != "lease-not-expired" {
		t.Fatalf("empty probe = %v/%q, want refusal", ok, why)
	}
	cases := []struct {
		name string
		p    StealProbe
		want bool
		why  string
	}{
		{"verified staleness admits", StealProbe{LeaseExpired: true}, true, ""},
		{"holder reachable refuses", StealProbe{HolderReachable: true, LeaseExpired: true}, false, "holder-reachable"},
		{"lease not expired refuses", StealProbe{HolderReachable: false, LeaseExpired: false}, false, "lease-not-expired"},
		{"current grant live refuses", StealProbe{LeaseExpired: true, CurrentGrantLive: true}, false, "current-grant-live"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ok, why := StaleForSteal(tc.p)
			if ok != tc.want || why != tc.why {
				t.Fatalf("StaleForSteal(%+v) = %v/%q, want %v/%q", tc.p, ok, why, tc.want, tc.why)
			}
		})
	}
}

// G3 — quarantine window measured from the receipt, floored at 5000 ms;
// admission only on observed stopped/released state, never on renderer expiry.
func TestG3QuarantineWindowAndObservedStopAdmission(t *testing.T) {
	clock := nowFixture
	observed := map[string]bool{}
	guard := newSurfaceGuard(100*time.Millisecond, func() time.Time { return clock },
		func(ep string) bool { return observed[ep] })

	if guard.window != MinQuarantineWindow {
		t.Fatalf("window = %v, want the 5000ms floor even when configured smaller", guard.window)
	}
	ep := "hal://fleet/ipad-b/render"

	// Never quarantined: freely admitted.
	if ok, why := guard.Admit(ep, clock); !ok {
		t.Fatalf("unquarantined endpoint refused: %s", why)
	}

	receiptAt := clock
	guard.Quarantine(ep, "uncertain stop", receiptAt)

	// Inside the window admission is refused even with observed-stop evidence.
	observed[ep] = true
	clock = receiptAt.Add(MinQuarantineWindow - time.Millisecond)
	if ok, _ := guard.Admit(ep, clock); ok {
		t.Fatal("admitted inside the quarantine window")
	}

	// Window elapsed but no observed stopped/released state: refuse — a
	// renderer whose lease merely elapsed (or a reply that was merely lost)
	// never admits a replacement on its own.
	clock = receiptAt.Add(MinQuarantineWindow)
	observed[ep] = false
	if ok, why := guard.Admit(ep, clock); ok {
		t.Fatal("admitted on window alone without observed stop")
	} else if !strings.Contains(why, "no observed stopped/released evidence") {
		t.Fatalf("refusal = %q", why)
	}

	// Observed stopped/released evidence after the window: admitted once, and
	// the quarantine clears.
	observed[ep] = true
	if ok, why := guard.Admit(ep, clock); !ok {
		t.Fatalf("observed-stop admission refused: %s", why)
	}
	if ok, _ := guard.Admit(ep, clock); !ok {
		t.Fatal("the cleared surface is not freely admitted again")
	}

	// A configured window above the floor is honoured from the receipt.
	guard = newSurfaceGuard(10*time.Second, func() time.Time { return clock },
		func(string) bool { return true })
	guard.Quarantine(ep, "test", receiptAt)
	if ok, _ := guard.Admit(ep, receiptAt.Add(6*time.Second)); ok {
		t.Fatal("admitted 6s into a 10s quarantine window")
	}
	if ok, _ := guard.Admit(ep, receiptAt.Add(10*time.Second)); !ok {
		t.Fatal("a 10s quarantine window never lifted")
	}
}

// G4 — observation evidence rules (receipts.json reason codes).
func TestG4ObservationEvidenceRules(t *testing.T) {
	if err := ValidateObservation("observed", "transport_ack", "prov"); !errors.Is(err, ErrTransportAckObservation) {
		t.Fatalf("transport ack observation err = %v", err)
	}
	if err := ValidateObservation("observed", "screen-capture-observer", ""); !errors.Is(err, ErrObservationNoProvenance) {
		t.Fatalf("missing provenance err = %v", err)
	}
	if err := ValidateObservation("observed", "screen-capture-observer", "cap://obs/1"); err != nil {
		t.Fatalf("valid observation refused: %v", err)
	}
	// Missing evidence is unknown, not an upgrade.
	if err := ValidateObservation("unknown", "transport_ack", ""); err != nil {
		t.Fatalf("unknown status refused: %v", err)
	}

	// The 60 s renderer TTL is never a revocation-stop profile (G4).
	if err := ValidStopEvidence(StopEvidence{TTLExpiredOnly: true}); !errors.Is(err, ErrTTLNotStopProfile) {
		t.Fatalf("TTL-as-stop err = %v, want ErrTTLNotStopProfile", err)
	}
	if err := ValidStopEvidence(StopEvidence{ObservedStopped: true, Method: "screen-capture-observer", Provenance: "cap://obs/1"}); err != nil {
		t.Fatalf("valid stop evidence refused: %v", err)
	}
	if err := ValidStopEvidence(StopEvidence{ObservedStopped: false, Method: "screen-capture-observer", Provenance: "cap://obs/1"}); !errors.Is(err, ErrInvalidObservation) {
		t.Fatalf("stop evidence without a stop observation err = %v", err)
	}
}
