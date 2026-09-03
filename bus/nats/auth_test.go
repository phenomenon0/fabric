package nats_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"

	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/enroll"
)

// writeCreds mints a user and writes its .creds file under dir, returning the
// file path (natsgo.UserCredentials reads a file, which is what the fabric's
// own bus.Config.Creds does too).
func writeCreds(t *testing.T, c *enroll.Creds) string {
	t.Helper()
	b, err := c.File()
	if err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), c.Name+".creds")
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestEmbedAuthRefusesAnonymousAndServesCreds is §A.4/A.6's embed unit test:
// an embedded server started with ServerAuth set runs operator-trusted — an
// anonymous dial is refused, a connection with a minted user's creds is
// accepted (and can drive the JetStream the bus needs for its buckets), and a
// nil ServerAuth keeps the no-auth server of every other test.
func TestEmbedAuthRefusesAnonymousAndServesCreds(t *testing.T) {
	a, err := enroll.NewAuthority()
	if err != nil {
		t.Fatal(err)
	}
	coord := writeCreds(t, mustMint(t, a, "fabricd", enroll.CoordinatorPermissions("home")))

	ctx := t.Context()
	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
		Creds: coord, ServerAuth: a.ServerAuth(),
	})
	if err != nil {
		t.Fatalf("open with the coordinator's creds on an auth-enabled server: %v", err)
	}
	t.Cleanup(func() { b.Close() })

	// Anonymous: refused by the trusted-operator server.
	if _, err := natsgo.Connect(b.URL(), natsgo.Timeout(2*time.Second)); err == nil {
		t.Fatal("an anonymous dial succeeded on an auth-enabled server")
	}

	// A minted worker's creds: accepted.
	w := mustMint(t, a, "A", enroll.WorkerPermissions("home", "nA", "A"))
	nc, err := natsgo.Connect(b.URL(), natsgo.UserCredentials(writeCreds(t, w)))
	if err != nil {
		t.Fatalf("dial with minted worker creds: %v", err)
	}
	t.Cleanup(nc.Close)
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
}

// TestEmbedAuthEnforcesPerWorkerLanes is the server half of the §A.6 gate:
// with an auth-enabled server, a foreign enrolled worker's credential cannot
// subscribe another worker's assign lane nor publish a forged Complete on
// that worker's per-worker op lane — the server refuses both before the
// coordinator ever sees the message. A worker minted with the pre-§9.4
// "any lane" permission (the negative control) CAN publish the forged lane:
// the per-worker permission is what stops it, not the store fence.
func TestEmbedAuthEnforcesPerWorkerLanes(t *testing.T) {
	a, err := enroll.NewAuthority()
	if err != nil {
		t.Fatal(err)
	}
	coord := writeCreds(t, mustMint(t, a, "fabricd", enroll.CoordinatorPermissions("home")))
	b, err := natsbus.Open(t.Context(), natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
		Creds: coord, ServerAuth: a.ServerAuth(),
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { b.Close() })
	url := b.URL()

	// B, minted with B's own per-worker lanes.
	viol := make(chan error, 8)
	ncB, err := natsgo.Connect(url,
		natsgo.UserCredentials(writeCreds(t, mustMint(t, a, "B", enroll.WorkerPermissions("home", "nB", "B")))),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, e error) { viol <- e }),
	)
	if err != nil {
		t.Fatalf("dial B: %v", err)
	}
	t.Cleanup(ncB.Close)

	// 1. B cannot subscribe A's assign lane.
	if _, err := ncB.Subscribe("fabric.home.task.assign.A", func(*natsgo.Msg) {}); err != nil {
		t.Fatal(err)
	}
	if err := ncB.Flush(); err != nil {
		t.Fatal(err)
	}
	expectViolation(t, viol, "subscribe")

	// 2. B cannot publish a forged Complete on A's per-worker lane.
	if err := ncB.Publish("fabric.home.task.complete.A", []byte(`forged`)); err != nil {
		t.Fatal(err)
	}
	if err := ncB.Flush(); err != nil {
		t.Fatal(err)
	}
	expectViolation(t, viol, "publish")

	// Sanity: B's OWN lanes are fine — no violation for its own lane.
	if err := ncB.Publish("fabric.home.task.complete.B", []byte(`mine`)); err != nil {
		t.Fatal(err)
	}
	if err := ncB.Flush(); err != nil {
		t.Fatal(err)
	}
	assertQuiet(t, viol, "B's own lane must not raise a violation")

	// Negative control: B2 minted with the any-lane shape (per-worker publish
	// permission removed) CAN publish the forged lane — the server allows it.
	viol2 := make(chan error, 8)
	ncB2, err := natsgo.Connect(url,
		natsgo.UserCredentials(writeCreds(t, mustMint(t, a, "B2", enroll.WorkerPermissionsAnyLane("home", "nB2", "B2")))),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, e error) { viol2 <- e }),
	)
	if err != nil {
		t.Fatalf("dial B2: %v", err)
	}
	t.Cleanup(ncB2.Close)
	if err := ncB2.Publish("fabric.home.task.complete.A", []byte(`forged`)); err != nil {
		t.Fatal(err)
	}
	if err := ncB2.Flush(); err != nil {
		t.Fatal(err)
	}
	assertQuiet(t, viol2, "any-lane creds must be allowed to publish the forged lane "+
		"(the gate's negative control: without the per-worker permission the forge lands)")
}

func mustMint(t *testing.T, a *enroll.Authority, name string, p enroll.Permissions) *enroll.Creds {
	t.Helper()
	c, err := a.MintUser(name, p)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// expectViolation waits for the server's async permission-violation error on
// viol. The violation is delivered after the flush that sent the offending
// SUB/PUB, so the wait is short; the cap is a deadlock bound.
func expectViolation(t *testing.T, viol <-chan error, what string) {
	t.Helper()
	select {
	case err := <-viol:
		if !strings.Contains(strings.ToLower(err.Error()), "permissions") {
			t.Fatalf("%s violation = %v, want a permissions error", what, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("no violation reported for the foreign %s", what)
	}
}

// assertQuiet asserts no violation arrived within a short window.
func assertQuiet(t *testing.T, viol <-chan error, what string) {
	t.Helper()
	select {
	case err := <-viol:
		t.Fatalf("%s: unexpected violation %v", what, err)
	case <-time.After(300 * time.Millisecond):
	}
}
