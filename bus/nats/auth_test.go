package nats_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	jwt "github.com/nats-io/jwt/v2"
	natsgo "github.com/nats-io/nats.go"

	"github.com/phenomenon0/fabric/bus"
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

	// Publish-only means publish-only. If B can also subscribe its own op lane,
	// it can race the coordinator's queue subscriber and forge the first reply to
	// START, RENEW or COMPLETE; the coordinator's body/subject identity check
	// cannot distinguish that self-reply from a legitimate request path.
	for _, op := range []string{"start", "renew", "progress", "complete", "runappend", "runread", "block"} {
		if _, err := ncB.Subscribe(bus.SubjTaskOp("home", op, "B"), func(*natsgo.Msg) {}); err != nil {
			t.Fatal(err)
		}
		if err := ncB.Flush(); err != nil {
			t.Fatal(err)
		}
		expectViolation(t, viol, "subscribe own "+op+" request lane")
	}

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

// TestWorkerCredentialsArePrivateBySubject proves the two easy-to-miss
// authority boundaries in a real NATS server: a worker has only the command
// capability it was enrolled for, and request replies use the server's
// response permission rather than a shared inbox publish/subscribe wildcard.
func TestWorkerCredentialsArePrivateBySubject(t *testing.T) {
	a, err := enroll.NewAuthority()
	if err != nil {
		t.Fatal(err)
	}
	coordCred := mustMint(t, a, "coordinator", enroll.CoordinatorPermissions("home"))
	b, err := natsbus.Open(t.Context(), natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
		Creds: writeCreds(t, coordCred), ServerAuth: a.ServerAuth(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })

	workerCred := mustMint(t, a, "workerA", enroll.WorkerPermissions("home", "nodeA", "workerA", "probe.echo"))
	viol := make(chan error, 16)
	nc, err := natsgo.Connect(b.URL(),
		natsgo.UserCredentials(writeCreds(t, workerCred)),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, e error) { viol <- e }),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	if _, err := nc.Subscribe("fabric.home.cmd.probe.echo", func(m *natsgo.Msg) { _ = m.Respond([]byte("ok")) }); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	assertQuiet(t, viol, "enrolled capability subscription")

	// This connection uses the exact inbox prefix included in its user JWT.
	// Its request gets a response despite the worker having no _INBOX publish
	// permission, which is NATS' one-shot response grant doing its job.
	coord, err := natsgo.Connect(b.URL(),
		natsgo.UserCredentials(writeCreds(t, coordCred)),
		natsgo.CustomInboxPrefix(inboxPrefix(t, coordCred)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(coord.Close)
	msg, err := coord.Request("fabric.home.cmd.probe.echo", nil, 2*time.Second)
	if err != nil || string(msg.Data) != "ok" {
		t.Fatalf("per-user response = %q, %v; want ok", msg.Data, err)
	}

	for _, subject := range []string{
		"fabric.home.cmd.secret.read",
		"fabric.home.cmd.>",
		inboxPrefix(t, coordCred) + ".>",
		"_INBOX.>",
	} {
		if _, err := nc.Subscribe(subject, func(*natsgo.Msg) {}); err != nil {
			t.Fatal(err)
		}
		if err := nc.Flush(); err != nil {
			t.Fatal(err)
		}
		expectViolation(t, viol, "foreign command or inbox subscribe")
	}

	// A response grant does not make a worker a publisher into arbitrary
	// reply subjects, even another enrolled user's private tree.
	if err := nc.Publish(inboxPrefix(t, coordCred)+".forged", []byte("forged")); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	expectViolation(t, viol, "forged reply publish")

	// These are the bounded JetStream paths a worker is allowed to use. A
	// malformed consumer request may be rejected by JetStream, but it must not
	// be rejected by NATS authorization; the ACK lane is likewise publishable.
	for _, subject := range []string{
		"$JS.ACK.KV_FABRIC_CELLS.watch.1.1.1.1.1",
		"$JS.API.CONSUMER.CREATE.KV_FABRIC_CELLS.watch.$KV.FABRIC_CELLS.fabric.home.cell.coord.home",
		"$JS.API.CONSUMER.CREATE.OBJ_FABRIC_OBJECTS.fetch.$O.FABRIC_OBJECTS.C.nuid",
	} {
		if err := nc.Publish(subject, []byte(`{}`)); err != nil {
			t.Fatal(err)
		}
		if err := nc.Flush(); err != nil {
			t.Fatal(err)
		}
		assertQuiet(t, viol, "allowed JetStream operation "+subject)
	}
	// What the deny-list shape forbids, and what it does not. "$JS.API.>" plus
	// enroll.denyJetStreamAdmin is deliberately not the narrowest grant that
	// boots a worker: an enumerated read allow-list is narrower, and it was
	// tried here. It boots a worker fine and then refuses the ack of a durable
	// consumer on a §11 stream, whose name is generated and so cannot appear in
	// any static list — the under-coverage §9.4 already shipped once.
	//
	// So the line drawn is by verb, not by stream: a worker cannot destroy or
	// redefine state, and can read and consume within the account. Reading
	// FABRIC_WORKERS is therefore reachable by an enrolled worker, and is
	// accepted: it holds the adverts every worker publishes to it anyway.
	// Integrity is the property this list defends, not confidentiality.
	for _, subject := range []string{
		"$JS.API.STREAM.DELETE.KV_FABRIC_CELLS",
		"$JS.API.STREAM.PURGE.KV_FABRIC_CELLS",
		"$JS.API.STREAM.PURGE.OBJ_FABRIC_OBJECTS",
		"$JS.API.STREAM.CREATE.KV_FABRIC_CELLS",
		"$JS.API.STREAM.UPDATE.OBJ_FABRIC_OBJECTS",
		"$JS.API.STREAM.MSG.DELETE.KV_FABRIC_CELLS",
		"$JS.API.ACCOUNT.PURGE.$G",
		"$KV.FABRIC_CELLS.fabric.home.coord.home",
		"$O.OTHER_BUCKET.C.chunk",
	} {
		if err := nc.Publish(subject, nil); err != nil {
			t.Fatal(err)
		}
		if err := nc.Flush(); err != nil {
			t.Fatal(err)
		}
		expectViolation(t, viol, "destructive/admin publish")
	}

	// Finally bind through the fabric transport, not just raw NATS. This
	// exercises the Stream.INFO, KV get/watch consumer, and object-store paths
	// a worker actually uses, on the credential it actually holds.
	workerBus, err := natsbus.Open(context.Background(), natsbus.Config{Cell: "home", URL: b.URL(), Creds: writeCreds(t, workerCred)})
	if err != nil {
		t.Fatalf("worker opens bounded JetStream resources: %v", err)
	}
	t.Cleanup(func() { workerBus.Close() })
	if _, err := workerBus.Get(context.Background(), "fabric.home.cell.coord.home"); err != nil && !strings.Contains(err.Error(), "key not found") {
		t.Fatalf("worker reads bounded cells KV: %v", err)
	}
	watch, err := workerBus.Watch("fabric.home.cell.", func(string, []byte, bool) {})
	if err != nil {
		t.Fatalf("worker watches bounded cells KV: %v", err)
	}
	t.Cleanup(func() { watch.Unsubscribe() })
	if err := workerBus.PutObject(context.Background(), "private-boundary-test", strings.NewReader("value")); err != nil {
		t.Fatalf("worker writes the fixed object store: %v", err)
	}
	r, err := workerBus.GetObject(context.Background(), "private-boundary-test")
	if err != nil {
		t.Fatalf("worker reads an object through the constrained chunk consumer: %v", err)
	}
	got, err := io.ReadAll(r)
	if closeErr := r.Close(); err == nil {
		err = closeErr
	}
	if err != nil || string(got) != "value" {
		t.Fatalf("worker object read = %q, %v; want value", got, err)
	}
}

func inboxPrefix(t *testing.T, c *enroll.Creds) string {
	t.Helper()
	uc, err := jwt.DecodeUserClaims(c.UserJWT)
	if err != nil {
		t.Fatal(err)
	}
	return "_INBOX." + uc.Subject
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

// TestWorkerCredsServeTheWholeWorkerPath is the assertion the §9.4 gate did not
// have and should have: a Bus opened with a *worker's* minted credentials
// against an auth-enabled server does everything a worker does, and nothing it
// does raises a permission violation.
//
// Connecting is not serving. Every other test here dials the server with a raw
// nats.Conn and asserts one subject at a time, which is a statement about the
// permission table; this opens the real Bus, which is a statement about the
// code. The distinction is not academic — `fabricd -auth` shipped with an
// enrollment that connected fine and could not subscribe to its own
// assignments, and no unit test could see it because none of them ran the
// worker's own startup path under the worker's own credentials.
//
// It is also what makes the deny list safe to tighten. An over-narrow deny is
// indistinguishable from a working one until a real worker takes the path that
// needs the verb, and every path below is one a worker takes on every boot:
// binding both KV buckets (Open), announcing (Announce), reading and watching
// the coordinator key (Get/Watch, §13's watchCoord), and §11's spill
// (PutObject/GetObject).
func TestWorkerCredsServeTheWholeWorkerPath(t *testing.T) {
	a, err := enroll.NewAuthority()
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	coord, err := natsbus.Open(ctx, natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
		Creds:      writeCreds(t, mustMint(t, a, "fabricd", enroll.CoordinatorPermissions("home"))),
		ServerAuth: a.ServerAuth(),
	})
	if err != nil {
		t.Fatalf("coordinator open: %v", err)
	}
	t.Cleanup(func() { coord.Close() })

	// The id a real enrollment mints for: node "nA", boot minted at startup,
	// credentials issued for the wildcard over the boot (§A.2.3).
	const node, worker = "nA", "nA.01K9ZQ2M3N4P5Q6R7S8T9V0W1X"
	wc := writeCreds(t, mustMint(t, a, node+".*", enroll.WorkerPermissions("home", node, node+".*")))

	// URL set, so this Bus has no embedded server: it takes every bind path a
	// worker takes, which is the half of bus/nats no other auth test reaches.
	w, err := natsbus.Open(ctx, natsbus.Config{Cell: "home", URL: coord.URL(), Creds: wc})
	if err != nil {
		t.Fatalf("a worker's own credentials cannot open the bus: %v", err)
	}
	t.Cleanup(func() { w.Close() })

	if err := w.Announce(ctx, bus.KeyWorker("home", worker), []byte("advert"), 15*time.Second); err != nil {
		t.Fatalf("announce under worker creds: %v", err)
	}
	if _, err := w.Get(ctx, bus.KeyCoord("home")); err != nil && !errors.Is(err, bus.ErrKeyNotFound) {
		t.Fatalf("reading the coordinator key under worker creds: %v", err)
	}
	sub, err := w.Watch(bus.KeyCells("home"), func(string, []byte, bool) {})
	if err != nil {
		t.Fatalf("watching FABRIC_CELLS under worker creds: %v", err)
	}
	t.Cleanup(func() { sub.Unsubscribe() })

	// §11's spill, both halves. This is the path that used to make every
	// worker a JetStream administrator: it called CreateOrUpdateObjectStore
	// unconditionally, so the bucket was created by whoever spilled first.
	if err := w.PutObject(ctx, "blob", strings.NewReader("payload")); err != nil {
		t.Fatalf("spilling under worker creds: %v", err)
	}
	rc, err := w.GetObject(ctx, "blob")
	if err != nil {
		t.Fatalf("reading a spill under worker creds: %v", err)
	}
	got, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "payload" {
		t.Fatalf("spilled payload came back %q", got)
	}
}

// TestWorkerCredsCannotAdministerJetStream is the other side of the same line:
// "$JS.API.>" is in a worker's publish allow list, and on its own that is
// account-wide JetStream administration — every principal is minted into one
// business account and nats-server authorizes the JetStream API purely by
// subject. Deleting or purging KV_FABRIC_CELLS erases the coordinator epoch
// counter, and §13's next holder then starts again at 1 while a partitioned
// worker still remembers 7: Invariant XV's fence stops being a fence.
//
// The read verb at the end is not a courtesy assertion. A deny list wide
// enough to also refuse it would take the fleet dark on the next boot, and
// that failure looks like nothing at all from here.
func TestWorkerCredsCannotAdministerJetStream(t *testing.T) {
	a, err := enroll.NewAuthority()
	if err != nil {
		t.Fatal(err)
	}
	b, err := natsbus.Open(t.Context(), natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
		Creds:      writeCreds(t, mustMint(t, a, "fabricd", enroll.CoordinatorPermissions("home"))),
		ServerAuth: a.ServerAuth(),
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { b.Close() })

	viol := make(chan error, 8)
	nc, err := natsgo.Connect(b.URL(),
		natsgo.UserCredentials(writeCreds(t, mustMint(t, a, "nA.*", enroll.WorkerPermissions("home", "nA", "nA.*")))),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, e error) { viol <- e }),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(nc.Close)

	for _, subject := range []string{
		"$JS.API.STREAM.DELETE.KV_FABRIC_CELLS",
		"$JS.API.STREAM.PURGE.KV_FABRIC_CELLS",
		"$JS.API.STREAM.UPDATE.KV_FABRIC_WORKERS",
	} {
		if err := nc.Publish(subject, nil); err != nil {
			t.Fatal(err)
		}
		if err := nc.Flush(); err != nil {
			t.Fatal(err)
		}
		expectViolation(t, viol, "worker publish to "+subject)
	}

	// Binding a bucket is STREAM.INFO, and it is what a worker's Open does
	// twice before it can serve anything.
	if err := nc.Publish("$JS.API.STREAM.INFO.KV_FABRIC_CELLS", nil); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	assertQuiet(t, viol, "a worker must still be able to bind the buckets fabricd made; "+
		"denying STREAM.INFO takes every worker in the fleet dark at startup")

	// And the ack of a durable frame. $JS.API.> does not cover this — NATS
	// matches one token at a time and ACK is not API — so it is its own allow
	// entry. Without it an AckExplicit consumer (§9.2's reliable lane) acks
	// into a refusal, nc.Publish returns nil anyway, and the lane stalls into
	// endless redelivery with nothing logged on the client at all.
	if err := nc.Publish("$JS.ACK.$G.abc.FABRIC_STREAM.c1.1.1.1.0.0", []byte("+ACK")); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	assertQuiet(t, viol, "a durable consumer's ack must not be a permission violation")
}
