package fabric

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/object"
	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// openSpill is openInternal with a CAS of its own, so the objects a test writes
// cannot be answered out of another test's directory.
func openSpill(t *testing.T) *Fabric { return openSpillOn(t, nil) }

// openSpillOn is the same fabric on a named bus, for the tests whose subject is
// what the transport does with a spilled payload.
func openSpillOn(t *testing.T, b bus.Bus) *Fabric {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	dir := t.TempDir()
	f, err := Open(ctx, Config{
		Node:      "omen",
		Bus:       b,
		Store:     filepath.Join(dir, "fabric.db"),
		Objects:   filepath.Join(dir, "objects"),
		Resources: Resources{"cpu_milli": 4000},
		Log:       slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})),
	})
	if err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { f.Close(); cancel() })
	err = Provide(f, Capability{
		Name: "test.echo", Idempotent: true, Requires: Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		return in, nil
	})
	if err != nil {
		t.Fatalf("provide: %v", err)
	}
	return f
}

// TestABigInputNeverEntersTheCoordinator is §17 row 3's criterion, scaled from
// 4 GB to 4 MiB so it runs in a test: the number that must not grow is the
// coordinator's, and a spill rule that stopped working would fail this while
// every functional test still passed.
//
// Both directions matter. A request that travelled inline would put the payload
// in the task row, and a *result* that travelled inline would put it there on
// the way back — Invariant III is about the ledger, and the ledger is written
// twice per task.
func TestABigInputNeverEntersTheCoordinator(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := openSpill(t)

	payload := bytes.Repeat([]byte("fabric objects "), 4<<20/15)
	if len(payload) <= object.MaxInline {
		t.Fatalf("the fixture is %d bytes; it has to exceed the 64 KiB spill threshold", len(payload))
	}
	before := f.coord.BytesIn()

	id, err := Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "big", Payload: payload})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	out, err := Await[*fabricv0.Envelope](ctx, f, id)
	if err != nil {
		t.Fatalf("await: %v", err)
	}
	if !bytes.Equal(out.GetPayload(), payload) {
		t.Fatalf("round trip returned %d bytes, want %d", len(out.GetPayload()), len(payload))
	}

	// The row is the coordinator's copy of the task. Both blobs have to be
	// references, and the references have to be addresses — a truncated or
	// empty ref would pass a "the row is small" check while losing the data.
	row, err := f.st.Get(string(id))
	if err != nil {
		t.Fatal(err)
	}
	if len(row.Request) != 0 || !object.Valid(row.RequestRef) {
		t.Errorf("row holds %d request bytes and ref %q; want 0 and an address",
			len(row.Request), row.RequestRef)
	}
	if len(row.Result) != 0 || !object.Valid(row.ResultRef) {
		t.Errorf("row holds %d result bytes and ref %q; want 0 and an address",
			len(row.Result), row.ResultRef)
	}

	if got := f.coord.BytesIn() - before; got >= object.MaxInline {
		t.Errorf("the coordinator accepted %d bytes for one 4 MiB task; §11 caps a task row at %d",
			got, object.MaxInline)
	}
}

// A Command has no task row at all, so the thing to prove is the other half of
// §11: the payload does not travel on the wire either.
//
// Over the embedded server, not inproc, and asserting the frame: a Command is
// published on FABRIC_CMD, which the coordinator never subscribes to and which
// never calls Ingest, so a BytesIn assertion here cannot fail under any
// implementation — this test used to pass with the spill rule disabled
// outright. NATS's default max_payload is 1 MiB, so an unspilled 4 MiB Do is
// undeliverable, and the envelope on the wire says in one field which of the
// two happened.
func TestABigCommandTravelsAsAReference(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	f := openSpillOn(t, b)

	// A second, plain subscriber on the command subject: core NATS delivers
	// the request to every subscriber and the worker's queue-group copy still
	// answers it, so this reads the wire without standing in the way of it.
	seen := make(chan *fabricv0.Envelope, 4)
	sub, err := b.Subscribe(bus.SubjCmd("home", "test.echo"), "", func(m bus.Msg) {
		var e fabricv0.Envelope
		if err := proto.Unmarshal(m.Data, &e); err == nil {
			select {
			case seen <- &e:
			default:
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()

	payload := bytes.Repeat([]byte("x"), 4<<20)
	out, err := Do[*fabricv0.Envelope](ctx, f, "test.echo", &fabricv0.Envelope{Id: "cmd", Payload: payload})
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if !bytes.Equal(out.GetPayload(), payload) {
		t.Fatalf("command returned %d bytes, want %d", len(out.GetPayload()), len(payload))
	}
	select {
	case e := <-seen:
		if len(e.GetPayload()) != 0 || !object.Valid(e.GetPayloadRef()) {
			t.Errorf("the command carried %d payload bytes and ref %q; §11 puts an address on the wire "+
				"and the bytes in the CAS", len(e.GetPayload()), e.GetPayloadRef())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("nothing was observed on the command subject")
	}
}

// The single-process fabric is the default (Invariant VII), and its bus is
// bus/inproc, whose object store is a map with no eviction. A spill that also
// pushed the payload there would write §17 row 3's 4 GB to disk and then pin a
// second 4 GB copy in the coordinator's own heap for a peer that cannot exist —
// with BytesIn reading clean the whole time, because the counter only sees what
// is left after the spill.
func TestASingleProcessSpillDoesNotCopyIntoTheBus(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := openSpill(t)
	b, ok := f.bus.(*inproc.Bus)
	if !ok {
		t.Fatalf("default bus = %T, want *inproc.Bus", f.bus)
	}

	payload := bytes.Repeat([]byte("in one process "), 4<<20/15)
	id, err := Submit(ctx, f, "test.echo", &fabricv0.Envelope{Id: "big", Payload: payload})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if _, err := Await[*fabricv0.Envelope](ctx, f, id); err != nil {
		t.Fatalf("await: %v", err)
	}
	row, err := f.st.Get(string(id))
	if err != nil {
		t.Fatal(err)
	}
	if !object.Valid(row.RequestRef) || !object.Valid(row.ResultRef) {
		t.Fatalf("row refs = %q / %q; the task did not spill, so this proves nothing",
			row.RequestRef, row.ResultRef)
	}
	for _, ref := range []string{row.RequestRef, row.ResultRef} {
		if _, err := b.GetObject(ctx, ref); !errors.Is(err, bus.ErrKeyNotFound) {
			t.Errorf("the in-process bus is holding %s (err = %v); that is a second full copy "+
				"of the payload in this process's heap, and nothing evicts it", ref, err)
		}
	}
	// The CAS still has it: the spill is what makes the row small, and the
	// bytes have to survive somewhere.
	if !f.obj.Has(row.RequestRef) {
		t.Error("the request is in neither the bus nor the CAS")
	}
}

// Put/Get are §4's object API. The reference is the whole contract — it is what
// a 4 GB input becomes on its way through the ledger — so a Get that returned
// the wrong bytes would be worse than one that failed.
func TestPutGetThroughTheFabric(t *testing.T) {
	ctx := t.Context()
	f := openSpill(t)

	body := bytes.Repeat([]byte("shard"), 100_000)
	ref, err := Put(ctx, f, bytes.NewReader(body), "fabric.v0.Envelope")
	if err != nil {
		t.Fatal(err)
	}
	if ref.Size != uint64(len(body)) || ref.Schema != "fabric.v0.Envelope" || !object.Valid(ref.Hash) {
		t.Fatalf("ref = %+v", ref)
	}
	rc, err := Get(ctx, f, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Fatal("Get returned different bytes than Put stored")
	}
}

// Invariant VIII on the object lane: every remote failure a caller sees is one
// of §4.2's thirteen codes. Get and Put used to hand back whatever the CAS
// returned — an os.ErrNotExist wrapper for an object no store has — so a caller
// branching on ErrNotFound or reading Retryable got nothing, on the one API
// §11 gives it for bulk data. The worker lane already coded these (§10's
// ObjectFetchError); the caller-facing one did not.
func TestObjectFailuresReachTheCallerCoded(t *testing.T) {
	ctx := t.Context()
	f := openSpill(t)

	missing := ObjectRef{Hash: object.Address([]byte("nobody put this")), Size: 15}
	_, err := Get(ctx, f, missing)
	var fe *Error
	if !errors.As(err, &fe) {
		t.Fatalf("Get of an unknown object = %v (%T), want a *fabric.Error", err, err)
	}
	if fe.Code != ErrNotFound.Code {
		t.Errorf("Get of an unknown object = %s, want %s", fe.Code, ErrNotFound.Code)
	}
	_, err = Get(ctx, f, ObjectRef{Hash: "../../not-an-object"})
	if !errors.As(err, &fe) || fe.Code != ErrSchemaMismatch.Code || fe.Retryable {
		t.Fatalf("Get of malformed ObjectRef = %#v, want non-retryable SCHEMA_MISMATCH", err)
	}
	if fe.Field != "hash" {
		t.Errorf("malformed ObjectRef field = %q, want hash", fe.Field)
	}

	// And the write half, which has the same problem: a CAS that cannot be
	// written to is a filesystem error on the path a task's 4 GB input takes.
	if _, err := Put(ctx, f, badReader{}, "fabric.v0.Envelope"); !errors.As(err, &fe) {
		t.Fatalf("Put over a failing reader = %v (%T), want a *fabric.Error", err, err)
	}
	if fe.Code == "" {
		t.Error("Put returned a *fabric.Error with no code, which matches none of the thirteen")
	}
}

type badReader struct{}

func (badReader) Read([]byte) (int, error) { return 0, errors.New("disk went away") }

// countingBus is the bus with a meter on the one operation that moves bulk
// data. Embedding keeps every other method — including bus.Limits — exactly the
// transport's own.
type countingBus struct {
	*natsbus.Bus
	puts atomic.Int64
}

func (c *countingBus) PutObject(ctx context.Context, name string, r io.Reader) error {
	c.puts.Add(1)
	return c.Bus.PutObject(ctx, name, r)
}

// TestABigInputCrossesNodesAsAReference is the same criterion with the two
// halves on different nodes and a real bus between them, which is the case §11
// was written for: the coordinator hands the worker 68 bytes, and the worker
// turns them into 4 MiB out of the JetStream object store on its own. Nothing
// in the one-process test can fail if the transfer half is missing, because
// there both Fabrics share a directory.
func TestABigInputCrossesNodesAsAReference(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	raw, err := natsbus.Open(ctx, natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	b := &countingBus{Bus: raw}
	quiet := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))

	coordDir, workerDir := t.TempDir(), t.TempDir()
	coord, err := Open(ctx, Config{
		Node: "omen", Bus: b, Store: filepath.Join(coordDir, "fabric.db"),
		Objects: filepath.Join(coordDir, "objects"), Log: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { coord.Close() })
	node, err := Open(ctx, Config{
		Node: "depths-mac", Bus: b, Objects: filepath.Join(workerDir, "objects"),
		Resources: Resources{"cpu_milli": 4000}, Log: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { node.Close() })
	if err := Provide(node, Capability{
		Name: "test.echo", Idempotent: true, Requires: Resources{"cpu_milli": 1000},
	}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
		return in, nil
	}); err != nil {
		t.Fatal(err)
	}

	payload := bytes.Repeat([]byte("across the wire "), 4<<20/16)
	before := coord.coord.BytesIn()

	// The advert reaches the coordinator through a KV watch, which is not
	// synchronous over NATS. Retrying the Submit is the honest wait: it is
	// exactly what a caller that raced a worker's first heartbeat would do.
	var id TaskID
	for deadline := time.Now().Add(20 * time.Second); ; {
		id, err = Submit(ctx, coord, "test.echo", &fabricv0.Envelope{Id: "big", Payload: payload})
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	out, err := Await[*fabricv0.Envelope](ctx, coord, id)
	if err != nil {
		t.Fatalf("await: %v", err)
	}
	if !bytes.Equal(out.GetPayload(), payload) {
		t.Fatalf("round trip returned %d bytes, want %d", len(out.GetPayload()), len(payload))
	}

	row, err := coord.st.Get(string(id))
	if err != nil {
		t.Fatal(err)
	}
	if !object.Valid(row.RequestRef) || !object.Valid(row.ResultRef) {
		t.Fatalf("row refs = %q / %q; want two addresses", row.RequestRef, row.ResultRef)
	}
	// The worker's own CAS holds the request: it was not handed the bytes, it
	// fetched them from FABRIC_OBJECTS and cached them (§11's "local CAS first,
	// then the bus").
	if !node.obj.Has(row.RequestRef) {
		t.Error("the worker never pulled the request object; the reference did not travel")
	}
	// Two uploads and no more: the coordinator spilling the request and the
	// worker spilling the result. A third is the worker pushing back the
	// object it had just downloaded, which doubles the transfer of every 4 GB
	// input on a cache miss and is invisible to every other assertion here.
	if got := b.puts.Load(); got != 2 {
		t.Errorf("%d objects were uploaded for one task; want 2 (one spilled request, one "+
			"spilled result) — a cache fill is not a publish", got)
	}
	if got := coord.coord.BytesIn() - before; got >= object.MaxInline {
		t.Errorf("the coordinator accepted %d bytes for a 4 MiB task across two nodes", got)
	}
}

// §8's locality term is why the CAS summary is on the advert at all, and the
// summary is why two frozen fingerprints were rotated (§21). None of that had a
// test that could fail: score_test builds an advert by hand, so the whole path
// from "this node has the blob" through the heartbeat to "the task goes there"
// was never exercised, and casBloom() returning nil would have cost nothing but
// every large input crossing the network on every call.
//
// The two nodes are the point. A 4 GB input already on depths-mac is 4 GB not
// moved; placed on omen it is 4 GB pulled out of the object store before the
// handler starts. That is the difference §17 row 3 is about, and it is entirely
// invisible to a correctness assertion.
func TestATaskGoesToTheNodeThatAlreadyHoldsItsInput(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	b, err := natsbus.Open(ctx, natsbus.Config{
		Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	quiet := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))

	// The blob is written into the second node's CAS before its fabric opens,
	// with no bus attached: nothing publishes it, so the only node that holds
	// it is the one whose directory it is in.
	coordDir, holderDir := t.TempDir(), t.TempDir()
	holderObjects := filepath.Join(holderDir, "objects")
	seed, err := object.Open(holderObjects, nil)
	if err != nil {
		t.Fatal(err)
	}
	addr, size, err := seed.PutBytes(ctx, bytes.Repeat([]byte("local bytes "), 1024))
	if err != nil {
		t.Fatal(err)
	}

	// Identical in every term §8 scores except the one under test: same
	// resources, same capability, same cost, neither preferred by scope.
	nodes := map[string]*Fabric{}
	cfgs := []Config{
		{Node: "omen", Bus: b, Store: filepath.Join(coordDir, "fabric.db"),
			Objects: filepath.Join(coordDir, "objects"), Resources: Resources{"cpu_milli": 4000}, Log: quiet},
		{Node: "depths-mac", Bus: b, Objects: holderObjects,
			Resources: Resources{"cpu_milli": 4000}, Log: quiet},
	}
	for _, cfg := range cfgs {
		f, err := Open(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		node := cfg.Node
		if err := Provide(f, Capability{
			Name: "test.transcribe", Idempotent: true, Requires: Resources{"cpu_milli": 1000},
		}, func(ctx context.Context, in *fabricv0.Envelope) (*fabricv0.Envelope, error) {
			return &fabricv0.Envelope{Id: node}, nil
		}); err != nil {
			t.Fatal(err)
		}
		nodes[node] = f
	}
	coord := nodes["omen"]

	// Wait for the input placement actually reads: both workers known, and the
	// holder's advert carrying a summary. Submitting before that is a test of
	// which heartbeat landed first.
	var ready bool
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); {
		ws, err := coord.st.Workers()
		if err != nil {
			t.Fatal(err)
		}
		var holder, all int
		for _, w := range ws {
			all++
			if w.Node == "depths-mac" && len(w.Advert.GetCasBloom()) > 0 {
				holder++
			}
		}
		if all == 2 && holder == 1 {
			ready = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ready {
		t.Fatal("the holder's CAS summary never reached the coordinator; §8 has no locality input at all")
	}

	id, err := Submit(ctx, coord, "test.transcribe", &fabricv0.Envelope{Id: "job"},
		Inputs(ObjectRef{Hash: addr, Size: size}))
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	out, err := Await[*fabricv0.Envelope](ctx, coord, id)
	if err != nil {
		t.Fatalf("await: %v", err)
	}
	if out.GetId() != "depths-mac" {
		t.Fatalf("the task ran on %q; want depths-mac, the only node holding its input — "+
			"the advert's CAS summary is not reaching §8's locality term", out.GetId())
	}
}
