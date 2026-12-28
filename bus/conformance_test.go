package bus_test

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
)

// TestSentinels runs one table of cases against every transport.
//
// §9.1 exists so a second transport cannot quietly change the model
// (Invariant VII): a caller writes `errors.Is(err, bus.ErrConflict)` once and
// it has to mean the same thing on both. The cases here are the ones a caller
// actually branches on — cell.Lease.Renew turns ErrConflict into LEASE_LOST and
// nothing else, and placement turns ErrNoResponders into NO_WORKER — so a
// transport that returned a different sentinel for the same condition would
// make a lost lease terminal on one bus and an unhandled error on the other.
func TestSentinels(t *testing.T) {
	for _, tc := range []struct {
		name string
		// redelivers says whether the durable lane replays a message whose
		// handler failed. It is the one §9.1 behaviour the two transports do
		// not share, so it is a field rather than a shared assertion: stating
		// it here is what stops "durable" quietly meaning two things.
		redelivers bool
		open       func(*testing.T) (bus.Bus, bus.KV)
	}{
		{"inproc", false, func(*testing.T) (bus.Bus, bus.KV) { b := inproc.New(); return b, b }},
		{"nats", true, func(t *testing.T) (bus.Bus, bus.KV) {
			b, err := natsbus.Open(t.Context(), natsbus.Config{
				Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir(),
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { b.Close() })
			return b, b
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, kv := tc.open(t)
			ctx := t.Context()
			key := bus.KeyCell("home", "conformance")

			// Nothing subscribed is one answer, not a timeout: §4.2's NO_WORKER.
			if _, err := b.Request(ctx, bus.SubjCmd("home", "nobody"), nil, time.Second); !errors.Is(err, bus.ErrNoResponders) {
				t.Errorf("Request with no subscriber = %v, want ErrNoResponders", err)
			}
			if _, err := kv.Get(ctx, key); !errors.Is(err, bus.ErrKeyNotFound) {
				t.Errorf("Get on an unwritten key = %v, want ErrKeyNotFound", err)
			}
			// Update against a key that is not there is a lost CAS, not a
			// missing key: the revision the writer held is gone, which is the
			// same outcome as somebody else having taken the lease.
			if _, err := kv.Update(ctx, key, []byte("x"), 7); !errors.Is(err, bus.ErrConflict) {
				t.Errorf("Update on an absent key = %v, want ErrConflict", err)
			}
			// A CAS write is a write, and Watch has to report it. §13.1's
			// coord.<cell> is only ever written by Create and Update, and a
			// worker learns the live coordinator's epoch by watching
			// FABRIC_CELLS — on a transport whose Watch only followed
			// Announce the fence would go quiet rather than fail, and a
			// worker would keep taking work from a superseded coordinator.
			seen := make(chan string, 8)
			w, err := b.Watch(bus.KeyCells("home"), func(k string, v []byte, gone bool) {
				if k == key && !gone {
					seen <- string(v)
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Unsubscribe()

			rev, err := kv.Create(ctx, key, []byte("one"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := kv.Create(ctx, key, []byte("two")); !errors.Is(err, bus.ErrConflict) {
				t.Errorf("second Create = %v, want ErrConflict", err)
			}
			if _, err := kv.Update(ctx, key, []byte("two"), rev+9); !errors.Is(err, bus.ErrConflict) {
				t.Errorf("Update at a stale revision = %v, want ErrConflict", err)
			}
			if _, err := kv.Update(ctx, key, []byte("two"), rev); err != nil {
				t.Errorf("Update at the held revision = %v, want it to land", err)
			}
			// Both writes, in order, and nothing from the two refused ones.
			for _, want := range []string{"one", "two"} {
				select {
				case got := <-seen:
					if got != want {
						t.Fatalf("Watch reported %q, want %q; a refused CAS must not be announced", got, want)
					}
				case <-time.After(5 * time.Second):
					t.Fatalf("Watch never reported the CAS write %q", want)
				}
			}

			// The durable lane, and the one place the transports genuinely
			// differ. On NATS a handler that returns an error does not ack, so
			// JetStream redelivers it (MaxDeliver 5, backoff from 1 s) — that
			// is what "durable" is for, and a caller writing an event journal
			// depends on it. inproc has no journal at all: DurableSubscribe is
			// Subscribe and a failed handler drops the message. Asserting both
			// is what keeps that ceiling a documented choice (§21) instead of a
			// surprise the day a Cell host runs the same code on the small bus.
			subj := "fabric.home.event.conformance"
			deliveries := make(chan int, 8)
			var n atomic.Int32
			ds, err := b.DurableSubscribe(subj, "conformance", func(bus.Msg) error {
				got := int(n.Add(1))
				deliveries <- got
				if got == 1 {
					return errors.New("handler failed")
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer ds.Unsubscribe()
			if err := b.DurablePublish(ctx, subj, []byte("event")); err != nil {
				t.Fatal(err)
			}
			select {
			case got := <-deliveries:
				if got != 1 {
					t.Fatalf("first delivery reported %d", got)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the durable lane never delivered")
			}
			// The redelivery window is generous: the NATS backoff starts at 1 s.
			select {
			case got := <-deliveries:
				if !tc.redelivers {
					t.Errorf("delivery %d arrived on a transport with no journal; if this "+
						"grew a redelivery the ceiling in §21 is stale", got)
				}
			case <-time.After(5 * time.Second):
				if tc.redelivers {
					t.Error("a failed handler was never redelivered; the durable lane is " +
						"acking messages nobody consumed, which is silent data loss")
				}
			}

			if err := b.PutObject(ctx, "blob", strings.NewReader("hi")); err != nil {
				t.Fatal(err)
			}
			if _, err := b.GetObject(ctx, "absent"); !errors.Is(err, bus.ErrKeyNotFound) {
				t.Errorf("GetObject on a name nothing stored = %v, want ErrKeyNotFound", err)
			}
		})
	}
}
