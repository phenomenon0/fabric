package bus_test

import (
	"errors"
	"strings"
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
		open func(*testing.T) (bus.Bus, bus.KV)
	}{
		{"inproc", func(*testing.T) (bus.Bus, bus.KV) { b := inproc.New(); return b, b }},
		{"nats", func(t *testing.T) (bus.Bus, bus.KV) {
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

			if err := b.PutObject(ctx, "blob", strings.NewReader("hi")); err != nil {
				t.Fatal(err)
			}
			if _, err := b.GetObject(ctx, "absent"); !errors.Is(err, bus.ErrKeyNotFound) {
				t.Errorf("GetObject on a name nothing stored = %v, want ErrKeyNotFound", err)
			}
		})
	}
}
