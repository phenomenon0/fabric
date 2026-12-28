package transitionlog

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	server "github.com/nats-io/nats-server/v2/server"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// These are isolated loopback servers with independent temp storage and real
// RAFT/file persistence. They prove protocol behavior, not host/power loss.
func testCluster(t *testing.T) ([]*server.Server, *nats.Conn) {
	t.Helper()
	var servers []*server.Server
	var urls []string
	// JetStream clustering requires routes even on the first server. Reserve
	// loopback addresses for the complete seed set before starting any peer.
	var listeners []net.Listener
	var routes []*url.URL
	for range 3 {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, listener)
		u, err := url.Parse("nats-route://" + listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		routes = append(routes, u)
	}
	for i := range 3 {
		port := listeners[i].Addr().(*net.TCPAddr).Port
		if err := listeners[i].Close(); err != nil {
			t.Fatal(err)
		}
		opts := &server.Options{
			ServerName: fmt.Sprintf("journal-%d", i), Host: "127.0.0.1", Port: -1,
			JetStream: true, StoreDir: t.TempDir(), SyncAlways: true,
			NoLog: true, NoSigs: true,
			JetStreamMaxMemory: 32 << 20, JetStreamMaxStore: 256 << 20,
			Cluster: server.ClusterOpts{Name: "journal-tests", Host: "127.0.0.1", Port: port},
		}
		for peer, u := range routes {
			if peer != i {
				opts.Routes = append(opts.Routes, u)
			}
		}
		s, err := server.NewServer(opts)
		if err != nil {
			t.Fatal(err)
		}
		go s.Start()
		t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
		if !s.ReadyForConnections(5 * time.Second) {
			t.Fatal("NATS listener not ready")
		}
		servers = append(servers, s)
		urls = append(urls, s.ClientURL())
	}
	nc, err := nats.Connect(strings.Join(urls, ","), nats.Timeout(2*time.Second), nats.ReconnectWait(20*time.Millisecond), nats.MaxReconnects(-1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return servers, nc
}

func openTestLog(t *testing.T, nc *nats.Conn, name string) *NATS {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		l, err := OpenNATS(ctx, nc, Config{Stream: name, SubjectPrefix: "journal." + name, Provision: true, SyncAlwaysAttested: true})
		cancel()
		if err == nil {
			return l
		}
		last = err
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("journal not ready: %v", last)
	return nil
}

func TestNATSQuorumJournal(t *testing.T) {
	servers, nc := testCluster(t)
	l := openTestLog(t, nc, "TRANSITIONS")
	conformance(t, l)

	t.Run("lost acknowledgment", func(t *testing.T) {
		r := transition("lost-ack", 2, 4, `{"accepted":true}`)
		ctx, cancel := context.WithCancel(t.Context())
		publish := l.publish
		l.publish = func(ctx context.Context, subject string, data []byte, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
			_, err := publish(ctx, subject, data, opts...)
			if err != nil {
				return nil, err
			}
			// The real commit has happened; drop the reply and prevent inline
			// resolution as if the connection/request deadline were lost.
			cancel()
			return nil, context.DeadlineExceeded
		}
		_, err := l.Append(ctx, r)
		l.publish = publish
		cancel()
		if !errors.Is(err, ErrAmbiguous) {
			t.Fatalf("lost publish reply: %v", err)
		}
		resolved, err := l.Resolve(t.Context(), "lost-ack")
		if err != nil || resolved.Receipt.Sequence != 5 {
			t.Fatalf("resolve: %+v, %v", resolved, err)
		}
		if retried := appendOK(t, l, r); retried != resolved.Receipt {
			t.Fatalf("retry appended again: %+v", retried)
		}
	})

	t.Run("permanent command predicate", func(t *testing.T) {
		// Bypass the initial lookup to exercise the SERVER predicate that
		// protects against a concurrent lookup-before-insert race.
		r := transition("lost-ack", 2, 5, `{"accepted":false}`)
		_, data, _, err := CanonicalRecord(r)
		if err != nil {
			t.Fatal(err)
		}
		_, err = l.js.Publish(t.Context(), l.subject(r.CommandID), data,
			jetstream.WithExpectLastSequence(5), jetstream.WithExpectLastSequencePerSubject(0))
		var apiErr *jetstream.APIError
		if !errors.As(err, &apiErr) || apiErr.ErrorCode != jetstream.JSErrCodeStreamWrongLastSequence {
			t.Fatalf("per-command insert predicate: %v", err)
		}
	})

	t.Run("new handle replay", func(t *testing.T) {
		reopened, err := OpenNATS(t.Context(), nc, Config{Stream: "TRANSITIONS", SubjectPrefix: "journal.TRANSITIONS", SyncAlwaysAttested: true})
		if err != nil {
			t.Fatal(err)
		}
		rows, err := reopened.Read(t.Context(), 0, 10)
		if err != nil || len(rows) != 5 {
			t.Fatalf("replay after coordinator replacement: %d, %v", len(rows), err)
		}
	})

	t.Run("unsafe config", func(t *testing.T) {
		cfg := Config{Stream: "UNSAFE", SubjectPrefix: "journal.UNSAFE", SyncAlwaysAttested: true}
		sc := streamConfig(cfg)
		sc.Replicas = 1
		if _, err := l.js.CreateStream(t.Context(), sc); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenNATS(t.Context(), nc, cfg); !errors.Is(err, ErrUnsafeConfig) {
			t.Fatalf("accepted one replica: %v", err)
		}
		cfg.Stream, cfg.SubjectPrefix = "TRANSITIONS", "journal.TRANSITIONS"
		cfg.SyncAlwaysAttested = false
		if _, err := OpenNATS(t.Context(), nc, cfg); !errors.Is(err, ErrUnsafeConfig) {
			t.Fatalf("accepted unattested disk sync: %v", err)
		}
	})

	t.Run("one server loss", func(t *testing.T) {
		ready, err := l.Readiness(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range servers {
			if s.Name() == ready.Leader {
				s.Shutdown()
				s.WaitForShutdown()
				break
			}
		}
		recovered := openTestLog(t, nc, "TRANSITIONS")
		entry, err := recovered.Resolve(t.Context(), "lost-ack")
		if err != nil || entry.Receipt.Sequence != 5 {
			t.Fatalf("acknowledged work lost: %+v, %v", entry, err)
		}
		appendOK(t, recovered, barrier("leader-3", 3, 5))
		appendOK(t, recovered, transition("after-loss", 3, 6, `{"ok":true}`))
		// Lose another peer. No majority may acknowledge the next write.
		for _, s := range servers {
			if s.Running() {
				s.Shutdown()
				s.WaitForShutdown()
				break
			}
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if _, err := recovered.Append(ctx, transition("no-quorum", 3, 7, `{}`)); err == nil {
			t.Fatal("acknowledged without quorum")
		}
	})
}

func TestRejectUnsafeSettings(t *testing.T) {
	cfg := Config{Stream: "LOG", SubjectPrefix: "journal.LOG", SyncAlwaysAttested: true}
	l := &NATS{cfg: cfg}
	for name, mutate := range map[string]func(*jetstream.StreamConfig){
		"memory":       func(c *jetstream.StreamConfig) { c.Storage = jetstream.MemoryStorage },
		"eviction":     func(c *jetstream.StreamConfig) { c.Discard = jetstream.DiscardOld },
		"expiry":       func(c *jetstream.StreamConfig) { c.MaxAge = time.Hour },
		"purge":        func(c *jetstream.StreamConfig) { c.DenyPurge = false },
		"delete":       func(c *jetstream.StreamConfig) { c.DenyDelete = false },
		"direct reads": func(c *jetstream.StreamConfig) { c.AllowDirect = true },
		"TTL":          func(c *jetstream.StreamConfig) { c.AllowMsgTTL = true },
		"rollup":       func(c *jetstream.StreamConfig) { c.AllowRollup = true },
		"no ack":       func(c *jetstream.StreamConfig) { c.NoAck = true },
	} {
		t.Run(name, func(t *testing.T) {
			c := streamConfig(cfg)
			mutate(&c)
			if err := l.validateConfig(c); !errors.Is(err, ErrUnsafeConfig) {
				t.Fatalf("unsafe setting accepted: %v", err)
			}
		})
	}
}
