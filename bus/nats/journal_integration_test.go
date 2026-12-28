package nats_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	server "github.com/nats-io/nats-server/v2/server"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/object"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/transitionlog"
)

func protectedCluster(t *testing.T) ([]*server.Server, string) {
	t.Helper()
	var listeners []net.Listener
	var routes []*url.URL
	for range 3 {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		listeners = append(listeners, l)
		u, _ := url.Parse("nats-route://" + l.Addr().String())
		routes = append(routes, u)
	}
	var servers []*server.Server
	var urls []string
	for i := range 3 {
		port := listeners[i].Addr().(*net.TCPAddr).Port
		listeners[i].Close()
		opts := &server.Options{ServerName: fmt.Sprintf("projection-%d", i), Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), SyncAlways: true, NoLog: true, NoSigs: true, JetStreamMaxMemory: 32 << 20, JetStreamMaxStore: 256 << 20, Cluster: server.ClusterOpts{Name: "projection-tests", Host: "127.0.0.1", Port: port}}
		for peer, u := range routes {
			if peer != i {
				opts.Routes = append(opts.Routes, u)
			}
		}
		s, e := server.NewServer(opts)
		if e != nil {
			t.Fatal(e)
		}
		go s.Start()
		t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
		if !s.ReadyForConnections(5 * time.Second) {
			t.Fatal("cluster listener not ready")
		}
		servers = append(servers, s)
		urls = append(urls, s.ClientURL())
	}
	return servers, strings.Join(urls, ",")
}

func TestProtectedProjectionAndArtifactsSurviveCoordinatorReplacement(t *testing.T) {
	servers, urls := protectedCluster(t)
	var b *natsbus.Bus
	var err error
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		b, err = natsbus.Open(ctx, natsbus.Config{Cell: "home", URL: urls, DurableReplicas: 3, ProvisionStorage: true})
		cancel()
		if err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	var l *transitionlog.NATS
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		l, err = b.OpenTransitionLog(ctx, transitionlog.Config{Stream: "PROJECTION", SubjectPrefix: "projection.journal", Provision: true, SyncAlwaysAttested: true})
		cancel()
		if err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	_, err = l.Append(t.Context(), transitionlog.Record{Version: 1, CommandID: "first-term", Term: 1, Kind: transitionlog.KindTerm})
	if err != nil {
		t.Fatal(err)
	}
	s, err := store.OpenJournal(t.Context(), filepath.Join(t.TempDir(), "original.db"), store.JournalConfig{Log: l, Term: 1, Import: true, VerifyArtifacts: b.ArtifactVerifier()})
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("recoverable"), 7000)
	ref := object.Address(payload)
	if err = b.PutObject(t.Context(), ref, bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	id, _, err := s.Submit(now, store.Submission{Queue: "batch", Capability: "test.run", RequestRef: ref, RequestFP: []byte("request"), RequestType: "request", ReplyFP: []byte("reply"), ReplyType: "reply", ContractFP: []byte("contract"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	// Coordinator filesystem is deliberately not reused. One storage peer is
	// also unavailable; this remains isolated process failure, not a live-host test.
	servers[0].Shutdown()
	servers[0].WaitForShutdown()
	var h transitionlog.Head
	deadline = time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		h, err = l.Head(ctx)
		cancel()
		if err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		_, err = l.Append(ctx, transitionlog.Record{Version: 1, CommandID: "replacement-term", Term: 2, ExpectedSequence: h.Sequence, Kind: transitionlog.KindTerm})
		cancel()
		if err == nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	// The object stream elects independently of the journal stream. A ready
	// journal does not imply artifacts are already readable. Recovery must fail
	// closed during that window, then resume on the SAME protected database.
	replacementPath := filepath.Join(t.TempDir(), "replacement.db")
	var restored *store.Store
	deadline = time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		restored, err = store.OpenJournal(t.Context(), replacementPath, store.JournalConfig{Log: l, Term: 2, VerifyArtifacts: b.ArtifactVerifier()})
		if err == nil {
			break
		}
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, transitionlog.ErrNotReady) {
			t.Fatal(err)
		}
		t.Logf("recovery refused while storage reconverges: %v", err)
		time.Sleep(25 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	task, err := restored.Get(id)
	if err != nil || task.RequestRef != ref {
		t.Fatalf("recovered task=%+v error=%v", task, err)
	}
	if err := b.ArtifactVerifier()(t.Context(), []string{ref}); err != nil {
		t.Fatalf("acknowledged artifact unavailable: %v", err)
	}
}
