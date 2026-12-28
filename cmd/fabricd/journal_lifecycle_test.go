package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	server "github.com/nats-io/nats-server/v2/server"
	"github.com/phenomenon0/fabric/bus"
	"github.com/phenomenon0/fabric/bus/inproc"
	natsbus "github.com/phenomenon0/fabric/bus/nats"
	"github.com/phenomenon0/fabric/cell"
	"github.com/phenomenon0/fabric/store"
)

// Real RAFT, three temporary directories, one test process and one host.
// This intentionally makes no independent-host durability claim.
func lifecycleCluster(t *testing.T) string {
	t.Helper()
	var listeners []net.Listener
	var routes []*url.URL
	for range 3 {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, l)
		t.Cleanup(func() { l.Close() })
		u, _ := url.Parse("nats-route://" + l.Addr().String())
		routes = append(routes, u)
	}
	var urls []string
	for i := range 3 {
		port := listeners[i].Addr().(*net.TCPAddr).Port
		listeners[i].Close()
		opts := &server.Options{ServerName: fmt.Sprintf("lifecycle-%d", i), Host: "127.0.0.1", Port: -1,
			JetStream: true, StoreDir: t.TempDir(), SyncAlways: true, NoLog: true, NoSigs: true,
			JetStreamMaxMemory: 32 << 20, JetStreamMaxStore: 256 << 20,
			Cluster: server.ClusterOpts{Name: "lifecycle-tests", Host: "127.0.0.1", Port: port}}
		for peer, route := range routes {
			if peer != i {
				opts.Routes = append(opts.Routes, route)
			}
		}
		s, err := server.NewServer(opts)
		if err != nil {
			t.Fatal(err)
		}
		go s.Start()
		t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
		if !s.ReadyForConnections(5 * time.Second) {
			t.Fatal("cluster listener not ready")
		}
		urls = append(urls, s.ClientURL())
	}
	joined := strings.Join(urls, ",")
	deadline := time.Now().Add(15 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		b, err := natsbus.Open(ctx, natsbus.Config{Cell: "home", URL: joined, DurableReplicas: 3, ProvisionStorage: true})
		cancel()
		if err == nil {
			b.Close()
			return joined
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

type servingLog struct {
	slog.Handler
	ready chan struct{}
}

func (h servingLog) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "fabricd: serving" {
		select {
		case h.ready <- struct{}{}:
		default:
		}
	}
	return h.Handler.Handle(ctx, r)
}

func runProtected(t *testing.T, cfg config) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	ready, done := make(chan struct{}, 1), make(chan error, 1)
	logger := slog.New(servingLog{Handler: slog.NewTextHandler(io.Discard, nil), ready: ready})
	go func() { done <- serve(ctx, cancel, cfg, logger) }()
	stopped := false
	shutdown := func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("shutdown: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("coordinator shutdown stalled")
		}
	}
	t.Cleanup(shutdown)
	select {
	case <-ready:
	case err := <-done:
		stopped = true
		cancel()
		t.Fatalf("startup: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("coordinator never became ready")
	}
	return shutdown
}

func TestProtectedFabricdLifecycleRecoveryAndIdentity(t *testing.T) {
	urls := lifecycleCluster(t)
	path := filepath.Join(t.TempDir(), "original.db")
	seed, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.SetQueue(store.Queue{ID: "survives", Weight: 7}); err != nil {
		t.Fatal(err)
	}
	seed.Close()
	cfg := config{cell: "home", db: path, natsURL: urls, journal: true, journalSync: true,
		journalProvision: true, journalImport: true, renew: 25 * time.Millisecond}
	stop := runProtected(t, cfg)
	check := func(path string) {
		t.Helper()
		s, err := store.OpenReadOnly(path)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		d, err := s.Durability()
		if err != nil {
			t.Fatal(err)
		}
		if d.Mode != "journal" || d.JournalIdentity == "" || d.AppliedSequence == 0 {
			t.Fatalf("not a protected projection: %+v", d)
		}
		qs, err := s.Queues()
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range qs {
			if q.ID == "survives" && q.Weight == 7 {
				return
			}
		}
		t.Fatal("imported queue lost")
	}
	check(path)
	stop()
	// Restart onto the same protected database, then onto an entirely new one.
	cfg.journalImport, cfg.journalProvision = false, false
	stop = runProtected(t, cfg)
	check(path)
	stop()
	cfg.db = filepath.Join(t.TempDir(), "replacement.db")
	stop = runProtected(t, cfg)
	check(cfg.db)
	stop()
	// Existing untracked local state is not a recovery target, even without tasks.
	cfg.db = filepath.Join(t.TempDir(), "untracked.db")
	seed, err = store.Open(cfg.db)
	if err != nil {
		t.Fatal(err)
	}
	seed.Close()
	if err := serve(t.Context(), func() {}, cfg, quiet()); err == nil || !strings.Contains(err.Error(), "untracked") {
		t.Fatalf("untracked recovery accepted or wrong error: %v", err)
	}
	// A different cell's journal cannot adopt the existing protected projection.
	cfg.db, cfg.cell, cfg.journalProvision, cfg.journalImport = path, "other", true, true
	if err := serve(t.Context(), func() {}, cfg, quiet()); err == nil || !strings.Contains(err.Error(), "different journal") {
		t.Fatalf("wrong journal accepted or wrong error: %v", err)
	}
}

func TestStartupFailureQuiescesCoordinatorAndReleasesLeadership(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b, err := natsbus.Open(ctx, natsbus.Config{Cell: "home", Host: "127.0.0.1", Port: -1, StoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	path := filepath.Join(t.TempDir(), "fabric.db")
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, cancel, config{cell: "home", db: path, natsURL: b.URL(), httpAddr: "0.0.0.0:0"}, quiet())
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "loopback") {
			t.Fatalf("wrong startup error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("startup error deadlocked coordinator cleanup")
	}
	l, err := cell.Claim(t.Context(), b, bus.KeyCoord("home"), "next-start", time.Minute, time.Now)
	if err != nil {
		t.Fatalf("startup failure left leadership held: %v", err)
	}
	l.Release(t.Context())
}

func TestLeadershipIsMaintainedBeforeSchedulerAndCancelsRecoveryOnLoss(t *testing.T) {
	b := inproc.New()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	base := time.Now()
	var advance atomic.Int64
	now := func() time.Time { return base.Add(time.Duration(advance.Load())) }
	key := bus.KeyCoord("home")
	l, err := cell.Claim(ctx, b, key, "recovering", time.Minute, now)
	if err != nil {
		t.Fatal(err)
	}
	lost, done := maintainLeadership(ctx, cancel, l, 5*time.Millisecond, quiet())
	defer func() { cancel(); <-done }()
	// No scheduler exists. Advancing past the original TTL in small steps
	// proves recovery retains authority through renewals during startup.
	for step := 1; step <= 4; step++ {
		advance.Store(int64(time.Duration(step) * 20 * time.Second))
		want := now().Add(time.Minute)
		deadline := time.Now().Add(2 * time.Second)
		for l.Until().Before(want) {
			if time.Now().After(deadline) {
				t.Fatal("lease not renewed during recovery")
			}
			time.Sleep(time.Millisecond)
		}
	}
	// Simulate a higher authority taking the key, using only in-memory state.
	deadline := time.Now().Add(2 * time.Second)
	for {
		e, err := b.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		data, _ := json.Marshal(bus.CellRecord{Owner: "replacement", Epoch: l.Epoch() + 1, Until: now().Add(time.Minute)})
		if _, err := b.Update(ctx, key, data, e.Revision); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("could not replace authority")
		}
	}
	select {
	case <-ctx.Done():
		if err := <-lost; err == nil {
			t.Fatal("authority loss reported as success")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("recovery context not cancelled on authority loss")
	}
}
