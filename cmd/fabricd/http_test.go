package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric/store"
)

// The control surface is the one path from an unauthenticated local process to
// Submit. These three checks are the locks on it: it must not be reachable off
// the box, it must not answer without the token, and the token must not be
// readable by another user on the box. Each is asserted by the thing that would
// go wrong, not by reading the code.

func TestTheControlSurfaceRefusesToBindOffLoopback(t *testing.T) {
	tokenPath := filepath.Join(t.TempDir(), "http.token")
	for _, addr := range []string{"0.0.0.0:0", ":0"} {
		// nil fabric and nil store on purpose: if this ever gets as far as
		// building routes, it has already bound the socket it should have
		// refused, and the nil panic is a louder failure than a missed assert.
		shutdown, err := serveHTTP(context.Background(), addr, nil, nil, tokenPath, quiet())
		if err == nil {
			shutdown()
			t.Fatalf("-http %q was accepted: the control surface bound a routable interface", addr)
		}
		if !strings.Contains(err.Error(), "loopback") {
			t.Fatalf("-http %q refused, but not for being routable: %v", addr, err)
		}
	}
	if _, err := serveHTTP(context.Background(), "127.0.0.1:99999", nil, nil, tokenPath, quiet()); err == nil {
		t.Fatal("a loopback address with an impossible port was accepted")
	}
}

func TestNoTokenNeverReachesAHandler(t *testing.T) {
	ran := 0
	h := authed("s3cret", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { ran++ }))
	for _, hdr := range []string{"", "Bearer", "Bearer ", "Bearer wrong", "s3cret", "Basic s3cret", "bearer s3cret"} {
		r := httptest.NewRequest("GET", "/status", nil)
		if hdr != "" {
			r.Header.Set("Authorization", hdr)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusUnauthorized {
			t.Fatalf("Authorization %q got %d, want 401", hdr, w.Code)
		}
	}
	if ran != 0 {
		t.Fatalf("a handler ran %d times for a request that carried no valid token", ran)
	}
	r := httptest.NewRequest("GET", "/status", nil)
	r.Header.Set("Authorization", "Bearer s3cret")
	h.ServeHTTP(httptest.NewRecorder(), r)
	if ran != 1 {
		t.Fatalf("the right token ran the handler %d times, want 1", ran)
	}
}

func TestATokenOtherUsersCanReadIsRefused(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "http.token")

	minted, err := loadOrMintToken(path)
	if err != nil {
		t.Fatal(err)
	}
	if minted == "" {
		t.Fatal("minted an empty token")
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("minted token is mode %o, want 600", fi.Mode().Perm())
	}
	again, err := loadOrMintToken(path)
	if err != nil || again != minted {
		t.Fatalf("reload minted a different token (%q vs %q): every restart would invalidate every client: %v", again, minted, err)
	}

	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadOrMintToken(path); err == nil {
		t.Fatal("a world-readable token file was accepted")
	}
}

// TestSettingAQuotaLeavesTheRestOfTheQueueAlone pins why the read-modify-write
// is in the handler and not in the CLI. SetQueue writes every column, so the
// only safe way to change one is to send back the row you read. When the CLI
// held the ledger open it did that locally; over HTTP the client would have to
// send a whole queue, and the first caller that sent only the quota — which is
// the only field the verb names — would silently zero the weight and the
// max_running an operator set months earlier.
func TestSettingAQuotaLeavesTheRestOfTheQueueAlone(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	defer st.Close()
	max := int64(7)
	if err := st.SetQueue(store.Queue{ID: "batch", Weight: 3, MaxRunning: &max}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	rec := httptest.NewRecorder()
	routes(nil, st, quiet()).ServeHTTP(rec,
		httptest.NewRequest("POST", "/queues/batch/quota", strings.NewReader(`{"quota":{"cpu":4}}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST quota: %d %s", rec.Code, rec.Body)
	}

	qs, err := st.Queues()
	if err != nil {
		t.Fatalf("queues: %v", err)
	}
	for _, q := range qs {
		if q.ID != "batch" {
			continue
		}
		if q.Quota["cpu"] != 4 {
			t.Errorf("quota = %v, want cpu=4", q.Quota)
		}
		if q.Weight != 3 {
			t.Errorf("weight = %v, want the 3 it was set to: the quota verb rewrote a column it was not asked about", q.Weight)
		}
		if q.MaxRunning == nil || *q.MaxRunning != 7 {
			t.Errorf("max_running = %v, want 7: setting a quota cleared a limit the operator set separately", q.MaxRunning)
		}
		return
	}
	t.Fatal("queue batch is gone")
}

// TestAQuotaOnANonexistentQueueIs404 keeps a typo from reading as success. The
// verb has no body to return, so a 200 with nothing in it is exactly what a
// silently-dropped write looks like.
func TestAQuotaOnANonexistentQueueIs404(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	defer st.Close()
	rec := httptest.NewRecorder()
	routes(nil, st, quiet()).ServeHTTP(rec,
		httptest.NewRequest("POST", "/queues/btach/quota", strings.NewReader(`{"quota":{"cpu":4}}`)))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("quota on a queue that does not exist = %d %s, want 404", rec.Code, rec.Body)
	}
}
