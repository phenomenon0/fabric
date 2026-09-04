package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
