package store

import (
	"bytes"
	"testing"
	"time"
)

// The vault (§C.2.1 in the coordinator store, §C.3) is store-level: secrets are
// opaque blobs that outlive attempts (that is the resume point), so nothing
// here is lease-fenced, and fabric never encrypts — the round trip must return
// the exact bytes it was given.
func TestVaultSaveLoadRoundTrip(t *testing.T) {
	s := open(t)
	const run = "01HXABCDEFGHJ"
	if err := s.SaveSecret(t0, run, "llm.api_key", []byte("nonce||ct-alice"), "wrap-1"); err != nil {
		t.Fatalf("save: %v", err)
	}
	if err := s.SaveSecret(t0.Add(time.Second), run, "tool_bridge.token", []byte("nonce||ct-tool"), "wrap-1"); err != nil {
		t.Fatalf("save 2: %v", err)
	}
	secs, err := s.LoadSecrets(run)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(secs) != 2 {
		t.Fatalf("secrets = %d, want 2", len(secs))
	}
	if secs[0].KeyName != "llm.api_key" || secs[1].KeyName != "tool_bridge.token" {
		t.Errorf("order = %q, %q; want llm.api_key then tool_bridge.token (deterministic by key_name)",
			secs[0].KeyName, secs[1].KeyName)
	}
	if !bytes.Equal(secs[0].Ciphertext, []byte("nonce||ct-alice")) {
		t.Errorf("ciphertext = %q, want the exact bytes saved", secs[0].Ciphertext)
	}
	if secs[0].WrapKeyID != "wrap-1" || secs[1].WrapKeyID != "wrap-1" {
		t.Errorf("wrap_key_id = %q/%q, want wrap-1", secs[0].WrapKeyID, secs[1].WrapKeyID)
	}
	if !secs[0].CreatedAt.Equal(t0) || !secs[1].CreatedAt.Equal(t0.Add(time.Second)) {
		t.Errorf("created_at = %v/%v, want the save times", secs[0].CreatedAt, secs[1].CreatedAt)
	}
	// Another run's vault is not visible.
	if secs, err := s.LoadSecrets("01HXZZZZZZZZZ"); err != nil || len(secs) != 0 {
		t.Errorf("other run's secrets = %v (err %v), want none", secs, err)
	}
}

// The vault never rewrites history (§C.2.6): re-saving an existing key is a
// no-op — first write wins — so a retried start cannot clobber the key the
// first attempt is running under, and nothing can resurrect a revoked row by
// overwriting it.
func TestVaultSaveIsFirstWriteWins(t *testing.T) {
	s := open(t)
	const run = "run-first-wins"
	if err := s.SaveSecret(t0, run, "llm.api_key", []byte("original"), "wrap-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSecret(t0.Add(time.Minute), run, "llm.api_key", []byte("replacement"), "wrap-2"); err != nil {
		t.Fatal(err)
	}
	secs, err := s.LoadSecrets(run)
	if err != nil {
		t.Fatal(err)
	}
	if len(secs) != 1 || !bytes.Equal(secs[0].Ciphertext, []byte("original")) || secs[0].WrapKeyID != "wrap-1" {
		t.Errorf("after re-save = %+v, want the first write (original, wrap-1)", secs)
	}
}

// RevokeSecret is the refusal state: after revocation a key is absent from
// LoadSecrets (a resumed run builds its client without it and fails auth
// clearly — §C.4.4), and revocation is idempotent for both a second revoke and
// a key that was never saved.
func TestVaultRevokeMakesTheKeyRefused(t *testing.T) {
	s := open(t)
	const run = "run-revoked"
	if err := s.SaveSecret(t0, run, "llm.api_key", []byte("nonce||ct"), "wrap-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSecret(t0, run, "other.key", []byte("nonce||ct2"), "wrap-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.RevokeSecret(t0.Add(time.Minute), run, "llm.api_key"); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	secs, err := s.LoadSecrets(run)
	if err != nil {
		t.Fatal(err)
	}
	if len(secs) != 1 || secs[0].KeyName != "other.key" {
		t.Errorf("live secrets after revoke = %+v, want only other.key: the revoked key is refused by absence", secs)
	}
	// Idempotent: revoking again, or revoking a key that was never saved, is
	// not an error and changes nothing.
	if err := s.RevokeSecret(t0.Add(2*time.Minute), run, "llm.api_key"); err != nil {
		t.Errorf("second revoke: %v", err)
	}
	if err := s.RevokeSecret(t0, run, "never.saved"); err != nil {
		t.Errorf("revoke of an unsaved key: %v", err)
	}
	// A revoke never reaches the task journal: the vault is not an event.
	id := submit(t, s, Submission{Idempotent: true})
	if err := s.SaveSecret(t0, id, "llm.api_key", []byte("nonce||ct"), "wrap-1"); err != nil {
		t.Fatal(err)
	}
	if n := countEvents(t, s, id, "SUBMITTED"); n != 1 {
		t.Errorf("SUBMITTED events = %d after SaveSecret, want 1: saving a secret writes no event row", n)
	}
	if n := countEvents(t, s, id, "UNAUTHORIZED"); n != 0 {
		t.Errorf("UNAUTHORIZED events = %d after SaveSecret, want 0", n)
	}
}
