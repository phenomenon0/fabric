package store

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/transitionlog"
)

// Credentials-gap additive tests (grand-plan §3 "credentials" release item).
// The assessment lives in docs/evidence/phase2/durability/README.md; these
// tests pin the one genuinely untested invariant the audit found: revocation
// of a run secret is journaled state and must survive journal recovery onto a
// fresh database and checkpoint recovery — a revoked key is refused by
// absence, and recovery must never resurrect it.

func TestRunSecretRevocationSurvivesJournalAndCheckpointRecovery(t *testing.T) {
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, _ := openJournalAt(t, l, 1, true, nil)
	now := richNow
	id, _, err := s.Submit(now, Submission{Queue: "batch", Capability: "probe.echo", RequestFP: []byte("fp"), Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	revokedCT := []byte("nonce||ct-revoked")
	liveCT := []byte("nonce||ct-live")
	if err := s.SaveSecret(now, id, "llm.api_key", revokedCT, "wrap-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSecret(now.Add(time.Second), id, "tool_bridge.token", liveCT, "wrap-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.RevokeSecret(now.Add(2*time.Second), id, "llm.api_key"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Full replay onto a fresh database: the revoked row replays as revoked
	// (journaled revoked_at), never as live.
	full, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "full.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	assertRevokedAndLive(t, full, id, revokedCT, liveCT)
	// And ciphertext never reaches the event surface of the run.
	assertNoCiphertextInEvents(t, full, id, revokedCT, liveCT)

	// Checkpoint the replayed projection and recover it onto a fresh database:
	// revocation must survive the checkpoint row image too.
	e := newCkEngine(t, 0, nil)
	if _, err := e.Build(t.Context(), full, l); err != nil {
		t.Fatal(err)
	}
	if err := full.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := e.RecoverToStore(t.Context(), filepath.Join(t.TempDir(), "recovered.db"), JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	assertRevokedAndLive(t, recovered, id, revokedCT, liveCT)
	assertNoCiphertextInEvents(t, recovered, id, revokedCT, liveCT)
}

func assertRevokedAndLive(t *testing.T, s *Store, run string, revokedCT, liveCT []byte) {
	t.Helper()
	secs, err := s.LoadSecrets(run)
	if err != nil {
		t.Fatal(err)
	}
	if len(secs) != 1 || secs[0].KeyName != "tool_bridge.token" || string(secs[0].Ciphertext) != string(liveCT) {
		t.Fatalf("live secrets after recovery = %+v, want only the live token with exact ciphertext", secs)
	}
	revoked, err := s.SecretRevoked(run, "llm.api_key")
	if err != nil {
		t.Fatal(err)
	}
	if !revoked {
		t.Fatal("revoked secret was resurrected by recovery")
	}
	if secs, _ := s.LoadSecrets(run); len(secs) == 1 && secs[0].KeyName == "llm.api_key" {
		t.Fatal("revoked ciphertext is live again after recovery")
	}
}

// assertNoCiphertextInEvents proves ciphertext never crosses into the task
// event journal surface (events are what tape export and operators page over).
func assertNoCiphertextInEvents(t *testing.T, s *Store, run string, cts ...[]byte) {
	t.Helper()
	events, err := s.Events(run, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, ct := range cts {
		needle := string(ct)
		for _, ev := range events {
			if strings.Contains(ev.Payload, needle) {
				t.Fatalf("ciphertext leaked into task event payload (type %s)", ev.Type)
			}
		}
	}
}
