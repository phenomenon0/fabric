package halgw

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testLedger(t *testing.T) (*sendLedger, string, func() time.Time) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "ledger")
	now := func() time.Time { return nowFixture }
	return newSendLedger(dir, "", now, nil), dir, now
}

func entry(actionID, digest string, expiresAtMS int64) LedgerEntry {
	return LedgerEntry{
		ActionID:      actionID,
		RequestDigest: digest,
		Endpoint:      "hal://fleet/ipad-b/render",
		Method:        "scene.present",
		PrincipalID:   "principal-ops-1",
		GrantID:       "grant-1",
		ExpiresAtMS:   expiresAtMS,
	}
}

func TestLedgerBeginSettleSurvivesReopen(t *testing.T) {
	l, dir, now := testLedger(t)
	digest := "sha256:" + strings.Repeat("a", 64)
	out, err := l.Begin(entry("act-1", digest, 1757003600000), now())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if !out.New || out.Duplicate {
		t.Fatalf("first begin = %+v, want New", out)
	}
	receipt := json.RawMessage(`{"state":"result_received","ok":true}`)
	if err := l.Settle("act-1", StatusSent, receipt, now()); err != nil {
		t.Fatalf("settle: %v", err)
	}

	// A fresh instance over the same directory sees the settled row: the
	// intent was durable before the send, and the outcome is durable after.
	l2 := newSendLedger(dir, "", now, nil)
	if err := l2.open(); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	got := l2.Entries()["act-1"]
	if got.Status != StatusSent {
		t.Fatalf("reopened status = %q, want sent", got.Status)
	}
	var gotReceipt, wantReceipt map[string]any
	if err := json.Unmarshal(got.Receipt, &gotReceipt); err != nil {
		t.Fatalf("stored receipt undecodable: %v", err)
	}
	if err := json.Unmarshal(receipt, &wantReceipt); err != nil {
		t.Fatal(err)
	}
	if gotReceipt["state"] != wantReceipt["state"] || gotReceipt["ok"] != wantReceipt["ok"] {
		t.Fatalf("reopened receipt = %v, want %v", gotReceipt, wantReceipt)
	}
}

func TestLedgerDuplicateReturnsRecordedStatusNeverResends(t *testing.T) {
	l, _, now := testLedger(t)
	digest := "sha256:" + strings.Repeat("a", 64)
	if out, err := l.Begin(entry("act-dup", digest, 1757003600000), now()); err != nil || !out.New {
		t.Fatalf("first begin = %+v err=%v", out, err)
	}
	if err := l.Settle("act-dup", StatusSent, nil, now()); err != nil {
		t.Fatalf("settle: %v", err)
	}
	// Coordinator retry of the same logical action: same id, same digest.
	out, err := l.Begin(entry("act-dup", digest, 1757003600000), now())
	if err != nil {
		t.Fatalf("duplicate begin: %v", err)
	}
	if !out.Duplicate {
		t.Fatalf("duplicate = %+v, want Duplicate", out)
	}
	if out.Entry.Status != StatusSent {
		t.Fatalf("recorded status = %q, want the settled sent status", out.Entry.Status)
	}
	if len(l.Entries()) != 1 {
		t.Fatalf("entries = %d, want exactly 1: a duplicate never writes a second row", len(l.Entries()))
	}
}

func TestLedgerChangedDigestConflicts(t *testing.T) {
	l, _, now := testLedger(t)
	if out, err := l.Begin(entry("act-x", "sha256:"+strings.Repeat("a", 64), 1757003600000), now()); err != nil || !out.New {
		t.Fatalf("begin = %+v err=%v", out, err)
	}
	_, err := l.Begin(entry("act-x", "sha256:"+strings.Repeat("b", 64), 1757003600000), now())
	var conflict *LedgerConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("changed digest err = %v, want LedgerConflictError", err)
	}
	if conflict.RecordedDigest != "sha256:"+strings.Repeat("a", 64) {
		t.Fatalf("conflict names recorded digest %q", conflict.RecordedDigest)
	}
}

func TestLedgerExpiredWorkIsRecordedAndNeverNewlySent(t *testing.T) {
	l, _, now := testLedger(t)
	past := now().Add(-time.Minute).UnixMilli()
	out, err := l.Begin(entry("act-expired", "sha256:"+strings.Repeat("a", 64), past), now())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if !out.Expired {
		t.Fatalf("begin = %+v, want Expired", out)
	}
	// A later retry of the same action finds the recorded expired status.
	out2, err := l.Begin(entry("act-expired", "sha256:"+strings.Repeat("a", 64), past), now())
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if !out2.Duplicate || out2.Entry.Status != StatusExpired {
		t.Fatalf("retry = %+v, want duplicate of expired", out2)
	}
}

func TestLedgerPreparedRowsQuarantineAsUncertainOnRestart(t *testing.T) {
	l, dir, now := testLedger(t)
	// Crash-after-prepare: the row is written prepared and the process dies
	// before the POST settles.
	if out, err := l.Begin(entry("act-crash", "sha256:"+strings.Repeat("a", 64), 1757003600000), now()); err != nil || !out.New {
		t.Fatalf("begin = %+v err=%v", out, err)
	}
	// New process, same directory: the unresolved prepared row is reconciled
	// to uncertain — dispatch may have happened — and is never re-sent.
	l2 := newSendLedger(dir, "", now, nil)
	if err := l2.open(); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if got := l2.Entries()["act-crash"].Status; got != StatusUncertain {
		t.Fatalf("reconciled status = %q, want uncertain (quarantined unresolved effect)", got)
	}
	out, err := l2.Begin(entry("act-crash", "sha256:"+strings.Repeat("a", 64), 1757003600000), now())
	if err != nil {
		t.Fatalf("duplicate begin after restart: %v", err)
	}
	if !out.Duplicate || out.Entry.Status != StatusUncertain {
		t.Fatalf("after-restart begin = %+v, want duplicate of uncertain: no blind replay (CT28)", out)
	}
}

func TestLedgerStateLossRefusesEffects(t *testing.T) {
	l, dir, now := testLedger(t)
	digest := "sha256:" + strings.Repeat("a", 64)
	if _, err := l.Begin(entry("act-1", digest, 1757003600000), now()); err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := os.Remove(filepath.Join(dir, ledgerFileName)); err != nil {
		t.Fatalf("simulate body loss: %v", err)
	}
	// The ready marker remains: the body disappearing after initialization is
	// host/state loss, and an empty ledger must never authorize blind replay.
	l2 := newSendLedger(dir, "", now, nil)
	err := l2.open()
	if !errors.Is(err, ErrLedgerUnavailable) {
		t.Fatalf("state-loss open err = %v, want ErrLedgerUnavailable", err)
	}
	if !strings.Contains(err.Error(), "missing after initialization") {
		t.Fatalf("state-loss err = %v, want it to name the missing ledger", err)
	}
}

func TestLedgerCorruptFileRefuses(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ledger")
	now := func() time.Time { return nowFixture }
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ledgerMarkerName), []byte("1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ledgerFileName), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	l := newSendLedger(dir, "", now, nil)
	if err := l.open(); !errors.Is(err, ErrLedgerUnavailable) {
		t.Fatalf("corrupt open err = %v, want ErrLedgerUnavailable", err)
	}
	// Every effect API on the same instance keeps failing closed.
	if _, err := l.Begin(entry("act-1", "sha256:"+strings.Repeat("a", 64), 1757003600000), now()); !errors.Is(err, ErrLedgerUnavailable) {
		t.Fatalf("begin after corrupt open = %v, want ErrLedgerUnavailable", err)
	}
}

func TestLedgerPinnedIdentityMismatchRefusesRestoredState(t *testing.T) {
	l, dir, now := testLedger(t)
	if _, err := l.Begin(entry("act-1", "sha256:"+strings.Repeat("a", 64), 1757003600000), now()); err != nil {
		t.Fatalf("begin: %v", err)
	}
	// A process with a different pinned installation identity must not accept
	// this ledger: restored state from another host cannot authorize sends
	// here (operator reconciliation, never silent reset).
	l2 := newSendLedger(dir, "identity-other-host", now, nil)
	err := l2.open()
	if !errors.Is(err, ErrLedgerUnavailable) {
		t.Fatalf("identity-mismatch open err = %v, want ErrLedgerUnavailable", err)
	}
	if !strings.Contains(err.Error(), "identity") {
		t.Fatalf("identity err = %v, want it to name the identity mismatch", err)
	}
}

// FNDW6-05: a directory-fsync failure after the atomic rename fails the write
// closed — a just-Begun send intent must never be reported durable when the
// rename itself cannot be confirmed durable.
func TestLedgerFailsClosedWhenDirectorySyncFails(t *testing.T) {
	l, dir, now := testLedger(t)
	_ = dir
	old := syncDir
	syncDir = func(string) error { return errors.New("injected directory fsync failure") }
	t.Cleanup(func() { syncDir = old })

	_, err := l.Begin(entry("act-fsync", "sha256:"+strings.Repeat("a", 64), 1757003600000), now())
	if !errors.Is(err, ErrLedgerUnavailable) {
		t.Fatalf("Begin with failing dir fsync = %v, want ErrLedgerUnavailable", err)
	}
	if got := len(l.Entries()); got != 0 {
		t.Fatalf("a failed-durability Begin recorded %d rows; nothing may be durable", got)
	}
}
