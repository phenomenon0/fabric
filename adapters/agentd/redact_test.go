package agentd

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric/worker"
)

func TestLedgerAppendRedactsCanaryBeforePersistence(t *testing.T) {
	const secret = "sk-canarysecretvalue0123456789"
	var persisted string
	ls := NewLedgerStore(context.Background(), "redact-test")
	ls.append = func(_ string, payload, _ string) error {
		persisted = payload
		return nil
	}
	err := ls.Append(&facade.RunEvent{
		Type: facade.RunEventToolCallCompleted,
		Payload: &facade.RunEventPayload{Output: map[string]any{
			"api_key": secret,
			"nested":  "tool said " + secret,
		}},
		Metadata: map[string]any{"authorization": "Bearer " + secret},
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(persisted, secret) {
		t.Fatalf("canary reached durable journal: %s", persisted)
	}
	if !strings.Contains(persisted, "[REDACTED]") {
		t.Fatalf("journal has no redaction marker: %s", persisted)
	}
	if got := runReply(&facade.RunResult{Output: "reply " + secret}).GetSummary(); strings.Contains(got, secret) || !strings.Contains(got, "[REDACTED]") {
		t.Fatalf("bus reply leaked canary: %q", got)
	}
}

func TestLedgerRedactionWalksStructuredSecrets(t *testing.T) {
	input := []byte(`{"safe":{"total_tokens":42},"config":{"client-secret":{"value":"tiny","nested":true}},"items":[{"private_key":"short"}],"message":"Authorization: Bearer abcdefghijklmnop"}`)
	got := string(redactJournalJSON(input))
	for _, secret := range []string{"tiny", "short", "abcdefghijklmnop"} {
		if strings.Contains(got, secret) {
			t.Fatalf("structured secret %q survived: %s", secret, got)
		}
	}
	if !strings.Contains(got, `"total_tokens":42`) {
		t.Fatalf("usage accounting was over-redacted: %s", got)
	}
}

func TestLedgerDedupeKeysAreBoundedAndCanonical(t *testing.T) {
	ls := NewLedgerStore(context.Background(), "dedupe-test")
	ls.append = func(_, _, _ string) error { return nil }
	for _, key := range []string{strings.Repeat("x", maxDedupeKeyBytes+1), " leading", "line\nbreak", string([]byte{0xff})} {
		err := ls.Append(&facade.RunEvent{RunID: "dedupe-test", Type: facade.RunEventToolCallCompleted, DedupeKey: key})
		if err == nil {
			t.Fatalf("invalid dedupe key %q was accepted", key)
		}
	}
	if err := ls.Append(&facade.RunEvent{RunID: "dedupe-test", Type: facade.RunEventToolCallCompleted, DedupeKey: "tool:12:call_abc-1"}); err != nil {
		t.Fatalf("valid structured dedupe key rejected: %v", err)
	}
}

func TestLedgerStoreRejectsCrossRunAccess(t *testing.T) {
	ls := NewLedgerStore(context.Background(), "run-a")
	ls.read = func(_ uint64, _ int) ([]*facade.RunEvent, error) { return nil, nil }
	if _, err := ls.Query("run-b", 0, 1); err == nil {
		t.Fatal("bound ledger store read another run")
	}
	if err := ls.Append(&facade.RunEvent{RunID: "run-b", Type: facade.RunEventRunStarted}); err == nil {
		t.Fatal("bound ledger store appended an event for another run")
	}
	mismatched := NewLedgerStore(worker.WithCallID(context.Background(), "attempt-a"), "attempt-b")
	if _, err := mismatched.Query("attempt-b", 0, 1); err == nil {
		t.Fatal("ledger store ignored its attempt-context task identity")
	}
}

func TestLedgerQueryClampsCallerLimit(t *testing.T) {
	ls := NewLedgerStore(context.Background(), "bounded-query")
	gotLimit := 0
	ls.read = func(_ uint64, limit int) ([]*facade.RunEvent, error) {
		gotLimit = limit
		return nil, nil
	}
	if _, err := ls.Query("bounded-query", 0, maxJournalQueryLimit+1); err != nil {
		t.Fatal(err)
	}
	if gotLimit != maxJournalQueryLimit {
		t.Fatalf("limit = %d, want hard cap %d", gotLimit, maxJournalQueryLimit)
	}
	if _, err := decodeJournalRows("[" + strings.Repeat(fmt.Sprintf(`{"seq":1,"payload":"%s"},`, "x"), maxJournalQueryLimit+1) + `{}]`); err == nil {
		t.Fatal("oversized journal rows decoded, want bounded rejection")
	}
}
