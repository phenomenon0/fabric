package worker

import (
	"context"
	"strings"
	"testing"

	"github.com/phenomenon0/fabric/internal/journal"
)

func TestJournalRunEventRejectsOversizedMetadataBeforeTransport(t *testing.T) {
	w := &Worker{}
	ctx := context.WithValue(WithCallID(context.Background(), "task-1"), workerKey{}, w)
	err := JournalRunEvent(ctx, "RUN_EVENT", `{}`, strings.Repeat("k", journal.MaxDedupeKeyBytes+1))
	remote, ok := err.(*RemoteError)
	if !ok || remote.E.GetCode() != "SCHEMA_MISMATCH" {
		t.Fatalf("error = %#v, want local non-retryable SCHEMA_MISMATCH", err)
	}
}
