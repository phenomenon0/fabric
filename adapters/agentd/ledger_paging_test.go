package agentd

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric/store"
	"github.com/phenomenon0/fabric/worker"
)

func TestLedgerRecoveryPagesPastFormerRowCeiling(t *testing.T) {
	s, err := store.Open(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	now := time.Unix(1_700_000_000, 0)
	id, _, err := s.Submit(now, store.Submission{Queue: "batch", Capability: "agent.run", Idempotent: true})
	if err != nil {
		t.Fatal(err)
	}
	if admitted, err := s.Admit(now, id); err != nil || !admitted {
		t.Fatalf("admit: admitted=%v err=%v", admitted, err)
	}
	epoch, err := s.Lease(now, id, "worker-a", now.Add(time.Hour), nil)
	if err != nil {
		t.Fatal(err)
	}
	const eventCount = 1100
	for i := 0; i < eventCount; i++ {
		if err := s.AppendRunEvent(now, id, epoch, "worker-a", "RUN_EVENT", `{"payload":null}`, fmt.Sprintf("event:%04d", i)); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	ls := NewLedgerStoreWithReader(context.Background(), id, s)
	events, err := ls.Query(facade.RunID(id), 0, 0)
	if err != nil {
		t.Fatalf("complete paged recovery: %v", err)
	}
	if len(events) != eventCount {
		t.Fatalf("recovered %d events, want %d", len(events), eventCount)
	}
	if events[len(events)-1].DedupeKey != "event:1099" {
		t.Fatalf("last recovered key = %q", events[len(events)-1].DedupeKey)
	}
	one, err := ls.Query(facade.RunID(id), 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(one) != 1 || one[0].DedupeKey != "event:0000" {
		t.Fatalf("logical one-event query crossed lifecycle rows incorrectly: %+v", one)
	}
}

func TestLedgerPointLookupIndexAdvancesFromCachedCursor(t *testing.T) {
	rows := make([]journalRow, 0, 1102)
	rows = append(rows, journalRow{Seq: 1, Type: "SUBMITTED"})
	for i := 0; i < 1100; i++ {
		rows = append(rows, journalRow{
			Seq: uint64(i + 2), TSMs: int64(i), Type: "RUN_EVENT",
			Payload: `{"payload":null}`, Key: fmt.Sprintf("cached:%04d", i),
		})
	}
	rows = append(rows, journalRow{Seq: 1102, Type: "RENEWED"})

	pageCalls := 0
	visited := 0
	readPage := func(_ context.Context, taskID string, after uint64, limit uint32) (*worker.RunJournalPage, error) {
		pageCalls++
		if taskID != "cached-run" {
			t.Fatalf("page task = %q", taskID)
		}
		page := make([]journalRow, 0, limit)
		more := false
		for _, row := range rows {
			if row.Seq <= after {
				continue
			}
			if len(page) == int(limit) {
				more = true
				break
			}
			page = append(page, row)
		}
		wire, err := json.Marshal(page)
		if err != nil {
			return nil, err
		}
		next := after
		if len(page) > 0 {
			next = page[len(page)-1].Seq
		}
		return &worker.RunJournalPage{EventsJSON: string(wire), NextSeq: next, HasMore: more}, nil
	}
	ls := &LedgerStore{taskID: "cached-run", cacheDedupe: make(map[string]journalRow)}
	ls.refreshIndex = func(after uint64, visit func(journalRow) error) (uint64, error) {
		_, _, cursor, err := scanJournalRowsWith(context.Background(), "cached-run", after, 0, readPage, func(batch []journalRow) error {
			for _, row := range batch {
				visited++
				if err := visit(row); err != nil {
					return err
				}
			}
			return nil
		})
		return cursor, err
	}
	last, err := ls.GetLastSeqNum("cached-run")
	if err != nil || last != 1101 {
		t.Fatalf("initial last seq = %d, err=%v", last, err)
	}
	if event, err := ls.GetEventByDedupeKey(context.Background(), "cached-run", "cached:1099"); err != nil || event == nil {
		t.Fatalf("cached dedupe lookup = %+v, err=%v", event, err)
	}
	rows = append(rows, journalRow{Seq: 1103, TSMs: 1103, Type: "RUN_EVENT", Payload: `{"payload":null}`, Key: "cached:new"})
	if event, err := ls.GetEventByDedupeKey(context.Background(), "cached-run", "cached:new"); err != nil || event == nil {
		t.Fatalf("incremental dedupe lookup = %+v, err=%v", event, err)
	}
	if visited != len(rows) {
		t.Fatalf("index visited %d rows across refreshes, want %d (each row once)", visited, len(rows))
	}
	if pageCalls != 7 {
		t.Fatalf("point lookups made %d page calls, want 5 initial + 1 tail check + 1 incremental", pageCalls)
	}
}
