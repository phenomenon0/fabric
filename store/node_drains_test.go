package store

// Schema rev-6 node_drains seam tests (FNDW11-01): journaled coordinator
// operator-drain markers — write/read, validation refusals, journal-less
// refusal, checkpoint StateDigest survival.

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/transitionlog"
)

func nodeDrainFx(t *testing.T) (*Store, *transitionlog.Memory, time.Time) {
	t.Helper()
	l := transitionlog.NewMemory()
	startJournalTerm(t, l, 1)
	s, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "fabric.db"),
		JournalConfig{Log: l, Term: 1, Import: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, l, time.Unix(1757000000, 0)
}

func TestNodeDrainWriteReadUpsert(t *testing.T) {
	s, _, now := nodeDrainFx(t)
	now2 := now.Add(time.Minute)
	if err := s.UpsertNodeDrain(now, "node-a", NodeDrainStateDraining, now.UnixMilli(), 0,
		[]string{"boot-a"}, 0, 0); err != nil {
		t.Fatal(err)
	}
	row, found, err := s.NodeDrainRow("node-a")
	if err != nil || !found || row.State != NodeDrainStateDraining ||
		row.SinceMS != now.UnixMilli() || row.DoneMS != 0 || len(row.Boots) != 1 || row.Boots[0] != "boot-a" {
		t.Fatalf("row = %+v found=%v err=%v", row, found, err)
	}
	// Completion upsert replaces the image.
	if err := s.UpsertNodeDrain(now2, "node-a", NodeDrainStateDrained, now.UnixMilli(),
		now2.UnixMilli(), []string{"boot-a"}, 2, 3); err != nil {
		t.Fatal(err)
	}
	row, found, err = s.NodeDrainRow("node-a")
	if err != nil || !found || row.State != NodeDrainStateDrained ||
		row.DoneMS != now2.UnixMilli() || row.SessionsClosed != 2 || row.LeasesReleased != 3 ||
		row.UpdatedAtMS != now2.UnixMilli() {
		t.Fatalf("completed row = %+v found=%v err=%v", row, found, err)
	}
	// Enumeration lists both nodes ordered.
	if err := s.UpsertNodeDrain(now, "node-b", NodeDrainStateDraining, now.UnixMilli(), 0, nil, 0, 0); err != nil {
		t.Fatal(err)
	}
	all, err := s.ListNodeDrains()
	if err != nil || len(all) != 2 || all[0].Node != "node-a" || all[1].Node != "node-b" {
		t.Fatalf("list = %+v err=%v", all, err)
	}
	if _, found, err := s.NodeDrainRow("node-zz"); err != nil || found {
		t.Fatalf("absent row: found=%v err=%v", found, err)
	}
}

func TestNodeDrainValidationRefusals(t *testing.T) {
	s, _, now := nodeDrainFx(t)
	cases := []struct {
		name  string
		mut   func() error
		check func(err error) bool
	}{
		{"bad node", func() error {
			return s.UpsertNodeDrain(now, "bad node", NodeDrainStateDraining, 1, 0, nil, 0, 0)
		}, func(err error) bool { return errors.Is(err, ErrNodeDrainInvalid) }},
		{"bad state", func() error {
			return s.UpsertNodeDrain(now, "node-a", "flying", 1, 0, nil, 0, 0)
		}, func(err error) bool { return errors.Is(err, ErrNodeDrainInvalid) }},
		{"zero since", func() error {
			return s.UpsertNodeDrain(now, "node-a", NodeDrainStateDraining, 0, 0, nil, 0, 0)
		}, func(err error) bool { return errors.Is(err, ErrNodeDrainInvalid) }},
		{"done before since", func() error {
			return s.UpsertNodeDrain(now, "node-a", NodeDrainStateDrained, 100, 50, nil, 0, 0)
		}, func(err error) bool { return errors.Is(err, ErrNodeDrainInvalid) }},
		{"unsorted boots", func() error {
			return s.UpsertNodeDrain(now, "node-a", NodeDrainStateDraining, 1, 0, []string{"b2", "b1"}, 0, 0)
		}, func(err error) bool { return errors.Is(err, ErrNodeDrainInvalid) }},
		{"duplicate boots", func() error {
			return s.UpsertNodeDrain(now, "node-a", NodeDrainStateDraining, 1, 0, []string{"b1", "b1"}, 0, 0)
		}, func(err error) bool { return errors.Is(err, ErrNodeDrainInvalid) }},
		{"negative counter", func() error {
			return s.UpsertNodeDrain(now, "node-a", NodeDrainStateDraining, 1, 0, nil, -1, 0)
		}, func(err error) bool { return errors.Is(err, ErrNodeDrainInvalid) }},
	}
	for _, tc := range cases {
		if err := tc.mut(); !tc.check(err) {
			t.Fatalf("%s: err = %v", tc.name, err)
		}
	}
	if all, err := s.ListNodeDrains(); err != nil || len(all) != 0 {
		t.Fatalf("refused writes left rows: %+v err=%v", all, err)
	}
}

func TestNodeDrainRequiresJournal(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	now := time.Unix(1757000000, 0)
	if err := s.UpsertNodeDrain(now, "node-a", NodeDrainStateDraining, now.UnixMilli(), 0, nil, 0, 0); !errors.Is(err, ErrNodeDrainRequiresJournal) {
		t.Fatalf("local-store write = %v, want ErrNodeDrainRequiresJournal", err)
	}
}

func TestNodeDrainRowsSurviveCheckpointRecovery(t *testing.T) {
	s, l, now := nodeDrainFx(t)
	if err := s.UpsertNodeDrain(now, "node-a", NodeDrainStateDrained, now.UnixMilli(),
		now.Add(time.Minute).UnixMilli(), []string{"boot-a"}, 1, 1); err != nil {
		t.Fatal(err)
	}
	wantDigest, err := s.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil { // host lost
		t.Fatal(err)
	}
	// Fresh projection replaying the journal reconstructs the same row and
	// digest.
	recovered, err := OpenJournal(t.Context(), filepath.Join(t.TempDir(), "fabric2.db"),
		JournalConfig{Log: l, Term: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	row, found, err := recovered.NodeDrainRow("node-a")
	if err != nil || !found || row.State != NodeDrainStateDrained || len(row.Boots) != 1 ||
		row.SessionsClosed != 1 || row.LeasesReleased != 1 {
		t.Fatalf("replayed row = %+v found=%v err=%v", row, found, err)
	}
	d2, err := recovered.StateDigest(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if d2 != wantDigest {
		t.Fatalf("StateDigest diverged after recovery: %s != %s", d2, wantDigest)
	}
}
