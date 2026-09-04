package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	fabricv0 "github.com/phenomenon0/fabric/proto/fabric/v0"
)

// TestMigrateReadsPreContractSucceededRow opens a database with the task
// shape from before typed capability contracts existed. Migration must add the
// new columns with empty defaults, and Get must still decode the terminal row;
// this is the rolling-upgrade input Await is required to support.
func TestMigrateReadsPreContractSucceededRow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	legacySchema := []string{
		`CREATE TABLE queues (
			queue_id TEXT PRIMARY KEY, weight REAL NOT NULL, pass REAL NOT NULL DEFAULT 0,
			max_running INTEGER, max_pending INTEGER, quota_json TEXT,
			budget_micro INTEGER, budget_window_ms INTEGER, spent_micro INTEGER NOT NULL DEFAULT 0,
			window_started_at INTEGER
		) STRICT`,
		`CREATE TABLE tasks (
			task_id TEXT PRIMARY KEY, queue_id TEXT NOT NULL, capability TEXT NOT NULL,
			scope TEXT NOT NULL DEFAULT '', attrs_json TEXT NOT NULL DEFAULT '{}',
			requires_json TEXT NOT NULL, request_fp BLOB NOT NULL, request BLOB,
			request_ref TEXT, inputs_json TEXT NOT NULL DEFAULT '[]', idempotency_key TEXT,
			idempotent INTEGER NOT NULL, priority INTEGER NOT NULL DEFAULT 0,
			est_cost_micro INTEGER NOT NULL DEFAULT 0, cost_micro INTEGER, state TEXT NOT NULL,
			block_reason TEXT, attempt INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL DEFAULT 3,
			lease_owner TEXT, lease_epoch INTEGER NOT NULL DEFAULT 0, lease_until INTEGER,
			reserved_json TEXT, not_before INTEGER, deadline INTEGER, created_at INTEGER NOT NULL,
			updated_at INTEGER NOT NULL, finalized_at INTEGER, result BLOB, result_ref TEXT,
			error_json TEXT, trace_json TEXT NOT NULL DEFAULT '{}',
			CHECK ((finalized_at IS NULL) = (state NOT IN ('succeeded','failed','cancelled')))
		) STRICT`,
		`CREATE TABLE task_events (
			task_id TEXT NOT NULL, seq INTEGER NOT NULL, ts INTEGER NOT NULL, epoch INTEGER NOT NULL,
			type TEXT NOT NULL, payload_json TEXT, dedupe_key TEXT,
			PRIMARY KEY (task_id, seq)
		) STRICT`,
	}
	for _, stmt := range legacySchema {
		if _, err := db.Exec(stmt); err != nil {
			db.Close()
			t.Fatalf("create legacy schema: %v", err)
		}
	}
	if _, err := db.Exec(`INSERT INTO queues(queue_id,weight) VALUES('batch',1)`); err != nil {
		db.Close()
		t.Fatalf("insert legacy queue: %v", err)
	}
	const ms = int64(1798804800000)
	if _, err := db.Exec(`INSERT INTO tasks
		(task_id,queue_id,capability,scope,attrs_json,requires_json,request_fp,request,
		 inputs_json,idempotent,priority,est_cost_micro,state,attempt,max_attempts,
		 lease_epoch,created_at,updated_at,finalized_at,result,trace_json)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		"legacy-succeeded", "batch", "test.echo", "", "{}", "{}", []byte("request"), []byte("payload"),
		"[]", 1, 0, 0, "succeeded", 0, 3, 0, ms, ms, ms, []byte("result"), "{}"); err != nil {
		db.Close()
		t.Fatalf("insert legacy task: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO tasks
		(task_id,queue_id,capability,scope,attrs_json,requires_json,request_fp,request,
		 inputs_json,idempotent,priority,est_cost_micro,state,attempt,max_attempts,
		 lease_epoch,created_at,updated_at,trace_json)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		"legacy-pending", "batch", "test.echo", "", "{}", "{}", []byte("request"), []byte("payload"),
		"[]", 1, 0, 0, "pending", 0, 3, 0, ms, ms, "{}"); err != nil {
		db.Close()
		t.Fatalf("insert legacy pending task: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close legacy db: %v", err)
	}

	s, err := Open(path)
	if err != nil {
		t.Fatalf("migrate legacy db: %v", err)
	}
	task, err := s.Get("legacy-succeeded")
	if err != nil {
		t.Fatalf("get migrated task: %v", err)
	}
	if task.State != "succeeded" || string(task.Result) != "result" {
		t.Fatalf("migrated task = state %q result %q, want succeeded/result", task.State, task.Result)
	}
	if task.RequestType != "" || len(task.ReplyFP) != 0 || task.ReplyType != "" || len(task.ContractFP) != 0 || task.CapabilityTimeoutMS != 0 {
		t.Fatalf("legacy contract fields = type %q reply_fp %x reply_type %q contract_fp %x timeout %d, want all empty",
			task.RequestType, task.ReplyFP, task.ReplyType, task.ContractFP, task.CapabilityTimeoutMS)
	}
	pending, err := s.Get("legacy-pending")
	if err != nil {
		t.Fatalf("get migrated pending task: %v", err)
	}
	if pending.State != "failed" || pending.FinalizedAt.IsZero() {
		t.Fatalf("legacy pending state=%q finalized=%v, want terminal failed", pending.State, pending.FinalizedAt)
	}
	if pending.Error.GetCode() != "SCHEMA_MISMATCH" || pending.Error.GetRetryable() {
		t.Fatalf("legacy pending error=%v, want non-retryable SCHEMA_MISMATCH", pending.Error)
	}
	if n := countEvents(t, s, "legacy-pending", "FAILED"); n != 1 {
		t.Fatalf("legacy pending FAILED events=%d, want one upgrade event", n)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close migrated store: %v", err)
	}
	// Simulate an old coordinator being rolled back after the first upgrade:
	// it can still insert an all-default legacy row into the now-current schema.
	// The next current coordinator must retire that row too, rather than
	// dispatching it to an incompatible worker, even though no ALTER is needed.
	rollbackDB, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatalf("open rollback db: %v", err)
	}
	if _, err := rollbackDB.Exec(`INSERT INTO tasks
		(task_id,queue_id,capability,requires_json,request_fp,idempotent,state,created_at,updated_at)
		VALUES(?,?,?,?,?,?,?,?,?)`, "legacy-rollback", "batch", "test.echo", "{}", []byte("request"), 1, "pending", ms, ms); err != nil {
		rollbackDB.Close()
		t.Fatalf("insert rollback task: %v", err)
	}
	if err := rollbackDB.Close(); err != nil {
		t.Fatalf("close rollback db: %v", err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatalf("reopen migrated db: %v", err)
	}
	defer s.Close()
	rollback, err := s.Get("legacy-rollback")
	if err != nil {
		t.Fatalf("get rollback task: %v", err)
	}
	if rollback.State != "failed" || rollback.Error.GetCode() != "SCHEMA_MISMATCH" {
		t.Fatalf("rollback task state=%q error=%v, want failed SCHEMA_MISMATCH", rollback.State, rollback.Error)
	}
}

func TestCurrentOpenRetiresAnUntypedNonterminalRow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "current.db")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("open current db: %v", err)
	}
	id := submit(t, s, Submission{Idempotent: true})
	if err := s.Close(); err != nil {
		t.Fatalf("close current db: %v", err)
	}

	// This models an old/interrupted coordinator writing defaults after the
	// schema has already been upgraded. The next current Open must retire it,
	// even though no ALTER runs on this open.
	s, err = Open(path)
	if err != nil {
		t.Fatalf("reopen current db: %v", err)
	}
	defer s.Close()
	got, err := s.Get(id)
	if err != nil {
		t.Fatalf("get retired row: %v", err)
	}
	if got.State != "failed" || got.Error.GetCode() != "SCHEMA_MISMATCH" || got.FinalizedAt.IsZero() {
		t.Fatalf("retired row = state %q error %v finalized %v, want failed SCHEMA_MISMATCH terminal row", got.State, got.Error, got.FinalizedAt)
	}
}

var t0 = time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)

func open(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "fabric.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func submit(t *testing.T, s *Store, sub Submission) string {
	t.Helper()
	if sub.Queue == "" {
		sub.Queue = "batch"
	}
	if sub.Capability == "" {
		sub.Capability = "test.echo"
	}
	if sub.RequestFP == nil {
		sub.RequestFP = []byte("fp")
	}
	id, _, err := s.Submit(t0, sub)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	return id
}

func TestReservedByNodeUsesTheFrozenLeaseNodeAfterWorkerDeletion(t *testing.T) {
	s := open(t)
	if err := s.UpsertWorker(t0, &fabricv0.Advert{
		WorkerId: "node-a.boot-a", Node: "node-a", BootId: "boot-a",
		Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 1000}},
	}); err != nil {
		t.Fatalf("upsert worker: %v", err)
	}
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	if _, err := s.LeaseAt(t0, id, "node-a.boot-a", "node-a", t0.Add(time.Minute), map[string]int64{"cpu_milli": 100}); err != nil {
		t.Fatalf("lease at node: %v", err)
	}
	if err := s.DeleteWorker("node-a.boot-a"); err != nil {
		t.Fatalf("delete worker: %v", err)
	}
	got, err := s.ReservedByNode()
	if err != nil {
		t.Fatalf("reserved by node: %v", err)
	}
	if got["node-a"]["cpu_milli"] != 100 {
		t.Fatalf("reserved by node = %#v, want node-a/cpu_milli=100 after worker deletion", got)
	}
}

func TestUpsertWorkerRejectsAIdentityTupleMismatch(t *testing.T) {
	s := open(t)
	for _, ad := range []*fabricv0.Advert{
		{WorkerId: "node.boot", Node: "other", BootId: "boot"},
		{WorkerId: "node", Node: "node", BootId: "boot"},
		{WorkerId: "node.*.boot", Node: "node", BootId: "boot"},
	} {
		if err := s.UpsertWorker(t0, ad); err == nil {
			t.Errorf("UpsertWorker(%q,%q,%q) accepted an invalid identity", ad.GetWorkerId(), ad.GetNode(), ad.GetBootId())
		}
	}
	if err := s.UpsertWorker(t0, &fabricv0.Advert{
		WorkerId: "node.boot", Node: "node", BootId: "boot",
	}); err != nil {
		t.Fatalf("valid worker identity rejected: %v", err)
	}
}

func TestUpsertWorkerRejectsInvalidFreeCapacity(t *testing.T) {
	s := open(t)
	base := func() *fabricv0.Advert {
		return &fabricv0.Advert{
			WorkerId: "node.boot", Node: "node", BootId: "boot",
			Total: &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 100}},
		}
	}
	cases := []*fabricv0.Advert{
		func() *fabricv0.Advert { ad := base(); ad.Total.Units["cpu_milli"] = -1; return ad }(),
		func() *fabricv0.Advert {
			ad := base()
			ad.Free = &fabricv0.Resources{Units: map[string]int64{"cpu_milli": -1}}
			return ad
		}(),
		func() *fabricv0.Advert {
			ad := base()
			ad.Free = &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 101}}
			return ad
		}(),
		func() *fabricv0.Advert {
			ad := base()
			ad.Free = &fabricv0.Resources{Units: map[string]int64{"vram_bytes": 1}}
			return ad
		}(),
	}
	for _, ad := range cases {
		if err := s.UpsertWorker(t0, ad); err == nil {
			t.Errorf("UpsertWorker accepted invalid capacity total=%v free=%v", ad.GetTotal().GetUnits(), ad.GetFree().GetUnits())
		}
	}
	valid := base()
	valid.Free = &fabricv0.Resources{Units: map[string]int64{"cpu_milli": 50}}
	if err := s.UpsertWorker(t0, valid); err != nil {
		t.Fatalf("valid capacity rejected: %v", err)
	}
}

// The fence is the whole phase. This is the test a critic mutates: delete
// `AND lease_epoch=?` or `AND lease_owner=?` from COMMIT in tasks.go and it
// must go red, because without them a worker whose lease was reaped and
// reassigned can still write a result over the task the new owner is running.
func TestCommitIsFencedOnEpochAndOwner(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), map[string]int64{"cpu_milli": 1000})
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	if epoch != 1 {
		t.Fatalf("first lease epoch = %d, want 1", epoch)
	}

	for _, c := range []struct {
		name   string
		epoch  uint64
		worker string
		why    string
	}{
		{"stale epoch", epoch - 1, "omen/a", "a reaped-then-reassigned owner still holds its old epoch"},
		{"future epoch", epoch + 1, "omen/a", "an epoch nobody has minted must not act"},
		{"another worker at the same epoch", epoch, "omen/b",
			"lease_epoch is 1 for every task on its first attempt, so the epoch alone is not an identity"},
	} {
		if err := s.Commit(t0, id, c.epoch, c.worker, []byte("stale"), "", nil); !errors.Is(err, ErrLeaseLost) {
			t.Errorf("%s: Commit err = %v, want ErrLeaseLost (%s)", c.name, err, c.why)
		}
	}

	if err := s.Commit(t0, id, epoch, "omen/a", []byte("real"), "", nil); err != nil {
		t.Fatalf("Commit by the lease holder: %v", err)
	}
	// And once committed, the same holder cannot commit twice: the state
	// predicate is the other half of the fence, so exactly one COMPLETED event
	// exists per task however many times a result is delivered.
	if err := s.Commit(t0, id, epoch, "omen/a", []byte("again"), "", nil); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("second Commit err = %v, want ErrLeaseLost", err)
	}
	task, err := s.Get(id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if string(task.Result) != "real" {
		t.Errorf("result = %q, want the lease holder's", task.Result)
	}
	if n := countEvents(t, s, id, "COMPLETED"); n != 1 {
		t.Errorf("COMPLETED events = %d, want exactly 1", n)
	}
}

func TestStartRenewFailAreFencedToo(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	// A worker that mixes up two task ids, or one whose lease was reassigned,
	// must not be able to start, heartbeat or fail somebody else's attempt —
	// §5.3 round 3 put lease_owner in all four predicates for this reason.
	if err := s.Start(t0, id, epoch, "omen/b"); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("Start by a foreign worker = %v, want ErrLeaseLost", err)
	}
	// RENEW is batched per worker (§5.3), so its fence reports by naming the
	// lease rather than by returning an error: a stale epoch in the batch must
	// come back in lost[] while the rest of the batch is renewed.
	lost, err := s.Renew(t0, "omen/a", []LeaseRef{{TaskID: id, Epoch: epoch + 1}}, t0.Add(time.Minute))
	if err != nil {
		t.Fatalf("Renew: %v", err)
	}
	if len(lost) != 1 || lost[0] != id {
		t.Errorf("Renew at a stale epoch lost = %v, want [%s]", lost, id)
	}
	if err := s.Fail(t0, id, epoch, "omen/b", &fabricv0.Error{Code: "TIMEOUT"}, true, time.Second); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("Fail by a foreign worker = %v, want ErrLeaseLost", err)
	}
	if err := s.Start(t0, id, epoch, "omen/a"); err != nil {
		t.Fatalf("Start by the holder: %v", err)
	}
}

func TestWorkerOperationsRejectAnExpiredLeaseAtTheBoundary(t *testing.T) {
	s := open(t)
	expired := func(name string) (string, uint64) {
		t.Helper()
		id := submit(t, s, Submission{Capability: name, Idempotent: true})
		mustAdmit(t, s, id)
		epoch, err := s.LeaseAt(t0, id, "worker-a", "node-a", t0, nil)
		if err != nil {
			t.Fatalf("lease %s: %v", name, err)
		}
		return id, epoch
	}

	startID, startEpoch := expired("test.start-expired")
	if err := s.Start(t0, startID, startEpoch, "worker-a"); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("Start at lease_until=now: %v, want ErrLeaseLost", err)
	}
	progressID, progressEpoch := expired("test.progress-expired")
	if err := s.Progress(t0, progressID, progressEpoch, "worker-a", "{}"); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("Progress at lease_until=now: %v, want ErrLeaseLost", err)
	}
	commitID, commitEpoch := expired("test.commit-expired")
	if err := s.Commit(t0, commitID, commitEpoch, "worker-a", []byte("result"), "", nil); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("Commit at lease_until=now: %v, want ErrLeaseLost", err)
	}
	failID, failEpoch := expired("test.fail-expired")
	if err := s.Fail(t0, failID, failEpoch, "worker-a", &fabricv0.Error{Code: "TIMEOUT"}, true, time.Second); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("Fail at lease_until=now: %v, want ErrLeaseLost", err)
	}
	blockID, blockEpoch := expired("test.block-expired")
	if err := s.Block(t0, blockID, blockEpoch, "worker-a", "approval"); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("Block at lease_until=now: %v, want ErrLeaseLost", err)
	}
	eventID, eventEpoch := expired("test.event-expired")
	if err := s.AppendRunEvent(t0, eventID, eventEpoch, "worker-a", "RUN_STARTED", `{}`, "run:1"); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("AppendRunEvent at lease_until=now: %v, want ErrLeaseLost", err)
	}
	renewID, renewEpoch := expired("test.renew-expired")
	lost, err := s.Renew(t0, "worker-a", []LeaseRef{{TaskID: renewID, Epoch: renewEpoch}}, t0.Add(time.Minute))
	if err != nil {
		t.Fatalf("Renew at lease_until=now: %v", err)
	}
	if len(lost) != 1 || lost[0] != renewID {
		t.Errorf("Renew at lease_until=now lost=%v, want [%s]", lost, renewID)
	}

	// Reap uses the same inclusive boundary: an expiry exactly at now is no
	// longer authority and must be recovered without waiting another tick.
	reaped, err := s.Reap(t0)
	if err != nil {
		t.Fatalf("Reap at equality boundary: %v", err)
	}
	if len(reaped) != 7 {
		t.Fatalf("Reap at equality boundary recovered %d tasks, want 7", len(reaped))
	}
}

// §5.4: a duplicate Submit under the same key returns the id that already
// exists rather than creating a second task. Without it, an at-least-once
// client (a retrying HTTP caller, a resumed agent) doubles every job.
func TestIdempotencyKeyReturnsTheSameTask(t *testing.T) {
	s := open(t)
	sub := Submission{Queue: "batch", Capability: "test.echo", RequestFP: []byte("fp"),
		IdempotencyKey: "run-42", Idempotent: true}
	first, existing, err := s.Submit(t0, sub)
	if err != nil || existing {
		t.Fatalf("first submit: id=%s existing=%v err=%v", first, existing, err)
	}
	second, existing, err := s.Submit(t0.Add(time.Second), sub)
	if err != nil {
		t.Fatalf("second submit: %v", err)
	}
	if !existing || second != first {
		t.Errorf("duplicate submit = (%s, existing=%v), want (%s, true)", second, existing, first)
	}
	// The same key in a different queue is a different task: the index is
	// (queue_id, idempotency_key), because a queue is the unit of policy.
	sub.Queue = "agents"
	third, existing, err := s.Submit(t0, sub)
	if err != nil {
		t.Fatalf("third submit: %v", err)
	}
	if existing || third == first {
		t.Errorf("same key in another queue collided with %s", first)
	}
}

// §5.3 REAP, the branch that makes crash-resume safe for system.reboot and
// social.post: a non-idempotent capability whose lease expired is blocked for a
// human, never re-run (Invariant XII).
func TestReapBlocksNonIdempotentAndBacksOffIdempotent(t *testing.T) {
	s := open(t)
	risky := submit(t, s, Submission{Capability: "system.reboot", Idempotent: false, MaxAttempts: 1})
	safe := submit(t, s, Submission{Capability: "llm.generate", Idempotent: true, MaxAttempts: 3})
	for _, id := range []string{risky, safe} {
		mustAdmit(t, s, id)
		if _, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil); err != nil {
			t.Fatalf("lease %s: %v", id, err)
		}
	}

	expiry := t0.Add(31 * time.Second)
	reaped, err := s.Reap(expiry)
	if err != nil {
		t.Fatalf("reap: %v", err)
	}
	if len(reaped) != 2 {
		t.Fatalf("reaped %d tasks, want 2", len(reaped))
	}

	got := mustGet(t, s, risky)
	if got.State != "blocked" || got.BlockReason != "INTERRUPTED_NON_IDEMPOTENT" {
		t.Errorf("non-idempotent task = %s/%s, want blocked/INTERRUPTED_NON_IDEMPOTENT", got.State, got.BlockReason)
	}
	if got.Attempt != 1 {
		t.Errorf("blocked task attempt = %d, want 1: it ran once and must never run again", got.Attempt)
	}

	got = mustGet(t, s, safe)
	if got.State != "pending" {
		t.Errorf("idempotent task = %s, want pending: retries re-enter through admission", got.State)
	}
	// §5.1's curve: attempt⁴ seconds ± 10 %, jittered per row so a hundred
	// tasks reaped off one dead worker do not all become admissible in the
	// same cycle and re-stampede whatever survived.
	lo, hi := expiry.Add(900*time.Millisecond), expiry.Add(1100*time.Millisecond)
	if got.NotBefore.Before(lo) || got.NotBefore.After(hi) {
		t.Errorf("not_before = %v, want within [%v,%v] (now + attempt⁴ s ± 10 %%)", got.NotBefore, lo, hi)
	}
	if got.NotBefore.Equal(expiry.Add(time.Second)) {
		t.Logf("not_before landed exactly on the un-jittered value; that is 1-in-21, not a failure")
	}
	// The epoch is not reset, which is what makes the dead owner's late COMMIT
	// still fail the fence.
	if got.LeaseEpoch != 1 {
		t.Errorf("lease_epoch after reap = %d, want it left at 1", got.LeaseEpoch)
	}
}

func TestReapFailsAfterMaxAttempts(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true, MaxAttempts: 1})
	mustAdmit(t, s, id)
	if _, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil); err != nil {
		t.Fatalf("lease: %v", err)
	}
	if _, err := s.Reap(t0.Add(31 * time.Second)); err != nil {
		t.Fatalf("reap: %v", err)
	}
	got := mustGet(t, s, id)
	if got.State != "failed" || got.FinalizedAt.IsZero() {
		t.Fatalf("state=%s finalized=%v, want failed with a finalized_at", got.State, got.FinalizedAt)
	}
	// §4.2: the sentinel's Retryable is a default, and this branch overrides it.
	// A client that resubmitted here would re-run work the coordinator has
	// already given up on.
	if got.Error.GetCode() != "WORKER_LOST" || got.Error.GetRetryable() {
		t.Errorf("error = %v, want WORKER_LOST with retryable=false", got.Error)
	}
}

// §7: weight 10 vs 1 yields a 10:1 dispatch ratio, and a queue that was idle
// banks no credit — it neither starves nor monopolises when it fills.
func TestStridePickIsFairByWeightAndDoesNotBankIdleCredit(t *testing.T) {
	s := open(t)
	// interactive weight 10, batch weight 1 (§7's seeded table).
	for i := 0; i < 400; i++ {
		for _, q := range []string{"interactive", "batch"} {
			id := submit(t, s, Submission{Queue: q, Idempotent: true})
			mustAdmit(t, s, id)
		}
	}
	// 330 dispatches at 10:1 is 300 and 30 — and it leaves the two busy queues
	// with a pass around 31M, far enough ahead that a queue rejoining at pass 0
	// would win many picks in a row rather than one.
	counts := dispatch(t, s, 330)
	if counts["interactive"] < 299 || counts["interactive"] > 301 {
		t.Errorf("interactive got %d of 330 dispatches, want 300 ±1", counts["interactive"])
	}
	if counts["batch"] < 29 || counts["batch"] > 31 {
		t.Errorf("batch got %d of 330 dispatches, want 30 ±1", counts["batch"])
	}

	// background has been idle the whole time while the others advanced their
	// pass. If an idle queue banked credit, filling it now would let it win
	// every pick until it caught up — that is the starvation this reset exists
	// to prevent (Kueue's weight-0 trap in another shape).
	for i := 0; i < 50; i++ {
		id := submit(t, s, Submission{Queue: "background", Idempotent: true})
		mustAdmit(t, s, id)
	}
	after := dispatch(t, s, 30)
	// Weight 0.25 against 10 and 1 is one dispatch in 45, so at most one here.
	// Without Submit's catch-up UPDATE background rejoins at pass 0 and takes
	// eight picks in a row clawing back to the others' pass; the bound is sized
	// to tell those two apart.
	if after["background"] > 2 {
		t.Errorf("a queue that filled after being idle took %d of the next 30 dispatches, want at most 1; "+
			"it banked credit while it was empty", after["background"])
	}
	if after["interactive"] < 25 {
		t.Errorf("interactive took only %d of the next 30 dispatches; the idle queue starved it", after["interactive"])
	}
}

// dispatch runs n stride picks, promoting each one, and reports the split. It
// leases nothing, so max_running never bites and the only thing under test is
// the pass arithmetic.
func dispatch(t *testing.T, s *Store, n int) map[string]int {
	t.Helper()
	counts := map[string]int{}
	for i := 0; i < n; i++ {
		q, err := s.Pick(nil)
		if err != nil {
			t.Fatalf("pick: %v", err)
		}
		if q == "" {
			t.Fatalf("pick %d returned no queue", i)
		}
		counts[q]++
		if err := s.Promote(q, 1); err != nil {
			t.Fatalf("promote: %v", err)
		}
	}
	return counts
}

// §8.5: the budget is admission. The second task does not fit the window, and
// the counter rolls rather than accumulating forever.
func TestBudgetWindowRollsAndRefuses(t *testing.T) {
	s := open(t)
	if err := s.SetQueue(Queue{ID: "batch", Weight: 1, MaxRunning: ptr[int64](2),
		BudgetMicro: ptr[int64](100), BudgetWindowMS: ptr[int64](60_000)}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	ok, _, err := s.Spend(t0, "batch", 60)
	if err != nil || !ok {
		t.Fatalf("first spend: ok=%v err=%v", ok, err)
	}
	ok, retryAfter, err := s.Spend(t0.Add(time.Second), "batch", 60)
	if err != nil {
		t.Fatalf("second spend: %v", err)
	}
	if ok {
		t.Error("120 micro-USD was admitted against a 100 budget")
	}
	if retryAfter != 59*time.Second {
		t.Errorf("retry_after = %v, want the time to the window reset (59s)", retryAfter)
	}
	// Same window, still refused.
	if ok, _, _ := s.Spend(t0.Add(30*time.Second), "batch", 60); ok {
		t.Error("the refusal did not hold for the rest of the window")
	}
	// Window rolled.
	if ok, _, _ := s.Spend(t0.Add(61*time.Second), "batch", 60); !ok {
		t.Error("the window did not roll after budget_window_ms")
	}
	// An unbounded queue is never refused: NULL budget_micro means no budget,
	// not a budget of zero.
	if ok, _, _ := s.Spend(t0, "agents", 1_000_000); !ok {
		t.Error("a queue with no budget refused a spend")
	}
}

// §8.5's other half: the actual cost from Complete corrects the estimate, and
// an adapter that reports nothing leaves the estimate standing rather than
// billing zero.
func TestCompleteCorrectsTheSpendFromActual(t *testing.T) {
	s := open(t)
	if err := s.SetQueue(Queue{ID: "batch", Weight: 1, BudgetMicro: ptr[int64](1000), BudgetWindowMS: ptr[int64](60_000)}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	run := func(est int64, actual *int64) int64 {
		id := submit(t, s, Submission{EstCostMicro: est, Idempotent: true})
		if ok, _, err := s.SpendTask(t0, id); err != nil || !ok {
			t.Fatalf("spend: ok=%v err=%v", ok, err)
		}
		mustAdmit(t, s, id)
		epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil)
		if err != nil {
			t.Fatalf("lease: %v", err)
		}
		if err := s.Commit(t0, id, epoch, "omen/a", nil, "", actual); err != nil {
			t.Fatalf("commit: %v", err)
		}
		qs, err := s.Queues()
		if err != nil {
			t.Fatalf("queues: %v", err)
		}
		for _, q := range qs {
			if q.ID == "batch" {
				return q.SpentMicro
			}
		}
		t.Fatal("no batch queue")
		return 0
	}
	if got := run(100, ptr[int64](40)); got != 40 {
		t.Errorf("spent = %d after an actual of 40 against an estimate of 100, want 40", got)
	}
	if got := run(100, nil); got != 140 {
		t.Errorf("spent = %d after an unreported cost, want 140: an adapter that reports "+
			"nothing must leave the estimate standing, not be billed zero", got)
	}
	if got := run(0, ptr[int64](25)); got != 165 {
		t.Errorf("spent = %d after a zero estimate reported an actual of 25, want 165: "+
			"a zero estimate still belongs to a budget window", got)
	}
}

func TestCompleteCostCorrectionSaturatesInsteadOfOverflowingSQLite(t *testing.T) {
	s := open(t)
	const maxInt64 = int64(^uint64(0) >> 1)
	if err := s.SetQueue(Queue{ID: "batch", Weight: 1,
		BudgetMicro: ptr[int64](maxInt64), BudgetWindowMS: ptr[int64](60_000)}); err != nil {
		t.Fatal(err)
	}
	id := submit(t, s, Submission{EstCostMicro: maxInt64 - 10, Idempotent: true})
	if ok, _, err := s.SpendTask(t0, id); err != nil || !ok {
		t.Fatalf("spend: ok=%v err=%v", ok, err)
	}
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(time.Minute), nil)
	if err != nil {
		t.Fatal(err)
	}
	actual := maxInt64
	if err := s.Commit(t0, id, epoch, "omen/a", nil, "", &actual); err != nil {
		t.Fatal(err)
	}
	if got := spent(t, s, "batch"); got != maxInt64 {
		t.Fatalf("spent = %d, want saturated max int64", got)
	}
}

func TestCompleteNeverCreditsAWindowDifferentFromTheOneCharged(t *testing.T) {
	s := open(t)
	if err := s.SetQueue(Queue{ID: "batch", Weight: 1,
		BudgetMicro: ptr[int64](1000), BudgetWindowMS: ptr[int64](60_000)}); err != nil {
		t.Fatal(err)
	}
	id := submit(t, s, Submission{EstCostMicro: 100, Idempotent: true})
	if ok, _, err := s.SpendTask(t0, id); err != nil || !ok {
		t.Fatalf("charge first window: ok=%v err=%v", ok, err)
	}
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(2*time.Minute), nil)
	if err != nil {
		t.Fatal(err)
	}
	// Roll to a new window and charge unrelated work there.
	if ok, _, err := s.Spend(t0.Add(61*time.Second), "batch", 10); err != nil || !ok {
		t.Fatalf("charge second window: ok=%v err=%v", ok, err)
	}
	actual := int64(0)
	if err := s.Commit(t0.Add(62*time.Second), id, epoch, "omen/a", nil, "", &actual); err != nil {
		t.Fatal(err)
	}
	if got := spent(t, s, "batch"); got != 10 {
		t.Fatalf("new-window spend = %d, want 10; completion credited a window it was never charged in", got)
	}
}

// Watch is what Await is built on: it replays the journal from the start, so a
// caller that subscribes after the task already finished still sees COMPLETED.
func TestWatchReplaysThenFollows(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := s.Watch(ctx, id)
	for _, want := range []string{"SUBMITTED", "ADMITTED", "ASSIGNED"} {
		if got := (<-ch).Type; got != want {
			t.Fatalf("replayed event = %s, want %s", got, want)
		}
	}
	if err := s.Commit(t0, id, epoch, "omen/a", nil, "", nil); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if got := (<-ch).Type; got != "COMPLETED" {
		t.Errorf("followed event = %s, want COMPLETED", got)
	}
}

func mustAdmit(t *testing.T, s *Store, id string) {
	t.Helper()
	admitted, err := s.Admit(t0, id)
	if err != nil {
		t.Fatalf("admit %s: %v", id, err)
	}
	if !admitted {
		t.Fatalf("admit %s: no row moved", id)
	}
}

func mustGet(t *testing.T, s *Store, id string) *Task {
	t.Helper()
	got, err := s.Get(id)
	if err != nil {
		t.Fatalf("get %s: %v", id, err)
	}
	return got
}

func countEvents(t *testing.T, s *Store, id, typ string) int {
	t.Helper()
	evs, err := s.Events(id, 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	n := 0
	for _, e := range evs {
		if e.Type == typ {
			n++
		}
	}
	return n
}

// §5.1: a retryable failure re-enters through PENDING, not straight back to
// eligible. That is what makes the retry pay the backoff and pass admission
// again; a failure that went back to eligible would be re-placed on the next
// 5 s cycle, which is a crash loop with a 5 s period.
func TestRetryableFailureGoesBackThroughPendingAndWaitsOutTheBackoff(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true, MaxAttempts: 3})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), map[string]int64{"cpu_milli": 1000})
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	if err := s.Start(t0, id, epoch, "omen/a"); err != nil {
		t.Fatalf("start: %v", err)
	}

	failedAt := t0.Add(5 * time.Second)
	werr := &fabricv0.Error{Code: "TIMEOUT", Retryable: true, Message: "model timed out"}
	if err := s.Fail(failedAt, id, epoch, "omen/a", werr, true, 2*time.Second); err != nil {
		t.Fatalf("fail: %v", err)
	}

	got, err := s.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "pending" {
		t.Fatalf("state = %q after a retryable failure, want pending", got.State)
	}
	if want := failedAt.Add(2 * time.Second); !got.NotBefore.Equal(want) {
		t.Errorf("not_before = %v, want %v (now + backoff)", got.NotBefore, want)
	}
	if !got.FinalizedAt.IsZero() {
		t.Errorf("finalized_at = %v; a task that will retry is not finalized", got.FinalizedAt)
	}
	if got.LeaseOwner != "" || !got.LeaseUntil.IsZero() {
		t.Errorf("the failed attempt kept owner=%q until=%v; the lease is released", got.LeaseOwner, got.LeaseUntil)
	}
	if got.Error.GetCode() != "TIMEOUT" {
		t.Errorf("error = %v, want the failure's reason on the row while it waits", got.Error)
	}

	// The backoff is enforced by ADMIT's not_before predicate, which is the
	// only thing standing between a failing task and the next cycle.
	admitted, err := s.Admit(failedAt.Add(time.Second), id)
	if err != nil {
		t.Fatal(err)
	}
	if admitted {
		t.Error("ADMIT let the task through before its backoff elapsed")
	}
	admitted, err = s.Admit(failedAt.Add(2*time.Second), id)
	if err != nil {
		t.Fatal(err)
	}
	if !admitted {
		t.Fatal("ADMIT refused the task after its backoff elapsed")
	}
	got, err = s.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "eligible" {
		t.Errorf("state = %q, want eligible", got.State)
	}
	if got.Error != nil {
		t.Errorf("the admitted retry still carries %v; the stale reason would be "+
			"reported as this attempt's failure", got.Error)
	}

	// max_attempts is the row's own ceiling, whatever the error says about
	// being retryable: keep failing and the task stops coming back.
	for att := 2; att <= 3; att++ {
		if _, err := s.Admit(failedAt.Add(time.Hour), id); err != nil {
			t.Fatal(err)
		}
		epoch, err = s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil)
		if err != nil {
			t.Fatalf("lease %d: %v", att, err)
		}
		if err := s.Fail(failedAt, id, epoch, "omen/a", werr, true, time.Second); err != nil {
			t.Fatalf("fail %d: %v", att, err)
		}
	}
	if got, _ := s.Get(id); got.Attempt != 3 || got.State != "failed" {
		t.Errorf("attempt=%d state=%q at max_attempts=3, want the third attempt to be final",
			got.Attempt, got.State)
	}
}

// §4's Deadline. Work whose answer is already too late is finalized before it
// can be admitted: admitting it spends the queue's budget and a placement round
// trip on a result nobody can use. A task that is already running is left to
// its lease — stopping it needs the cancel round trip, and Cancel owns that.
func TestExpiredDeadlinesCancelOnlyWorkThatHasNotStarted(t *testing.T) {
	s := open(t)
	late := submit(t, s, Submission{Idempotent: true, Deadline: t0.Add(time.Second)})
	admittedLate := submit(t, s, Submission{Idempotent: true, Deadline: t0.Add(time.Second)})
	mustAdmit(t, s, admittedLate)
	// §14's blocked is a task waiting on a human, and a human who did not
	// answer inside the deadline is precisely what a deadline is for. Sweeping
	// only pending and eligible left it in the approvals queue forever, still
	// asking for a decision about work whose answer is already too late, and
	// its caller's Await never returned.
	blockedLate := submit(t, s, Submission{Idempotent: true, Deadline: t0.Add(time.Second),
		BlockReason: "APPROVAL_REQUIRED"})
	running := submit(t, s, Submission{Idempotent: true, Deadline: t0.Add(time.Second)})
	mustAdmit(t, s, running)
	epoch, err := s.Lease(t0, running, "omen/a", t0.Add(30*time.Second), nil)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	if err := s.Start(t0, running, epoch, "omen/a"); err != nil {
		t.Fatalf("start: %v", err)
	}
	live := submit(t, s, Submission{Idempotent: true, Deadline: t0.Add(time.Hour)})

	now := t0.Add(2 * time.Second)
	ids, err := s.ExpireDeadlines(now)
	if err != nil {
		t.Fatalf("expire: %v", err)
	}
	if len(ids) != 3 {
		t.Fatalf("expired %v, want the pending, the eligible and the blocked one", ids)
	}
	for _, id := range []string{late, admittedLate, blockedLate} {
		got, err := s.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if got.State != "cancelled" {
			t.Errorf("%s state = %q, want cancelled", id, got.State)
		}
		if got.Error.GetCode() != "TIMEOUT" {
			t.Errorf("%s error = %v, want TIMEOUT: the caller has to be told why", id, got.Error)
		}
		if got.FinalizedAt.IsZero() {
			t.Errorf("%s has no finalized_at; cancelled is terminal", id)
		}
		// And it stays cancelled: an expired task must not be admitted after.
		if admitted, err := s.Admit(now, id); err != nil || admitted {
			t.Errorf("%s was admitted after its deadline expired (err %v)", id, err)
		}
	}
	if got, _ := s.Get(running); got.State != "running" {
		t.Errorf("a running task was finalized under it at %q; the lease owns it", got.State)
	}
	if got, _ := s.Get(live); got.State != "pending" {
		t.Errorf("a task inside its deadline was expired: state = %q", got.State)
	}
	// And it is off the approvals queue, which is the operator-visible half:
	// a list of decisions that includes ones nobody can act on any more is a
	// list operators stop reading.
	blocked, err := s.Blocked(10)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range blocked {
		if b.ID == blockedLate {
			t.Errorf("%s is still awaiting approval after its deadline passed", b.ID)
		}
	}

	// Idempotent in the reaper's sense: a second sweep finds nothing left and
	// writes no second CANCELLED event.
	if ids, err := s.ExpireDeadlines(now.Add(time.Second)); err != nil || len(ids) != 0 {
		t.Errorf("second sweep expired %v (err %v), want nothing", ids, err)
	}
	evs, err := s.Events(late, 0)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range evs {
		if e.Type == "CANCELLED" {
			n++
		}
	}
	if n != 1 {
		t.Errorf("CANCELLED events = %d, want exactly 1", n)
	}
}

// The ALTER list is applied on every open and its duplicate-column error is
// swallowed, which means a fresh database exercises none of it: the only path
// that runs the ALTER for real is a database created before the column existed.
// That path is the one that breaks in production and never in a test, so it is
// the one worth writing down.
func TestOpenAddsAColumnToAnOlderDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fabric.db")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	id, _, err := s.Submit(t0, Submission{
		Queue: "batch", Capability: "test.echo", RequestFP: []byte("fp"),
		RequestType: "fabric.test.Request", ReplyFP: []byte("reply"),
		ReplyType: "fabric.test.Reply", ContractFP: []byte("contract"),
		CapabilityTimeoutMS: 1000, Idempotent: true,
	})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	// Roll the schema back to before §13.2's delegation handle was added.
	if _, err := s.w.Exec(`ALTER TABLE tasks DROP COLUMN parent`); err != nil {
		t.Fatalf("drop parent: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	s2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen an older database: %v", err)
	}
	defer s2.Close()
	if _, err := s2.w.Exec(`UPDATE tasks SET parent=? WHERE task_id=?`, "p", id); err != nil {
		t.Errorf("parent was not restored on open: %v", err)
	}
	// The data survived: this is ALTER, not a rebuild.
	if got, err := s2.Get(id); err != nil || got.State != "pending" {
		t.Errorf("task after migration = %v (err %v), want the row it was", got, err)
	}
}

// Before this, Submission.Parent was set by nothing and read by nothing: the
// column existed only via the ALTER in migrate.go and a raw UPDATE in
// TestOpenAddsAColumnToAnOlderDatabase above. This is the test that fails if
// Submit stops writing it, or scanTask's column order drifts from taskCols
// and starts reading a neighboring column's value back as Parent.
func TestParentRoundTripsThroughSubmitAndGet(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true, Parent: "child-cell/parent-task-1"})
	got, err := s.Get(id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Parent != "child-cell/parent-task-1" {
		t.Errorf("Parent = %q, want %q", got.Parent, "child-cell/parent-task-1")
	}

	// A locally submitted task (no Parent) must read back empty, not the
	// previous row's value or some sentinel — strOrNil(sub.Parent) has to
	// write SQL NULL, not the empty string, for that to hold.
	localID := submit(t, s, Submission{Idempotent: true})
	local, err := s.Get(localID)
	if err != nil {
		t.Fatalf("get local: %v", err)
	}
	if local.Parent != "" {
		t.Errorf("Parent of a local submit = %q, want empty", local.Parent)
	}
}

// The journal is append-only and every writer is retried, so idempotence is the
// index's job: agentd's dedupe trick keyed on (task_id, dedupe_key). Without it
// a lease renewed every 10 s writes three RENEWED rows per 30 s lease and the
// journal's dominant content is heartbeats.
func TestTheJournalDedupesRepeatedWritesOfOneFact(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	for i := 0; i < 3; i++ {
		at := t0.Add(time.Duration(i+1) * 10 * time.Second)
		if _, err := s.Renew(at, "omen/a", []LeaseRef{{TaskID: id, Epoch: epoch}}, at.Add(30*time.Second)); err != nil {
			t.Fatalf("renew %d: %v", i, err)
		}
	}
	evs, err := s.Events(id, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, seqs := 0, map[uint64]bool{}
	for _, e := range evs {
		if seqs[e.Seq] {
			t.Errorf("seq %d appears twice; seq is per task and gapless", e.Seq)
		}
		seqs[e.Seq] = true
		if e.Type == "RENEWED" {
			n++
		}
	}
	if n != 1 {
		t.Errorf("RENEWED events = %d after three renewals of one lease, want 1 per epoch", n)
	}
	// And a renewal that fails the fence writes nothing at all: the journal
	// records what happened, and that renewal did not.
	if _, err := s.Renew(t0, "omen/a", []LeaseRef{{TaskID: id, Epoch: epoch + 1}},
		t0.Add(time.Minute)); err != nil {
		t.Fatalf("renew at a stale epoch: %v", err)
	}
	if got := countEvents(t, s, id, "RENEWED"); got != 1 {
		t.Errorf("RENEWED events = %d after a renewal that lost the lease, want 1", got)
	}
}

// spent reads one queue's window counter.
func spent(t *testing.T, s *Store, queue string) int64 {
	t.Helper()
	qs, err := s.Queues()
	if err != nil {
		t.Fatalf("queues: %v", err)
	}
	for _, q := range qs {
		if q.ID == queue {
			return q.SpentMicro
		}
	}
	t.Fatalf("no queue %q", queue)
	return 0
}

// §8.5 is a budget for work. A task that was charged at admission and is then
// cancelled or expired before any worker ran it is work that never happened, so
// the money has to come back: without the refund the window's counter only ever
// goes up on cancelled traffic, and after enough of it the queue starts
// refusing tasks it has the budget for — a starvation with no visible cause.
//
// The line is "did an attempt start", not "is it terminal": a task cancelled
// mid-flight had a worker running it, and a metered provider has already
// charged for that.
func TestCancelRefundsOnlyWhatWasChargedAndNeverRan(t *testing.T) {
	s := open(t)
	if err := s.SetQueue(Queue{ID: "batch", Weight: 1,
		BudgetMicro: ptr[int64](1000), BudgetWindowMS: ptr[int64](60_000)}); err != nil {
		t.Fatalf("set queue: %v", err)
	}
	charge := func(id string, est int64) {
		t.Helper()
		if ok, _, err := s.SpendTask(t0, id); err != nil || !ok {
			t.Fatalf("spend: ok=%v err=%v", ok, err)
		}
		mustAdmit(t, s, id)
	}

	// Charged, admitted, never leased: the whole estimate comes back.
	waiting := submit(t, s, Submission{EstCostMicro: 100, Idempotent: true})
	charge(waiting, 100)
	if _, _, err := s.Cancel(t0, waiting, "changed my mind"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if got := spent(t, s, "batch"); got != 0 {
		t.Errorf("spent = %d after cancelling a task that never ran, want 0", got)
	}

	// Charged, admitted, leased: an attempt started, so the estimate stands.
	// §8.5 corrects it from Complete.cost_micro, which a cancel does not have.
	started := submit(t, s, Submission{EstCostMicro: 100, Idempotent: true})
	charge(started, 100)
	if _, err := s.Lease(t0, started, "omen/a", t0.Add(30*time.Second), nil); err != nil {
		t.Fatalf("lease: %v", err)
	}
	if _, _, err := s.Cancel(t0, started, "too slow"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if got := spent(t, s, "batch"); got != 100 {
		t.Errorf("spent = %d after cancelling an attempt that had started, want 100", got)
	}

	// Never charged (still pending, admission never reached it): nothing to
	// give back, and the refund must not invent a credit.
	pending := submit(t, s, Submission{EstCostMicro: 100, Idempotent: true})
	if _, _, err := s.Cancel(t0, pending, "never mind"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if got := spent(t, s, "batch"); got != 100 {
		t.Errorf("spent = %d after cancelling an uncharged task, want it unchanged at 100", got)
	}

	// The deadline sweep is the same rule, applied set-wise.
	expiring := submit(t, s, Submission{EstCostMicro: 250, Idempotent: true, Deadline: t0.Add(time.Second)})
	charge(expiring, 250)
	if got := spent(t, s, "batch"); got != 350 {
		t.Fatalf("spent = %d before the sweep, want 350", got)
	}
	if ids, err := s.ExpireDeadlines(t0.Add(2 * time.Second)); err != nil || len(ids) != 1 {
		t.Fatalf("expire: ids=%v err=%v", ids, err)
	}
	if got := spent(t, s, "batch"); got != 100 {
		t.Errorf("spent = %d after the deadline sweep, want 100: an expired task never ran", got)
	}
}

// §5.1 draws two edges out of blocked and the reaper is the only thing that
// puts a task there, so with neither edge implemented every interrupted
// non-idempotent task was permanent. These are §14's approve and reject, at the
// level that owns the state.
func TestBlockedTaskCanBeResumedOrRejectedAndOnlyOnce(t *testing.T) {
	s := open(t)
	block := func() string {
		t.Helper()
		id := submit(t, s, Submission{Idempotent: false, MaxAttempts: 3})
		mustAdmit(t, s, id)
		if _, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), nil); err != nil {
			t.Fatalf("lease: %v", err)
		}
		if _, err := s.Reap(t0.Add(31 * time.Second)); err != nil {
			t.Fatalf("reap: %v", err)
		}
		if got := mustGet(t, s, id); got.State != "blocked" {
			t.Fatalf("state = %q, want blocked", got.State)
		}
		return id
	}

	approved := block()
	if err := s.Resume(t0.Add(time.Minute), approved); err != nil {
		t.Fatalf("resume: %v", err)
	}
	got := mustGet(t, s, approved)
	if got.State != "eligible" {
		t.Errorf("state = %q, want eligible: §5.1 resumes to placement, not back through admission", got.State)
	}
	if got.BlockReason != "" {
		t.Errorf("block_reason = %q, want it cleared: the task is no longer blocked", got.BlockReason)
	}
	if !got.FinalizedAt.IsZero() {
		t.Errorf("finalized_at = %v on a resumed task", got.FinalizedAt)
	}
	if n := countEvents(t, s, approved, "RESUMED"); n != 1 {
		t.Errorf("RESUMED events = %d, want 1", n)
	}
	// Two approvals of the same task move it once. The state predicate is the
	// fence here: the lease that produced the block is long gone.
	if err := s.Resume(t0.Add(2*time.Minute), approved); !errors.Is(err, ErrNotFound) {
		t.Errorf("second resume = %v, want ErrNotFound", err)
	}

	refused := block()
	if err := s.Reject(t0.Add(time.Minute), refused, "not safe to rerun"); err != nil {
		t.Fatalf("reject: %v", err)
	}
	got = mustGet(t, s, refused)
	if got.State != "failed" {
		t.Errorf("state = %q, want failed (§5.1's blocked --reject--> failed)", got.State)
	}
	if got.FinalizedAt.IsZero() {
		t.Error("a rejected task has no finalized_at; failed is terminal")
	}
	if got.Error.GetCode() != "CANCELLED" || got.Error.GetMessage() != "rejected: not safe to rerun" {
		t.Errorf("error = %v, want the human's reason on the row (Invariant VIII)", got.Error)
	}
	if err := s.Reject(t0.Add(2*time.Minute), refused, "again"); !errors.Is(err, ErrNotFound) {
		t.Errorf("second reject = %v, want ErrNotFound", err)
	}
	// And neither edge touches a task that was never blocked.
	live := submit(t, s, Submission{Idempotent: true})
	if err := s.Resume(t0, live); !errors.Is(err, ErrNotFound) {
		t.Errorf("resume of a pending task = %v, want ErrNotFound", err)
	}
}

// §7 and §8.5 refuse a task at admission every cycle for as long as the queue
// is full. Recording that unconditionally rewrote error_json and updated_at on
// every held task twelve times a minute, and recorded nothing a watcher could
// wake on. Hold writes once per reason and journals it once.
func TestHoldWritesTheReasonOnceAndJournalsIt(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	full := &fabricv0.Error{Code: "ADMISSION_REJECTED", Retryable: true, Message: "queue batch is at max_running"}
	for i := 0; i < 5; i++ {
		if err := s.Hold(t0.Add(time.Duration(i)*5*time.Second), id, full); err != nil {
			t.Fatalf("hold: %v", err)
		}
	}
	got := mustGet(t, s, id)
	if got.State != "pending" {
		t.Errorf("state = %q, want pending: a refusal is backpressure, not a failure", got.State)
	}
	if got.Error.GetCode() != "ADMISSION_REJECTED" {
		t.Errorf("error = %v, want the refusal on the row", got.Error)
	}
	if !got.UpdatedAt.Equal(t0) {
		t.Errorf("updated_at = %v, want %v: re-recording the same refusal is not a change to the task",
			got.UpdatedAt, t0)
	}
	if n := countEvents(t, s, id, "HELD"); n != 1 {
		t.Errorf("HELD events = %d after five identical refusals, want 1; the journal must not "+
			"grow at cycle rate", n)
	}
	// A different reason is a different fact, so it is recorded.
	if err := s.Hold(t0.Add(time.Minute), id, &fabricv0.Error{Code: "BUDGET_EXCEEDED", Retryable: true}); err != nil {
		t.Fatalf("hold budget: %v", err)
	}
	if n := countEvents(t, s, id, "HELD"); n != 2 {
		t.Errorf("HELD events = %d after the reason changed, want 2", n)
	}
	if got := mustGet(t, s, id); got.Error.GetCode() != "BUDGET_EXCEEDED" {
		t.Errorf("error = %v, want the newest reason", got.Error)
	}
	// And a task that is no longer pending is not annotated at all.
	mustAdmit(t, s, id)
	if err := s.Hold(t0.Add(2*time.Minute), id, full); err != nil {
		t.Fatalf("hold after admit: %v", err)
	}
	if got := mustGet(t, s, id); got.Error != nil {
		t.Errorf("an admitted task carries %v; ADMIT cleared it and Hold must not put it back", got.Error)
	}
}

// Close has to leave the directory as it found it. SQLite deletes -wal and -shm
// when the last connection to the database closes, and a read-only connection
// cannot do that cleanup — so closing the writer first left both files behind
// and every t.TempDir cleanup was racing a live handle.
func TestCloseLeavesNoWALSidecars(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "fabric.db")
	s, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	id := submit(t, s, Submission{Idempotent: true})
	// The read through the second pool is the point: with no reader connection
	// open, the writer is the last one out either way and the bug hides.
	if _, err := s.Get(id); err != nil {
		t.Fatalf("get: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if _, err := os.Stat(path + suffix); !os.IsNotExist(err) {
			t.Errorf("%s survived Close (stat err %v)", filepath.Base(path+suffix), err)
		}
	}
}

// The reaper fails every lease a dead worker held in ONE transaction, so its
// jitter has to be per row. An expression evaluated once per statement gives
// the whole set the same not_before, and the herd that just lost its worker
// becomes admissible in the same cycle and lands together on whatever replaced
// it — the failure the jitter exists to prevent, invisible in a single-task
// test because one row is one draw either way.
func TestTheReaperJittersEveryRowSeparately(t *testing.T) {
	s := open(t)
	const n = 20
	ids := make([]string, n)
	for i := range ids {
		ids[i] = submit(t, s, Submission{Idempotent: true, MaxAttempts: 3})
		mustAdmit(t, s, ids[i])
		if _, err := s.Lease(t0, ids[i], "omen/dead", t0.Add(30*time.Second), nil); err != nil {
			t.Fatalf("lease: %v", err)
		}
	}
	expiry := t0.Add(31 * time.Second)
	if reaped, err := s.Reap(expiry); err != nil {
		t.Fatalf("reap: %v", err)
	} else if len(reaped) != n {
		t.Fatalf("reaped %d, want %d: one dead worker, one transaction", len(reaped), n)
	}

	seen := map[int64]int{}
	lo, hi := expiry.Add(900*time.Millisecond), expiry.Add(1100*time.Millisecond)
	for _, id := range ids {
		got := mustGet(t, s, id)
		if got.NotBefore.Before(lo) || got.NotBefore.After(hi) {
			t.Fatalf("not_before = %v, outside attempt⁴ s ± 10 %% [%v,%v]", got.NotBefore, lo, hi)
		}
		seen[got.NotBefore.UnixMilli()]++
	}
	// 20 draws over a 200 ms band: the odds of one value winning all of them by
	// chance are nil, so a single bucket means the expression was evaluated
	// once for the statement rather than once per row.
	if len(seen) < 2 {
		t.Fatalf("all %d reaped tasks share one not_before; the whole herd retries in the "+
			"same cycle and stampedes whichever worker replaced the dead one", n)
	}
}

// Backoff is the same curve on the non-crash path (a retryable failure), and it
// carries the same jitter for the same reason: a batch that failed together —
// one model that OOMs, one API that 429s — must not come back together.
func TestBackoffIsTheAttemptCurveWithJitter(t *testing.T) {
	for _, attempt := range []int64{0, 1, 2, 3} {
		want := attempt
		if want < 1 {
			want = 1
		}
		base := time.Duration(want*want*want*want) * time.Second
		lo, hi := time.Duration(float64(base)*0.9), time.Duration(float64(base)*1.1)
		seen := map[time.Duration]bool{}
		for i := 0; i < 20; i++ {
			d := Backoff(attempt)
			if d < lo || d > hi {
				t.Fatalf("Backoff(%d) = %v, want within [%v,%v] (attempt⁴ s ± 10 %%)",
					attempt, d, lo, hi)
			}
			seen[d] = true
		}
		if len(seen) < 2 {
			t.Errorf("Backoff(%d) returned one value in 20 calls; without jitter every task "+
				"that failed in the same second retries in the same second", attempt)
		}
	}
}

// LEASE is guarded by state='eligible' and nothing else — no epoch, no owner —
// because the epoch it fences with is the one it is about to mint. That guard
// is the only thing standing between a cancel and a lease: Cancel does not
// wait for a cycle, so it lands in the gap between the placement pass reading
// an eligible row and granting it. Without the predicate the coordinator would
// hand a worker a task the caller has already been told is cancelled.
func TestALeaseCannotLandOnATaskThatWasJustCancelled(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true, MaxAttempts: 3})
	mustAdmit(t, s, id)

	if _, _, err := s.Cancel(t0, id, "operator changed their mind"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if _, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), map[string]int64{"cpu_milli": 1000}); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("Lease on a cancelled task = %v, want ErrLeaseLost", err)
	}

	got := mustGet(t, s, id)
	if got.State != "cancelled" {
		t.Errorf("state = %q after the refused lease, want cancelled: the failed LEASE must "+
			"not move the row", got.State)
	}
	if got.LeaseOwner != "" || !got.LeaseUntil.IsZero() || got.LeaseEpoch != 0 {
		t.Errorf("owner=%q until=%v epoch=%d; a refused lease mints nothing and reserves "+
			"nothing, or the worker holds capacity for work that will never run",
			got.LeaseOwner, got.LeaseUntil, got.LeaseEpoch)
	}
	if got.Attempt != 0 {
		t.Errorf("attempt = %d, want 0: nothing ran", got.Attempt)
	}
	if n := countEvents(t, s, id, "ASSIGNED"); n != 0 {
		t.Errorf("%d ASSIGNED events on a task that was never leased", n)
	}
}

// TestCancelReportsTheLeaseItTookAway is why Cancel returns the owner and epoch
// instead of the caller reading them first. Cancel does not wait for a cycle,
// so it lands in the gap between a placement pass reading an eligible row and
// granting it: a caller that looked the task up, saw no owner, and then
// cancelled would send the Cancel command to nobody, and the worker that won
// the lease a millisecond later would run a task the caller has already been
// told is cancelled — and be refused on the fence when it reported the result.
// The owner has to come out of the same transaction that did the cancelling.
func TestCancelReportsTheLeaseItTookAway(t *testing.T) {
	s := open(t)

	// Nothing leased: there is nobody to interrupt, and inventing an owner
	// would aim a Cancel at a worker subject nobody is subscribed to.
	free := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, free)
	owner, _, err := s.Cancel(t0, free, "changed my mind")
	if err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if owner != "" {
		t.Errorf("cancelling an unleased task reported owner %q, want none", owner)
	}

	// Leased: the owner and the epoch it was granted, read before the same
	// statement clears lease_owner.
	held := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, held)
	epoch, err := s.Lease(t0, held, "omen/a", t0.Add(30*time.Second), nil)
	if err != nil {
		t.Fatalf("lease: %v", err)
	}
	owner, got, err := s.Cancel(t0, held, "too slow")
	if err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if owner != "omen/a" || got != epoch {
		t.Errorf("cancel reported %q at epoch %d, want omen/a at %d: the Cancel command is "+
			"addressed to that worker and fenced on that epoch", owner, got, epoch)
	}
}

// A task can be blocked more than once: §14 blocks it at Submit, and §5.3's
// reaper parks every interrupted non-idempotent attempt in blocked after that.
// The human's second answer has to be as visible as the first — a RESUMED row
// is what a Watch consumer wakes on, and appendEvent is ON CONFLICT DO NOTHING,
// so a dedupe key scoped to the task alone silently dropped it. The row moved,
// the journal said nothing, and anything waiting on the approval waited
// forever.
func TestASecondApprovalOfTheSameTaskIsItsOwnJournalRow(t *testing.T) {
	s := open(t)
	// Non-idempotent: that is what makes the reaper block it rather than send
	// it back to pending, which is the only way a task reaches blocked twice.
	id := submit(t, s, Submission{BlockReason: "APPROVAL_REQUIRED"})

	if err := s.Resume(t0, id); err != nil {
		t.Fatalf("first approval: %v", err)
	}
	if _, err := s.Admit(t0, id); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if _, err := s.Lease(t0, id, "w1", t0.Add(30*time.Second), map[string]int64{"cpu_milli": 100}); err != nil {
		t.Fatalf("lease: %v", err)
	}
	reaped, err := s.Reap(t0.Add(31 * time.Second))
	if err != nil {
		t.Fatalf("reap: %v", err)
	}
	if len(reaped) != 1 || reaped[0].State != "blocked" {
		t.Fatalf("reap = %+v, want one task blocked: a non-idempotent attempt whose lease "+
			"expired is exactly §5.3's INTERRUPTED_NON_IDEMPOTENT case", reaped)
	}

	if err := s.Resume(t0.Add(32*time.Second), id); err != nil {
		t.Fatalf("second approval: %v", err)
	}
	if n := countEvents(t, s, id, "RESUMED"); n != 2 {
		t.Errorf("RESUMED rows = %d, want 2: the human answered twice and both answers "+
			"moved the task, so both belong in the journal", n)
	}
	// Still deduped within the attempt: a retried approval call is one answer.
	if err := s.Resume(t0.Add(33*time.Second), id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("third approval = %v, want ErrNotFound", err)
	}
	if n := countEvents(t, s, id, "RESUMED"); n != 2 {
		t.Errorf("RESUMED rows after a repeated delivery = %d, want 2", n)
	}
}

// dedupeKeys reads the journal's dedupe column, which Events() does not expose
// because nothing outside the store branches on it. §14's approval flow is the
// one place the key itself is the contract: it is what makes a decision
// delivered twice — a retried HTTP call, a replayed queue message — apply once.
func dedupeKeys(t *testing.T, s *Store, id string) map[string]string {
	t.Helper()
	rows, err := s.r.Query(`SELECT type, COALESCE(dedupe_key,'') FROM task_events WHERE task_id=?`, id)
	if err != nil {
		t.Fatalf("dedupe keys: %v", err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var typ, key string
		if err := rows.Scan(&typ, &key); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out[typ] = key
	}
	return out
}

// §14: a task that needs a human is born blocked, not born pending. The block
// is set inside the submitting transaction because the alternative — insert as
// pending, then move it — leaves a window in which the admission cycle can see
// a dangerous task as eligible and place it, which is exactly the thing the
// approval was for.
//
// The two dedupe keys are the other half, and both are per attempt.
// `approval-req:<task>:<attempt>` asks again when a task is blocked again;
// `approval:<task>:<attempt>` answers once per question. Scoping the answer to
// the task alone was wrong in the direction that loses a journal row: the
// reaper parks every interrupted non-idempotent attempt in blocked (§5.3), so
// a task approved, run, interrupted and approved again moved twice and only
// the first RESUMED was ever written — appendEvent is ON CONFLICT DO NOTHING,
// and a Watch consumer waiting on the second approval waited forever.
func TestAnApprovalGatedTaskIsBornBlockedAndItsDecisionIsDeduped(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true, BlockReason: "APPROVAL_REQUIRED"})

	got := mustGet(t, s, id)
	if got.State != "blocked" {
		t.Fatalf("state = %q, want blocked: a submit that needed approval must never be "+
			"visible to admission as pending", got.State)
	}
	if got.BlockReason != "APPROVAL_REQUIRED" {
		t.Errorf("block_reason = %q, want APPROVAL_REQUIRED: the row has to say which kind "+
			"of block this is, or Resume cannot tell an approval from a reaped lease",
			got.BlockReason)
	}
	keys := dedupeKeys(t, s, id)
	if want := "approval-req:" + id + ":0"; keys["BLOCKED"] != want {
		t.Errorf("BLOCKED dedupe key = %q, want %q", keys["BLOCKED"], want)
	}

	if err := s.Resume(t0, id); err != nil {
		t.Fatalf("resume: %v", err)
	}
	// Back to pending, not straight to eligible: this task was never leased, so
	// it has never been through admission — sending it to eligible would let an
	// approved task skip its queue's quota and budget entirely, which is the
	// one way an approval could make a task *less* controlled than a normal one.
	if got := mustGet(t, s, id); got.State != "pending" {
		t.Errorf("state after approval = %q, want pending: the approval is a decision, not "+
			"an admission", got.State)
	}
	if got := mustGet(t, s, id); got.BlockReason != "" {
		t.Errorf("block_reason = %q after approval, want cleared", got.BlockReason)
	}
	if want := "approval:" + id + ":0"; dedupeKeys(t, s, id)["RESUMED"] != want {
		t.Errorf("RESUMED dedupe key = %q, want %q", dedupeKeys(t, s, id)["RESUMED"], want)
	}
	// A second delivery of the same answer is refused, so an approval UI that
	// retries cannot resurrect a task that has since moved on.
	if err := s.Resume(t0, id); !errors.Is(err, ErrNotFound) {
		t.Errorf("second approval = %v, want ErrNotFound", err)
	}

	// And the other answer is terminal: rejected work fails with a reason a
	// caller in Await is actually handed.
	other := submit(t, s, Submission{Idempotent: true, BlockReason: "APPROVAL_REQUIRED"})
	if err := s.Reject(t0, other, "not on production"); err != nil {
		t.Fatalf("reject: %v", err)
	}
	rejected := mustGet(t, s, other)
	if rejected.State != "failed" {
		t.Fatalf("state after rejection = %q, want failed", rejected.State)
	}
	if rejected.Error.GetCode() != "CANCELLED" ||
		!strings.Contains(rejected.Error.GetMessage(), "not on production") {
		t.Errorf("rejected task carries %v, want a CANCELLED naming the human's reason",
			rejected.Error)
	}
}

// §14's second gate. The gate at Submit reads the advert and can only judge a
// capability; this one is a handler judging its own call — the dangerous
// argument, the interrupted non-idempotent tool — and it moves a task that is
// already leased and running. That makes the fence the whole test: parking a
// task takes it out of the running set and releases its reservation, so a
// stale worker allowed to do it can stop the attempt its successor is running
// and hand back capacity that is still in use. Delete `AND lease_epoch=?` or
// `AND lease_owner=?` from BLOCK in tasks.go and this must go red.
func TestBlockIsFencedOnTheLeaseAndReleasesTheReservation(t *testing.T) {
	s := open(t)
	id := submit(t, s, Submission{Idempotent: true})
	mustAdmit(t, s, id)
	epoch, err := s.Lease(t0, id, "omen/a", t0.Add(30*time.Second), map[string]int64{"cpu_milli": 1000})
	if err != nil {
		t.Fatalf("lease: %v", err)
	}

	for _, c := range []struct {
		name   string
		epoch  uint64
		worker string
	}{
		{"stale epoch", epoch - 1, "omen/a"},
		{"future epoch", epoch + 1, "omen/a"},
		{"another worker at the same epoch", epoch, "omen/b"},
	} {
		if err := s.Block(t0, id, c.epoch, c.worker, "DANGEROUS"); !errors.Is(err, ErrLeaseLost) {
			t.Errorf("block by %s = %v, want ErrLeaseLost", c.name, err)
		}
	}
	if got := mustGet(t, s, id); got.State != "leased" {
		t.Fatalf("state = %q after three refused parks, want leased: a refused park must not "+
			"move the row at all", got.State)
	}

	if err := s.Block(t0, id, epoch, "omen/a", "rm -rf /: DANGEROUS_PATTERN"); err != nil {
		t.Fatalf("block by the lease holder: %v", err)
	}
	got := mustGet(t, s, id)
	if got.State != "blocked" || got.BlockReason != "rm -rf /: DANGEROUS_PATTERN" {
		t.Fatalf("state = %q / %q, want blocked / the handler's reason", got.State, got.BlockReason)
	}
	// §14: nothing holds VRAM while a human thinks. What actually releases the
	// capacity is the state — Reserved() sums over leased|running — so these
	// two check the row is left the way every other release path leaves it
	// (COMMIT, FAIL, REAP, CANCEL all null both), not the release itself. A
	// leftover reservation on a blocked row is a row that reads as holding a
	// card it does not hold, and the next query written without the state
	// predicate double-counts it.
	if got.Reserved != nil {
		t.Errorf("reserved = %v after the park, want released", got.Reserved)
	}
	if got.LeaseOwner != "" {
		t.Errorf("lease_owner = %q after the park, want cleared", got.LeaseOwner)
	}
	// The attempt is not spent. The human is being asked about the attempt that
	// ran, and Resume gives the task a fresh lease; charging an attempt per
	// question spends max_attempts on approvals and fails a run for having
	// needed a person three times.
	if got.Attempt != 1 {
		t.Errorf("attempt = %d after the park, want 1 (unchanged)", got.Attempt)
	}
	// §14's own key, the same one the Submit gate writes, so Resume's answer
	// ("approval:<id>:<attempt>") matches the question whichever gate asked it.
	if want := "approval-req:" + id + ":1"; dedupeKeys(t, s, id)["BLOCKED"] != want {
		t.Errorf("BLOCKED dedupe key = %q, want %q", dedupeKeys(t, s, id)["BLOCKED"], want)
	}

	// The lease is gone, so the reaper cannot find this row expired and park it
	// a second time — and the handler's own retry of the park is refused too.
	if err := s.Block(t0, id, epoch, "omen/a", "DANGEROUS"); !errors.Is(err, ErrLeaseLost) {
		t.Errorf("second park at the same epoch = %v, want ErrLeaseLost", err)
	}
	reaped, err := s.Reap(t0.Add(time.Hour))
	if err != nil {
		t.Fatalf("reap: %v", err)
	}
	if len(reaped) != 0 {
		t.Errorf("reaper took %d parked tasks, want 0: a blocked task has no lease to expire", len(reaped))
	}

	// A parked task that has been leased goes back to eligible, not pending:
	// the queue already admitted it and charged its estimate.
	if err := s.Resume(t0, id); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if got := mustGet(t, s, id); got.State != "eligible" {
		t.Errorf("state after approval = %q, want eligible", got.State)
	}
	if err := s.Resume(t0, id); !errors.Is(err, ErrNotFound) {
		t.Errorf("second approval = %v, want ErrNotFound: an approval UI that retries must not "+
			"resurrect a task that has moved on", err)
	}
}
