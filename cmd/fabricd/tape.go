package main

// tape.go is L4: every finalized task, forwarded to agentd's corpus so the next
// decision can be better than this one.
//
// Why the coordinator and not the worker: the worker knows one attempt, the
// ledger knows the run. Attempt 2 on another node after attempt 1 lost its lease
// is one task with one outcome, and only the row that survived both attempts can
// say so.
//
// Why a poller and not the bus: store.Watch is per-task and in-process
// (store/events.go), and §9.2's fabric.home.task.ev.<id> lane has no publisher.
// The six exporters agentd already has are pollers over other harnesses'
// SQLite; this is the seventh and it matches them.
//
// What is deliberately not sent: payloads. Not the request, not the reply, and
// not the payload_json of a worker's own RunAppend rows. The tape exists to
// answer "what ran where, how long did it take, what did it cost, how did it
// end" — every one of which is metadata — and a forwarder that shipped handler
// payloads would be an egress path sitting outside Append's redaction, which is
// where redaction is supposed to be the choke point. Timing and outcome are the
// signal; the bytes stay in the cell.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/phenomenon0/agentd/facade"
	"github.com/phenomenon0/fabric/store"
)

const (
	// tapeInterval is how often the cursor moves. Finalization is not a live
	// stream and nothing downstream is waiting on it, so this is deliberately
	// unhurried: the cost of a slower tick is latency into a corpus that is
	// mined in batches, and the cost of a faster one is a query per second
	// against the ledger the scheduler is trying to use.
	tapeInterval = 5 * time.Second
	// tapeBatch bounds one poll. Small enough that a cold start over a long
	// backlog makes visible progress per tick rather than one enormous
	// transaction, and the cursor is persisted after each task regardless.
	tapeBatch = 64
)

// tapeVocabulary maps fabric's own journal names onto agentd's closed 29-name
// vocabulary. Anything not listed here is passed through unchanged, because the
// only other writer of task_events is a worker's RunAppend, whose whole contract
// (store.AppendRunEvent) is that agentd's vocabulary rides the type column
// unmodified. An empty value means "carry no event": RENEWED is lease
// bookkeeping repeated every few seconds and says nothing about the work.
//
// The native name is never lost — it rides metadata.native, which is the
// convention dsh already set with {"harness":"dsh","native":"tool/call"}. A name
// this map gets wrong is therefore recoverable from the corpus; a name it
// dropped would not be.
var tapeVocabulary = map[string]string{
	"SUBMITTED": "RUN_STARTED",
	"ADMITTED":  "STEP_STARTED",
	// Node placement, not model routing. dsh owns 8,867 PLACEMENT_DECIDED rows
	// meaning "which model serves this"; metadata.harness is what tells the two
	// apart, which is why every event carries it and not just the batch.
	"ASSIGNED":  "PLACEMENT_DECIDED",
	"STARTED":   "TOOL_CALL_STARTED",
	"PROGRESS":  "TOOL_CHUNK_RECEIVED",
	"COMPLETED": "TOOL_CALL_COMPLETED",
	"FAILED":    "TOOL_CALL_FAILED",
	"CANCELLED": "TOOL_CALL_FAILED",
	// §14's gate, in the vocabulary that already means exactly this.
	"BLOCKED": "CONFIRMATION_REQUESTED",
	"RESUMED": "CONFIRMATION_APPROVED",
	// Mid-run failures that end an attempt without ending the run: a retry
	// follows, so they are a failed step and not a failed run.
	"HELD":                       "STEP_FAILED",
	"LEASE_EXPIRED":              "STEP_FAILED",
	"WORKER_LOST":                "STEP_FAILED",
	"TIMEOUT":                    "STEP_FAILED",
	"INTERRUPTED_NON_IDEMPOTENT": "STEP_FAILED",
	"UNAUTHORIZED":               "STEP_FAILED",
	"RENEWED":                    "",
}

// terminalOf is the event fabric must post itself. agentd's recovery sweep is
// filtered to `harness IS NULL OR harness IN (”,'agentd')` precisely so it can
// never invent an outcome for a foreign run, which means nothing but this will
// ever close a fabric run — a task whose terminal event is missing stays open in
// the corpus forever.
var terminalOf = map[string]string{
	"succeeded": "RUN_COMPLETED",
	"failed":    "RUN_FAILED",
	"cancelled": "RUN_CANCELLED",
}

type tapeCursor struct {
	FinalizedMS int64  `json:"finalized_ms"`
	TaskID      string `json:"task_id"`
}

type taper struct {
	st     *store.Store
	base   string
	path   string
	log    *slog.Logger
	cursor tapeCursor
}

// serveTape starts the forwarder and returns a function that waits for it.
func serveTape(ctx context.Context, st *store.Store, cursorPath, baseURL string, log *slog.Logger) (func(), error) {
	if err := st.EnableTapeRetention(); err != nil {
		return nil, err
	}
	t := &taper{st: st, base: baseURL, path: cursorPath, log: log}
	if err := t.load(); err != nil {
		return nil, err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(tapeInterval)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if err := t.poll(ctx); err != nil {
					// Loud and then quiet is wrong here: agentd being down is
					// the ordinary case and the cursor has not moved, so the
					// next tick re-sends exactly what this one could not.
					log.Warn("fabricd: tape", "err", err, "cursor", t.cursor.TaskID)
				}
			}
		}
	}()
	log.Info("fabricd: tape", "agentd", baseURL, "cursor", cursorPath, "from", t.cursor.TaskID)
	return func() { <-done }, nil
}

func (t *taper) load() error {
	if t.st != nil {
		cursor, err := t.st.TapeCursor()
		if err != nil {
			return err
		}
		if cursor.FinalizedMS != 0 || cursor.TaskID != "" {
			t.cursor = tapeCursor{FinalizedMS: cursor.FinalizedMS, TaskID: cursor.TaskID}
			return nil
		}
	}
	b, err := os.ReadFile(t.path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(b, &t.cursor)
}

func (t *taper) save() error {
	b, err := json.Marshal(t.cursor)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(t.path), ".tape-cursor-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err = file.Chmod(0o600); err == nil {
		_, err = file.Write(b)
	}
	if err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(file.Name(), t.path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(t.path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// poll forwards one batch of finalized tasks. It stops at the first task it
// cannot deliver and leaves the cursor behind it, so a failure re-sends rather
// than skips; agentd counts the duplicates instead of storing them twice.
func (t *taper) poll(ctx context.Context) error {
	tasks, err := t.st.Finalized(t.cursor.FinalizedMS, t.cursor.TaskID, tapeBatch)
	if err != nil {
		return err
	}
	for _, task := range tasks {
		evs, err := t.eventsFor(task)
		if err != nil {
			return err
		}
		for len(evs) > 0 {
			n := min(len(evs), facade.MaxEvents)
			if _, err := facade.PostEvents(ctx, t.base, facade.Batch{
				RunID:   task.ID,
				Harness: "fabric",
				TaskID:  gradingKey(task),
				Events:  evs[:n],
			}); err != nil {
				return err
			}
			evs = evs[n:]
		}
		cursor := store.ExportCursor{FinalizedMS: task.FinalizedAt.UnixMilli(), TaskID: task.ID}
		if err := t.st.SaveTapeCursor(cursor); err != nil {
			return err
		}
		t.cursor = tapeCursor{FinalizedMS: cursor.FinalizedMS, TaskID: cursor.TaskID}
		if err := t.save(); err != nil {
			return err
		}
	}
	return nil
}

// gradingKey is what makes GROUP BY (task_id, harness) mean something.
//
// Two things it is NOT. Not the run token: store.RunClaim hashes run_id and
// minted_at_ms along with the capability, so every task has a distinct token by
// construction and grouping on it returns one row per run. Not the request
// fingerprint either: Capability.request_fp is the digest of the request *type*,
// so it is identical for every call to a capability and would collapse a whole
// capability into a single task.
//
// The pair that actually names "the same work, run twice" is the capability and
// the request itself: same capability, same request bytes, same call, whether it
// landed on the Pi or the Mac. That is the routing question the corpus exists to
// answer, and it is an inference fabric is entitled to make where agentd is not,
// because these are canonical wire bytes and not a free-form prompt -- a
// whitespace edit cannot change them.
//
// The ceiling: two encodings of the same logical message hash differently and
// would split a group. fabric encodes on one path (control.go's encode), so in
// practice they do not; a second encoder would have to canonicalise first.
//
// A task whose request spilled to the CAS uses the ref, which is already a
// content address. A task with neither is ungraded, and an empty task_id is
// agentd's own honest word for that.
func gradingKey(t *store.Task) string {
	switch {
	case t.RequestRef != "":
		return t.Capability + ":" + t.RequestRef
	case len(t.Request) > 0:
		sum := sha256.Sum256(t.Request)
		return t.Capability + ":" + hex.EncodeToString(sum[:])
	}
	return ""
}

// eventsFor renders one task's journal, plus the terminal event only fabric can
// post, as metadata-only tape rows.
func (t *taper) eventsFor(task *store.Task) ([]facade.Event, error) {
	rows, err := t.st.Events(task.ID, 0)
	if err != nil {
		return nil, err
	}
	base := map[string]any{
		"harness":    "fabric",
		"capability": task.Capability,
		"queue":      task.Queue,
	}
	// The node is the whole point of a placement record, and by the time a task
	// finalizes it is gone: Commit and Fail null lease_owner and lease_node, so
	// the row that survives cannot say where the work ran. ASSIGNED can — it is
	// the only journal row that names the worker — so the worker is lifted out
	// of it here and carried forward. Lifting one field out of one row is not
	// forwarding payloads; the payload itself still never leaves.
	worker, node := task.LeaseOwner, task.LeaseNode

	out := make([]facade.Event, 0, len(rows)+1)
	for _, r := range rows {
		if r.Type == "ASSIGNED" {
			if w := assignedWorker(r.Payload); w != "" {
				worker, node = w, nodeOf(w)
			}
		}
		typ, mapped := tapeVocabulary[r.Type]
		if mapped && typ == "" {
			continue
		}
		if !mapped {
			// A worker's own RunAppend row: agentd's vocabulary already, by the
			// contract that seam is built on. Forwarded verbatim so a handler's
			// step timing survives; if it ever is not in the vocabulary, agentd
			// answers 400 and the poll stops loudly rather than dropping it.
			typ = r.Type
		}
		md := map[string]any{"native": r.Type}
		for k, v := range base {
			md[k] = v
		}
		if r.Epoch != 0 {
			md["epoch"] = r.Epoch
		}
		if worker != "" {
			md["worker"], md["node"] = worker, node
		}
		out = append(out, facade.Event{
			Type:      typ,
			Metadata:  md,
			DedupeKey: "fabric:" + task.ID + ":" + itoa(r.Seq),
			TS:        r.At.UnixMilli(),
		})
	}

	term, ok := terminalOf[task.State]
	if !ok {
		// Finalized is defined by §5.2's CHECK as exactly these three states, so
		// a fourth means the schema moved underneath this file.
		t.log.Error("fabricd: tape: finalized task in an unknown state", "task", task.ID, "state", task.State)
		return out, nil
	}
	md := map[string]any{
		"native":  task.State,
		"attempt": task.Attempt,
		"node":    node,
		"worker":  worker,
	}
	for k, v := range base {
		md[k] = v
	}
	if !task.CreatedAt.IsZero() && !task.FinalizedAt.IsZero() {
		md["duration_ms"] = task.FinalizedAt.Sub(task.CreatedAt).Milliseconds()
	}
	if task.CostMicro != nil {
		md["cost_micro"] = *task.CostMicro
	}
	if task.Error != nil {
		// §4.2's code, not the message: the code is what a query groups on and
		// the message is where a handler's own words would leak.
		md["code"] = task.Error.GetCode()
	}
	out = append(out, facade.Event{
		Type:      term,
		Metadata:  md,
		DedupeKey: "fabric:" + task.ID + ":terminal",
		TS:        task.FinalizedAt.UnixMilli(),
	})
	return out, nil
}

func itoa(u uint64) string {
	if u == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for u > 0 {
		i--
		b[i] = byte('0' + u%10)
		u /= 10
	}
	return string(b[i:])
}

// assignedWorker reads the worker id out of an ASSIGNED row. The payload is the
// two-field object store.LeaseAt writes and nothing else, so a decode failure
// means the row is not what this thinks it is -- and an empty answer, which
// leaves the placement unattributed, is the honest outcome.
func assignedWorker(payload string) string {
	var p struct {
		Worker string `json:"worker"`
	}
	if json.Unmarshal([]byte(payload), &p) != nil {
		return ""
	}
	return p.Worker
}

// nodeOf is §9.2's worker-id convention: "<node>.<ulid>". A worker id without a
// dot is its own node, which is what sched.workerNode falls back to.
func nodeOf(worker string) string {
	if i := strings.IndexByte(worker, '.'); i > 0 {
		return worker[:i]
	}
	return worker
}

// tapeURL resolves the -tape flag. "auto" defers to agentd's own answer, which
// reads AGENTD_URL and AGENTGO_PORT, so a fabricd beside a non-default agentd
// needs no second place to configure the same thing.
func tapeURL(flagVal string) string {
	if flagVal == "auto" {
		return facade.BaseURL()
	}
	return flagVal
}

func tapeCursorPath(db string) string { return filepath.Join(filepath.Dir(db), "tape.cursor") }
