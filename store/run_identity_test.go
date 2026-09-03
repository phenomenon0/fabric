package store

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/phenomenon0/fabric/internal/identity"
)

// block parks a task in §14's blocked state the way the reaper does: lease it,
// let the lease expire. The submitted task must be non-idempotent, which is the
// reaper's parked branch (§5.3). sub is completed with the helper defaults.
func block(t *testing.T, s *Store, sub Submission) string {
	t.Helper()
	id := submit(t, s, sub)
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

// Submit stores the run claim's two columns — principal and run_token (§B.3.2)
// — and the digest is byte-stable: two spellings of the same claim (reordered
// keys, different whitespace) hash identically, which is the cross-binary
// property B.3.1's token is bought with (identity.ValueHash is a value hash,
// not a byte hash).
func TestSubmitStoresPrincipalAndRunToken(t *testing.T) {
	s := open(t)
	sub := Submission{
		Queue: "batch", Capability: "test.echo", RequestFP: []byte("fp"),
		Idempotent: true, Scope: "scope-a", SubmitterPrincipal: "alice", CoordEpoch: 7,
	}
	id, existing, err := s.Submit(t0, sub)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if existing {
		t.Fatal("a fresh submit reported existing=true")
	}
	got := mustGet(t, s, id)
	if got.Principal != "alice" {
		t.Errorf("principal = %q, want the submitter alice", got.Principal)
	}

	claim := sub.claimOf(id, t0)
	if claim.SubmitterPrincipal != "alice" || claim.MintedBy != 7 {
		t.Fatalf("claim = %+v, want alice minted at epoch 7", claim)
	}
	if claim.MintedAtMS != ms(t0) {
		t.Errorf("minted_at_ms = %d, want %d (the row's created_at)", claim.MintedAtMS, ms(t0))
	}
	canonical, err := CanonJSON(claim)
	if err != nil {
		t.Fatal(err)
	}
	token, err := identity.ValueHash([]byte(canonical))
	if err != nil {
		t.Fatal(err)
	}
	if got.RunToken != token {
		t.Errorf("run_token = %q, want ValueHash of the claim %q", got.RunToken, token)
	}

	// The same logical claim spelled differently — keys reversed, extra
	// whitespace — must hash to the same digest.
	reordered := `{ "minted_at_ms": ` + strconv.FormatInt(ms(t0), 10) + `, "minted_by": 7, "idempotent": true,
		"submitter_principal": "alice", "queue": "batch", "scope": "scope-a", "capability": "test.echo", "run_id": "` + id + `" }`
	again, err := identity.ValueHash([]byte(reordered))
	if err != nil {
		t.Fatal(err)
	}
	if again != token {
		t.Errorf("reordered claim hashes to %q, want %q: the token must not depend on spelling", again, token)
	}

	// §B.3.2: no submitter stated means the coordinator's own caller.
	id2, _, err := s.Submit(t0.Add(time.Second), Submission{
		Queue: "batch", Capability: "test.echo", RequestFP: []byte("fp"), Idempotent: true,
	})
	if err != nil {
		t.Fatalf("submit 2: %v", err)
	}
	if got2 := mustGet(t, s, id2); got2.Principal != PrincipalCoordinator {
		t.Errorf("default principal = %q, want %q", got2.Principal, PrincipalCoordinator)
	}
}

// A database created before Tier 2 — no principal/run_token columns, no
// run_secrets table — upgrades on open, and the statements that predate the
// columns stay green (the migration test B.5 asks for; the mirror of
// TestOpenAddsAColumnToAnOlderDatabase).
func TestOpenAddsRunIdentityToAnOlderDatabase(t *testing.T) {
	path := t.TempDir() + "/fabric.db"
	s, err := Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	id := submit(t, s, Submission{Idempotent: true})
	// Roll the schema back to before Tier 2: no run identity on tasks, no vault.
	for _, stmt := range []string{
		`ALTER TABLE tasks DROP COLUMN principal`,
		`ALTER TABLE tasks DROP COLUMN run_token`,
		`DROP TABLE run_secrets`,
	} {
		if _, err := s.w.Exec(stmt); err != nil {
			t.Fatalf("rollback %q: %v", stmt, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	s2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen an older database: %v", err)
	}
	defer s2.Close()

	// The columns were restored by the migration and are writable.
	if _, err := s2.w.Exec(`UPDATE tasks SET principal=?, run_token=? WHERE task_id=?`,
		"alice", "token-1", id); err != nil {
		t.Errorf("principal/run_token were not restored on open: %v", err)
	}
	if got := mustGet(t, s2, id); got.Principal != "alice" || got.RunToken != "token-1" {
		t.Errorf("task after migration = principal %q token %q, want alice/token-1", got.Principal, got.RunToken)
	}
	// The vault table came with it and takes rows.
	if err := s2.SaveSecret(t0, id, "llm.api_key", []byte("nonce||ct"), "wrap-1"); err != nil {
		t.Fatalf("save secret on an upgraded database: %v", err)
	}
	if secs, err := s2.LoadSecrets(id); err != nil || len(secs) != 1 {
		t.Errorf("vault after migration = %v (err %v), want the saved secret", secs, err)
	}
	// And the statements that predate Tier 2 still run: submit → admit → lease
	// → resume the §14 gate.
	gated := submit(t, s2, Submission{Idempotent: true, BlockReason: "APPROVAL_REQUIRED"})
	if err := s2.Resume(t0.Add(time.Minute), gated); err != nil {
		t.Errorf("resume after migration: %v", err)
	}
	if got := mustGet(t, s2, gated); got.State != "pending" {
		t.Errorf("state after resume = %q, want pending (never leased → admission)", got.State)
	}
}

// §B.3.3's refusal path: a caller that is neither the task's principal nor an
// operator is refused ErrUnauthorized, the row does not move, and the denial
// is journaled as an UNAUTHORIZED row carrying the run principal.
func TestDecisionRefusesForeignPrincipalAndJournalsIt(t *testing.T) {
	s := open(t)
	submitter := "worker-a"
	id := block(t, s, Submission{Idempotent: false, SubmitterPrincipal: submitter, Scope: "run-1"})

	// The foreign caller is refused and the row stays blocked.
	err := s.Resume(t0.Add(time.Minute), id, "mallory")
	if !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("resume by a foreign principal = %v, want ErrUnauthorized", err)
	}
	if got := mustGet(t, s, id); got.State != "blocked" {
		t.Errorf("state = %q after the refusal, want blocked: the decision must not move the row", got.State)
	}
	unauth := unauthorizedRows(t, s, id)
	if len(unauth) != 1 {
		t.Fatalf("UNAUTHORIZED rows = %d after one refusal, want 1 (the C1 journal records the probe)", len(unauth))
	}
	var p map[string]string
	if err := json.Unmarshal([]byte(unauth[0].Payload), &p); err != nil {
		t.Fatalf("payload not JSON: %v", err)
	}
	if p["run_principal"] != submitter || p["caller_principal"] != "mallory" || p["op"] != "resume" {
		t.Errorf("denial payload = %v, want run_principal=%s caller_principal=mallory op=resume", p, submitter)
	}

	// The run's own principal may decide.
	if err := s.Resume(t0.Add(2*time.Minute), id, submitter); err != nil {
		t.Fatalf("resume by the task's principal: %v", err)
	}
	if got := mustGet(t, s, id); got.State != "eligible" {
		t.Errorf("state = %q after the principal's resume, want eligible", got.State)
	}

	// The reject edge journals its own denial.
	refused := block(t, s, Submission{Idempotent: false, SubmitterPrincipal: submitter})
	if err := s.Reject(t0.Add(time.Minute), refused, "not safe", "mallory"); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("reject by a foreign principal = %v, want ErrUnauthorized", err)
	}
	if got := mustGet(t, s, refused); got.State != "blocked" {
		t.Errorf("state = %q after the refused reject, want blocked", got.State)
	}
	p = denialPayload(t, s, refused)
	if p["op"] != "reject" || p["run_principal"] != submitter {
		t.Errorf("reject denial payload = %v, want op=reject run_principal=%s", p, submitter)
	}

	// The operator — v0's PrincipalCoordinator, which is what the ledger CLI
	// states — may decide a run it did not submit.
	op := block(t, s, Submission{Idempotent: false, SubmitterPrincipal: submitter})
	if err := s.Reject(t0.Add(time.Minute), op, "operator veto", PrincipalCoordinator); err != nil {
		t.Fatalf("reject by the operator: %v", err)
	}
	if got := mustGet(t, s, op); got.State != "failed" {
		t.Errorf("state = %q after the operator's reject, want failed", got.State)
	}

	// And a resume of a task that is not blocked is still ErrNotFound even for
	// an allowed caller — the state predicate, not the principal check, is the
	// fence for the move itself.
	live := submit(t, s, Submission{Idempotent: true})
	if err := s.Resume(t0, live, PrincipalCoordinator); !errors.Is(err, ErrNotFound) {
		t.Errorf("resume of a pending task = %v, want ErrNotFound", err)
	}
	// A foreign decision on an unknown task is NOT_FOUND, not a journaled
	// refusal: there is no run principal to journal against.
	if err := s.Resume(t0, "no-such-task", "mallory"); !errors.Is(err, ErrNotFound) {
		t.Errorf("resume of an unknown task = %v, want ErrNotFound", err)
	}
}

func unauthorizedRows(t *testing.T, s *Store, id string) []Event {
	t.Helper()
	evs, err := s.Events(id, 0)
	if err != nil {
		t.Fatalf("events: %v", err)
	}
	var out []Event
	for _, e := range evs {
		if e.Type == "UNAUTHORIZED" {
			out = append(out, e)
		}
	}
	return out
}

func denialPayload(t *testing.T, s *Store, id string) map[string]string {
	t.Helper()
	rows := unauthorizedRows(t, s, id)
	if len(rows) != 1 {
		t.Fatalf("UNAUTHORIZED rows = %d, want exactly 1", len(rows))
	}
	var p map[string]string
	if err := json.Unmarshal([]byte(rows[0].Payload), &p); err != nil {
		t.Fatalf("payload not JSON: %v", err)
	}
	return p
}

// The store default for an unstated submitter is PrincipalCoordinator, and
// both decision verbs behave exactly as before when no caller identity is
// stated (the variadic default): a blocked task is resumed/rejected once.
func TestDecisionVerbsWithoutStatedCallerBehaveAsBefore(t *testing.T) {
	s := open(t)
	id := block(t, s, Submission{Idempotent: false})
	if err := s.Resume(t0.Add(time.Minute), id); err != nil {
		t.Fatalf("resume without a caller: %v", err)
	}
	if n := countEvents(t, s, id, "RESUMED"); n != 1 {
		t.Errorf("RESUMED events = %d, want 1", n)
	}
	if err := s.Resume(t0.Add(2*time.Minute), id); !errors.Is(err, ErrNotFound) {
		t.Errorf("second resume without a caller = %v, want ErrNotFound", err)
	}

	id2 := block(t, s, Submission{Idempotent: false})
	if err := s.Reject(t0.Add(time.Minute), id2, "no"); err != nil {
		t.Fatalf("reject without a caller: %v", err)
	}
	if n := countEvents(t, s, id2, "FAILED"); n != 1 {
		t.Errorf("FAILED events = %d, want 1", n)
	}
	if n := countEvents(t, s, id, "UNAUTHORIZED"); n != 0 {
		t.Errorf("UNAUTHORIZED events = %d, want 0 on the operator's own decisions", n)
	}
}

// CanonJSON's payload spelling for the denial is the journal's one discipline:
// the payload must round-trip through the canonical form unchanged.
func TestUnauthorizedPayloadIsCanonical(t *testing.T) {
	s := open(t)
	id := block(t, s, Submission{Idempotent: false})
	if err := s.Resume(t0.Add(time.Minute), id, "mallory"); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("resume = %v, want ErrUnauthorized", err)
	}
	rows := unauthorizedRows(t, s, id)
	if len(rows) != 1 {
		t.Fatal("no UNAUTHORIZED row")
	}
	canon, err := CanonJSON(map[string]string{
		"op": "resume", "caller_principal": "mallory", "run_principal": PrincipalCoordinator,
	})
	if err != nil {
		t.Fatal(err)
	}
	if rows[0].Payload != canon {
		t.Errorf("payload = %q, want the canonical form %q", rows[0].Payload, canon)
	}
	if strings.Contains(rows[0].Payload, " ") {
		t.Errorf("payload has whitespace: %q", rows[0].Payload)
	}
}
