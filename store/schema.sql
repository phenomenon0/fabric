-- BLUEPRINT §5.2, verbatim. STRICT tables, CHECK enums, River's finalized_at
-- invariant and fetch index, agentd's dedupe index on the event journal.
CREATE TABLE IF NOT EXISTS queues (
  queue_id     TEXT PRIMARY KEY,
  weight       REAL    NOT NULL DEFAULT 1 CHECK (weight > 0),   -- Kueue trap: weight 0 = infinite share
  pass         REAL    NOT NULL DEFAULT 0,                       -- stride-scheduling pass, §7
  max_running  INTEGER,                 -- NULL = unbounded
  max_pending  INTEGER,
  quota_json   TEXT,                    -- Resources; NULL = unbounded
  budget_micro      INTEGER,            -- §8.5: micro-USD per window; NULL = unbounded
  budget_window_ms  INTEGER,
  spent_micro       INTEGER NOT NULL DEFAULT 0,
  window_started_at INTEGER
) STRICT;

-- One bit of migration provenance records whether the first database shape was
-- pre-contract. Current opens also retire any newly inserted all-default rows,
-- so a rolled-back coordinator cannot bypass the contract fence.
CREATE TABLE IF NOT EXISTS schema_meta (
  key_name TEXT PRIMARY KEY,
  value    TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS workers (
  worker_id         TEXT PRIMARY KEY,   -- "<node>.<boot_id>"
  node              TEXT NOT NULL,
  boot_id           TEXT NOT NULL,
  advert            BLOB NOT NULL,      -- proto Advert (caps + resources)
  total_json        TEXT NOT NULL,      -- Resources
  last_heartbeat_at INTEGER NOT NULL,   -- unix ms
  draining          INTEGER NOT NULL DEFAULT 0 CHECK (draining IN (0,1))
) STRICT;

CREATE TABLE IF NOT EXISTS tasks (
  task_id         TEXT PRIMARY KEY,     -- ULID
  queue_id        TEXT NOT NULL REFERENCES queues(queue_id),
  capability      TEXT NOT NULL,
  scope           TEXT NOT NULL DEFAULT '',
  attrs_json      TEXT NOT NULL DEFAULT '{}',   -- attribute constraints
  requires_json   TEXT NOT NULL,                 -- Resources to reserve
  request_fp      BLOB NOT NULL,                 -- blake3 of request descriptor
  request_type    TEXT NOT NULL DEFAULT '',      -- protobuf full name (diagnostics + contract)
  reply_fp        BLOB NOT NULL DEFAULT X'',     -- expected success descriptor fingerprint
  reply_type      TEXT NOT NULL DEFAULT '',      -- expected protobuf full name
  contract_fp     BLOB NOT NULL DEFAULT X'',     -- immutable non-instance Capability contract
  capability_timeout_ms INTEGER NOT NULL DEFAULT 0 CHECK (capability_timeout_ms >= 0),
  request         BLOB,                          -- proto bytes if <= 64 KiB
  request_ref     TEXT,                          -- cowrie multihash if spilled
  inputs_json     TEXT NOT NULL DEFAULT '[]',    -- ObjectRefs for locality
  idempotency_key TEXT,
  idempotent      INTEGER NOT NULL CHECK (idempotent IN (0,1)),
  priority        INTEGER NOT NULL DEFAULT 0,
  est_cost_micro  INTEGER NOT NULL DEFAULT 0,    -- §8.5: Cost.Estimate at Submit
  cost_micro      INTEGER,                       -- §8.5: actual, from Complete
  charged_window_at INTEGER,                     -- budget window charged at admission
  state           TEXT NOT NULL CHECK (state IN
                    ('pending','eligible','leased','running','blocked','succeeded','failed','cancelled')),
  block_reason    TEXT,
  attempt         INTEGER NOT NULL DEFAULT 0,
  max_attempts    INTEGER NOT NULL DEFAULT 3,
  lease_owner     TEXT,
  lease_node      TEXT NOT NULL DEFAULT '', -- physical node holding this lease
  lease_epoch     INTEGER NOT NULL DEFAULT 0,    -- monotonic, never reset
  lease_until     INTEGER,                       -- unix ms
  reserved_json   TEXT,                          -- Resources actually reserved on lease_owner
  not_before      INTEGER,                       -- Submit's NotBefore, and the retry backoff
  deadline        INTEGER,
  created_at      INTEGER NOT NULL,
  updated_at      INTEGER NOT NULL,
  finalized_at    INTEGER,
  result          BLOB,
  result_ref      TEXT,
  error_json      TEXT,                          -- fabric.Error
  trace_json      TEXT NOT NULL DEFAULT '{}',    -- OTel MapCarrier
  parent          TEXT,                          -- '<cell>/<task_id>' of the delegating task (§13.2); NULL when local
  principal       TEXT,                          -- §B.3.2 submitter identity; NULL on rows from before Tier 2
  run_token       TEXT,                          -- §B.3.1 ValueHash of the run claim; NULL on rows from before Tier 2
  -- §5 owned-descendant cancellation: what cancelling this task does to the
  -- children it delegated. 'detach' (default) = children outlive the parent;
  -- 'owned_descendants' = when the parent is cancelled (user or deadline) and
  -- no other live parent depends on a child, that child is cancelled too.
  -- Attempt loss, approval waits and dependency waits never cancel the parent
  -- row, so they never cascade.
  cancellation_policy TEXT NOT NULL DEFAULT 'detach'
                    CHECK (cancellation_policy IN ('detach','owned_descendants')),
  CHECK ((finalized_at IS NULL) = (state NOT IN ('succeeded','failed','cancelled')))   -- River's invariant
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS tasks_idem  ON tasks(queue_id, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_fetch ON tasks(state, queue_id, priority DESC, not_before, created_at);  -- River's fetch index
CREATE INDEX IF NOT EXISTS tasks_lease ON tasks(lease_until) WHERE state IN ('leased','running');
-- The retention sweep's index. Partial, on the same predicate PruneEvents uses:
-- only a finalized task is prunable, and that is a small fraction of a live
-- table, so the index stays small and the sweep never scans a running row.
CREATE INDEX IF NOT EXISTS tasks_finalized ON tasks(finalized_at) WHERE finalized_at IS NOT NULL;

-- append-only, epoch-stamped; same dedupe trick as agentd idx_events_dedupe
CREATE TABLE IF NOT EXISTS task_events (
  task_id     TEXT NOT NULL,
  seq         INTEGER NOT NULL,
  ts          INTEGER NOT NULL,
  epoch       INTEGER NOT NULL,
  type        TEXT NOT NULL,      -- SUBMITTED ADMITTED ASSIGNED STARTED PROGRESS RENEWED COMPLETED FAILED BLOCKED RESUMED CANCELLED LEASE_EXPIRED HELD UNAUTHORIZED
  payload_json TEXT,
  dedupe_key  TEXT,
  PRIMARY KEY (task_id, seq)
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS task_events_dedupe ON task_events(task_id, dedupe_key) WHERE dedupe_key IS NOT NULL;

-- Immutable parent-scoped child intent, recoverable without live discovery.
CREATE TABLE IF NOT EXISTS task_dependencies (
  parent_task_id TEXT NOT NULL REFERENCES tasks(task_id),
  semantic_key TEXT NOT NULL,
  child_task_id TEXT NOT NULL REFERENCES tasks(task_id),
  capability TEXT NOT NULL,
  request_digest TEXT NOT NULL,
  attrs_json TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  -- §5 binding ownership/cancellation semantics (SemanticChildBinding):
  --   ownership: 'owned' (this parent created/owns the child) | 'shared'
  --   cancel_policy: 'leave_running' (default) | 'cancel_when_unreferenced'
  -- The cascade cancels a child only when its binding says
  -- 'cancel_when_unreferenced' AND no other LIVE parent (state not terminal)
  -- binds the child: a shared child survives one parent's cancellation while
  -- another live parent still depends on it, and the final dependent's
  -- cancellation is what the policy above decides.
  ownership   TEXT NOT NULL DEFAULT 'owned' CHECK (ownership IN ('owned','shared')),
  cancel_policy TEXT NOT NULL DEFAULT 'leave_running'
              CHECK (cancel_policy IN ('cancel_when_unreferenced','leave_running')),
  PRIMARY KEY (parent_task_id, semantic_key)
) STRICT;
CREATE INDEX IF NOT EXISTS task_dependencies_child ON task_dependencies(child_task_id);
CREATE INDEX IF NOT EXISTS task_dependencies_cancel ON task_dependencies(cancel_policy, child_task_id);

-- §C.2.1 in the coordinator store (§C.3): the ledger half of the secrets vault,
-- the same table shape as agentd's own SQLite vault. Fabric never encrypts —
-- ciphertext is an opaque nonce||ct blob agentd produced — and never rewrites
-- history: RevokeSecret sets revoked_at and a revoked key is refused on resume.
CREATE TABLE IF NOT EXISTS run_secrets (
  run_id       TEXT NOT NULL,
  key_name     TEXT NOT NULL,      -- "llm.api_key", "tool_bridge.token", ...
  ciphertext   BLOB NOT NULL,      -- nonce||AES-256-GCM(ciphertext), opaque to fabric
  wrap_key_id  TEXT NOT NULL,      -- wrapping-key identifier (§C.2.3)
  created_at   INTEGER NOT NULL,
  revoked_at   INTEGER,            -- NULL = live
  PRIMARY KEY (run_id, key_name)
) STRICT;


-- §5.2 authority (schema rev 3): durable, journaled grants and lease records.
-- Every row here is a journaled row image through the same protected path as
-- tasks/run_secrets — no unprotected writes; grant/lease rows ride checkpoints
-- and StateDigest like the other operational tables. Columns carry the frozen
-- ScopedGrant / ResourceLease semantics (scoped-grants-v1.md §2, contracts
-- v0.1 §4) and match the halgw.ScopedGrant consumer shape so a store-backed
-- GrantAuthority can resolve them without re-mapping.
CREATE TABLE IF NOT EXISTS grants (
  grant_id                TEXT PRIMARY KEY,          -- durable identity; issuance conflicts on duplicates
  issuer_id               TEXT NOT NULL,             -- issuing authority; worker credentials never issue
  subject_principal_id    TEXT NOT NULL,             -- the principal the grant is issued to
  audience_json           TEXT NOT NULL,             -- enforcer ids that accept the grant
  parent_grant_id         TEXT,                      -- delegation: child may only narrow scope/lifetime
  parent_scope_json       TEXT,                      -- snapshot of the parent's ops/destinations/data-classes/expiry
  entity_id               TEXT NOT NULL,             -- object the grant is pinned to
  capability_id           TEXT NOT NULL,
  generation              TEXT NOT NULL,             -- pinned object incarnation
  operations_json         TEXT NOT NULL,             -- the only authority the grant confers
  session_id              TEXT,
  action_digest           TEXT,
  destination_entity_ids_json TEXT NOT NULL DEFAULT '[]',
  data_classes_json       TEXT NOT NULL DEFAULT '[]',
  not_before_ms           INTEGER NOT NULL DEFAULT 0,
  expires_at_ms           INTEGER NOT NULL,
  revocation_epoch        INTEGER NOT NULL DEFAULT 0,
  revoked_at_ms           INTEGER,                   -- NULL = live
  revocation_reason       TEXT,
  lease_id                TEXT,                      -- lease-scoped grants bind to a fenced lease
  lease_term              INTEGER NOT NULL DEFAULT 0,
  lease_epoch             INTEGER NOT NULL DEFAULT 0,
  proof_ref               TEXT,
  created_at_ms           INTEGER NOT NULL,
  CHECK (revoked_at_ms IS NULL OR revocation_epoch > 0)
) STRICT;

-- Fenced lease records for lease-scoped renderer verbs (compound-lease-v1.md
-- §2 ResourceLease subset: lease id, object, holder, term/epoch, expiry, fence
-- state, revocation). Expiry is temporal (a lease is held only while active
-- and not past expires_at_ms); released/revoked are permanent terminal states
-- and a stale epoch can never be revived.
CREATE TABLE IF NOT EXISTS leases (
  lease_id             TEXT PRIMARY KEY,
  entity_id            TEXT NOT NULL,
  capability_id        TEXT NOT NULL,
  holder_principal_id  TEXT NOT NULL,
  grant_ids_json       TEXT NOT NULL DEFAULT '[]',
  authority_term       INTEGER NOT NULL,             -- monotonic; renewed leases increase it
  resource_epoch       INTEGER NOT NULL,             -- pinned observed object epoch
  expires_at_ms        INTEGER NOT NULL,
  state                TEXT NOT NULL DEFAULT 'active'
                       CHECK (state IN ('active','released','revoked')),
  revocation_epoch     INTEGER NOT NULL DEFAULT 0,
  created_at_ms        INTEGER NOT NULL,
  renewed_at_ms        INTEGER,
  released_at_ms       INTEGER,
  revocation_reason    TEXT
) STRICT;


-- §4 provider-outcome evidence (schema rev 4): append-only keyed event table
-- for the broker evidence engine (resourcebroker/evidence) so raw outcomes
-- survive restarts and reconstruct placement adjustments from their source
-- cursors. Rows are journaled row images like every other operational table;
-- there is deliberately NO update/delete/revoke path (append-only by design).
-- recorded_at_ms is the CALLER's clock (no wall clock is taken in the store),
-- term is the journal term the transition was recorded under, seq is a
-- monotonic global sequence assigned inside the journaled transaction.
CREATE TABLE IF NOT EXISTS evidence_events (
  seq            INTEGER NOT NULL,
  term           INTEGER NOT NULL,
  provider       TEXT NOT NULL,
  capability     TEXT NOT NULL,
  model          TEXT NOT NULL,
  runtime        TEXT NOT NULL,
  kind           TEXT NOT NULL CHECK (kind IN
                    ('success','failure','user_cancel','approval_wait','dependency_wait')),
  latency_ms     INTEGER NOT NULL CHECK (latency_ms >= 0),
  pressure       REAL,          -- NULL = unknown (broker NaN)
  code           TEXT NOT NULL DEFAULT '',
  policy_version INTEGER NOT NULL DEFAULT 0,
  recorded_at_ms INTEGER NOT NULL,
  PRIMARY KEY (seq)
) STRICT;
CREATE INDEX IF NOT EXISTS evidence_events_key_seq ON evidence_events(provider, capability, model, runtime, seq);


-- §5 on-node session state (schema rev 5): journaled per-session state rows
-- keyed by (task, session id) so teardown / phase-verify / drain-closure can
-- address pre-restart ONNODE sessions BY ID once restored or eagerly scanned
-- at boot — no payload JSON parsing over the whole event stream. State tokens
-- mirror the sched/onnode row vocabulary (ONNODE.MANIFEST → bound,
-- ONNODE.RESTORE → restored, ONNODE.TEARDOWN → torn-down; 'closed' is the
-- drain/closure terminal). Rows are journaled row images like every other
-- operational table; recorded timestamps come from the CALLER clock.
CREATE TABLE IF NOT EXISTS onnode_sessions (
  task_id       TEXT NOT NULL,
  session_id    TEXT NOT NULL,
  state         TEXT NOT NULL CHECK (state IN
                  ('bound','restored','torn-down','closed')),
  updated_at_ms INTEGER NOT NULL,
  PRIMARY KEY (task_id, session_id)
) STRICT;

-- Schema rev 6 (FNDW11-01): coordinator-durable operator node drains. A
-- coordinator that restarts mid-drain must keep the node fenced; its own
-- marker row survives here (the all-workers-draining case already lives in
-- the durable workers table). Journal-table discipline.
CREATE TABLE IF NOT EXISTS node_drains (
  node            TEXT PRIMARY KEY,
  state           TEXT NOT NULL CHECK (state IN
                   ('draining','drained','rejoined')),
  since_ms        INTEGER NOT NULL,
  done_ms         INTEGER NOT NULL DEFAULT 0,
  boots_json      TEXT NOT NULL,
  sessions_closed INTEGER NOT NULL DEFAULT 0,
  leases_released INTEGER NOT NULL DEFAULT 0,
  updated_at_ms   INTEGER NOT NULL
) STRICT;
