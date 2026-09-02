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

CREATE TABLE IF NOT EXISTS workers (
  worker_id         TEXT PRIMARY KEY,   -- "<node>/<boot_id>"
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
  request         BLOB,                          -- proto bytes if <= 64 KiB
  request_ref     TEXT,                          -- cowrie multihash if spilled
  inputs_json     TEXT NOT NULL DEFAULT '[]',    -- ObjectRefs for locality
  idempotency_key TEXT,
  idempotent      INTEGER NOT NULL CHECK (idempotent IN (0,1)),
  priority        INTEGER NOT NULL DEFAULT 0,
  est_cost_micro  INTEGER NOT NULL DEFAULT 0,    -- §8.5: Cost.Estimate at Submit
  cost_micro      INTEGER,                       -- §8.5: actual, from Complete
  state           TEXT NOT NULL CHECK (state IN
                    ('pending','eligible','leased','running','blocked','succeeded','failed','cancelled')),
  block_reason    TEXT,
  attempt         INTEGER NOT NULL DEFAULT 0,
  max_attempts    INTEGER NOT NULL DEFAULT 3,
  lease_owner     TEXT,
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
  CHECK ((finalized_at IS NULL) = (state NOT IN ('succeeded','failed','cancelled')))   -- River's invariant
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS tasks_idem  ON tasks(queue_id, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_fetch ON tasks(state, queue_id, priority DESC, not_before, created_at);  -- River's fetch index
CREATE INDEX IF NOT EXISTS tasks_lease ON tasks(lease_until) WHERE state IN ('leased','running');

-- append-only, epoch-stamped; same dedupe trick as agentd idx_events_dedupe
CREATE TABLE IF NOT EXISTS task_events (
  task_id     TEXT NOT NULL,
  seq         INTEGER NOT NULL,
  ts          INTEGER NOT NULL,
  epoch       INTEGER NOT NULL,
  type        TEXT NOT NULL,      -- SUBMITTED ADMITTED ASSIGNED STARTED PROGRESS RENEWED COMPLETED FAILED BLOCKED RESUMED CANCELLED LEASE_EXPIRED HELD
  payload_json TEXT,
  dedupe_key  TEXT,
  PRIMARY KEY (task_id, seq)
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS task_events_dedupe ON task_events(task_id, dedupe_key) WHERE dedupe_key IS NOT NULL;
