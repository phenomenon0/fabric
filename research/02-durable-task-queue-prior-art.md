# Research 02 — Durable task queue prior art in Go: fence, claim SQL, driver, defaults (2026-09-01)

## Verdict

**Copy verbatim**
- **River** (`riverqueue/river`): state set + `finalized_at` CHECK, fetch index `(state, queue, priority, scheduled_at, id)`, bounded `attempted_by` history, unique-jobs partial index over a `unique_states` bitmask, `attempt^4 ± 10%` backoff, `max_attempts=25`, rescuer as leader-only sweep, retention (24h/24h/7d).
- **SQLite claim shape** from goqite / go-workflows / River-SQLite: `UPDATE … WHERE id = (SELECT id … ORDER BY … LIMIT 1) RETURNING *`. No `SKIP LOCKED` needed with one writer connection.
- **Fence = attempt/epoch in the WHERE clause, check rows-affected** — exactly what Temporal (`token.Attempt != ai.Attempt` → `ErrActivityTaskNotFound`), Hatchet (`retry_count` in the runtime composite key), and go-workflows (`… AND worker = ?`, rowsAffected != 1 → error) do. River does **not** fence: `JobSetStateIfRunning … WHERE id=? AND state='running'` lets a rescued-then-reclaimed job be completed by the stale worker. Don't copy that.

**Embed vs avoid**
- Embed nothing as the core: no Go lib gives SQLite + epoch fencing + your state machine. Closest reusable component is River's `riversqlite` (experimental, no fence) or goqite (tiny, SQS-style, no epoch).
- Learn from: Temporal (token semantics), Asynq (lease/heartbeat/recoverer numbers), K8s client-go (explicitly *not* fencing — read its doc comment).
- Avoid: gocraft/work (Redis, dormant), Machinery (broker-based, v2.0.16 Aug 2026 but AMQP/Redis only), Dagu (a binary, not a library), Inngest/Restate (need their servers).

**Driver**: `modernc.org/sqlite` v1.57.0 (SQLite 3.53.3, cgo-free, linux/arm64 + darwin/arm64, `database/sql`, the one River tests against). `ncruces/go-sqlite3` is the only serious alternative (wasm, cgo-free, faster reads in one bench, slowest in another); zombiezen has no `database/sql`; mattn needs cgo → out.

## Task table + fenced SQL (SQLite v0)

Timestamps are unix-ms INTEGER and `now` is passed in as a parameter (River does this; makes tests deterministic and avoids TEXT datetime compares).

```sql
CREATE TABLE tasks (
  id               INTEGER PRIMARY KEY,
  kind             TEXT    NOT NULL,
  queue            TEXT    NOT NULL DEFAULT 'default',
  args             BLOB    NOT NULL DEFAULT '{}',
  state            TEXT    NOT NULL DEFAULT 'pending'
                   CHECK (state IN ('pending','eligible','leased','running',
                                    'succeeded','failed','cancelled')),
  priority         INTEGER NOT NULL DEFAULT 1,
  attempt          INTEGER NOT NULL DEFAULT 0,
  max_attempts     INTEGER NOT NULL DEFAULT 25,
  lease_epoch      INTEGER NOT NULL DEFAULT 0,   -- fencing token, ++ per claim
  lease_owner      TEXT,
  lease_expires_at INTEGER,
  scheduled_at     INTEGER NOT NULL,
  created_at       INTEGER NOT NULL,
  attempted_at     INTEGER,
  finalized_at     INTEGER,
  errors           BLOB    NOT NULL DEFAULT '[]',
  unique_key       BLOB,
  CHECK ((finalized_at IS NULL) = (state NOT IN ('succeeded','failed','cancelled')))
);
CREATE INDEX tasks_fetch  ON tasks (state, queue, priority, scheduled_at, id);
CREATE INDEX tasks_lease  ON tasks (lease_expires_at) WHERE state IN ('leased','running');
CREATE UNIQUE INDEX tasks_unique ON tasks (unique_key)
  WHERE unique_key IS NOT NULL AND state NOT IN ('succeeded','failed','cancelled');
```

```sql
-- CLAIM (worker; one writer conn, BEGIN IMMEDIATE / _txlock=immediate)
UPDATE tasks
SET state='leased', lease_epoch=lease_epoch+1, lease_owner=:worker,
    lease_expires_at=:now+:lease_ms, attempt=attempt+1, attempted_at=:now
WHERE id = (SELECT id FROM tasks
            WHERE state='eligible' AND queue=:queue AND scheduled_at<=:now
            ORDER BY priority, scheduled_at, id LIMIT 1)
RETURNING *;

-- START  (Leased -> Running)
UPDATE tasks SET state='running'
WHERE id=:id AND lease_epoch=:epoch AND state='leased';

-- RENEW (heartbeat)   rows_affected==0 -> lease lost: cancel ctx, stop
UPDATE tasks SET lease_expires_at=:now+:lease_ms
WHERE id=:id AND lease_epoch=:epoch AND state IN ('leased','running');

-- COMMIT success      rows_affected==0 -> ErrFenced (stale epoch or swept)
UPDATE tasks SET state='succeeded', finalized_at=:now,
                 lease_owner=NULL, lease_expires_at=NULL
WHERE id=:id AND lease_epoch=:epoch AND state='running';

-- COMMIT failure (retry w/ backoff, or dead-letter)
UPDATE tasks SET
  state        = CASE WHEN attempt>=max_attempts THEN 'failed' ELSE 'pending' END,
  finalized_at = CASE WHEN attempt>=max_attempts THEN :now END,
  scheduled_at = :now+:backoff_ms,
  errors       = json_insert(errors,'$[#]',json(:err)),
  lease_owner=NULL, lease_expires_at=NULL
WHERE id=:id AND lease_epoch=:epoch AND state='running';

-- SWEEP (scheduler tick, River's rescuer): expired lease -> eligible again
UPDATE tasks SET
  state        = CASE WHEN attempt>=max_attempts THEN 'failed' ELSE 'eligible' END,
  finalized_at = CASE WHEN attempt>=max_attempts THEN :now END,
  lease_owner=NULL, lease_expires_at=NULL
WHERE state IN ('leased','running') AND lease_expires_at < :now;

-- PROMOTE (same tick)
UPDATE tasks SET state='eligible' WHERE state='pending' AND scheduled_at<=:now;
```

The sweep leaves `lease_epoch` alone; the next CLAIM bumps it, so `Commit(epoch=N)` from the old worker hits zero rows. Temporal and Hatchet fence on `attempt` itself; keep `lease_epoch` separate only because River-style snooze *decrements* `attempt`. Postgres later: same SQL, add `FOR UPDATE SKIP LOCKED` to the subquery (River's `JobGetAvailable`).

## Library table

| Lib | Storage | Model | Lease / heartbeat | Fence on commit | Status (2026-09) | Use |
|---|---|---|---|---|---|---|
| River 0.47 | Postgres; SQLite (`riversqlite`, v0.23+, "experimental", ~¼ PG speed, ~10k/s) | job queue | none; rescuer sweeps `running` older than 1h | **No** (`state='running'` only) | active | copy schema/SQL |
| Temporal Go SDK | Temporal server (Cassandra/PG/MySQL) | durable exec, replay | activity heartbeat, 4 timeouts | **Yes**: token `attempt`; `range_id` for shards | active | learn |
| Restate Go | Restate server (Rust) | journal replay | server-managed | server | active | avoid (server) |
| DBOS Transact Go 1.0 | Postgres (pgx) | checkpoint-and-resume | `executor_id`; recovery on start | `owner_xid` + `SKIP LOCKED` | active | learn |
| Inngest Go | Inngest server | step memoization over HTTP | server | server | active | avoid |
| goqite | SQLite | SQS-style queue | `timeout`, `Extend`, `received<maxReceive` | No (id only) | active | copy claim SQL |
| neoq | memory/PG/Redis | job queue | — | — | pre-1.0 | skip |
| Asynq | Redis | job queue | lease 30s, heartbeat 5s, recoverer 1m | lease `ZREM` must succeed | active | learn |
| gocraft/work | Redis | job queue | reaper | No | dormant | avoid |
| Machinery v2.0.16 | AMQP/Redis/SQS/Mongo | broker tasks | broker ack | No | maintained | avoid |
| go-workflows | SQLite/MySQL/PG/Redis | DTFx-style replay | `locked_until`, worker id; extend | `AND worker=?` rows==1 | active | copy lock SQL |
| Dagu | files (SQLite only as step executor) | YAML DAG binary | — | — | active | not a lib |
| Hatchet | Postgres | task orchestrator | heartbeat 4s, inactive >5s | `retry_count` composite key | active | learn |

## Defaults table

| Param | Value | Source |
|---|---|---|
| River rescue-after / rescuer interval | 1h (must be > `JobTimeout`, default 1m) / 30s | River maintenance docs, deepwiki |
| River leader lease | elect 5s (+1s jitter), TTL = interval+10s | elector.go |
| River backoff / max attempts | `attempt^4` s ±10% jitter; 1s,16s,1m21s,4m16s,10m25s… 25 attempts ≈ 3 weeks | River retries doc |
| River retention | completed/cancelled 24h, discarded 7d | maintenance docs |
| Temporal heartbeat throttle | min(80% of HeartbeatTimeout, 30s default), cap 60s | detecting-activity-failures |
| Temporal retry | 1s × 2.0^n, cap 100×initial, unlimited attempts | retry-policies |
| K8s Lease | LeaseDuration 15s, RenewDeadline 10s, RetryPeriod 2s; "tolerant to arbitrary clock skew, not clock skew rate" | client-go |
| Asynq | lease 30s, heartbeat 5s, recoverer 1m with 30s skew buffer | asynq |
| Hatchet | heartbeat 4s, inactive after 5s | hatchet |
| Faktory | `reserve_for` 1800s (min 60), BEAT 15s, dropped after 60s | Faktory wiki |
| Oban Lifeline | rescue after 60 min, time-only heuristic | hexdocs |
| goqite | `maxReceive` 3 | goqite |

Suggested v0: lease 30s, renew every 5–10s (Asynq ratio), sweep tick 1–5s, backoff = River's, max_attempts 25.

## Traps

- **State-only fencing is not fencing** (River, Oban, Faktory ACK, Sidekiq super_fetch). Once re-claimed, `state='running'` matches again. Fence on epoch.
- **Fence every write the worker makes**, not just commit — Temporal checks the token on complete, fail, cancel *and* heartbeat.
- **Rescue with backoff**: River's rescuer routes through `retryable` with retry-policy delay; a bare sweep retries immediately. Add `scheduled_at = now + backoff` in SWEEP if crash-loops matter.
- **Snooze decrements `attempt`** (River) — so don't reuse `attempt` as the epoch if you add snooze.
- **Clock skew**: all of these compare DB-clock vs wall-clock. With SQLite the process clock *is* the DB clock; on Postgres pass `now()` from the server or, like Asynq, add a skew buffer to the sweep.
- **SQLite**: WAL + `busy_timeout` ≥ 5s + `MaxOpenConns(1)` for the writer (River, goqite); `_txlock=immediate` avoids deferred→write upgrade `SQLITE_BUSY`; a second read-only pool is fine. Keep claim txns tiny; never run the task inside one. `RETURNING` needs SQLite ≥ 3.35 (all listed drivers ship 3.4x+).
- **`_pragma=` DSN values are executed unvalidated** in modernc — don't build the DSN from untrusted input.
- **K8s Lease is a liveness lease, not a lock**: client-go's package doc says it "does not guarantee … fencing". Don't cite it as prior art for commit safety.
- **Benchmarks disagree** (ncruces fastest reads in one, slowest in cvilsmeier's Mar-2026 run); pick on portability, not µs.

## Sources

- River: [repo](https://github.com/riverqueue/river), [SQLite docs](https://riverqueue.com/docs/sqlite), [SQLite blog](https://riverqueue.com/blog/sqlite-and-pro-dbsql-durable-periodic-jobs-performance-boosts), [retries](https://riverqueue.com/docs/job-retries), [maintenance](https://riverqueue.com/docs/maintenance-services), [SQLite DDL 006](https://raw.githubusercontent.com/riverqueue/river/master/riverdriver/riversqlite/migration/main/006_bulk_unique.up.sql), [SQLite queries](https://raw.githubusercontent.com/riverqueue/river/master/riverdriver/riversqlite/internal/dbsqlc/river_job.sql), [CHANGELOG](https://github.com/riverqueue/river/blob/master/CHANGELOG.md)
- Fencing: [Kleppmann](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html); Temporal [token proto](https://raw.githubusercontent.com/temporalio/temporal/main/proto/internal/temporal/server/api/token/v1/message.proto), [activity_util.go](https://github.com/temporalio/temporal/blob/main/service/history/api/activity_util.go); [Hatchet](https://github.com/hatchet-dev/hatchet); [go-workflows](https://github.com/cschleiden/go-workflows); [client-go leaderelection](https://github.com/kubernetes/client-go/blob/master/tools/leaderelection/leaderelection.go); [fencepost](https://github.com/pivovarit/fencepost)
- Libs: [Temporal timeouts](https://docs.temporal.io/encyclopedia/detecting-activity-failures), [retry policies](https://docs.temporal.io/encyclopedia/retry-policies); [DBOS Go](https://github.com/dbos-inc/dbos-transact-golang); [Restate sdk-go](https://github.com/restatedev/sdk-go); [inngestgo](https://github.com/inngest/inngestgo); [goqite](https://github.com/maragudk/goqite); [neoq](https://github.com/acaloiaro/neoq); [Asynq](https://github.com/hibiken/asynq); [gocraft/work](https://github.com/gocraft/work); [Machinery](https://github.com/RichardKnop/machinery/releases); [Dagu](https://github.com/dagucloud/dagu); [Faktory lifecycle](https://github.com/contribsys/faktory/wiki/Worker-Lifecycle); [Oban Lifeline](https://hexdocs.pm/oban/Oban.Plugins.Lifeline.html); [Sidekiq super_fetch](https://github.com/sidekiq/sidekiq/wiki/Reliability)
- SQLite drivers: [modernc.org/sqlite](https://pkg.go.dev/modernc.org/sqlite), [ncruces](https://github.com/ncruces/go-sqlite3) + [support matrix](https://github.com/ncruces/go-sqlite3/wiki/Support-matrix), [zombiezen](https://github.com/zombiezen/go-sqlite), [cvilsmeier bench](https://github.com/cvilsmeier/go-sqlite-bench), [lbe read bench](https://github.com/lbe/sqlite-read-benchmark), [SQLITE_BUSY notes](https://berthub.eu/articles/posts/a-brief-post-on-sqlite3-database-locked-despite-timeout/)
