# Fabric — v0 Blueprint (2026-09-01)

A Go-native typed work fabric for *these* machines: omen (RTX 3090), depths-mac (M3 Ultra), the Hetzner box, the Pi island and four armv7s iPads. Declare capabilities and resources, submit work, let the runtime place it with fenced leases, move big data by reference, and keep streams out of the queue.

This document is the spec the ChatGPT plan asked for but never produced (its message [4] admits it). It is grounded in eight research reports under `research/` and in code that already runs here. Where the plan and reality disagree, reality wins and the disagreement is written down.

**Evidence bands** (borrowed from QUASAR-DC §1.1): **[A]** verified locally, with `file:line`. **[B]** verified upstream (release page, docs) on 2026-09-01. **[C]** design decision, not yet tested here.

Reading order: §1 verdict → §4 API → §5 state machine → §17 phases. Everything else is reference.

## 0. Model vs bindings

Two documents live here. The **model** is portable to any fleet of devices, ML APIs, routers and screens; the **bindings** are this fleet's instance of it. A stranger keeps the first column and rewrites the second.

| Model (portable) | Bindings (this fleet) |
|---|---|
| §3 concept model · §4 API and errors · §5 task state machine and fenced SQL · §7 stride fair-pick · §8 placement pipeline and §8.5 cost · §9.1 bus interface and §9.4 auth · §10 wire · §11 objects · §12 streams · §13 cells and §13.1 coordinator failover · §14 blocked state · §16 invariants | §2 machines · §6 the two adverts · §7 queue names, weights, quota · §8.2 llama-swap as arbiter · §9.2–9.3 subjects and topology · §15 adapters and iPad mapping · §17 phases · §19 reuse ledger · every timing number |

Evidence that the model is the shape of the problem and not a preference: Ray, Kueue, Temporal, Nomad and Kubernetes converge on the same nouns and the same pipeline (research/03), and this fleet's own code reinvented the same pieces independently before any of this was written: halgw's at-most-once, DeepData's epochs, agentd's leases (research/05, /07, /08).

---

## 1. Verdict

The plan's shape survives. Four of its facts do not, and one of its assumptions about this fleet is wrong:

| Plan said | Reality | Band |
|---|---|---|
| Protobuf **Edition 2026** | Not released. protobuf v36.0 (2026-08-20) ships editions 2023 and 2024. Use `edition = "2024"`. | B |
| **Zenoh** as the first bus | zenoh-go is a 4-month-old cgo wrapper requiring zenoh-c built with an *unstable* API flag, ubuntu-only CI, no shm. Ship **NATS** (pure Go, embeds in-process, KV + object store) as v0 behind a `Bus` interface; Zenoh is the second backend when a video/telemetry firehose is the workload. [research/01] | B |
| `ObjectRef` "like Ray": durable, locality-aware | Ray objects live in the in-memory object store and are lost on owner death; Ray's locality scheduling applies to tasks only, not actors. The fabric's `ObjectRef` is a cowrie hash over a CAS directory, which is both stronger and simpler. | B |
| Robots/edge devices run the fabric | Go has no `ios/arm` target. The iPads (armv7s) can never run a Go worker. They are **leaves behind an adapter**, and that adapter (`ipad-lab/host/halgw/halgw.py`) already exists. | A |
| "Build a durable core" | **agentd already is a single-node fabric worker with correct crash semantics** — journal, dedupe, leases, recovery, durable approvals. It lacks exactly: a wire-level `lease_epoch`, a worker table, and a bus. | A |

**Thesis.** The durable core (agentd), content addressing (cogs/cowrie), epoch fencing (DeepData), a typed error envelope (DeepData `apierror`), a jailed worker envelope (poster-agent), the fleet adapter (halgw), and the VRAM arbiter (llama-swap) all exist. The blueprint adds only what is **genuinely absent** [A, research/07 §"absent"]: the Bus, Queues with admission, the Worker/Capability/Resource registry, and Task typing — and threads one `lease_epoch` through everything.

**One-line equation, localized.** `Fabric = agentd's journal + DeepData's epoch + cowrie's hash + NATS + (new) Queue/Advert/Task`.

---

## 2. The machines this has to be elegant on

| Node | Arch | Compute | Reach | Runs today [A] | Role in fabric |
|---|---|---|---|---|---|
| **omen** | Fedora 43 x86_64 | RTX 3090 24 GB (at **97 %** used), 30 GB RAM (swapping) | local, Tailscale `100.108.6.13` | llama-swap :8080 → llama-server :10004 (Qwen3.6-35B), agentd :4244, control-deck :3333, vectordb :4242, mini-exa :8099, parakeet :8084, voice-api :8000, camofox :9377, fleethub :7475 | **Coordinator** (owns SQLite + embedded NATS) and GPU worker |
| **depths-mac** | macOS 26.4 arm64 | M3 Ultra, 96 GB unified (~72 GB for weights) | `ssh depths-mac`, Tailscale `100.106.156.40` | mlx :8090 (Qwen3.8-27B, streams `reasoning_content`), Llama.app :9931 (gemma-4-26B MoE + vision), LM Studio | Big-model worker; voice lane |
| **Hetzner** | Linux x86_64 | CPU | public `46.62.210.42` | nginx | Public ingress; NATS hub leaf (phase 7, not v0) |
| **Pi (vizpi)** | Linux arm64 | CPU | USB gadget `10.55.0.1`, island AP `10.0.40.0/24` | ap-island.sh, emergency leader | Fleet-cell adapter host when pads are on the island |
| **iPad b/c/d/e** | iOS 8.4.1 armv7s | display sinks | LAN or via Pi, `ssh -J jethrovic@10.55.0.1` | nodehald :7473, noderender :7474, vizspring cast :7476 | **Leaves**, never workers |
| Fire TV Cube | Fire OS | — | ADB `10.0.0.172:5555` | firetv-mcp | Leaf (display) |

Two facts shape everything below:

1. **VRAM on omen is a contended pool with an existing arbiter.** llama-swap already decides what is resident (`~/.config/llama-swap/config.yaml`, evict costs q36=40 s, L=60 s). The fabric requests residency *through* it; it does not launch a second CUDA process on a guess. [A, research/06]
2. **Tailscale already solves NAT between omen and the Mac.** v0 does not need the Hetzner hub. The embedded NATS server on omen at `100.108.6.13:4222` is the whole bus until a non-Tailscale node joins. [A: both nodes have Tailscale IPs; C: the decision]

---

## 3. Concept model, mapped to what exists

Eight nouns, five semantics (plan §17, §50). Each row names the thing here that already is, or nearly is, that noun.

| Noun | Definition | Already here [A] | Gap |
|---|---|---|---|
| **Identity** | `NodeID`, `WorkerID` (= node + `boot_id`), `TaskID` (ULID), `CellID` | ipad-lab `boot_id` UUID per process (`SceneServer.m:66-72`); agentd `RecoveryConfig.WorkerID` UUID (`recovery.go:32`) | Worker table |
| **Scope** | Namespace string, `home/`, `fleet/`, `pub/`; affinity hint, not security | — | trivial |
| **Schema** | Proto descriptor, fingerprinted BLAKE3 | DeepData `api/contract` go:embed registry + drift tests | Swap JSON-Schema for proto descriptors |
| **Capability** | `name` + attrs + `idempotent` + `risk`/`side_effect` + `timeout` | agentd `core/tool.go:7-14` `Tool{Name, Parameters, Risk, Idempotent, Run}`; control-deck `ToolManifestEntry{risk, sideEffect, timeoutMs, dynamicRisk, redactForLog}` | Merge the two; put on the wire |
| **Resource** | `Resources map[string]int64` in milli-units/bytes; exclusive units are custom keys with capacity 1 | llama-swap groups (`exclusive`), pad level-10000 window (one owner), single radio | Advertisement |
| **Message** | Command / Event / Query | halgw verb table: `display.*`/`system.reboot` = Command at-most-once; `power.status` = Query; `touch`/`heartbeat` = Event | Envelope proto |
| **Task** | Durable, leased, fenced unit of work | agentd `runs` + `run_events` + `TryAcquireLease` (`runlog_sqlite.go:735`) | `lease_epoch`, typed request/result, queue |
| **Stream** | Flow-controlled sequence with explicit policy | vizspring :7476 cast (`[4B len][1B type][1B flags][8B ts]`), `input.subscribe`, GS1 framing in cogs/glyph | `Stream[T]` + policy |
| **Object** | `ObjectRef` content-addressed | cowrie multihash SHA-256 canonical bytes (Go module, DeepData dep); ATP `asset.*` sha256 on pads | CAS dir + transfer |
| **Queue** | Real object: weight, quota, max running | poster-agent `tasks/state.json offline_queue/blocked` (hand-rolled) | Build |
| **Lease** | `{Owner, Epoch, Until}` | DeepData `election.go:59 LeaderEpoch`, `quorum.go:589 FencingState{CurrentEpoch, ExpiresAt}`; agentd TTL lease; ipad `lease.acquire/renew/release/steal` (TTL, **no epoch on wire**) | Thread epoch through all three |
| **Cell** | Single-writer stateful identity with a mailbox | fleethub (871 lines of Python that *is* the fleet Cell controller); DeepData leadership | `Spawn` + epoch |

---

## 4. Public API (`package fabric`)

Go 1.25 is installed [A]; it has no generic methods, so every generic entry point is a package-level function taking `*Fabric`. Callers write the type argument (`Do[Reply]`) because `O` is never inferred from a return position [B, research/04 §6].

```go
package fabric

// ---- open ---------------------------------------------------------------

type Config struct {
	Node      string        // "omen", "depths-mac"
	Cell      string        // "home" (v0 has one cell per SQLite file)
	Bus       BusConfig     // nats: URL or Embedded{Listen: "100.108.6.13:4222"}
	Store     string        // sqlite path; coordinator only
	Objects   string        // CAS dir; every node
	Resources Resources     // advertised total; discovered if zero (nvml / hw.memsize)
	MaxConcurrency int
}

func Open(ctx context.Context, cfg Config) (*Fabric, error)
func (f *Fabric) Close() error

// ---- provide work (worker side) ----------------------------------------

type Capability struct {
	Name       string            // "llm.generate", "browser.fetch", "display.cast"
	Attrs      map[string]string // model=qwen3.6, loaded=true, ctx=16384, server=llama-swap
	Requires   Resources         // per-call reservation (Invariant II)
	Cost       Cost              // micro-USD; zero for local hardware (§8.5)
	Idempotent bool              // agentd Tool.Idempotent: safe to re-run after a lost lease
	Risk       Risk              // read_only | low_write | medium_write | high_write | sensitive | dangerous
	SideEffect SideEffect        // none | reversible | persistent | external | destructive | security_sensitive
	Timeout    time.Duration
	Redact     func(proto.Message) proto.Message // for logs; control-deck redactForLog
}

// Provide registers h for cap on this worker. I and O are proto messages; their
// descriptor fingerprints are advertised so the coordinator can refuse a mismatch.
func Provide[I, O proto.Message](f *Fabric, cap Capability, h func(ctx context.Context, in I) (O, error)) error

// ProvideStream is Provide for capabilities whose reply is a stream (token streams, frames).
func ProvideStream[I, O proto.Message](f *Fabric, cap Capability, h func(ctx context.Context, in I, out Sender[O]) error) error

// ---- the five semantics (caller side) ----------------------------------

// Do: Command. Synchronous, at-most-once, no queue, no lease. Errors are typed (§4.2).
func Do[O proto.Message](ctx context.Context, f *Fabric, cap string, in proto.Message, opts ...CallOption) (O, error)

// Submit: Task. Durable, queued, admitted, placed, leased, fenced. Returns immediately.
func Submit(ctx context.Context, f *Fabric, cap string, in proto.Message, opts ...TaskOption) (TaskID, error)
func Await[O proto.Message](ctx context.Context, f *Fabric, id TaskID) (O, error)
func Watch(ctx context.Context, f *Fabric, id TaskID) (<-chan TaskEvent, error)
func Cancel(ctx context.Context, f *Fabric, id TaskID, reason string) error

// Publish / Subscribe: Event. Fire-and-forget; durable only if the topic is declared so.
func Publish(ctx context.Context, f *Fabric, topic string, ev proto.Message) error
func Subscribe[E proto.Message](f *Fabric, topic string, h func(context.Context, E)) (Subscription, error)

// Query: read-only request/reply. Never lease-gated, never approval-gated.
func Query[O proto.Message](ctx context.Context, f *Fabric, cap string, in proto.Message) (O, error)

// Stream: subscribe to a named flow with an explicit policy (Invariant V).
func Stream[T proto.Message](ctx context.Context, f *Fabric, name string, pol StreamPolicy) (Receiver[T], error)
func Broadcast[T proto.Message](f *Fabric, name string, pol StreamPolicy) (Sender[T], error)

// Spawn: Cell. One logical writer, mailbox, epoch-fenced ownership (Invariant IV).
func Spawn[S any](f *Fabric, name string, init S, h func(ctx context.Context, s *S, msg proto.Message) (proto.Message, error)) (CellHandle, error)
func Tell(ctx context.Context, f *Fabric, cell string, msg proto.Message) error
func Ask[O proto.Message](ctx context.Context, f *Fabric, cell string, msg proto.Message) (O, error)

// ---- objects -------------------------------------------------------------

func Put(ctx context.Context, f *Fabric, r io.Reader, schema string) (ObjectRef, error)
func Get(ctx context.Context, f *Fabric, ref ObjectRef) (io.ReadCloser, error)
```

Options that matter in v0:

```go
type TaskOption func(*TaskSpec)
func Queue(id string) TaskOption            // default "batch"
func Priority(p int) TaskOption             // within a queue only
func Attr(k, v string) TaskOption           // capability attribute constraint: model=qwen3.6
func Needs(r Resources) TaskOption          // override Capability.Requires
func EstimatedUnits(n int64) TaskOption     // for Cost.Estimate at admission (§8.5); default from the capability
func MaxCost(micro int64) TaskOption        // caller's own ceiling; BUDGET_EXCEEDED if the estimate exceeds it
func Inputs(refs ...ObjectRef) TaskOption   // locality hint for placement
func Idempotency(key string) TaskOption     // unique per queue; duplicate Submit returns the same TaskID
func Deadline(t time.Time) TaskOption
func MaxAttempts(n int) TaskOption          // default 3; 1 for non-idempotent capabilities
func Scope(s string) TaskOption

type CallOption func(*CallSpec)
func Prefer(node string) CallOption
func Timeout(d time.Duration) CallOption
```

### 4.1 Core types

```go
// Resources is one int64 map, not a struct. Well-known keys: cpu_milli, ram_bytes, gpu_milli,
// vram_bytes, disk_bytes. Anything else is a custom unit ("window.level10000": 1, "radio.ibss": 1,
// "printer.mp560": 1). Integers, never floats: Ray rounds to 1e-4 and K8s Quantity is milli for the
// same reason — 0.1+0.2 GPUs must fit on a 0.3 GPU node. [B, research/03]
type Resources map[string]int64
func (r Resources) Fits(in Resources) bool      // ∀k in `in`: in[k] <= r[k]; missing key reads 0
func (r Resources) Sub(o Resources) Resources
func (r Resources) Frac(total Resources, k string) float64

// Cost is what a metered capability charges, in micro-USD. Zero for local hardware. §8.5
type Cost struct {
	PerCall int64
	PerUnit int64
	Unit    string // "token", "second", "image"; "" when PerUnit == 0
}
func (c Cost) Estimate(units int64) int64 { return c.PerCall + c.PerUnit*units }

type Lease struct {
	Owner WorkerID
	Epoch uint64
	Until time.Time
}

type ObjectRef struct {
	Hash   string // cowrie multihash, "1220<64 hex>" (SHA-256)  — [A] cogs/cowrie SPEC
	Size   uint64
	Schema string // proto full name, "" for raw bytes
}

type StreamPolicy struct {
	Reliability  Reliability  // Reliable | BestEffort
	Backpressure Backpressure // Block | DropOldest | KeepLatest
	Priority     Priority     // Control | Data | Bulk — the Go type is named StreamPriority, see amendments
	Buffer       int
}

type TaskEvent struct {
	TaskID TaskID; Seq uint64; Epoch uint64; Type string; At time.Time; Payload proto.Message
}
```

### 4.2 Errors — one vocabulary, taken from DeepData

`internal/apierror/apierror.go:49` [A] is adopted verbatim as the wire error and the Go error:

```go
type Error struct {
	Code       string        // LEASE_LOST, ADMISSION_REJECTED, NO_WORKER, WORKER_LOST, TIMEOUT, CANCELLED, BLOCKED, SCHEMA_MISMATCH,
	                         // INTERRUPTED_NON_IDEMPOTENT, BUDGET_EXCEEDED, UNAUTHORIZED, STALE_COORDINATOR, NOT_FOUND
	Message    string
	Hint       string
	Field      string
	RequestID  string
	Retryable  bool
	RetryAfter time.Duration
	Docs       string
}
func (e *Error) Error() string
var (
	ErrLeaseLost                = &Error{Code: "LEASE_LOST", Retryable: false}
	ErrAdmissionRejected        = &Error{Code: "ADMISSION_REJECTED", Retryable: true}
	ErrNoWorker                 = &Error{Code: "NO_WORKER", Retryable: true}
	ErrWorkerLost               = &Error{Code: "WORKER_LOST", Retryable: true}
	ErrTimeout                  = &Error{Code: "TIMEOUT", Retryable: true}
	ErrCancelled                = &Error{Code: "CANCELLED"}
	ErrBlocked                  = &Error{Code: "BLOCKED"}                    // awaiting approval or human review
	ErrSchemaMismatch           = &Error{Code: "SCHEMA_MISMATCH"}            // §10; also what a codeless wire error decodes as
	ErrInterruptedNonIdempotent = &Error{Code: "INTERRUPTED_NON_IDEMPOTENT"} // §5.3 REAP's blocked branch
	ErrBudgetExceeded           = &Error{Code: "BUDGET_EXCEEDED", Retryable: true} // §8.5; RetryAfter = window reset
	ErrUnauthorized             = &Error{Code: "UNAUTHORIZED"}      // §9.4; principal ≠ claimed worker_id
	ErrStaleCoordinator         = &Error{Code: "STALE_COORDINATOR"} // §13.1; worker has seen a higher coord_epoch
	ErrNotFound                 = &Error{Code: "NOT_FOUND"}         // task unknown to this coordinator
)
```

The sentinels are templates: `Code` is the branch key and `Retryable` is that code's *default*, which a site with better information overrides. §5.3's REAP emits `WORKER_LOST` on the branch where `attempt >= max_attempts`, where nothing is left to retry, so it builds `{code: WORKER_LOST, retryable: 0}` explicitly rather than sending `ErrWorkerLost`, whose default is retryable because the ordinary lease expiry *is* a retry. A client that trusted the sentinel there would resubmit work the coordinator has already given up on.

`errors.Is` works on `Code`. Remote failure is visible (Invariant VIII): a `Do` that times out says `TIMEOUT`, a `Do` with no provider says `NO_WORKER`, never a bare `context deadline exceeded`. **A wire error with an empty `code` is not one of these thirteen and must not be passed through as an error that matches nothing**: the decode boundary (`ErrorFromProto`) substitutes `SCHEMA_MISMATCH` and says so in `Hint`, because a peer that cannot name its own failure is not speaking this protocol — and a codeless `*Error` would default `Retryable` to false and make §5.3's FAIL finalize a task that should have retried.

---

## 5. Task: state machine, storage, and the fence

### 5.1 States

Eight. The plan's seven plus `blocked`, because agentd's `awaiting_approval` / `needs_review` are load-bearing [A, research/05 §2, §4] and a durable human-in-the-loop state is the difference between a queue and a runtime.

```
                 ┌──────────────────────────────────────────────────────┐
                 │                                                      │
 Submit ──► pending ──admit──► eligible ──assign+ack──► leased ──start──► running ──commit──► succeeded
              ▲  │                                        │                 │
              │  │   reaper (lease_until<now, idempotent, attempt<max)      │
              │  │   fail (retryable, attempt<max)        │                 │
              └──┼──────── not_before = now + attempt⁴ s ─┴─────────────────┤
                 │                                                          ├──fail(final) / reaper(attempt>=max)──► failed
                 │                                                          └──approval needed / non-idempotent interrupted──► blocked
 Cancel ─────────┴───────── any non-terminal ──────────────────────────────────────────────────────────────────────► cancelled
                                                                                blocked ──approve/resume──► eligible
                                                                                blocked ──reject──► failed
```

Rules:
- `pending → eligible` is **admission** (queue allows it: max_pending, quota, deadline not passed). `eligible → leased` is **placement** (a worker accepted the reservation). They are separate steps, separate errors (plan §6).
- Every transition out of `leased`/`running` is **fenced by `lease_epoch`** (Invariant I).
- A task whose capability is not idempotent and whose lease expired goes to `blocked{reason: INTERRUPTED_NON_IDEMPOTENT}`, not back to `eligible`. This is agentd's `needs_review` rule (`recovery.go:370-443`) and it is what makes crash-resume safe for `system.reboot`, `social.post`, `print.job`.
- Retries re-enter through `pending`, never straight to `eligible`, so backoff (`not_before = now + attempt⁴ s ± 10 %`, River's curve) and admission both apply again. A bare reaper that requeues immediately is a crash loop with a 5 s period [B, research/02].
- `cancelled` is best-effort at the worker (context cancel over the bus) and authoritative in the store.

### 5.2 Storage (SQLite v0, coordinator only)

Extends agentd's style (`runlog_sqlite.go:120-241`: WAL, `synchronous=NORMAL`, 5 s busy timeout, migrations by `ALTER TABLE ... ADD COLUMN` ignoring "duplicate column") and intent's discipline (`STRICT`, `CHECK` enums, seq assigned in SQL, not AUTOINCREMENT) [A].

```sql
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
  worker_id         TEXT PRIMARY KEY,   -- "<node>.<boot_id>" (dot: §A.2.3)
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

-- append-only, epoch-stamped; same dedupe trick as agentd idx_events_dedupe (runlog_sqlite.go:214)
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
```

Durability class **A** (journal, fail-closed) for `tasks`/`task_events`; class **C** (rebuildable from heartbeats) for `workers` — the DeepData vocabulary (`docs/ARCHITECTURE.md:14`) [A].

### 5.3 The seven statements that are the protocol

All run on the coordinator, each inside its own `BEGIN IMMEDIATE`, and `now` is always a parameter (River does this; tests become deterministic and the process clock is the DB clock). `RowsAffected() == 1` is the only success signal, exactly as `TryAcquireLease` does today (`runlog_sqlite.go:735-753`) [A]. **Every write a worker triggers carries its epoch *and its worker_id* — START, RENEW, PROGRESS, COMMIT, FAIL — not just COMMIT.** The epoch alone is a small monotonic integer that is 1 for every task on its first attempt, so COMMIT, FAIL and PROGRESS read `AND lease_owner=:worker` too; `RowsAffected() != 1` still means LEASE_LOST. Temporal checks the task token on heartbeat too; a worker whose heartbeat is rejected cancels its context immediately instead of finishing work nobody will accept [B, research/02].

```sql
-- ADMIT (pending → eligible). Run per queue by the admission loop, §7.
UPDATE tasks SET state='eligible', updated_at=:now
WHERE task_id=:id AND state='pending' AND (not_before IS NULL OR not_before<=:now);

-- LEASE (eligible → leased). Run only after the worker ACKed the reservation (§8).
UPDATE tasks
SET state='leased', lease_owner=:worker, lease_epoch=lease_epoch+1, lease_until=:until,
    attempt=attempt+1, reserved_json=:reserved, updated_at=:now
WHERE task_id=:id AND state='eligible'
RETURNING lease_epoch;                       -- the epoch goes in the Assign message

-- START (leased → running, fenced). Worker sends it when the handler actually begins.
UPDATE tasks SET state='running', updated_at=:now
WHERE task_id=:id AND lease_epoch=:epoch AND lease_owner=:worker AND state='leased';

-- RENEW is per worker, not per task. Every 10 s a worker sends ONE Renew{worker_id, leases:[{task_id, epoch}…]}
-- covering every lease it holds; the coordinator runs the UPDATE below once per lease inside ONE BEGIN IMMEDIATE
-- (one fsync per worker per tick, not one per running task) and replies RenewAck{lost:[task_id…]} naming each
-- lease whose UPDATE hit 0 rows. The worker cancels those attempts' contexts now; the others carry on.
-- PROGRESS writes its task_events row under the same predicate.
UPDATE tasks SET lease_until=:until, updated_at=:now
WHERE task_id=:id AND lease_epoch=:epoch AND lease_owner=:worker AND state IN ('leased','running');

-- COMMIT (fenced). 0 rows ⇒ reply LEASE_LOST; the result is discarded.
UPDATE tasks
SET state='succeeded', finalized_at=:now, result=:result, result_ref=:ref,
    lease_owner=NULL, lease_until=NULL, reserved_json=NULL, updated_at=:now
WHERE task_id=:id AND lease_epoch=:epoch AND lease_owner=:worker AND state IN ('leased','running');

-- FAIL (fenced). :retry is computed by the worker from Error.Retryable; backoff_ms = attempt⁴·1000 ± 10 % in Go.
UPDATE tasks
SET state        = CASE WHEN :retry AND attempt < max_attempts THEN 'pending' ELSE 'failed' END,
    not_before   = CASE WHEN :retry AND attempt < max_attempts THEN :now + :backoff_ms END,
    finalized_at = CASE WHEN :retry AND attempt < max_attempts THEN NULL ELSE :now END,
    error_json=:err, lease_owner=NULL, lease_until=NULL, reserved_json=NULL, updated_at=:now
WHERE task_id=:id AND lease_epoch=:epoch AND lease_owner=:worker AND state IN ('leased','running');

-- REAP (every 5 s). Epoch is NOT reset, so a late COMMIT from the dead owner still fails the fence.
-- Requeues through `pending` with backoff (no jitter here; it is set-based SQL).
UPDATE tasks
SET state = CASE
      WHEN idempotent=0            THEN 'blocked'
      WHEN attempt >= max_attempts THEN 'failed'
      ELSE 'pending' END,
    not_before   = CASE WHEN idempotent=1 AND attempt < max_attempts
                        THEN :now + attempt*attempt*attempt*attempt*1000 END,
    finalized_at = CASE WHEN idempotent=1 AND attempt >= max_attempts THEN :now END,
    block_reason = CASE WHEN idempotent=0 THEN 'INTERRUPTED_NON_IDEMPOTENT' END,
    error_json   = CASE WHEN idempotent=1 AND attempt >= max_attempts
                        THEN json_object('code','WORKER_LOST','retryable',0,'message','lease expired after max attempts') END,
    lease_owner=NULL, lease_until=NULL, reserved_json=NULL, updated_at=:now
WHERE state IN ('leased','running') AND lease_until < :now;
```

This is the shape every system that actually fences uses [B, research/02]: Temporal (`token.Attempt != ai.Attempt` → the completion is rejected), Hatchet (`retry_count` in the runtime row's composite key), go-workflows (`… AND worker = ?`, `rowsAffected != 1` → error), and DeepData's own `FencingState.CurrentEpoch` [A]. River does **not** fence — `JobSetStateIfRunning … WHERE state='running'` lets a rescued-then-reclaimed job be completed by its stale worker — which is the one thing not copied from it. Nothing here is novel; that is the point.

**Timings (v0).** Lease 30 s, one Renew per worker every 10 s covering all its leases (§5.3), reap every 5 s, worker heartbeat every 5 s, worker dead after 15 s. These are agentd's numbers (`recovery.go:60-66`) [A] and the Asynq (30 s / 5 s) and Hatchet (4 s / 5 s) ratios [B]. Non-idempotent capabilities get `max_attempts = 1`. **The lease TTL is tied to worker liveness (heartbeat), never to dispatch latency**: Kubernetes removed its assumed-pod TTL after a 30 s bind timeout double-booked nodes (issue #106361) [B, research/03]. Retention, River's numbers: succeeded/cancelled rows deleted after 24 h, failed after 7 d; `task_events` follow their task.

### 5.4 Idempotency on Submit

`Idempotency(key)` maps to the partial unique index. A duplicate `INSERT ... ON CONFLICT(queue_id, idempotency_key) DO NOTHING RETURNING task_id` followed by a `SELECT` returns the existing id. This is the ATP `asset.begin` idempotency and agentd's `approval:<requestID>` dedupe applied to submission.

### 5.5 Why not River / Temporal / Hatchet — and what is copied from them

**Embed nothing** [B, research/02]. No Go library gives SQLite + epoch fencing + this state machine. River's `riversqlite` is experimental and, as above, fences on state only; Temporal, Hatchet, Restate and Inngest need their servers; DBOS is Postgres-only; goqite is SQS-style without an epoch. What *is* lifted, verbatim: River's `finalized_at` CHECK, fetch-index shape, `attempt⁴ ± 10 %` backoff and 24 h / 7 d retention; goqite's claim shape (`UPDATE … WHERE task_id = (SELECT … ORDER BY … LIMIT 1) RETURNING *`, no `SKIP LOCKED` needed with one writer); Temporal's rule that the token is checked on heartbeat.

**Driver: `modernc.org/sqlite` v1.57.0** — cgo-free, SQLite 3.53.3 (`RETURNING` needs ≥ 3.35), linux/arm64 + darwin/arm64, the driver River tests against, **and already what agentd pins** (`agentd/go.mod:9`) [A]. Connection discipline from River and goqite: WAL, `busy_timeout` 5 s, `_txlock=immediate` (turns the deferred→write upgrade `SQLITE_BUSY` into a wait), one `*sql.DB` with `SetMaxOpenConns(1)` for all writes, a second read-only pool for `Watch` and queries. Never run a handler inside a store transaction. Never build the DSN from user input (`_pragma=` values execute unvalidated).

Postgres is the phase-8 driver swap; the statements above survive it unchanged except for `FOR UPDATE SKIP LOCKED` in the claim subquery, and the Postgres server clock replaces `:now`.

---

## 6. Workers: registration, advertisement, heartbeat

```go
// proto/fabric/v0/worker.proto
message Advert {
  string worker_id = 1;          // "<node>.<boot_id>" (dot: §A.2.3)
  string node = 2;
  string boot_id = 3;            // new per process start; a changed boot_id invalidates every reservation (ipad-lab rule)
  string build = 4;              // git describe of the worker binary
  Resources total = 5;
  Resources free = 6;            // refreshed on heartbeat; hint, not reservation ledger
  repeated Capability caps = 7;
  uint32 max_concurrency = 8;
  bool draining = 9;
}
message Capability {
  string name = 1;
  map<string,string> attrs = 2;  // model, loaded, ctx, quant, server, hwaccel ...
  Resources requires = 3;
  bool idempotent = 4;
  string risk = 5;
  string side_effect = 6;
  uint32 timeout_ms = 7;
  bytes request_fp = 8;          // blake3-256 over the request type's transitive import closure (§10, internal/fp)
  bytes reply_fp = 9;
  Cost cost = 10;                // §8.5; absent = free
}
message Cost { int64 per_call_micro = 1; int64 per_unit_micro = 2; string unit = 3; }
message Resources { map<string,int64> units = 1; }   // cpu_milli, ram_bytes, gpu_milli, vram_bytes, disk_bytes, custom…
```

**Lifecycle.**
1. `Open` discovers `Resources` if zero: NVML on Linux (`go-nvml`, cgo behind a build tag), `hw.memsize` × 0.75 on Apple Silicon, `/proc/meminfo` on Jetson, `gpu: 0` otherwise [B, research/04 §3].
2. Every `Provide` appends a `Capability`; adapters refresh dynamic attrs (`loaded`, `vram_free`) on a ticker.
3. The worker `Announce`s its `Advert` into the bus KV bucket `FABRIC_WORKERS` (key = worker_id, TTL 15 s) every 5 s. The coordinator `Watch`es the bucket and upserts `workers`. **A worker that stops heartbeating disappears from placement in ≤15 s; its leases expire on their own clock (30 s).**
4. `draining=true` stops new assignments; running tasks finish.
5. Advertised attributes are matched exactly on strings and `>=` on integers parsed from strings (`ctx>=32768`). `loaded` and `free` are **hints**; the reservation ledger (§8.3) is the truth.

**The two adverts that exist today, in fabric terms** [A, research/04 §4, research/06]:

```yaml
node: omen
resources: {cpu_milli: 16000, ram_bytes: 32212254720, gpu_milli: 1000, vram_bytes: 25769803776}
caps:
  - {name: llm.generate, attrs: {server: llama-swap, model: qwen3.6,    ctx: 16384,  loaded: true,  swap_cost_s: 40}, requires: {vram_bytes: 17800000000}}
  - {name: llm.generate, attrs: {server: llama-swap, model: qwen3.5-35b, ctx: 49152, loaded: false, swap_cost_s: 60}, requires: {vram_bytes: 21000000000}}
  - {name: llm.generate, attrs: {server: llama-swap, model: qwen3.5-9b,  ctx: 262144, loaded: false, vision: true},   requires: {vram_bytes: 5800000000}}
  - {name: audio.transcribe, attrs: {server: parakeet, model: nemotron-3.5-asr-0.6b, streaming: true}, requires: {vram_bytes: 1200000000}}
  - {name: browser.fetch,    attrs: {server: camofox}, requires: {ram_bytes: 1073741824}, idempotent: true}
  - {name: vector.search,    attrs: {server: vectordb}, idempotent: true}
  - {name: search.local,     attrs: {server: mini-exa}, idempotent: true}
  - {name: tts.speak,        attrs: {server: voice-api, engine: chatterbox}}
  - {name: image.generate,   attrs: {server: comfyui, preset: flux2-klein}, requires: {vram_bytes: 9000000000}}
  - {name: agent.run,        attrs: {runtime: agentd}, requires: {}, idempotent: false, risk: high_write}
node: depths-mac
resources: {cpu_milli: 32000, ram_bytes: 103079215104, gpu_milli: 1000, vram_bytes: 77309411328, accel.metal: 1}
caps:
  - {name: llm.generate, attrs: {server: mlx, model: qwen3.8-27b, quant: 4bit, loaded: true, reasoning_stream: true}, requires: {vram_bytes: 16000000000}}
  - {name: llm.generate, attrs: {server: llama-app, model: gemma-4-26b-a4b, vision: true, loaded: true},        requires: {vram_bytes: 18000000000}}
  - {name: voice.stt, ...}, {name: voice.llm, ...}
```

---

## 7. Queues and admission

Four queues seeded on first boot. Weights are the plan's numbers; the quota is the local fact that makes them real:

| queue | weight | max_running | quota | who |
|---|---|---|---|---|
| `interactive` | 10 | 4 | — | `Do` never queues; this is for `Submit` from a human-facing surface (control-deck, voice) |
| `agents` | 5 | 8 | — | agentd runs, delegated agent jobs |
| `batch` | 1 | 2 | `vram_bytes: 24 GB` on omen | ltx-video, kohya, autokernel, strata |
| `background` | 0.25 | 1 | `cpu_milli: 4000` | scrapers, ingest, OCR |

**Admission loop (every 500 ms, coordinator).** For each queue: count `running+leased`; if `< max_running` and the sum of `reserved_json` over its running tasks plus the candidate's `requires_json` fits the quota, move the oldest highest-priority `pending` to `eligible`. Otherwise the task stays `pending` and `Watch` reports `ADMISSION_REJECTED{retryable, retry_after}` — visibly (Invariant VIII), not silently.

**Fair pick across queues (v0): stride scheduling, Temporal's matcher** [B, research/03]. Kueue's weighted dominant-resource share, YARN's fair scheduler, Slurm's fair-tree and Temporal's Priority & Fairness (GA 2026-05-05, server v1.31.0) all reduce to "serve the queue with the lowest served/weight". Temporal's form is the cheapest: one `pass` column per queue, O(1) per dispatch.

```sql
-- PICK: the live, under-quota queue with the smallest pass
SELECT queue_id FROM queues q
WHERE EXISTS (SELECT 1 FROM tasks WHERE queue_id=q.queue_id AND state='eligible')
  AND <under max_running and quota, §7 admission>
ORDER BY pass LIMIT 1;

-- after each dispatch from q   (STRIDE = 1<<20; cost = 1)
UPDATE queues SET pass = pass + (1048576.0 * :cost) / weight WHERE queue_id=:q;

-- on Submit into a queue that had no pending/eligible work: idle queues bank no credit
UPDATE queues SET pass = MAX(pass, (SELECT MIN(pass) FROM queues q2
   WHERE EXISTS (SELECT 1 FROM tasks WHERE queue_id=q2.queue_id AND state IN ('pending','eligible'))))
WHERE queue_id=:q;
```

Within a queue the order is `priority DESC, not_before, created_at` — strict priority tiers first, exactly Temporal's `(priority, pass, id)`. Weight 10 vs 1 yields a 10:1 dispatch ratio.

```
// ponytail: cost = 1 (count-weighted). Set cost = reserved vram_bytes / GiB when `batch`
// starves `agents` off the GPU; that turns it into dominant-resource fairness with no new column.
```

---

## 8. Placement v0: Filter → Score → Reserve → Lease

Push model with a reservation handshake. The coordinator sees every advert and chooses; the worker's ACK is the reservation (Invariant II). A worker that self-claims cannot know about residency on other nodes; a coordinator that assigns without an ACK cannot know the worker's ledger is still valid. Both halves are needed.

The whole cycle — PICK (§7), filter, score, the ACK round-trip, LEASE — runs in **one coordinator goroutine, serially**; the Kubernetes framework does the same ("scheduling cycles are run serially, binding cycles may run concurrently") and Nomad funnels every plan through one leader applier [B, research/03]. Free capacity is **derived from `reserved_json` over leased/running rows at the top of every cycle, never cached in memory**: an in-memory "assumed" reservation with its own expiry is exactly the K8s bug that double-booked nodes (#106361). With one coordinator and one SQLite writer there is no other race to close; a second coordinator would need a `version` CAS on `workers`, and v0 does not have a second coordinator.

```go
func place(t *Task, ws []*Worker) (*Worker, error) {
	var cands []*Worker
	for _, w := range ws {                                   // FILTER
		if w.draining || now-w.lastHeartbeat > 15*time.Second { continue }
		c, ok := w.cap(t.capability, t.attrs)                // name exact, attrs exact / >=
		if !ok { continue }
		if !bytes.Equal(c.RequestFP, t.requestFP) { continue } // SCHEMA_MISMATCH surfaced in Watch
		if !w.free().Fits(t.requires) { continue }           // free = total - Σ reserved (ledger, not hint)
		cands = append(cands, w)
	}
	if len(cands) == 0 { return nil, ErrNoWorker }
	sort.SliceStable(cands, func(i, j int) bool { return score(t, cands[i]) > score(t, cands[j]) })
	// ponytail: strict best-first. Ray's DEFAULT strategy picks randomly among the top-k to avoid
	// herding; add that when there are >3 interchangeable nodes, which there are not.
	for _, w := range cands {                                // RESERVE
		ack, err := bus.Request(ctx, "fabric.home.task.assign."+w.id, marshal(Assign{t, epoch: t.epoch+1, ...}), 2*time.Second)
		if err == nil && ack.Accepted { return w, nil }      // then LEASE (§5.3) with the epoch the worker was told
	}
	return nil, ErrNoWorker
}

func score(t *Task, w *Worker) (s float64) {
	c := w.cap(t.capability, t.attrs)
	if c.attrs["loaded"] == "true"        { s += 50 }        // residency: a cold swap on omen costs 40–60 s [A]
	s += 30 * fracOfInputsOn(w, t.inputs)                    // locality: ObjectRefs already in w's CAS
	if t.scope != "" && strings.HasPrefix(t.scope, w.node)   { s += 20 } // scope affinity
	s -= 20 * float64(w.running) / float64(w.maxConcurrency) // load
	s -= 10 * (1 - w.free().Frac(w.total, "vram_bytes"))     // VRAM pressure
	return
}
```

### 8.1 Why residency dominates
On omen, `qwen3.6` resident vs `qwen3.5-35b` cold is a 60 s difference on a 5 s call. On the Mac, everything is resident and the score is flat, so locality and load decide. This one term is the entire "local model routing becomes capability resolution" of plan §34, and it is why `ModelPreset` gains `Resident bool` + `LoadCostSec int` (research/05 §C) [A].

### 8.2 The llama-swap adapter is the VRAM arbiter, not the fabric
`adapters/llamaswap` advertises one `llm.generate` per configured model, reads `GET /running` for `loaded`, and reserves `requires.vram_bytes` = the model's file size + KV estimate. If placement picks a non-resident model, the adapter's handler makes the request and llama-swap swaps; the fabric never runs `nvidia-smi` to decide. Eviction cost lives in the advert (`swap_cost_s`) so the score can see it. This is Invariant XI (§16).

### 8.3 Reservation ledger on the worker
`worker/ledger.go`: `map[TaskID]Resources`, `free = total − Σ`. `Assign` is accepted iff `free.Fits(requires)` **at the worker** — the coordinator's view may be stale by one heartbeat. The ledger is cleared for a task on COMMIT/FAIL ack, or when its task_id comes back in `RenewAck.lost` (lease lost ⇒ release locally, abort the handler via context).

### 8.4 Gang / topology
Not in v0. When needed [B, research/03]: `Gang{Count, Per Resources, Strategy PACK|SPREAD}` on `Submit`, a `group_id` column on `tasks`, and **one all-or-nothing transaction** — snapshot free capacity per feasible node, walk the slots in strategy order (PACK: most-used node first; SPREAD: round-robin), `ROLLBACK` the moment a slot has no home. That is Volcano's Statement pattern (`stmt.Allocate` per task, `Commit` if `JobReady` else `Discard`); in SQLite a statement is just a transaction. Kueue's `waitForPodsReady` is a timeout heuristic, not gang, and must not be mistaken for it. Only ltx-video + a second GPU would need this here, and there is no second GPU.

If this ever delegates to Kueue, a task maps onto its Workload as a field mapping, not a rewrite: `{queueName, priority, podSets[{count, resources}]}`; states `Pending → QuotaReserved → Admitted → Finished | Evicted`; `blocked` is an AdmissionCheck answering `Pending`.

### 8.5 Cost and metered capabilities

Residency and locality are the right score for GPUs and the wrong one for a metered API. An OpenAI or fal capability is always "resident", has no locality, and costs money per call. Three additions make such capabilities first-class without a second scheduler:

1. **Advertised cost.** `Capability.Cost{PerCall, PerUnit, Unit}` in micro-USD (§4.1, §6). Local hardware advertises zero; electricity is not modelled.
2. **Budget is admission.** `queues.budget_micro` per `budget_window_ms` (NULL = unbounded). At `Submit` the coordinator stores `est_cost_micro = Cost.Estimate(EstimatedUnits)`; admission adds it to the queue's `spent_micro` for the current window and refuses to admit when the sum would exceed the budget. The task stays `pending` with `BUDGET_EXCEEDED{retry_after: window reset}`, visibly (Invariant VIII). `Complete.cost_micro` carries the actual; the counter is corrected from actual on completion. The field has explicit presence (§10), so an adapter that reports nothing leaves `spent_micro` at the estimate rather than being read as free. Budget lives on the queue because the queue is already the unit of policy; `MaxCost` is the caller's own ceiling and is checked at `Submit`.
3. **Cost in the score.** `s -= 25 * est_cost / max(est_cost over candidates)`. A free local model beats a paid API when both fit; the paid API wins when the local model is not resident and the caller's `Deadline` is tighter than the swap cost.

**Rate limits are not a resource.** A metered API's concurrency limit is a custom resource (`api.openai.inflight: 50`) and is reserved like any other. Its requests-per-minute limit is the adapter's to enforce by making the handler wait; a token bucket in the scheduler would be a second scheduler. Latency is an attribute, not a score term: adapters advertise `latency_ms_p50` and callers that care constrain on it.

```go
// ponytail: one window counter per queue, reset when now - window_started_at > budget_window_ms.
// Add a sliding window when a burst at the window edge shows up in the bill, not before.
```

---

## 9. Bus

NATS v0, Zenoh later, both behind one interface; the comparison and the exact library versions are in research/01 [B].

### 9.1 Interface (what Zenoh must later satisfy)

```go
type Bus interface {
	Request(ctx context.Context, subject string, data []byte, timeout time.Duration) ([]byte, error)
	Publish(ctx context.Context, subject string, data []byte) error
	Subscribe(subject, queueGroup string, h func(Msg)) (Sub, error)                // core, best-effort
	DurablePublish(ctx context.Context, subject string, data []byte) error          // JetStream / advanced pub
	DurableSubscribe(subject, consumer string, h func(Msg) error) (Sub, error)       // ack-based
	Announce(ctx context.Context, key string, val []byte, ttl time.Duration) error   // liveness
	Watch(prefix string, h func(key string, val []byte, gone bool)) (Sub, error)
	PutObject(ctx context.Context, name string, r io.Reader) error                   // blob transfer
	GetObject(ctx context.Context, name string) (io.ReadCloser, error)
}
```

| Method | NATS (v0) | Zenoh (later) |
|---|---|---|
| Request | `nc.Request` / `m.Respond` | Queryable + Get |
| Publish/Subscribe | core NATS, queue groups | Put / DeclareSubscriber |
| Durable* | JetStream stream + consumer | advanced pub/sub w/ history |
| Announce/Watch | JetStream KV, per-key TTL, `Watch` | Liveliness token + subscriber |
| Put/GetObject | JetStream Object Store | none — HTTP fallback |

### 9.2 Subject layout (v0, `cell = home`)

```
fabric.home.cmd.<capability>              request/reply, queue group "<capability>"     Do
fabric.home.at.<node>.cmd.<capability>    request/reply, queue group "<capability>"     Do with Prefer (§21)
fabric.home.qry.<capability>              request/reply                                  Query
fabric.home.evt.<topic>                   core pub/sub; JetStream stream FABRIC_EVT for declared-durable topics
fabric.home.task.submit                   request → coordinator                          Submit
fabric.home.task.assign.<worker_id>       request → worker: Assign / AssignAck           §8
fabric.home.task.renew                    request → coordinator: Renew{worker_id, leases[]} / RenewAck{lost[]}  §5.3
fabric.home.task.complete                 request → coordinator: Complete{task_id, epoch, result|ref|error}
fabric.home.task.cancel.<worker_id>       publish → worker
fabric.home.task.ev.<task_id>             JetStream FABRIC_TASK_EV (Watch / Await)
fabric.home.stream.<name>                 core (BestEffort) or JetStream FABRIC_STREAM_<name> (Reliable)
fabric.home.cell.<name>                   request/reply; exactly one subscriber = the epoch holder
KV  FABRIC_WORKERS   key <worker_id>      Advert, TTL 15 s
KV  FABRIC_CELLS     key <name>           {owner, epoch, until}; CAS on revision = the Cell lease
OBJ FABRIC_OBJECTS   name <multihash>     content-addressed blobs (chunked)
```

Capability identity never contains a host (Invariant VI): `vision.detect` is a subject, not `10.0.0.4:7000`. `Do` with no subscriber gets NATS's no-responders error in one round trip ⇒ `NO_WORKER`.

### 9.3 Topology

- **v0:** `fabricd` on omen embeds `nats-server` (`server.NewServer(&server.Options{JetStream: true, Host: "100.108.6.13", Port: 4222})`) [B]. Workers dial `nats://100.108.6.13:4222` over Tailscale. Local `Do` on omen never leaves the process (Invariant VII — `Open` with `Bus: Embedded` also serves in-process).
- **Phase 7:** Hetzner runs a plain `nats-server` hub; omen's embedded server becomes a **leaf node** dialing out (`leafnodes.remotes`); JetStream `domain = "home"`. Public ingress capabilities (`publish.static`, `http.ingress`) advertise from Hetzner.
- **Fleet cell:** the Pi cannot be a JetStream leaf reliably over the USB gadget; it runs `fabric-worker` with `adapters/halgw` and dials omen when the island has a path, otherwise the island is its own cell with its own SQLite (leader/emergency split already exists in `host/leader/leader.py`) [A].

### 9.4 Who may speak on the bus

v0 trusts Tailscale membership. That is fine on one desk and wrong the moment a router, a rented box or a third-party device joins. One step up, and all of it NATS configuration rather than fabric code [B, research/01]:

- **Every bus principal is an nkey.** `fabric enroll <node>` on the coordinator mints a user credential (`.creds`) under the fabric account; the worker loads it at `Open`. The `worker_id` a message claims must equal the identity of the connection that sent it. The coordinator rejects a mismatch with `UNAUTHORIZED` and records it as a `task_events` row, because a mismatch is either a bug or an intruder and both deserve a journal entry.
- **Permissions are per principal, least privilege.** Worker `W` on node `N` may subscribe `fabric.<cell>.task.assign.W`, `fabric.<cell>.task.cancel.W` and, for every capability `C` it advertises, both command subjects `fabric.<cell>.cmd.C` and `fabric.<cell>.at.N.cmd.C` (§9.2); it may publish `fabric.<cell>.task.{renew,progress,complete,fail}` and `_INBOX.>`, and write only key `W` in `FABRIC_WORKERS`. Both command subjects, explicitly: a worker granted only the first serves `Do` and answers `NO_WORKER` to `Do` with `Prefer`, which looks like a dead node rather than a missing grant. A client may publish `task.submit` and subscribe `task.ev.>`. Only the coordinator publishes `task.assign.*` or writes `FABRIC_CELLS`.
- **Unmanaged devices never hold a credential.** Routers, pads, cameras and cloud APIs are leaves behind an adapter that does (Invariants VI, XII); the adapter's credential is scoped to the capabilities it advertises.
- **In-process bus:** no auth, by construction. **Zenoh later:** its ACL config generated from the same principal table. **Hetzner (phase 7):** TLS on the leaf connection; nkeys identify *inside* TLS, they do not replace it.

The principal table is one file, `fabricd`'s `auth.json` (nkey → worker_id → allowed capabilities), and rotation is `fabric enroll --rotate <node>`. No new package: `bus/nats` passes the credential, and the coordinator checks the identity claim before every fenced statement.

---

## 10. Wire: Protobuf 2024 + fingerprints + OTel

`buf v1.72.0`, `google.golang.org/protobuf v1.36.12`, `edition = "2024"` [B]. One module `proto/fabric/v0/`. `buf breaking` against `main` in CI is Invariant IX.

```proto
edition = "2024";
package fabric.v0;
import "google/protobuf/timestamp.proto";

enum Kind { KIND_UNSPECIFIED = 0; COMMAND = 1; EVENT = 2; QUERY = 3; TASK = 4; STREAM = 5; }

message Envelope {
  string id = 1;                       // ULID
  Kind kind = 2;
  string capability = 3;               // or topic / stream / cell name
  string scope = 4;
  bytes  schema_fp = 5;                // blake3-256(FileDescriptorProto, deterministic)
  string type_name = 6;                // proto full name, for debugging / protojson
  map<string,string> trace = 7;        // OTel MapCarrier — no adapter needed
  bytes  payload = 8;                  // <= 64 KiB inline
  string payload_ref = 9;              // cowrie multihash when spilled
  string caller = 10;                  // worker_id or "user:<name>"
  google.protobuf.Timestamp sent_at = 11;
}

message Assign    { string task_id = 1; uint64 epoch = 2; google.protobuf.Timestamp lease_until = 3; Envelope task = 4; Resources reserve = 5; uint64 coord_epoch = 6; }
message AssignAck { string task_id = 1; uint64 epoch = 2; bool accepted = 3; string reason = 4; Resources free = 5; Error error = 6; }
message Cancel    { string task_id = 1; uint64 epoch = 2; string reason = 3; uint64 coord_epoch = 4; }
message Start     { string task_id = 1; uint64 epoch = 2; string worker_id = 3; }
message LeaseRef  { string task_id = 1; uint64 epoch = 2; }
message Renew     { string worker_id = 1; repeated LeaseRef leases = 2; }   // one per worker per tick, every lease it holds (§5.3)
message RenewAck  { repeated string lost = 1; }                             // task_ids whose fenced UPDATE hit 0 rows
message Complete  { string task_id = 1; uint64 epoch = 2; oneof outcome { bytes result = 3; string result_ref = 4; Error error = 5; } int64 cost_micro = 6 [features.field_presence = EXPLICIT]; string worker_id = 7; }
message Error     { string code = 1; string message = 2; string hint = 3; string field = 4; string request_id = 5; bool retryable = 6; uint32 retry_after_ms = 7; string docs = 8; }
message Progress  { string task_id = 1; uint64 epoch = 2; float fraction = 3; string note = 4; string worker_id = 5; }
```

`Cancel` is the second coordinator-originated message, so it carries `coord_epoch` for the same reason `Assign` does (§13.1 item 2). `Start` is the fenced `leased → running` write of §5.3 — distinct from `AssignAck`, which is the reservation and happens before LEASE assigns the epoch. Adding a message later would *not* be a wire break (`buf breaking` with `use: FILE` catches renumber and delete, not addition); both are written here because §5.3 and §14 already name them and phase 1 sends `Start`, so the whole fenced family gets its `epoch` / `coord_epoch` fields decided once instead of one message at a time.

**Every worker-originated message carries `worker_id`.** `Start` and `Renew` always did; `Complete` and `Progress` were added in phase 0 round 3 so the family is symmetric and §5.3's fenced writes can bind the principal as well as the epoch. `lease_epoch` alone is a weak fence in practice — it starts at 0 and increments once per attempt, so on a fleet where nothing has retried, every live task is at epoch 1 and a worker that mixes up two task ids (or a foreign worker that guesses one) commits or fails another worker's task with a predicate that reads clean. Invariant XIV's principal binding (§9.4) has nowhere to attach on the completion path without it, and adding it after v0 is frozen is the wire change §10 exists to avoid.

`AssignAck.error` is the refusal's branch key: a worker that rejects a reservation because the `coord_epoch` is stale (Invariant XV), because its own ledger says no, or because the fingerprint does not match must set `error.code` to `STALE_COORDINATOR` / `ADMISSION_REJECTED` / `SCHEMA_MISMATCH`. `reason` is human text. Invariant VIII holds on the reservation path too, so §13.1's failover detection reads a code, never a string match.

**Field presence.** Every file sets `option features.field_presence = IMPLICIT`, which keeps §10's messages proto3-shaped and is part of the frozen descriptor. The consequence is that a scalar cannot distinguish unset from zero, so any field where "unreported" and "zero" differ must opt back in per field: `Complete.cost_micro` does, because §8.5 corrects the queue's `spent_micro` from the actual and an adapter that never reports cost would otherwise bill zero — a metered capability silently free and `BUDGET_EXCEEDED` never firing. Unset means unreported; the correction skips the field rather than subtracting the estimate and adding nothing.

**Generated Go API level.** Every `.proto` sets `option features.(pb.go).api_level = API_OPEN`. Edition 2024 defaults to Opaque, but §4 and §15.1 construct every message as a struct literal (`&llm.Request{Model: ...}`); the option is a file option and therefore part of the frozen descriptor (but not of the fingerprint — see below), so this is decided in phase 0 rather than paid for later as a wide diff. **`buf lint` exceptions** (`proto/buf.yaml`): `PACKAGE_VERSION_SUFFIX` (the package is `fabric.v0`) and `ENUM_VALUE_PREFIX` (§10's `Kind` value names are `COMMAND`, not `KIND_COMMAND`, and `protojson` emits value names, so the prefix would be a wire-visible difference).

**Breaking-change baseline.** `proto/frozen.binpb` — a `buf build` image checked in, not a git ref: work happens on `main`, where a git baseline is the working tree's own parent and an intentional break could never be committed green. `make freeze` re-records it, in the same commit as the break. `proto_test.go` runs `buf lint`, `buf breaking` and a `buf generate` drift diff, so `go test` alone fails on a stale `.pb.go` or an unintended break.

**Fingerprint** [B, research/04 §5]. The normative definition is `internal/fp/fp.go`; this is that algorithm written out, because a second implementation — a non-Go peer is explicitly in scope below — has to reproduce the same 32 bytes or §8 filters it out for a break that never happened:

```
1. Collect the transitive import closure of the file the message is declared in.
   (A FileDescriptorProto names its imports by path only, so hashing one file alone
   leaves a wire-incompatible change to an imported type — Assign embeds Envelope —
   invisible to placement's request_fp check.)
2. Drop "google/protobuf/go_features.proto" from the closure entirely, and remove
   that path from every importing file's `dependency` list; clear the (pb.go)
   extension from FileOptions.features. Both carry the same Go-codegen choice.
3. Replace every other "google/protobuf/*" file with a FileDescriptorProto carrying
   only `name` = its path. No package, no syntax, no edition, no messages.
4. Sort the closure by path (byte order).
5. For each file in that order: b = deterministic-marshal(FileDescriptorProto);
   emit uint64 little-endian len(b), then b.
6. fp = blake3-256(the concatenation).      # github.com/zeebo/blake3 — has NEON
```

Deterministic marshalling here is field-number order: `FileDescriptorProto` has no map fields, so the one construct whose ordering the protobuf spec leaves open does not occur, and step 5 is reproducible in any language. (In Go it is `proto.MarshalOptions{Deterministic: true}`, which upstream stabilises within a release and not across them — the frozen constants in `internal/fp/fp_test.go` are the guard, and their failure text names the resolved protobuf-go version so a rotation with no `.proto` edit is diagnosed as a dependency bump rather than a wire break.)

Stable across builds, changes on any edit to any `.proto` in the closure. Advert carries it per capability; placement compares (§8). Mismatch is a filtered-out worker plus a `SCHEMA_MISMATCH` event, not a silent misroute.

Two things are outside the hash because they are not the wire. **`google/protobuf/*` descriptors enter by path only, not by bytes**: they ship with `google.golang.org/protobuf` (`descriptor.proto` grew between v1.36.11 and v1.36.12 with no `.proto` edit here), and hashing them would make `request_fp` a function of the protobuf-go patch release — omen and depths-mac on different patches would mutually mismatch on a byte-identical wire, placement would drop every worker, and the coordinator would emit `SCHEMA_MISMATCH` for a break that never happened. The path stays in the hash, so adding or dropping a well-known import is still visible. **`features.(pb.go).api_level` is cleared before hashing, and `google/protobuf/go_features.proto` leaves the closure with it** (step 2 above — the import is a path string inside the importing file's own bytes, so excluding only the option would leave the same Go-codegen choice inside the wire identity by the other door): api_level selects the generated Go struct API and has no wire meaning, so a peer that regenerated with `API_HYBRID` — or any non-Go implementation, which does not import that file at all — must still be routable. `features.field_presence` and every other wire-affecting feature stay in. This is what §17 row 0's "identical across two clean builds" has to mean: a clean build may resolve a different patch of a dependency.

**Tracing** [B]: `propagation.NewCompositeTextMapPropagator(TraceContext{}, Baggage{})` injects into `env.Trace` on send and extracts on receive; every handler runs under `tracer.Start(ctx, "fabric."+kind, WithSpanKind(Server))`. `go.opentelemetry.io/otel v1.46.0`, pin 1.47.0 when final. Task events carry `trace_json` so `Await` on another process still joins the trace.

**Codecs**: proto and raw bytes. Nothing else (plan §21). Debug output via `protojson` with `UseProtoNames`.

---

## 11. Objects

`ObjectRef.Hash` is a **cowrie multihash** (SHA-256 of canonical bytes, `1220…` hex) [A, cogs/cowrie SPEC.md]. Not BLAKE3 for object identity, because the four-language conformance suite, DeepData's WAL codec and the pads' ATP `sha256:` ids already agree on SHA-256. BLAKE3 is used where speed matters and nothing else has to agree: schema fingerprints and the CAS integrity check on read. Two hashes, two jobs, written down once.

**Local CAS** (`object/cas.go`, every node): `objects/<hex[0:2]>/<hex[2:]>`, write to temp + `rename`, verify on read. A `Shard` container (cogs/shard, role `0x04` manifest) bundles a task's multi-file result into one ObjectRef.

**Transfer** (v0): `Bus.PutObject`/`GetObject` → JetStream object store, chunked. `Get` checks local CAS first, then the bus, then (fleet) ATP `asset.pull{id, from}` via halgw. Placement's locality term (§8) reads `inputs_json` against each worker's CAS index, which workers publish as a bloom filter in the advert's `attrs["cas.bloom"]`. *ponytail: bloom in the advert, upgrade to a KV index when adverts exceed 64 KiB.*

**Spill rule**: any `Envelope.payload` > 64 KiB is written to CAS and sent as `payload_ref`. The coordinator stores at most 64 KiB per task row. Invariant III holds by construction, and phase-3's test asserts it by byte-counting the coordinator.

---

## 12. Streams

`Stream[T]`/`Broadcast[T]` map a `StreamPolicy` onto the bus:

| Reliability | Backpressure | NATS mapping | Example |
|---|---|---|---|
| BestEffort | KeepLatest | core subject, receiver keeps a 1-slot buffer | camera frames, cast to a pad, `sensor` events |
| BestEffort | DropOldest | core subject, ring buffer of `Buffer` | telemetry |
| Reliable | Block | JetStream stream + pull consumer, explicit ack | token stream from `llm.generate`, transcripts |

`ProvideStream` handlers get a `Sender[O]` whose `Send` respects the policy; a Reliable stream's `Send` blocks when the consumer is behind (Invariant V: no accidental unbounded queues). The :7476 cast wire is *not* re-encoded onto NATS; `adapters/halgw` exposes it as a `Broadcast[H264AU]` with BestEffort/KeepLatest and the last-connection-wins semantics the pad already has [A, research/08 §6]. Timestamps in the pad's clock stay the pad's problem (three clock domains, §15.6).

Token streaming for `llm.generate` is the first Reliable stream, and it replaces agentd's non-streaming `llm_client.go:142` [A, research/05 §6].

---

## 13. Cells

A Cell is a named single-writer with a mailbox and an epoch-fenced lease in `FABRIC_CELLS`:

1. `Spawn` tries `KV.Create(name, {owner, epoch: prev+1, until})` (CAS on revision). Winner subscribes `fabric.home.cell.<name>`; losers watch and retry when the key expires.
2. Every `Ask`/`Tell` reply carries the responding epoch; a caller that sees a lower epoch than it last saw gets `LEASE_LOST` from the old holder's perspective.
3. State is a value the handler mutates; the Cell snapshots it to CAS every N messages (agentd `snapshots` pattern) and the next holder restores from the latest snapshot.

**First Cell: the fleet controller.** `host/hub/fleethub.py` (871 lines) is already this — holds 60 s controller leases on pads, patrols, arbitrates ownership of the level-10000 window, hands off cast [A]. Rewritten as a Go Cell it gains the one thing it lacks: an epoch on the wire to noderender, so a controller that was paused past its lease cannot issue `scene.present` after a new controller took over. That requires a small noderender change (`lease.acquire` returns and `scene.*` verbs accept `epoch`) and is the only iOS-side code in this blueprint [C].

**The `viznode-fleet-smoke.timer` incident** (stole leases from the hub every 30 min, disabled) [A, research/05 §E] is the concrete failure Cells prevent: two controllers on one resource.

### 13.1 The coordinator is itself a Cell

v0 runs one `fabricd`, on omen, and its SQLite file is the truth. That is a single point of failure: acceptable on a desk, not in a fleet someone else runs. The failover design costs v0 one field and is the phase-8 build:

1. **Leadership is a Cell lease.** `fabricd` holds `FABRIC_CELLS/coord.<cell>` as `{owner, coord_epoch, until}` under the same CAS rule as any Cell. A standby `fabricd` watches the key.
2. **`coord_epoch` rides on every coordinator-originated message** (`Assign`, `Cancel`). A worker remembers the highest `coord_epoch` it has seen in KV and refuses anything lower with `STALE_COORDINATOR`. This is the task fence lifted one level: a partitioned old leader can still write its own SQLite, and no worker will act on it. *This one field is in v0's proto from day one so that phase 8 is a config change, not a wire change.*
3. **The store is replicated, not shared.** Continuous WAL shipping from leader to standby, Litestream as a library (`github.com/benbjohnson/litestream`) into the bus's object store or plain rsync over Tailscale. On takeover the standby restores the latest replica, bumps `coord_epoch`, and runs REAP once so every lease from the old epoch is re-judged on its own clock.
4. **What is lost:** submissions and completions inside the replication lag. RPO is the lag, seconds. A client whose `Submit` was acknowledged by the old leader and then lost gets `NOT_FOUND` on `Await`; its idempotency key makes the resubmit safe. A lost completion re-runs if idempotent and lands in `blocked` if not, the same rule as a lease expiry.
5. **RTO** is lease TTL plus restore time, tens of seconds. Nothing hot-fails-over. A fleet that needs sub-second coordinator failover needs Postgres and two `fabricd` behind it, which is the other phase-8 option and the same statements (§5.5).

The tests that make this real: partition the leader with `iptables`, assert the standby takes over within RTO, assert every worker refuses the old leader's next `Assign`, assert no task has two `COMPLETED` events.

### 13.2 Federation: a cell is a worker to its parent (phase 9, not before)

One coordinator per **ledger** is the rule, not one per fleet. The fleet grows by adding cells, each small enough that one SQLite writer is enough, never by making one coordinator bigger.

1. **A child coordinator advertises itself as a worker** of the parent cell: one `Capability` per capability its members offer, `requires` summed over its members, `Cost` its cheapest path. The parent leases work to it like any other worker; the child records the task in its own ledger with `tasks.parent = '<parent cell>/<task_id>'` and leases it to a real node. Two ledgers, two fences, one task handed across the boundary. The parent's row stays `leased`/`running` on the child until the child's `Complete` arrives; the parent never reads the child's rows.
2. **A project is a cell with an envelope.** The parent hands the child a `Resources` envelope, a budget (§8.5) and credentials limited to `fabric.<child>.>` plus its own `task.assign.<child>` subject (§9.4). The child subdivides the envelope among its queues. Kueue cohorts, Nomad regions, Erlang supervisors: nothing new.
3. **`Spawn` is the verb.** A parent spawning a child coordinator is `Spawn` of a Cell whose body runs the coordinator loop against a fresh store file.

Two things never split: a task's epoch is owned by exactly one ledger, and an exclusive resource (a GPU, a radio) has exactly one arbiter, which advertises it upward and is never claimed by two cells (Invariants XI, XIII).

Costs when the time comes: the `parent` column (already in the v0 schema, so no migration), a virtual-worker adapter `adapters/cell` that wraps a child cell as a worker, a `parent` field on `Envelope` (pure addition, not a wire break). Placement at that size also stops scoring every eligible task against every worker: index workers by capability name and score a sample (Kubernetes' percentage-of-nodes, Sparrow's power of two). None of this is in phases 0–8.

---

## 14. Risk, approvals, and the blocked state

Adopt control-deck's two-axis model (`RiskLevel` × `SideEffectKind`) and its fail-closed gate [A, `lib/approvals/gate.ts:207`]: unknown or side-effecting capabilities are denied on gate failure, read-only ones pass. agentd's flat `ToolRisk` is retired in favor of it (Rule 7: the deck's model is newer and tested against real tools).

Approval is a **Task state**, not a broker object. When a handler calls `fabric.RequireApproval(ctx, reason)`:
1. Coordinator writes `task_events{type: BLOCKED, dedupe_key: "approval-req:<task>:<attempt>"}`, sets `state='blocked'`, and the worker releases its reservation and returns. The lease lapses; nothing holds VRAM while a human thinks.
2. `POST /tasks/<id>/approve` writes `RESUMED` under `dedupe_key: "approval:<id>"` and sets `eligible`. Replay reads the decision instead of asking twice.

This is `agent_loop.go:612` + `server.go:1187` [A] lifted one level up, and it survives reboots for the same reason. hermes-agent's `DANGEROUS_PATTERNS` table and permanent allowlist [A, research/07] become the `dynamicRisk` function for `tool.bash`.

---

## 15. Adapters (the elegant-in-real-life part)

An adapter is a Go package with one `Register(f *fabric.Fabric, cfg)` that calls `Provide` a few times. No manager layer. The first five are chosen because they are already running and already HTTP [A, research/06 §"cheapest"]:

| Adapter | Capability | Backend | Idempotent | Notes |
|---|---|---|---|---|
| `adapters/llamaswap` | `llm.generate` (+stream) | `:8080` OpenAI, `/running` for residency | yes | one Provide per model in `config.yaml`; advert `loaded`, `swap_cost_s`; this is the VRAM arbiter |
| `adapters/probe` | `probe.echo` | none | yes | every node runs it; no backend, so it composes with whichever real adapter the node serves. Reserves one `cpu_milli` core, cost 0, and its `sleep_ms` is how the fleet's own concurrency ceilings are made observable |
| `adapters/camofox` | `browser.fetch` | `:9377` | yes | zero GPU; the day-one smoke worker |
| `adapters/parakeet` | `audio.transcribe` (stream) | `:8084` | yes | input as `ObjectRef` (audio never inline) |
| `adapters/voiceapi` | `tts.speak`, `tts.clone` | `:8000` chatterbox; `coqui_tts.py` as second backend | yes | proves one capability, two backends |
| `adapters/vectordb` + `miniexa` | `vector.search`, `search.local` | `:4242`, `:8099` | yes | Query, not Task |
| `adapters/comfy` | `image.generate`, `image.edit`, `upscale` | ComfyUI HTTP | yes | control-deck presets table as attrs |
| `adapters/openai` | `llm.generate` | any OpenAI-compatible server: depths-mac `:8090` (mlx-dspark) and `:9931` (Llama.app), fedora-1 `:8081` | yes | one Provide per model the server lists; `server` and `model` attrs. Built as one adapter rather than `mlx` and `llamaapp` because the two differ only in a base URL, and residency is liveness here — the server holds every model it lists and evicts nothing |
| `adapters/agentd` | `agent.run` | in-process (same binary) or `:4244` | **no** | a run is a Task in queue `agents`; tool calls become `Do`; approvals become `blocked` |
| `adapters/halgw` | `device.query`, `device.command`, `device.admin` — the verb (`display.show`, `camera.ptz`, `sensors.read`) is a `method` field, not a capability name | `host/halgw` `:7476`, which owns nodehald/noderender/vizvim, the pool and at-most-once | `device.query` only | three names because §14 gates per NAME (§15.2): one `device.call` would put `time.now` behind the same human as `system.reboot`, one name per verb would put ~90 on every heartbeat. At-most-once, never retried (Invariant XII) |
| `adapters/resourcebroker` | `host.resource` | in-process resourcebroker | no | one broker instance per worker, shared with local model adapters; byte-sized per-device capacity and residency operations use the pinned Command lane |
| `adapters/deck` | exposes the fabric as MCP tools | control-deck `/api/tools/catalog` | — | the deck's `ToolManifestEntry` is generated from `Capability` |

### 15.1 Day one, end to end (40 lines)

```go
// cmd/fabric-worker/main.go — on omen
f, _ := fabric.Open(ctx, fabric.Config{Node: "omen", Cell: "home", Bus: fabric.Embedded("100.108.6.13:4222"), Store: "~/.local/share/fabric/home.db", Objects: "~/.local/share/fabric/cas"})
camofox.Register(f, camofox.Config{URL: "http://127.0.0.1:9377"})
llamaswap.Register(f, llamaswap.Config{URL: "http://127.0.0.1:8080", ConfigPath: "~/.config/llama-swap/config.yaml"})
parakeet.Register(f, parakeet.Config{URL: "http://127.0.0.1:8084"})
<-ctx.Done()
```

```go
// a script anywhere on Tailscale
f, _ := fabric.Open(ctx, fabric.Config{Node: "laptop", Cell: "home", Bus: fabric.Dial("nats://100.108.6.13:4222")})
page, err := fabric.Do[camofox.FetchReply](ctx, f, "browser.fetch", &camofox.FetchRequest{Url: u})          // Command
audio, _ := fabric.Put(ctx, f, wavFile, "fabric.audio.Wav")                                                   // Object
id, _  := fabric.Submit(ctx, f, "audio.transcribe", &parakeet.Request{Audio: audio.Proto()}, fabric.Queue("batch"), fabric.Inputs(audio)) // Task
tx, _  := fabric.Await[parakeet.Transcript](ctx, f, id)
sum, _ := fabric.Do[llm.Reply](ctx, f, "llm.generate", &llm.Request{Model: "qwen3.6", Prompt: tx.Text}, fabric.Timeout(60*time.Second)) // placed on omen (resident) or mac
show, _ := structpb.NewStruct(map[string]any{"endpoint": "hal://fleet/ipad-b/render", "method": "display.show", "args": map[string]any{"text": sum.Text}})
_ = fabric.Do[*structpb.Struct](ctx, f, "device.command", show)                                               // at-most-once Command (Invariant XII)
```

The pad is addressed in the request because `Do` reserves nothing and §8 places
nothing: `fabric.Placed` is empty on the Command lane, so the caller names the
endpoint itself. On the task lane it is the other way round — `Submit` with
`fabric.Attr("node", "ipad-b")` picks the advert, the handler reads the endpoint
back out of `Placed`, and a request that also names one and disagrees is refused
`SCHEMA_MISMATCH` rather than silently landing on the wrong glass.

The same script works with `Bus: fabric.InProcess()` and every adapter loaded locally (Invariant VII).

### 15.2 iPad fleet mapping [A, research/08 §8]

| Fabric | Pad lane | Adapter behavior |
|---|---|---|
| Advert | `hal.describe`, cached on `(boot_id, build)` | one worker per reachable pad, `custom: {window.level10000: 1, radio.ibss: 1}` |
| Command | `display.*`, `apps.launch`, `system.reboot`, `'C'` camera verbs | at-most-once; `max_attempts` forced to 1; `Do` only, never `Submit` with retries |
| Query | `power.status`, `network.status`, `sensors.*`, `time.now` | never lease-gated |
| Task (two-phase) | `scene.prepare` + `scene.present{at_mono_us}` | reserve `window.level10000`; present time converted via `time_offset` |
| Lease | `lease.acquire/renew/release/steal` | Cell epoch → pad `epoch` field (phase 6 noderender change) |
| Event | `touch`, `sensor`, `heartbeat` (no `id`) | `Publish` to `fabric.home.evt.pad.<node>.<kind>` |
| Stream | `input.subscribe`, :7476 `'V'` cast | `Stream`/`Broadcast` BestEffort/KeepLatest |
| ObjectRef | ATP `asset.begin/commit`, `asset.pull` | `Get` falls through to `asset.pull{from: peer}` for swarm replication |
| Epoch bump | `boot_id` change | invalidate every reservation on that pad |

Clock domains stay explicit: Unix ms (`time.now.wall_ms`), CFAbsoluteTime (`CF_EPOCH_MS = 978307200000`), device monotonic µs. The adapter owns the conversion; the fabric never sees a pad timestamp.

`adapters/halgw` is that adapter, and it reaches the fleet through
`ipad-lab/host/halgw` rather than re-deriving three transports: halgw already owns
at-most-once delivery, the connection pool and the error taxonomy, and a second
answer to "did that verb run" is the one thing a physical device cannot be asked
twice. What lands there and what does not:

- **Command / Query rows: done.** Three capability names, not forty, because §14's
  gate is evaluated per NAME on the Command lane: `device.query` (read-only,
  idempotent), `device.command` (reversible, external, `Idempotent: false`) and
  `device.admin` (destructive — `system.reboot`, `apps.kill`, `mesh.relay`,
  `lease.*`, `asset.evict`). An unclassified verb lands on `device.admin`, and each
  handler refuses a method that is not on its own lane, or naming `system.reboot`
  in a `device.query` request would walk straight around the gate.
- **`device.admin` runs today, with a human in it.** §14's gate is not the same as
  unusable: on the *task* lane the loop is already complete — `Submit` returns
  `blocked` with `APPROVAL_REQUIRED` and dispatches nothing, `fabric.Resume`
  releases it, `Idempotent: false` makes an interrupted attempt re-park instead of
  re-running, and the verb reaches the pad exactly once. What is still missing is
  the *Command* lane's approval path (§21 phase 4 round 3): `Do` on a gated name
  answers BLOCKED with nowhere to go. A caller that wants `system.reboot` uses
  Submit + Resume.
- **Epoch bump row: half.** A request may carry `boot_id` and is refused
  `LEASE_LOST` *before dispatch* if the pad's has moved; every reply carries the
  current one. That is the fabric half. The device half — the pad carrying an epoch
  on the wire (research/08 §4) — is a SceneServer.m change and a deploy, and the
  pads are unreachable on `10.0.40.0/24` until the island route is restored.
- **Not yet: Task (two-phase), Lease, Event, Stream and ObjectRef rows.**
  `window.level10000` / `radio.ibss` are not advertised, so nothing reserves the
  renderer's exclusive window; `scene.prepare` + `scene.present{at_mono_us}` goes
  through `device.command` as two ordinary calls with no reservation between them.

---

## 16. Invariants

Plan §48's ten, verbatim in spirit, plus three this fleet has already paid for and two a fleet someone else runs would pay for:

I. **Task ownership is fenced.** Only the current `lease_epoch` can start, renew, report progress on, complete or fail a task. The lease's lifetime is a function of worker liveness, not of how long dispatch took.
II. **Resource reservation happens before execution.** The worker's ACK is the reservation; a worker never knowingly oversubscribes.
III. **Large outputs travel by reference.** ≤ 64 KiB inline; the coordinator is never a bulk-data pipe.
IV. **Stateful Cells have one logical writer**, elected by CAS with an epoch.
V. **Streams have explicit backpressure and reliability.** No unbounded buffers anywhere.
VI. **Network location never determines capability identity.**
VII. **Local execution is always available.** In-process bus, same API.
VIII. **Remote failure is visible.** Every error is a `fabric.Error` with a code.
IX. **Schema evolution is intentional.** `buf breaking` in CI; fingerprints on the wire.
X. **Agents receive no magical privileges.** `agent.run` is a capability in queue `agents`.
XI. **One VRAM arbiter per GPU.** On omen it is llama-swap; the fabric requests residency through it and never launches a competing CUDA process without a reservation. *(97 % VRAM, memory pressure — research/06.)*
XII. **Commands to physical devices are at-most-once and never auto-retried.** A blind retry runs `system.reboot` twice. *(halgw.py:22-27.)*
XIII. **Cell membership on a single-radio device is exclusive and the return is armed before departure.** *(mesh-session.sh; dead-man `keep` file.)*
XIV. **Every bus principal is authenticated and permissioned to its own subjects.** A worker receives only its own assignments and writes only its own advert. *(§9.4.)*
XV. **Coordinator authority is epoch-fenced like task ownership.** A worker never acts on a message carrying a lower `coord_epoch` than it has seen. *(§13.1.)*

---

## 17. Phases, each with a success criterion that can fail

| # | Scope | Success criterion (Rule 4) | Reuses |
|---|---|---|---|
| **0** Spec freeze | `proto/fabric/v0`, `buf.yaml`, fingerprint test, `Error` type | `buf lint` + `buf breaking` green; fingerprint of `Envelope` identical across two clean builds | DeepData contract tests pattern |
| **1** One process, no bus | `store/`, `sched/` admission+reaper, in-process bus, `Provide/Do/Submit/Await` | Red-team test in `testing/synctest`: two workers, worker A `SIGSTOP`ped past 30 s, B completes, A resumes and its `Complete` gets `LEASE_LOST`; row shows B's epoch. `kill -9` mid-task ⇒ task re-eligible in ≤ 35 s. Non-idempotent cap ⇒ `blocked`. Batched renew (§5.3): a worker holding two leases, one of them reaped and re-leased to another worker, gets `RenewAck.lost` naming only that one while the other's `lease_until` advances in the same transaction | agentd lease SQL + `modernc.org/sqlite`, dedupe index, intent's `seq = max+1`, River's schema extras, goqite's claim shape |
| **2a** Two nodes, one machine | embedded NATS, two worker runtimes on separate connections to it, `echo` adapter in `fabric-worker` | 100 `llm.generate` tasks driven through `sched`'s NATS harness — two `worker.Worker`s, two `nats.Conn`s, one embedded server — **not** through the two binaries, which carry no task-submission path in this phase: zero double-commits (assert `COUNT(*) FROM task_events WHERE type='COMPLETED' GROUP BY task_id` = 1, and no handler enters twice); ≥ 90 % of tasks whose model is resident land on the resident node; a worker whose link dies mid-task has its work re-placed exactly once | — |
| **2b** Two hosts, real models | `fabric-worker` on depths-mac over Tailscale, `llamaswap` + `mlx` adapters, §10's trace propagator | 2a's criteria again across the Tailscale link with `model=qwen3.6`, plus per-node tok/s in the trace *(shipped from the ledger, not a trace — see §21, 2026-09-02 stage R1)* | llama-swap config, Tailscale, OTel |
| **3a** Objects + streams | cowrie CAS, JetStream object store, `Put`/`Get`, `ProvideStream`/`Stream`/`Broadcast` across §12's four policy rows | A 4 GB input never enters the coordinator (bytes-in counter < 1 MB for the run); transcript stream backpressures when the consumer sleeps (no OOM) | cowrie, shard |
| **3b** Stream adapters | `parakeet` (ObjectRef in, Reliable stream out), `halgw` cast as BestEffort/KeepLatest | A real audio `ObjectRef` through `parakeet` yields transcript segments on a Reliable stream with the same bytes-in bound as 3a; `halgw` drives a pad over the `:7476` wire and a stalled consumer costs latency, not memory | ATP, :7476 wire |
| **4a** Queues + admission | four queues, the VRAM quota charged fleet-wide, §8.5's budget and `ReportCost`, §14's approval gate on both lanes, `adapters/llamaswap` | A `batch` task stays `pending` with a retryable `ADMISSION_REJECTED` naming the quota while `interactive` holds the card, and is admitted one cycle after the release (`TestABatchTaskWaitsWhileAnotherQueueHoldsTheCard`); llama-swap's swap count matches placement's decisions — zero swaps for tasks the resident model can serve, exactly one for a task constrained to a cold model (`TestPlacementPicksTheModelAndTheHandlerRunsThatOne`) | poster-agent's blocked/offline queue idea, llama-swap config |
| **4b** Metered + heavy adapters | `comfy` adapter, a metered adapter whose `ReportCost` is real money, ltx-video as the eviction case | The same admission criterion driven by ltx-video's real VRAM against a live llama-swap, and a metered queue whose window closes on reported cost rather than on estimates | ComfyUI HTTP API |
| **5** agentd on fabric | `adapters/agentd`: run = Task, tool call = `Do`, approval = `blocked` | agentd's existing resume/approval tests pass unchanged through the fabric; `/runs` API preserved | agentd whole |
| **6** Fleet cell | fleethub → Go Cell; `lease_epoch` on the wire to noderender; Pi as adapter host | Paused controller past lease cannot `scene.present` (pad rejects lower epoch); `viznode-fleet-smoke` re-enabled and *cannot* steal | halgw, registry, leader.py |
| **7** Hetzner hub | leaf-node dial-out, `publish.static` from Hetzner | `Do` from a non-Tailscale client reaches omen via hub; JetStream domains isolated | nats leaf |
| **8** Later | coordinator failover (§13.1), bus auth (§9.4), Postgres driver, historical fair share, gang, Zenoh backend, federation (§13.2) | Failover: partition test in §13.1 passes; auth: a worker with a foreign credential cannot receive another worker's `Assign` | Litestream, NATS nkeys |
| **9** Control surface | §22: `control.go`'s six verbs, three renderings (CLI, MCP stdio, fabricd HTTP), and the tape | `fabric status` answers what seven separate probes used to; `fabric explain` names the filter that dropped every rejected worker and reserves nothing; `fabric call` on a §14-gated capability returns a task id with the handler never entered; the corpus reads a `fabric` row whose task ids are non-empty and whose two identical requests share one | agentd `facade/tape.go`, the six exporters it already runs |

Phase 1 is the phase that matters. If its red-team test cannot be made to fail (by deleting the epoch predicate) and then pass, the rest is jewelry.

---

## 18. Package layout

```
github.com/phenomenon0/fabric
  fabric.go            Open/Provide/Do/Submit/Await/Watch/Publish/Subscribe/Query/Stream/Spawn/Put/Get
  types.go             Capability, Resources, Lease, ObjectRef, StreamPolicy, the eight states and twelve event types
  errors.go            Error and the §4.2 code sentinels (split from types.go: it imports the generated proto)
  proto_test.go        buf lint + buf breaking + generated-code drift (§17 row 0)
  Makefile             check / proto / freeze
  proto/               buf.yaml buf.gen.yaml frozen.binpb  (the buf module root)
  proto/fabric/v0/     envelope.proto worker.proto task.proto  (edition 2024)
  internal/fp/         schema fingerprints (§10)
  bus/                 Bus interface; bus/nats (embedded + dial); bus/inproc
  store/               sqlite: schema.sql, migrate.go, tasks.go (the seven statements), events.go
  sched/               admit.go (queues), place.go (filter/score/reserve), reap.go
  worker/              register.go, heartbeat.go, assign.go, ledger.go, renew.go
  object/              cas.go (cowrie multihash), shard.go, transfer.go
  cell/                spawn.go (KV CAS lease), mailbox.go, snapshot.go
  control.go           §22's L2: Overview/List/Describe/Explain/Call over the ledger (same package: it needs fabric.go's seams)
  cmd/fabric/          the CLI rendering; mcp.go is the MCP stdio rendering (six fixed tools, an HTTP client of fabricd)
  cmd/fabricd/         coordinator = embedded nats + store + sched; http.go is §22's HTTP rendering, tape.go is L4
  cmd/fabric-worker/   loads adapters from a YAML list
  adapters/{llamaswap,openai,probe,camofox,parakeet,voiceapi,vectordb,miniexa,comfy,agentd,halgw}
  adapters/deck        SUPERSEDED by §22: the deck becomes a client of fabricd's HTTP, not an adapter
  internal/telemetry/  OTel setup, MapCarrier helpers
```

Estimated size: core (fabric, bus/nats, store, sched, worker, object, cell) ≈ 4–5 k lines; each adapter ≈ 150–400. No retry framework, no config system beyond one struct, no logging framework beyond `slog` + OTel.

---

## 19. Reuse / replace / ignore ledger

**Reuse as-is or lift:** agentd journal schema + dedupe index + lease SQL + recovery loop + durable approvals + `Tool`/`Registry` + snapshot codec; DeepData `apierror`, `election.go`/`quorum.go` epoch types, `api/contract` drift-test pattern, durability classes, `gates.py` evidence discipline (for this project's own phase gates); cogs cowrie (ObjectRef), shard (bundles), glyph GS1 (Cell state preconditions); intent `audit.rs` chain (optional `fabric verify` later) and `seq=max+1`; poster-agent `WorkerEnvelope` (for stdio Python workers such as sam3/LAM); control-deck manifest + gate + presets; Agent-GO `tls_config.go`; ipad-lab halgw, registry, ATP, cast wire, mesh-session/deadman, OTA, fleet-ssh.

**Replace:** agentd `llm_client.go` (streaming capability); agentd `ToolRisk` (→ deck's two-axis); Agent-GO `cluster/` bus/registry/load balancer; `llm_router.go` `GetBestFor` switch (→ placement with residency); fleethub/ensemble/lease.py (→ Go Cell); vizmesh peer table (→ registry-driven).

**Ignore:** agentd `dag.go`; DeepData replication/rebalance; QUASAR_DC, pipewire, meshtastic, soundlab, phone-pbx in the fleet tree; every project research/07 marks IGNORE.

---

## 20. Open items

- **noderender epoch field** — the one change on the iOS side; needs the armv7s toolchain recipe in memory (`noderender-build-toolchain.md`).
- **Fleet reach** — the pads are on the Pi island today; phase 6's adapter host is the Pi, and the Pi's route to omen is the USB gadget, not Wi-Fi. Verify before phase 6, not now.

---

## 22. The control surface

§0 says the fabric is one system, not an assemblage. §4 gives that system a Go
API, which is the right API for a program and the only API there was: until this
section, nothing could call a capability except a Go program that imported the
package, and nothing that happened inside the fabric was legible from outside it
without reading the ledger by hand.

The cost was measured, on one session, against the real fleet: seven separate
probes (NATS, HTTP, `ss`, `pgrep`, sqlite, `claude mcp list`, a throwaway
coordinator) to answer *what is running*; 2,555 lines of this document plus the
source to learn what a capability is; a temporary coordinator on a scratch port
to invoke exactly one capability; and, at the end, a corpus that read 3,018 runs
across six harnesses and zero rows from fabric — the session was unrepeatable
and unlearnable both.

### The tower

| L | What | Where |
|---|---|---|
| L0 | `Capability` — the atom | `proto/fabric/v0/worker.proto` |
| L1 | `package fabric` — Provide/Do/Submit/Await/Watch | `fabric.go` |
| L2 | six verbs over the ledger | `control.go`, same package |
| L3 | renderings, **no logic** | `cmd/fabric` (CLI), `cmd/fabric/mcp.go` (MCP stdio), `cmd/fabricd/http.go` (HTTP) |
| L4 | the tape | `cmd/fabricd/tape.go` → agentd's corpus |

The six verbs are `Overview`, `List`, `Describe`, `Explain`, `Call`, and
`Status`. They live in `package fabric` and not in a package of their own
because the seams they need are already there: `(*Fabric).capability` resolves a
capability across live workers, returns §14's gate verdict, refuses provider
disagreement with `SCHEMA_MISMATCH`, and returns `NO_WORKER` naming the attrs.
L2 is a file, not a layer.

**The load-bearing invariant: an L3 rendering contains no logic.** Every verb is
defined once, in L2, in Go. A rendering may marshal and print; it may never
decide. Three surfaces that each re-derive "is this worker alive" are three
surfaces that will disagree, and this document has already shipped one such
disagreement — §15's adapter table described an `mlx` and a `llamaapp` adapter
that were never built while `adapters/openai` had existed for phases. The
invariant is therefore held by a test (`cmd/fabric-worker`'s drift test over
§15's table, and `cmd/fabric`'s assertion that every advertised MCP tool reaches
the route it claims), not by intention.

### Read verbs open the ledger; write verbs go through the coordinator

`fabric.Open` with a non-empty `Config.Store` CAS-claims the cell's coordinator
lease. A second process may therefore *read* the ledger directly — which is what
`fabric status`, `ls`, `describe` and `explain` do, working when fabricd is
down — and may not write to it. So the surface that submits lives inside the
process that already leads the cell, reached over a loopback socket with a
bearer token minted 0600 beside the ledger. That is §18's HTTP line, finally
built.

This is **not** the `fabric.<cell>.task.submit` bus lane, refused three times
in-tree and still refused: a NATS subject has no client principal to check.
HTTP is a different trust boundary, and it is strictly more controlled than the
filesystem access `fabric approve` already requires.

### Explain: cost before commitment

`Explain` re-runs §8's filter and score over the live adverts and stops before
the bus call, naming — for every worker that would refuse the task — the filter
that dropped it. It reserves nothing and runs nothing. It must state its own
ceiling in its output, because it has one: the real reservation is the worker's
ACK (Invariant II), and adverts, headroom and quota all move between the dry run
and Submit.

`sched.rank` is the shared half, called with a `noteFn` by `Explain` and with
`nil` by `assign`, so the hot path allocates nothing and formats no strings.

### MCP: six tools, never one per capability

`bus.WorkerTTL` is 15 s. A manifest with one tool per capability is stale within
one heartbeat and wrong on every reconnect. Six fixed tools whose *data* is live
cannot drift, and `fabric_ls` and `fabric_describe` are how a client learns what
the arguments mean at the moment it asks, from the advert itself.

Each tool is an HTTP client of fabricd rather than a second read path, for the
same reason as the invariant above.

### `call` on a gated capability parks

A §14-gated capability is submitted and parked: `call` returns `blocked`, the
task id, and the `fabric approve` line. It never executes. This is the task
lane, not `Do` — a Command never becomes a task row, so it could be neither
approved nor taped, and one lane means one story.

The request is built from the capability's own proto descriptor
(`protoregistry` + `protojson`, strict): the descriptor **is** the schema and
nothing is hand-written. The ceiling, stated in the error rather than crashed
on: a capability whose request type is not linked into the binary is not
callable this way.

### L4: the tape

Every finalized task is forwarded to agentd's corpus by a cursor poller in
fabricd, matching the six exporters agentd already runs over other harnesses'
SQLite. A poller and not a bus subscriber because `store.Watch` is per-task and
in-process and §9.2's `task.ev` subject has no publisher.

Four constraints, each of which silently corrupts the corpus if missed:

1. **Fabric's own event names are rejected.** agentd's vocabulary is closed at
   29 names; `SUBMITTED`/`ADMITTED`/`ASSIGNED` get a 400. They are mapped, and
   the native name rides `metadata.native` — dsh's convention.
2. **Fabric must post its own terminal event.** Recovery's sweep is filtered to
   `harness IS NULL OR harness IN ('','agentd')` so it can never invent an
   outcome for a foreign run, so nothing else will ever close a fabric run.
3. **`PLACEMENT_DECIDED` is already taken** — 8,867 dsh rows meaning model
   routing. Node placement is told apart by `metadata.harness`, which every
   event carries and not just the batch. The node itself is lifted out of the
   `ASSIGNED` row, because Commit and Fail null the lease columns and a
   finalized row cannot say where it ran.
4. **The grading key is `capability + sha256(request)`.** Not the run token,
   which hashes `run_id` and `minted_at_ms` and so is distinct per run; not
   `request_fp`, which is the digest of the request *type* and so is identical
   for every call to a capability.

**Metadata only.** Not the request, not the reply, and not the `payload_json` of
a worker's own `RunAppend` rows: a forwarder shipping handler payloads would be
an egress path sitting outside `Append`'s redaction, which is where redaction is
the choke point. The §4.2 code is carried; the error message is not.

Off by default (`-tape`), because a coordinator posting to a daemon nobody asked
for is a surprise, not observability.

### Success criterion (Rule 4)

With fabricd up:

```
fabric status                      # what seven probes used to answer
fabric describe probe.echo         # ends with the exact `fabric call` line
fabric explain  probe.echo         # ranked candidates, every rejection named, the ACK caveat
fabric call probe.echo '{"text":"hi"}'          # a reply from a real worker
fabric call <gated cap> '{...}'                 # blocked + task id; the handler never ran
sqlite3 ~/.agentd/corpus.db "select harness,count(*),sum(task_id!='') from runs group by 1"
```

The last must show a `fabric` row with non-empty task ids, and two calls with
the same request must share one. Then the drift test proves itself: rename a
capability in `adapters/` without touching §15 and CI fails.

---

## A. Bus authentication (§9.4 in detail)

§9.4 states the policy in six sentences. This appendix is the shape the implementation took, written down because `enroll/`, `bus/nats/`, `sched/` and `cmd/fabric` cite it by section and because the implementation **changed §9.4's subject table** — a change that decides whether the whole tier works.

### A.1 The trust anchor

Unchanged from §9.4's own sentence: **whoever can ssh to the coordinator host and read the ledger is the operator.** `fabric enroll` is not a bus operation — it takes no `-url`, joins nothing, and writes files next to the ledger. Everything below is offline: a credential minted a second ago works against a server that has been running for a week, with no reload.

That anchor is the reason there is no bootstrap problem to solve. It is also the reason A.5 exists: it makes rotation and revocation somebody's ssh session rather than a protocol.

### A.2 The mint

#### A.2.1 The authority: one operator, two accounts

An `enroll.Authority` is an operator nkey plus **two** account nkeys, and all three JWTs signed by the operator.

Two accounts, not one, because `nats-server` in trusted-operator mode refuses to run JetStream on the operator's system account and refuses an unsigned internal `$SYS`. So the operator's claims name a dedicated **system account** for the server's own internal subscriptions, and a separate **business account** — the one every user JWT belongs to — carries the JetStream limits the bus's KV, stream and object APIs need. `jwt.NewAccountClaims` starts with JetStream *disabled* (zero limits), which would refuse every one of those APIs; the business account is minted with `MemoryStorage`/`DiskStorage`/`Streams`/`Consumer` all `jwt.NoLimit`, matching the server's own dynamic JetStream config.

State lives in `<db-dir>/auth/`, every file `0600`: `operator.seed`, `system.seed`, `account.seed` and the three matching `.jwt` files. The seeds are what mint future users; the JWTs are what a server trusts and a resolver serves. `SaveState`/`LoadState`/`FromSeeds` are that directory's whole API. A second `fabric enroll` on the same host **reuses** the authority rather than minting a rival one the running server does not trust — that reuse is the only reason enrolling a second node works.

#### A.2.2 Minting a user

`Authority.MintUser(name, Permissions)` creates a user nkey, signs `UserClaims{Subject: userPub, Name: name}` with the **account** key, and attaches the permission allow lists. `Creds.File()` is `jwt.FormatUserConfig` — the canonical fenced-JWT-then-fenced-seed `.creds` bytes NATS clients read.

`fabric enroll <node>` (`enroll.CLI`) is that plus the directory: load or mint the authority, sign a user named `<node>.*` and write `auth/<node>.creds`. The file is then shipped to the node over ssh/Tailscale and passed as `-creds`.

The minted id is a wildcard, and it has to be. §5.2's worker id is `<node>.<boot_id>` and the boot half is a ULID the worker process mints at startup, so the id a worker announces does not exist when its node is enrolled and changes on every restart — an enrollment either covers every boot of the node or covers no live worker at all. Hence the dot separator: a NATS wildcard matches one whole subject token, so only a dot puts the boot in a token of its own and makes `<node>.*` a permission every boot satisfies.

That is not a widening of the trust boundary, it is a statement of it. §9.4 v0 enrolls a *machine*: one `.creds` file, shipped to one host over ssh, and whatever holds it is that host. The `*` is still one token, so node `pi` cannot reach `pi.local`'s lanes, let alone another node's. What the per-worker subject buys is unchanged — one node cannot forge another node's Complete (§A.3.2) — and the per-boot fence that the id's boot half exists for is not a bus permission at all: it is `lease_owner`/`lease_epoch` in the fenced statements, which a stale boot fails whether or not the server let the publish through.

#### A.2.3 The permission tables

Least privilege is expressed by what the `Allow` lists omit, with one exception named below where it is expressed by `Deny`. **Every string is built from the §9.2 subject helpers, never hand-written** — that is the trap §21's phase-2 row named: permissions written against the subject *table* rather than the *helpers* name keys that do not exist, and every worker silently loses its advert.

`WorkerPermissions(cell, node, worker)` — worker `W` on node `N` of cell `C`:

| | Subjects |
|---|---|
| Subscribe | `SubjAssign(C,W)`, `SubjCancel(C,W)`, `SubjTaskOp(C,"*",W)`, `SubjCmd(C,">")`, `SubjCmdAt(C,N,">")`, `_INBOX.>` |
| Publish | `_INBOX.>`, `$JS.API.>`, `$JS.ACK.>`, `$KV.FABRIC_WORKERS.<KeyWorker(C,W)>`, `$O.FABRIC_OBJECTS.>`, and `SubjTaskOp(C, op, W)` for each of the seven ops |
| Deny (publish) | `$JS.API.STREAM.{DELETE,PURGE,CREATE,UPDATE,SNAPSHOT,RESTORE,MSG.DELETE}.>`, `$JS.API.ACCOUNT.PURGE.>` |

`$JS.ACK.>` is its own entry because `$JS.API.>` does not reach it — NATS matches one token at a time and `ACK` is not `API`. A durable consumer is `AckExplicit`, so a worker without it acks into a refusal, `nc.Publish` returns nil regardless, and §9.2's reliable lane stalls into endless redelivery saying nothing.

The `Deny` row is the one place least privilege is not expressible as an omission. `$JS.API.>` on its own is account-wide JetStream administration — every principal is minted into one business account and nats-server authorizes the JetStream API purely by subject — so an enrolled worker could `STREAM.DELETE.KV_FABRIC_CELLS` and erase the coordinator epoch counter Invariant XV's fence rests on. It cannot simply be replaced by an enumerated allow list: the API's read verbs vary in arity by client version (`CONSUMER.CREATE` takes two, three or four tokens depending on whether the consumer and filter are named), so an enumeration is a thing that silently stops covering a lane the next `nats.go` release starts using — which is the §9.4 failure mode that has already shipped once. The destructive verbs are a closed set that does not drift, so those are what is named.

Denying `STREAM.CREATE`/`UPDATE` is only safe because a worker creates nothing: `openKV` binds when the process is not the server's owner, and `objectStore` now does the same — it used to call `CreateOrUpdateObjectStore` unconditionally, so §11's spill bucket was created by whichever process spilled first and every worker needed the verb account-wide. `fabricd` creates `FABRIC_OBJECTS` at boot alongside the two KV buckets, for the same reason those are eager.

Both command subjects, explicitly, per §9.4: a worker granted only `SubjCmd` serves `Do` and answers `NO_WORKER` to a `Do` with `Prefer`, which reads as a dead node rather than a missing grant.

`CoordinatorPermissions(cell)` is the coordinator's own user (and any `fabricd -nats` standby): `fabric.<cell>.>` both ways plus `$JS.API.>`, `$JS.ACK.>`, `$KV.>`, `$O.>` and `_INBOX.>`. It is deliberately broad — the coordinator is the process that creates the buckets and streams.

`WorkerPermissionsAnyLane` is the **negative control**, not a deployment option: `WorkerPermissions` with the seven publish lanes widened to `SubjTaskOp(C, op, ">")`. That is the pre-§9.4 shape, and A.6.2 mints one on purpose to prove the gate test goes red without the per-worker permission.

#### A.2.4 Who the CLI is

`fabric approve|reject -db <path>` reads the ledger file directly. By A.1's rule that makes it the operator, so it passes `store.PrincipalCoordinator` as §B.3.3's decision principal. When Tier 1 (A.3.5) gives a caller a real authenticated identity, the constant is replaced by it; the CLI is the one caller for which the constant is not a placeholder but the truth.

#### A.2.5 Offline minting and the resolver

The embedded server starts with `TrustedOperators = [operator claims]` and a `MemAccResolver` seeded with both account JWTs — the in-process pattern `nats-server`'s own tests use. A user JWT minted afterwards is accepted **with no server reload**, because the account that signed it is already in the resolver. The programmatic path does not default `Options.SystemAccount` from the operator claims the way the config-file path does, so `ServerAuth.apply` sets it explicitly; without that, JetStream's internal subscriptions have no signed account to run on and the server refuses to start.

### A.3 Subjects: the change §9.4 did not anticipate

#### A.3.1 Why the shared lane cannot work

§9.4's permission sentence grants a worker publish on `fabric.<cell>.task.{renew,progress,complete,fail}` — one shared subject per op. That cannot carry an identity check, and the reason is structural: **the coordinator is a NATS client.** It never learns the authenticated identity of another client's connection. On a shared subject the only thing a handler can read is the `worker_id` in the message body, which is the very field an intruder controls. `task_id` and `epoch` are both visible on `fabric.<cell>.task.assign.<worker>`, so any principal already on the bus can assemble another worker's `Complete`.

The one thing the *server* can enforce is a publish permission, and the only thing a publish permission can name is a **subject**. So the subject has to be the identity.

#### A.3.2 The seven per-worker task-op lanes

Every worker-originated task op is `fabric.<cell>.task.<op>.<worker>`, built by `bus.SubjTaskOp(cell, op, worker)`. The ops are `start`, `renew`, `progress`, `complete`, `runappend`, `runread`, `block` — one table in `enroll` (`taskOps`) so the permission strings and the coordinator's subscriptions cannot drift.

This supersedes §9.4's list in two ways: the subjects are per-worker, and there is no `fail` op — a failure is a `Complete` carrying an `Error` (§10).

#### A.3.3 What stays shared

`assign` and `cancel` are coordinator-originated and already per-worker for §9.4's original reason (a worker subscribes only to its own assignments). The command lanes, the stream lanes and the KV buckets are unchanged. The per-worker wildcard never covers `assign`/`cancel`, so the coordinator's own `Request`s cannot loop back to it.

#### A.3.4 What the coordinator subscribes

Each op is subscribed once as `SubjTaskOp(cell, op, ">")` in the queue group `coordinator`, and the worker is parsed back out of the **delivery subject** by `bus.TaskOpWorker`. The concatenation is invertible even when a worker id contains dots, because the subject was built by appending the id to a known prefix. A subject that does not match the prefix yields `ok=false`, which the handler treats as an unparseable identity rather than trusting it.

#### A.3.5 Tier 1: the body-vs-subject check

`Coordinator.checkWorker(op, msg, bodyWorker, epoch, taskID)` guards six of the seven ops — `onStart`, `onProgress`, `onComplete`, `onRunAppend`, `onBlock`, `onRunRead`. It passes only when the subject parses **and** the body's `worker_id` is non-empty **and** the two are equal.

`onRenew` makes the same comparison inline rather than through the helper, because `Renew` carries no task-level epoch of its own — its epochs are per lease — so a denial journals one `UNAUTHORIZED` row per lease the message names, under that lease's task and epoch. `RenewAck` has no error field; a denied renew answers nothing, which the worker's transport-failure branch reads as "nothing was extended", the correct semantics for a statement that must not be honoured.

Anything else is `UNAUTHORIZED`, logged, and journaled as an `UNAUTHORIZED` `task_events` row via `store.AppendUnauthorized` — §9.4's "a mismatch is either a bug or an intruder and both deserve a journal entry". The denial stands even if the journal write fails; the row is the record of the probe, not the gate on it.

#### A.3.6 Tier 2: the lease check, for the op that has no fence

Tier 1 proves a message came from the worker it claims to be. For the six mutating ops that is enough, because the *statement* is fenced: `lease_owner = :worker AND lease_epoch = :epoch` is in the SQL, so a worker that authenticated honestly still cannot move a task it does not hold.

`RunRead` has no statement. It reads, so there is no fenced `UPDATE` to inherit that second guarantee from, and Tier 1 alone would leave every enrolled worker able to ask for every task in the cell over its own perfectly legitimate lane — no forgery required, nothing for the server permission to refuse. A journal is not public within the cell: it holds §14 block reasons, tool arguments, and the run's whole transcript.

So `RunRead` carries the same `{task_id, lease_epoch, worker_id}` triple as every other op (`worker.ReadRunJournal` fills the epoch from the handler's ctx and the id from the worker that owns the attempt, exactly as `JournalRunEvent` does), and `Coordinator.leaseHolder` makes the fence explicit: read the task row, and answer only when its `lease_owner` and `lease_epoch` are this worker's. **A worker reads only a task it currently holds.**

The two failures are told apart, because here they are distinguishable and elsewhere they are not:

| Row says | Meaning | Answer |
|---|---|---|
| owner matches, epoch stale | the ordinary lost-lease race — reaped and reassigned while the handler still ran | `LEASE_LOST`, like every other op |
| owner is someone else | not a race: one worker reaching for another's ledger | `UNAUTHORIZED`, journaled under the task that was reached for |

A denial leaks nothing: `events_json`, `task_state` and `block_reason` all come back empty, since `blocked: reboot prod-db` is itself the sensitive part.

This is why a legitimate reader is always the lease holder: every caller — agentd's `LedgerStore` replay, `workspaceSync`'s manifest read — runs inside the handler, under the attempt's own lease. A read-only observer (a `/runs` server, §21 C5) is a coordinator-side reader of `store.Events`, not a client of this lane.

On an auth-enabled server this check is belt to the server's braces: the publish is refused before the coordinator sees it. It is the *only* gate on `bus/inproc` (no auth by construction) and against a client that reaches the right subject with the wrong body.

`lease_owner = :worker` is a **fence, not an authentication** — it proves a statement is in-order, not that it came from who it says.

### A.3.7 Turning it on

`fabricd -auth`. Everything above is a mechanism; this is the switch, and until it existed a real deployment embedded a **no-auth** server no matter what this appendix said.

`enroll.Host(db)` is the one place a host authority comes from — load `<db-dir>/auth`, mint and persist on first use. `fabric enroll` and fabricd's boot self-mint (`enroll.Coordinator`) both enter through it, in either order, so they cannot end up with two accounts whose server refuses the other's principals. That is the failure worth naming: two mints look like working auth and a dark fleet.

The coordinator's own user is signed at boot with `CoordinatorPermissions(cell)` and written to `auth/coordinator.creds` at 0600. It is re-minted every boot rather than reused — the account seed is the durable secret, the creds are derived, and a coordinator that cannot re-sign its own user has an authority problem a stale file would only hide. An explicit `-creds` wins, for the operator whose coordinator identity comes from somewhere else.

`-auth` with `-nats` is an **error**, not a no-op. A joiner hosts no server to put in operator-trusted mode, and its own host authority is not the one the leader trusts; an authenticated standby is enrolled like any other principal and handed a `.creds` file (§A.2.2).

Off by default, because turning it on makes every worker without a `.creds` file unable to connect — a migration, not a flag.

### A.4 The embedded server

`natsbus.Config.ServerAuth` is nil by default and the server then runs exactly as before, with no auth — every existing test is untouched. Set it, and `embed()` starts operator-trusted. A caller that sets `ServerAuth` must also set `Creds`, or `Open` fails at connect: an auth-enabled server nobody can get into is better reported as an error than as a hang.

### A.5 What is not built

- **`-auth` is off by default.** `fabricd -auth` (2026-09-03) self-mints the coordinator's user from the host authority and starts the embedded server operator-trusted; without the flag the server still runs with no auth at all. Off by default because turning it on makes every worker without a `.creds` file unable to connect — that is a migration, not a flag — and it is why §9.3's `-host` still defaults to `127.0.0.1`.
- **No `auth.json`.** §9.4 promises one principal table (nkey → worker_id → allowed capabilities). What exists is the authority directory plus one `.creds` per node; the capability half has no representation at all.
- **No `fabric enroll --rotate`.** Rotation today is deleting a `.creds` and enrolling again, which does not revoke the old user — the old JWT stays valid until the account key changes, and changing it invalidates every worker at once.
- **No client principal.** §9.4's "a client may publish `task.submit`" has no subject to grant: §9.2's submit lane still has no subscriber (§21, phase 1). `Submission.SubmitterPrincipal` (§B.3.2) is the field waiting for it.

### A.6 The gate

Three things must be true, and each has a test that goes red when the corresponding piece is removed.

#### A.6.1 The server refuses anonymous and enforces the lanes

An auth-enabled embedded server refuses an anonymous connection and accepts a minted credential (`TestEmbedAuthRefusesAnonymousAndServesCreds`), and enforces the per-worker lanes at the server (`TestEmbedAuthEnforcesPerWorkerLanes`).

#### A.6.2 A foreign enrolled worker cannot forge a Complete

On a live coordinator, worker `B` holding `B`'s own credential **cannot** forge `A`'s `Complete` — `A`'s task at `A`'s real epoch, body claiming `A`. The server refuses the publish on `A`'s lane, the store never moves, and `A`'s own completion is the only `COMPLETED`. The negative control mints `B` with `WorkerPermissionsAnyLane` and sends the *same* forged message: it lands and commits. The fence alone does not stop it — the body says `A` — which is the proof that the per-worker permission, not the fence, is what closes this.

#### A.6.3 The mismatch is journaled

The coordinator's own check, reachable in `bus/inproc`'s no-auth theatre or from a buggy client, denies the statement and leaves an `UNAUTHORIZED` row in the task's journal.

### A.7 Unit-level checks

`TestMintWorkerClaimsDeterministic` asserts the minted claims' allow lists equal the helper-derived lists element for element — a hand-written subject in `enroll` fails here rather than in production. `TestCredsFileRoundTrips` asserts `FormatUserConfig`'s output parses back to the same JWT and seed.

---

## B. Run workload identity

Appendix A is about *connections* — who is speaking on the bus. This appendix is about *runs* — what a unit of work is, who asked for it, and who may decide about it. The two are independent: a run has an identity even on `bus/inproc`, where there are no credentials at all.

### B.1 Not a JWT

A run token here is an **audit and authorization label, not a bearer credential.** There is no signature, no expiry, no key. Its integrity comes from the ledger row it lives in (B.3.4): a token is trustworthy exactly insofar as the SQLite file is, and by A.1's trust rule anyone who can rewrite that file is the operator anyway. Adding crypto would buy nothing and would put key management on the critical path of `Submit`.

### B.2 Two tiers

- **Tier 1** is Appendix A: the authenticated identity of a connection. Where it exists it is the ground truth every principal field below should be filled from.
- **Tier 2** is this appendix: identity derived from the ledger. It exists today and works without Tier 1, with `store.PrincipalCoordinator` (`"coordinator"`) standing in wherever Tier 1 would supply a real name.

`PrincipalCoordinator` is a **v0 default that configuration replaces**, not a code constant to hard-code against. The operator set is configuration.

### B.3 The claim

#### B.3.1 `RunClaim` and the run token

`store.RunClaim` is the canonical JSON object

```json
{"run_id", "capability", "scope", "queue", "submitter_principal", "idempotent", "minted_by", "minted_at_ms"}
```

and `RunClaim.RunToken()` is `identity.ValueHash` over its canonical bytes — the Appendix-A-independent, glyph-canon digest of §18's `internal/identity`. Canonical JSON is the point: two marshallings of the same logical claim, differing in key order, whitespace or number spelling, hash identically, so **the same value yields the same token across nodes and binaries**.

`minted_by` is §13.1's `coord_epoch` — the coordinator epoch the run was minted under. A standby that takes over mints new runs under a higher epoch, so a token records not just *what* was asked for but *which leadership* accepted it.

The claim is built by `Submission.claimOf` and mirrors the row exactly: `run_id` is the minted task id, `minted_at_ms` is `created_at`. The token is minted **before** the `INSERT` and written into `tasks.run_token` in the same statement, so there is no window in which a task exists without one.

#### B.3.2 The submitter principal

`Submission.SubmitterPrincipal` is who asked for the run — the authenticated connection identity of the submitting client once §9.2's submit lane exists (A.5). Empty means `PrincipalCoordinator`. It is written once to `tasks.principal` at `Submit` and is **immutable**, which is what makes B.3.3's check race-free: there is nothing to re-read.

#### B.3.3 The decision-time principal

§14's approval edges — `Resume` and `Reject` — take an optional trailing `caller`. `store.authorizeDecision` reads `tasks.principal` off the read pool and allows the decision when `caller == principal || caller == PrincipalCoordinator`. Anything else is `ErrUnauthorized`, with the denial journaled as an `UNAUTHORIZED` row carrying `{op, caller_principal, run_principal}` — an intruder's probe must leave a row even though nothing moved, and if *that* write fails the error surfaces louder than the refusal it accompanies, because the C1 journal has just lost the evidence.

The check never touches state and is not fenced on the lease — the lease that produced the `blocked` state is gone by definition. The `state='blocked'` predicate inside `unblock` remains the fence for the move itself: two approvals of the same task move it once, and the second gets `ErrNotFound`.

No `caller` means `PrincipalCoordinator`, so the principal-less form of both verbs behaves exactly as it did before this tier existed.

#### B.3.4 Where the integrity comes from

The token is not checked against anything on the way in, because there is nothing to check it against. What it gives is:

- **Stability** — the same logical run has the same token on any node, in any binary, so a token can be joined across a fleet's ledgers.
- **Attribution** — `principal` and `minted_by` answer "who asked, under which coordinator" for a row that has since been retried, re-placed and finalized.
- **Tamper evidence, at ledger granularity** — a row whose fields no longer hash to its `run_token` was edited outside `Submit`.

It does **not** give unforgeability. Anything that needs that needs Tier 1.

### B.4 What is not built

- Nothing verifies `run_token` against the row it sits in. B.3.4's tamper evidence is a property the data has, not a check anything runs.
- `SubmitterPrincipal` has no producer other than a caller stating it, because the remote submit lane does not exist.
- The operator set is a single constant, not configuration.

---

## 21. Amendments (dated)

Phase 0's deliverable is a freeze, so every edit this document received after `91bb745` (the pre-implementation blueprint) is recorded here with what it replaced. A reviewer checking conformance can therefore tell a decision the freeze forced from a spec quietly moved to match the code. Nothing below changes the model in §0–§20.

### 2026-09-01 — phase 0 round 1 (`2517878`; edited inside the implementation commit, not disclosed in that phase's report)

| § | Was | Now | Why |
|---|---|---|---|
| §10 message list | `Assign`, `AssignAck`, `Renew`, `Complete`, `Error`, `Progress` | plus `Cancel` and `Start` | §5.3 already names a fenced START statement and §14 a cancel path; the whole fenced family gets its `epoch` / `coord_epoch` decided once. Corrected in round 2: adding a message later would not have been a wire break, so this is a choice, not a necessity. |
| §10 | — | "Generated Go API level" paragraph: every file sets `features.(pb.go).api_level = API_OPEN`, and the two `buf lint` exceptions (`PACKAGE_VERSION_SUFFIX`, `ENUM_VALUE_PREFIX`) | Edition 2024 defaults to Opaque structs, which §4/§15.1's struct literals are not; it is a file option, so it is part of the frozen descriptor and had to be decided in phase 0. |
| §10 | `buf breaking` against `main` | plus the `proto/frozen.binpb` paragraph | Work happens on `main`, where a git baseline is the working tree's own parent, so an intentional break could never be committed green. |
| §10 fingerprint snippet | one file | plus the import-closure comment | A `FileDescriptorProto` names its imports by path only, so hashing one file leaves a change to an imported type (`Assign` embeds `Envelope`) invisible to placement's `request_fp` check. |
| §18 | `types.go … Error`; `proto/fabric/v0/` without `frozen.binpb` | `errors.go`, `proto_test.go`, `Makefile`, `internal/fp/`, `frozen.binpb` rows | `errors.go` is split from `types.go` because it imports the generated proto; the rest are the phase's actual deliverables. |
| §4.1 (not written down at the time) | `StreamPolicy.Priority Priority` | Go type named `StreamPriority` | §4 already uses `Priority` for the `TaskOption` constructor; two exported identifiers cannot share a name. The field is still `Priority`. |

### 2026-09-01 — phase 0 round 2

| § | Was | Now | Why |
|---|---|---|---|
| §4.2 | ten sentinels in the `var` block, thirteen codes in the `Code` comment, each with a fixed `Retryable` | the sentinels are templates whose `Retryable` is the code's *default* | §5.3's REAP writes `WORKER_LOST` with `retryable 0` on the exhausted-attempts branch. Two sections disagreed about the same code across a phase boundary; the reaper constructs its own error there. |
| §10 `AssignAck` | `reason` only | `Error error = 6` | Invariants XV and VIII met on the reservation path: a `STALE_COORDINATOR` refusal must be a code, not a string the coordinator greps. Pure field addition. |
| §10 `Complete` | `int64 cost_micro = 6` | `[features.field_presence = EXPLICIT]` | Under the file's IMPLICIT default, "free" and "unreported" are the same wire, so §8.5's correction would bill a metered adapter zero and `BUDGET_EXCEEDED` would never fire. |
| §10 | field presence never mentioned | "Field presence" paragraph | All three files set `features.field_presence = IMPLICIT`; it is a file feature, inside the frozen descriptor and inside every fingerprint, and it has consequences §8.5 must not assume away. |
| §10 fingerprint | whole transitive closure, byte for byte | `google/protobuf/*` by path only; `features.(pb.go).api_level` cleared | Verified: with the round-1 code and no `.proto` edit at all, `google.golang.org/protobuf@v1.36.11` rotates all three fingerprints; with the guard they are byte-identical on both. Otherwise a dependency patch reads as an intentional schema break and two nodes mutually mismatch on an identical wire. |
| §8.5 | "corrected from actual on completion" | plus: an unset `cost_micro` leaves the estimate standing | Same reason as above, stated where the accounting lives. |

Re-recorded in the same commits: the three frozen fingerprint constants in `internal/fp/fp_test.go`, and `proto/frozen.binpb` (the presence change on `cost_micro` is what `buf breaking` reports; the wire bytes are unchanged).

### 2026-09-01 — phase 0 round 3

| § | Was | Now | Why |
|---|---|---|---|
| §10 fingerprint | a snippet that marshals one `FileDescriptorProto` and hashes it | the six-step algorithm, with `internal/fp/fp.go` named normative and the snippet's encodings written down (sorted paths, vendor stubs carrying only `name`, `uint64le(len(b)) \|\| b`, blake3-256) | §0 puts §10 in the portable column and the api_level exclusion exists so a non-Go peer stays routable; a peer implementing the old snippet computes different bytes, is filtered out by §8 and gets `SCHEMA_MISMATCH` for a break that never happened. |
| §10 fingerprint | `google/protobuf/*` by path only; api_level cleared | plus: `google/protobuf/go_features.proto` leaves the closure entirely, path included, and is removed from every importing file's `dependency` list | The api_level guard was half-done: the import that carries the option is a path string inside the importing file's own bytes and inside a vendor stub, so the Go-codegen choice was still in the wire identity. **The three frozen fingerprints rotate with this** — recorded in `internal/fp/fp_test.go` in the same commit. |
| §10 `Complete` / `Progress` | no `worker_id` | `string worker_id = 7` / `= 5` | Pure field addition. `lease_epoch` is 1 for every task on its first attempt, so the epoch alone lets a worker that mixes up two task ids commit another worker's task with a clean fence; Invariant XIV (§9.4) had nowhere to attach on the completion path. |
| §5.3 START / RENEW / COMMIT / FAIL | `WHERE task_id=:id AND lease_epoch=:epoch …` | `… AND lease_owner=:worker …` (PROGRESS's event row too) | Same reason; `RowsAffected() != 1` still means `LEASE_LOST`. |
| §4.2 `var` block | ten sentinels | thirteen, matching the `Code` comment | The comment already listed all thirteen codes; the block did not, and a phase-1 implementer reading the block ships a peer that cannot branch on `CANCELLED` or `SCHEMA_MISMATCH`. |
| §4.2 | silent about a wire error with no `code` | `ErrorFromProto` substitutes `SCHEMA_MISMATCH` | A codeless `*Error` is non-nil, matches no sentinel, formats as the empty string and defaults `Retryable` to false — Invariant VIII inverted at the one boundary that can stop it. |
| §6 `Capability.request_fp` | "blake3(FileDescriptorProto) of the request type's file" | the closure hash of §10 / `internal/fp` | The comment is the frozen wire's own documentation and described the pre-round-1 algorithm; as written it produces a value that never matches. |
| §18 | `proto/fabric/v0/ … + buf.yaml + buf.gen.yaml + frozen.binpb` | `proto/` holds the three; `proto/fabric/v0/` holds the `.proto` files | Forced by the freeze: the buf module root must be the import-path root or `PACKAGE_DIRECTORY_MATCH` cannot pass with imports written as `fabric/v0/envelope.proto`. |

Not a spec change, recorded because a reviewer will see it in the diff: `Resources.Frac` answers **1** for an undeclared total, not 0. Its only consumer is §8's `s -= 10 * (1 - free.Frac(total, "vram_bytes"))`, and a node that advertises no `vram_bytes` (Hetzner, the Pi) has no VRAM pressure rather than total VRAM pressure — otherwise a CPU-only capability would prefer the GPU box on a term that means nothing for either.

### 2026-09-01 — owner, between phase 0 and phase 1 (batch renew, federation)

Decided by the owner after the "I intend to scale" review; not forced by code. Phase 1 implements the renew change and re-freezes `proto/frozen.binpb` and the fingerprint constants in `internal/fp/fp_test.go` in the same commit. Nothing has shipped, so the freeze moves once more, here, and is disclosed here.

| § | Was | Now | Why |
|---|---|---|---|
| §5.3 RENEW, §6 timings, §8.3, §9.2, §10 | one `Renew{task_id, epoch, worker_id}` per task every 10 s, publish, no reply | one `Renew{worker_id, leases[]}` per worker every 10 s, request/reply, `RenewAck{lost[]}`; the UPDATE runs once per lease inside one `BEGIN IMMEDIATE` | Per-task renew is one fsync per running task per 10 s and caps a ledger near 20k running tasks; per-worker renew makes it one per worker. The reply exists because "0 rows" must name the lease that was lost. `LeaseRef` and `RenewAck` are new; `Renew` is a wire break of a frozen file, accepted before phase 1 shipped. |
| §5.2 `tasks` | — | `parent TEXT` | §13.2's delegation handle; a column now costs nothing, a migration later is not nothing. |
| §13 | ends at 13.1 | §13.2 federation, phase 9 | Answer to "why one coordinator": one per ledger; cells are the unit of scale. Written down so no phase builds a global singleton by accident. |
| §17 row 1, row 8 | — | batched-renew test; `federation (§13.2)` under Later | Same. |

### 2026-09-01 — phase 1 stage 1 (one process, no network)

Forced by the implementation and disclosed here rather than left in the code. Nothing below changes §0's model or the frozen wire; no `.proto` file, `frozen.binpb` or fingerprint moved in this stage.

| § | Was | Now | Why |
|---|---|---|---|
| §4 `Do` | "Command. Synchronous, at-most-once, no queue, no lease" with `Prefer` among its `CallOption`s | one request/reply on §9.2's `fabric.<cell>.cmd.<capability>` with queue group `<capability>`; `Prefer` is accepted and not honoured on this path | The command lane has one subject per capability and the transport's queue group picks the responder, so there is no scoring step to weigh an affinity in. Honouring `Prefer` would need a per-worker command subject and a placement decision, which is what `Submit` already is. |
| §4 caller API | `Submit`, `Await`, `Watch`, `Cancel` | plus `Status(f, id) (TaskStatus, error)` | §7's `max_running` and §8.5's budget hold a task *pending* with its reason in `error_json`. `Await` cannot return it (the task is not finished and may still run), so without a read model the caller of a task that is not moving sees an empty queue and a context deadline — the invisible remote failure §0 forbids. |
| §5.1 admission | `max_running` counts what is running | counts `leased`/`running` **plus** `eligible` | An admitted task is a dispatch the queue has already committed to; counting only leases let a whole batch through admission in one cycle and discovered the limit at placement, where the only thing that can be done about it is to leave the task eligible with no reason on the row. |
| §5.3 | seven statements | plus a deadline sweep (`ExpireDeadlines`) at the top of each admission pass, and a budget `Refund` when `ADMIT` finds the row already gone | §4's `Deadline` had no enforcement anywhere: a task whose answer is already too late was still admitted, charged and placed. The sweep is deliberately not fenced and touches only `pending`/`eligible` rows — a running task's deadline is left to its lease, because stopping it needs the cancel round trip and §5.1 already gives `Cancel` that job. |
| §8.5 | "est charged at admission" | charged once per task, on its first admission; a retry re-enters admission but is not re-charged | A retry is the same work. Charging per attempt let three attempts of one task exhaust a window sized for three tasks, and §8.5's correction from `Complete.cost_micro` subtracts one estimate, not three. `max_running` and the quota *do* re-apply, because those are about what is in flight now. |
| §4 `Config` | `Bus BusConfig`, `Objects string` | `Bus bus.Bus` (nil = in-process), no `Objects` | `BusConfig` is phase 2's NATS shape and `Objects` is phase 3's CAS; there is no second transport and no object store in this stage, and a field that only ever holds one value is a decision deferred, not a decision made. Both return in the phase that has something to put in them. |

### 2026-09-01 — phase 1 stage 1, round 2 (review fixes)

Same stage, second pass. Everything here was already in the code after round 1 and undisclosed, or was added to answer a review finding. No `.proto` file, `frozen.binpb` or fingerprint moved.

| § | Was | Now | Why |
|---|---|---|---|
| §5.3 REAP | `not_before = now + attempt^4 s` | `… ± 10 %`, as §5.1 already said | Two sections disagreed about the same statement. §5.1's jitter is the one that survives: the reaper fails every lease of a crashed worker in one transaction, so an un-jittered curve re-admits that whole set in the same second, and the thundering herd lands on whichever worker replaced it. |
| §5.1 `blocked` | two edges named in prose (`approve/resume`, `reject`) with no caller-visible way to take them | `Resume(f, id)` and `Reject(f, id, reason)` on §4's API; `RESUMED` / `FAILED` journal rows; the decision is idempotent (a second call is `NOT_FOUND`) | Without them the reaper's `blocked` is a one-way door: every interrupted non-idempotent task (Invariant XII) stays in the table for the life of the process and §14's approval flow has no verb. Idempotent because the double-clicked approve button must not run a not-safe-to-repeat capability twice. |
| §5.2 `events.type` | twelve types | thirteenth, `HELD` | §7 and §8.5 hold a task *pending* with its reason in `error_json`; that write produced no event, so the only way to observe a refusal was to poll `Status`. `HELD` is written once per distinct reason per task, not once per cycle — an admission pass runs every 5 s and a budget window is minutes long. |
| §8.5 | the estimate is charged at first admission and corrected by `Complete.cost_micro` | plus: `Cancel` and the deadline sweep refund the estimate for a task that was charged and never ran (`eligible`, `attempt = 0`) | The charge is for work. A task cancelled before any worker started it did none, and holding its estimate against the window until the window rolls refuses *other* tasks money that was never spent. Disjoint from the existing `ADMIT`-lost-the-row refund, which only fires while the row is still `pending`. |
| §4 `Config` | `Node`, `Cell`, `Bus`, `Store`, `Resources`, `MaxConcurrency` | plus `Now func() time.Time` (nil = `time.Now`) and `Log *slog.Logger` (nil = `slog.Default`) | §16's lease is 30 s and §5.3 already takes `now` as a parameter in all seven statements; a test that cannot move the clock either sleeps 30 s or does not test expiry. `Log` is the §18 "no logging framework beyond slog" line made reachable — without it a library writes to the host program's default logger with no way to redirect it. |
| §18 layout | `internal/fp/` | plus `internal/res/` | `Fits`/`Sub`/`Add`/`Frac` are asked by `store`, `sched` and `worker`, none of which can import the root package (it imports them). The alternative is three copies of the arithmetic that decides double-booking. `fabric.Resources` stays the public type and delegates. |
| §5.2 `events` | an append-only journal, no retention stated | still no retention; the ceiling is marked in `store/events.go` | Disclosed rather than half-built: a task writes ~6 rows and nothing prunes them, so the table grows with total work done, not with work in flight. The prune is a `DELETE … WHERE ts < ?` over finalized tasks and wants a phase that also has the `/tasks` HTTP surface to expose it. |

### 2026-09-01 — phase 1 stage 1, round 3 (review fixes)

Same stage, third pass. Everything here was forced by a review finding against the round-2 code. No `.proto` file, `frozen.binpb` or fingerprint moved.

| § | Was | Now | Why |
|---|---|---|---|
| §4 `Submit` | silent about a capability nobody provides | fails fast with `NO_WORKER` (retryable) instead of queueing the task | The `request_fp` a task is submitted with only exists on a live advert, so a submit for an unprovided capability has no fingerprint to record and could never be placed. Queueing it would hold a `max_pending` slot and a budget charge until a worker that may never exist registers; the error is retryable, so a caller that expects one to appear can retry. |
| §8 RESERVE | the lease is `now + LeaseTTL` where `now` is the cycle's timestamp | the lease runs from the grant: `LeaseUntil` and the `LEASE` row are dated when the accepting candidate answered | The candidate walk costs up to `assignTimeout` (2 s) per refusal, so a lease dated from the top of the cycle is short by however long the walk took — and shortest exactly when the cluster is busiest. The worker renews at a third of the TTL it was told (§16), so the shortfall fires the fence on live work. |
| §5.3 / §9.2 | the worker learns a lease is gone only from `RenewAck.lost` | the worker also enforces `Assign.lease_until` locally: a held attempt past its deadline is aborted on the next renew tick whether or not the renew reaches the coordinator | The one failure the worker must act on alone. A partitioned worker gets no ack, so nothing tells it to stop, while the coordinator's reaper has already expired the lease and (Invariant XII) may have blocked or retried the task. `lease_until` is on the wire already; the renew extends the deadline by the TTL the first grant implied. |
| §4 `Await` | the journal watch closing is indistinguishable from the task ending | a watch that stops while the caller's context is live returns `WORKER_LOST` (retryable) | The channel closes on a store read failure too, and returning "finished, no result" for a database that stopped answering is the invisible failure §0 forbids. |
| §8.5 correction | "corrected from actual on completion" | plus the ceiling: the correction lands on whatever window is current when the task completes | A task that outlives its budget window has its estimate charged to one window and its correction applied to the next. Bounded by one estimate per long task and marked in `store/tasks.go`; the fix is a `charged_window_at` column, which is a migration this stage does not need. |
| §5.2 `events.type` | the comment listed twelve of the thirteen types | `HELD` listed too | Documentation-only: round 2 added the `HELD` row without adding it to the enum comment, and that comment is what an implementer reads to know the vocabulary. |

### 2026-09-01 — phase 2 (the network bus, one machine)

§17 row 2 on one host: `bus/nats`, the coordinator lease, Cells, and the two binaries. Everything below was forced by the implementation and is disclosed here rather than left in the code. **No `.proto` file, `frozen.binpb` or fingerprint moved in this phase** — that is itself a decision, recorded in the Cell reply row.

| § | Was | Now | Why |
|---|---|---|---|
| §9.1 `Bus` | nine methods, no compare-and-swap | a second, separate interface `bus.KV` (`Get`/`Create`/`Update`) with `bus.Entry`, `ErrKeyNotFound`, `ErrConflict`; `inproc` and `bus/nats` implement both | §13's lease and §13.1's leadership are CAS on a revision, and `Announce` is last-writer-wins liveness — the two cannot be the same call, because losing the write is the *point* of one and a bug in the other. Kept off `Bus` so Invariant VII holds: a transport that can carry tasks but cannot CAS is still a transport, it just cannot host Cells. |
| §9.2 subjects | `fabric.<cell>.cell.<name>` named, no Go helper | `bus.SubjCell`, `bus.KeyCells`, `bus.KeyCell`, `bus.KeyCoord` beside the phase-1 helpers | Same reason the task helpers exist: the subject layout is spelled once, and `KeyCoord` makes §13.1's `coord.<cell>` a fact of the code rather than a string two packages have to agree on. |
| §9.2 durable lane | named streams `FABRIC_EVT`, `FABRIC_TASK_EV`, `FABRIC_STREAM_<name>` | one JetStream stream per subject, created on first `DurablePublish` | Those names exist to bound what a wildcard stream captures; a stream whose only subject is the one being published to captures exactly as little, with no table of names to keep in step. Marked as a ceiling in `bus/nats/nats.go` — it becomes name-driven when phase 3 declares durable *topics*. |
| §9.2 `FABRIC_WORKERS` TTL 15 s | — | it is the *bucket* TTL, and `Announce`'s per-key `ttl` argument is accepted and ignored | Same call already carries §9.2's one TTL for the whole bucket. A second, per-key number could disagree with the 15 s the coordinator filters `last_heartbeat_at` on, and then "dead" would mean two different things depending on which side you asked. |
| §9.2 `FABRIC_CELLS` | listed beside `FABRIC_WORKERS` | created with **no** TTL | The lease's expiry is the `until` inside the value; the `epoch` beside it is the monotonic counter Invariant XV rests on. Expiring the key would reset that counter, and the next holder would start again at 1 while a partitioned worker still remembered 7 — the exact split-brain the fence exists to catch. |
| §9.1 `ErrNoReply` | a distinct outcome | unreachable over NATS; it surfaces as a timeout | A responder that runs and answers nothing is indistinguishable on the wire from one that is slow. Closing the gap means an explicit empty ack, which collides with §9.2's fenced writes where zero bytes already means "it landed". Marked as a ceiling; `inproc` still returns it. |
| §9.4 | v0 trusts Tailscale membership; `fabric enroll` mints per-principal creds | `bus/nats` takes a credentials file path; the embedded server started by `fabricd` runs with **no auth at all** | **Superseded 2026-09-03 (Appendix A): the mint is built and `fabricd -auth` turns it on; off by default (§A.5).** Was: not built, and said so in a `TODO(§9.4)` in `bus/nats/nats.go` — dialing a creds-protected server worked, minting the creds did not. The advert identity check §9.4 also asks for — the advert's `worker_id` must match its KV key — is phase 1's and still enforced. |
| §13 rule 3 | the Cell snapshots state to CAS every N messages and the next holder restores | no snapshots | State lives in the handler's closure and a takeover starts fresh. A snapshot needs a place (the object store is there) and a cadence, and nothing in phase 2 — including the coordinator lease, whose state is the SQLite file — has state a restart must not drop. Ceiling marked on `cell.Spawn`. |
| §13 lease value | `{owner, epoch, until}`, encoding unstated | JSON | A proto message for it would move `frozen.binpb` (§10) for a value only `cell` reads, and `nats kv get FABRIC_CELLS coord.home` printing something legible is worth more than the bytes. |
| §13 `Ask` reply | "carries the responding epoch", shape unstated | reuses `Complete{task_id, epoch, result-or-error}`; the request reuses `Envelope` | Those two messages already are "id + epoch + outcome" and "id + kind + capability + payload". Adding a Cell-specific pair would have moved the frozen wire in a phase whose deliverable is a transport, to say nothing new. |
| §13 rule 1 | "losers watch and retry when the key expires" | `Claim` returns `cell.ErrHeld` and the caller retries | The watch-and-retry loop is the caller's policy — `fabricd` exits rather than waits, a Cell host would back off — and neither exists yet. `ErrHeld` is deliberately not a §4.2 code: it never crosses the wire. |
| §13.1 rules 1, 3, 5 | leadership lease, WAL shipping, standby takeover | **Superseded 2026-09-03: rule 3 is built — `replica/` plus `fabricd -replicate`.** Was: only the lease and the fence: `fabricd` claims `FABRIC_CELLS/coord.<cell>`, stamps its epoch on every `Assign`, renews every 10 s, and **exits** if it loses it | Phase 8 is the failover. What had to exist first was the fence, because a partitioned old leader that keeps placing work is the failure no later phase can retrofit — and exiting on a lost lease is the honest v0 behaviour: continuing would keep writing SQLite while every worker refused it with `STALE_COORDINATOR`, a silent outage. Rule 3 now sits on top of it: the leader ships the ledger to the bus's object store on an interval and a coordinator restores from it after winning the lease, so the standby rule 1 elects inherits the cell instead of leading an empty database. Rule 5's RTO is therefore lease TTL + one restore, and rule 4's RPO is one `-replicate` interval. |
| §13.1 rule 3 mechanism | continuous WAL shipping, Litestream as a library or rsync over Tailscale | a whole gzipped `VACUUM INTO` snapshot per tick into `bus.PutObject`, with a CAS'd `{epoch, seq, object, sha256}` pointer at `fabric.<cell>.cell.ledger.<cell>` | Litestream's granularity is the answer for a database where shipping the whole file is expensive; this ledger is 68 KiB after a four-node live gate, and `-event-retention` is what keeps it there. The dependency plus a `ReplicaClient` over this object store would buy an RPO already bounded by one tick. Ordering is by `coord_epoch` and never by wall clock, because a partitioned leader's clock is not evidence; the object name carries the epoch so a stale leader can only overwrite its own blob; and a leader restarting on its own machine skips the restore by comparing the pointer against a local `<db>.shipped` marker — without which a deploy would roll its own ledger back to the last tick. Ceiling marked in `replica/replica.go`: whole-snapshot shipping is O(ledger) per tick, and the upgrade path is the WAL segments §13.1 already names. |
| §18 `cell/` | `spawn.go`, `mailbox.go`, `snapshot.go` | one `cell/cell.go` | Three files for ~300 lines, one of which is the feature that was not built. |
| §18 `cmd/fabric-worker` | "loads adapters from a YAML list" | `-adapters echo,...`, a comma-separated flag against a registry with one built-in adapter | A config file format for a list of names is a parser, a schema and a search path. §11's real adapters are separate packages that register into the same map; none exists yet, and a plugin loader for zero plugins is scaffolding. |
| §18 `cmd/fabricd` | "embedded nats + store + sched + HTTP (`/tasks /workers /queues /approve`)" | no HTTP | §17 row 2's criteria are all bus-side. The HTTP surface is the phase that also needs it for `Watch` and the journal prune. |
| §4 `Submit`/`Watch` over the network | — | `cmd/fabric` ships `workers` only | `fabric.Submit` writes the coordinator's own store, and §9.2's `fabric.<cell>.task.submit` subject has no subscriber — phase 1 never built the remote lane. A `submit` here would have invented that lane a phase early and guessed at its admission and idempotency rules. |
| §4 `Config` / `fabric.Open` | — | unchanged: the single-process path does **not** claim a coordinator lease | `Open` is one process with one coordinator by construction, so there is nothing for the epoch to fence against, and `cell` imports the root package for §4.2's sentinels — wiring it the other way would be an import cycle. Noted so phase 8, which needs `Open` to be a leader too, moves the sentinels rather than discovering the cycle. |
| §17 row 2 scope | "embedded NATS on omen, `fabric-worker` on depths-mac over Tailscale, `llamaswap` + `mlx` adapters" | one machine, one built-in `echo` adapter; every test dials `127.0.0.1` against an embedded server | **Row 2 is not closed.** The two-host clause and both model adapters are deferred to a row 2 stage 2, which is the first thing after this one. Recorded because the criteria that *were* met were met without them, and a reader checking the row would otherwise read "two nodes" as done. What the one-machine run does prove is the part the second host cannot add: two processes on two connections, which is where the duplicate delivery and the dead link live. |
| §17 row 2 criterion, `per-node tok/s in trace` | §10's composite TraceContext+Baggage propagator into `Envelope.trace` | not built: `go.mod` has no `go.opentelemetry.io/otel`, §18's `internal/telemetry/` does not exist, and nothing outside the generated code sets `Envelope.Trace` | Deferred to row 2 stage 2 with the adapters, because the number has no producer until one of them exists — `echo` has no tokens to count, so a propagator wired now would carry an empty span across a hop nobody measures. The other two clauses of row 2 are tested (`TestNATSPlacementIsExclusiveAndTyped` for zero double-commits, `TestNATSResidencyLandsTheWork` for ≥ 90 % residency). |
| §9.4 identity | "the `worker_id` a message claims must equal the identity of the connection that sent it… the coordinator checks the identity claim before every fenced statement" | **Superseded 2026-09-03: checked by `checkWorker` before all seven ops (§A.3.5).** Was: not checked — `onStart`, `onRenew`, `onProgress` and `onComplete` took `worker_id` from the message body | Deferred with the rest of §9.4 to phase 8, and named here because the phase-2 row above discloses only the *advert* identity check (advert's `worker_id` = its KV key), which reads as though the requirement were covered. It is not: `lease_owner=:worker` is a fence, not an authentication, and `task_id` and `epoch` are both visible on `fabric.<cell>.task.assign.<worker>`, so any principal already on the bus can commit or fail another worker's task. There is nothing to derive a true identity *from* until the creds exist — which is why it lands with them and not before. |
| §9.2 KV keys | `FABRIC_WORKERS` key `<worker_id>`, `FABRIC_CELLS` key `<name>` | prefixed: `fabric.<cell>.worker.<worker_id>` and `fabric.<cell>.cell.<name>` (`bus.KeyWorker`, `bus.KeyCell`) | The prefix is what routes a key to its bucket and what lets one bucket serve more than one cell, and `Watch` takes it as a filter. Recorded because §9.4's per-principal permission strings ("write only key `W` in `FABRIC_WORKERS`") are written against the bare table: when `fabric enroll` mints them they must be derived from the helpers, not from the table above, or every worker's permission will name a key that does not exist. |

Not a spec change, recorded because it is visible in `go.mod`: `nats.go` is pinned to v1.47.0 and `nats-server/v2` to v2.11.10. The current releases declare `go 1.26.0`, which rewrites this module's own `go` directive and breaks the toolchain §0 builds on.

### 2026-09-02 — phase 2 round 2 (review fixes)

Nothing new was built: this round is the review of the row above. The only §17 change is that its row 2 is now two rows — the split the phase-2 amendment already promised in prose, moved into the table where a reader checking the phase looks.

| § | Was | Now | Why |
|---|---|---|---|
| §17 row 2 | one row: "two nodes… embedded NATS on omen, `fabric-worker` on depths-mac over Tailscale, `llamaswap` + `mlx` adapters", three criteria | rows **2a** (one machine, two connections, `echo`) and **2b** (depths-mac over Tailscale, real adapters, `per-node tok/s in trace`) | Phase 2 met two of the three criteria over two processes on one host, and the phase-2 amendment recorded that in prose while the table still read "two nodes". A criterion that is partly met is not a criterion (Rule 4): 2a is what shipped and can fail, 2b is what has not started. 2a also gains the two things this round's tests actually assert — a handler that entered twice under one `COMPLETED` is still a double-execute, and the dead-link re-placement is the case the one-machine run does prove. |
| §4 `TaskOption` | `Queue`, `Priority`, `Attr`, `Needs`, `EstimatedUnits`, `MaxCost`, `Inputs`, `Idempotency`, `Deadline`, `MaxAttempts`, `Scope` | plus `NotBefore(t time.Time)` | `tasks.not_before` was already in §5.2, already enforced by ADMIT, and already written by §5.1's retry backoff — with no way for a caller to set it. "Run this at 03:00" otherwise means a timer goroutine in the caller's process, which is a scheduler outside the scheduler. |
| §4 `Spawn`/`Tell`/`Ask` | package-level generics on `*Fabric` | `cell.Spawn(ctx, cell.Config, Handler)` and `cell.Client.Tell/Ask`, taking `*fabricv0.Envelope` rather than a typed `S` | Recorded because the phase-2 amendment described the Cell wire and the lease but never said the §4 entry points are not the ones that exist. `Spawn[S any]` binds cell state to a Go type parameter; what phase 2 needed was a mailbox `fabricd` and a fleet host can own, and the generic wrapper over it is a §4 surface with no second caller yet. |
| §9.2 bucket creation | "Open makes sure the two KV buckets exist" | only the process that embeds the server creates them; a dialing worker binds what is there and fails to open if it is not | `CreateOrUpdateKeyValue` takes whatever config the *first* caller passes, so a worker that came up before its coordinator against a wiped store would silently define `FABRIC_WORKERS`' TTL — the one number §6's liveness rule is written against. §9.4's per-principal permissions will say the same thing in the credential; this is the half that can be enforced before the creds exist. |
| §9.2 durable lane | `AckExplicit`, Nak on handler failure | plus `MaxDeliver: 5` and a 1→8 s `BackOff`, and `NakWithDelay` | A bare `Nak` is redelivered immediately: one poisoned message pins a core and drowns the log, forever. Nothing in the fabric declares a durable subject yet, which is exactly why it is fixed now rather than after something does. |
| §9.1 sentinels | `ErrKeyNotFound`, `ErrConflict` | plus `ErrKeyDeleted` | A deleted `FABRIC_CELLS` key is not an unwritten one: `Claim` may create epoch 1 on a key nothing ever wrote, but a tombstoned key had an epoch that is now unreadable, and starting over at 1 hands a fenced worker a number it has already refused (Invariant XV). `inproc` deletes nothing and never returns it. `nats.go` is no help by itself — both `kv.Get` and `kv.GetRevision` map `ErrKeyDeleted` onto `ErrKeyNotFound` — so the tombstone is read out of the key history, once, on the miss that was about to `Create` anyway. |
| §9.3 `fabricd` listen address | `-host` defaulted to `0.0.0.0` | defaults to `127.0.0.1`; a routable address is asked for by name | Still correct as of 2026-09-03, for a narrower reason: `fabric enroll` now exists but `fabricd` never constructs a `ServerAuth` (§A.5), so its embedded server has no auth at all (§9.4), so the default bound a full-admin JetStream — write `coord.<cell>`, forge a higher `coord_epoch`, publish on any worker's assign subject — to every interface on the host. §9.3's topology is still one server everyone dials; it is now `-host 100.108.6.13` rather than everything at once. |
| §13 lease API | `Claim`, `Renew`, `Epoch`, `Until` | plus `Lease.Release`, called by `fabricd` on clean shutdown and by `Spawn` when it claimed the lease but could not subscribe | `FABRIC_CELLS` has no TTL by design (row above), so a holder that simply exits leaves a live `until` that refuses every challenger — including its own restart, which is a different owner — for a full 30 s. Every redeploy of the coordinator was a 30 s outage in which each supervised restart exited 1. The epoch is written back unchanged, so the next `Claim` still writes prev+1. |
| §13 `Cell` | `Spawn`, `Close`, `Epoch`, `Renew` | plus `Done()` and `Err()`; `Spawn` refuses a name starting with `coord.` | A holder that loses its lease stops serving, and its host had no way to learn that — the only symptom was every caller timing out against a cell that is nobody's. `coord.` is §13.1's reserved leadership key: a Cell spawned on that name would take the coordinator's own lease and every worker would then refuse `fabricd` with `STALE_COORDINATOR`. |
| §8 placement | "one task at a time" until the queues are exhausted | one pass is bounded by a wall-clock budget (2.5 s) and each `Assign` round trip is capped by what is left of it; the cycle goroutine serves queued worker calls before starting another pass | The coordinator is one goroutine and every fenced statement is funnelled onto it. A pass that walks several queues into a node that is subscribed but silent costs the 2 s assign timeout apiece, and past the worker's own 5 s `CallTimeout` every live worker's `RENEW` times out and the reaper takes leases from tasks that are running perfectly well. What is not placed is placed next cycle; the pass reads the queue fresh, so deferring it costs one tick. |
| §14 blocked tasks | `blocked` + `approve` is the operator path | `store.Resume`/`Reject` exist and nothing calls them: `cmd/fabricd` has no HTTP and `cmd/fabric` has no `tasks` verb | Named because the phase-2 amendment recorded "no HTTP" against §18's file list and not against §14's *behaviour*: a task that goes `blocked` in v0 stays there until somebody opens the SQLite file. It is a listing query plus two verbs, and it lands with the rest of the HTTP surface `Watch` and the journal prune also need. |

### 2026-09-02 — phase 2 round 3 (review fixes)

Again nothing new was built: this round is the review of the round above. Every row is a fix that changed a signature, a constant's home, or what a process does when something fails — the three kinds of change a reader of the spec would otherwise not find in it.

| § | Was | Now | Why |
|---|---|---|---|
| §17 row 2a | criterion read "100 `llm.generate` tasks", scope read "two `fabric-worker` processes" | criterion names where the 100 tasks run — `sched`'s NATS harness, two `worker.Worker`s on two connections to one embedded server — and says the binaries carry no task-submission path in this phase | The row could be read as "`fabric-worker` ran 100 tasks", and it cannot: `fabricd` has no HTTP and `cmd/fabric` has no submit verb, so nothing can put a task into a running pair of binaries. What is verified is the runtime, over a real transport, at the row's number; what is not is the operator's path to it. Restated rather than built, because the submit lane belongs with the HTTP surface §14 and `Watch` are also waiting on. |
| §16 lease numbers | `cell` aliased `sched.LeaseTTL` and `worker.RenewEvery` | `cell` states 30 s / 10 s itself; `TestCellAndTaskLeasesAgree` asserts the four numbers still agree | The alias made every Cell host link `sched` → `store` → `modernc.org/sqlite`: §13's fleet controller on a Pi carried a SQLite engine it never opens and registered its driver at `init`, for two durations. The numbers must still be one decision, so the assert moves into the test binary, where the import costs nothing. |
| §13 `Claim` on a tombstoned key | `ErrKeyDeleted` reached the caller bare | wrapped with the `nats kv put` command that restores the record above the last epoch any worker has seen | Failing closed on a tombstone is right (row above), but it fails *every* start from then on, and an operator with a wedged cell and a bare `key deleted` has no move that is not a guess — and the wrong guess (write epoch 1) hands a fenced worker a number it has already refused. |
| §13 renewal | a failed `Renew` was terminal for the holder | `cell.Fatal(err, until, now)` decides: a takeover ends it at once, a transient failure only once the lease it still holds has run out. `fabricd`'s leadership loop asks the same function | §16 renews at a third of the TTL precisely so two round trips can fail without losing the lease. A holder that tore down on the first one made that margin unreachable — a bus hiccup cancelled every in-flight handler and dropped a mailbox nobody had taken. |
| §13 `Renew` after a CAS conflict | any conflict was `LEASE_LOST` | the key is read back first; only a moved owner or epoch is a takeover, and a read that *fails* is not | A JetStream `Update` is a publish with an expected sequence, so a lost ack leaves the write stored while the client sees a conflict — and the stale revision never heals, so the holder reported `LEASE_LOST` on every renewal from then on. The read-back's own failure is likeliest in exactly that moment, so it falls through to the retry rather than spending the margin. |
| §13 `Cell.Close` | stopped serving and unsubscribed | also releases the lease, unless the renew loop already reported it lost | Same 30 s outage the `fabricd` row above fixed, one level down: `FABRIC_CELLS` has no TTL, so closing a Cell left a live `until` that refused its own restart for a full lease. Skipped when the lease is gone, because writing an expired `until` over the new holder's record is not this holder's to do. |
| §5.3 `RENEW` reply | the coordinator answered `RenewAck{}` whatever happened | when the renew transaction fails, it answers nothing | `RenewAck` carries only `lost`, so an empty ack means "every lease you named is good for another TTL" — there is no shape in it for "I wrote nothing". Replying anyway pushed every worker's local deadline forward on a transaction that did not happen, while the reaper measured against the row it could not update: two workers on one task. Silence lands in the worker's transport-failure branch, which is written for it — hold what you have, abort at the grant you were given. |
| §5.3 `CANCEL` | `store.Cancel(now, id, reason) error`; the caller read the owner with a `Get` first | returns the `(owner, epoch)` the cancel actually took away, read inside the same transaction | Cancel does not wait for a cycle, so it lands in the gap between a placement pass reading an eligible row and granting it. The pre-read said "nobody holds this", the `Cancel` command went nowhere, and the worker that won the lease a millisecond later ran a task the caller had already been told was cancelled — and was refused on the fence when it reported. The owner is read before the `UPDATE` because `RETURNING` reports the row *after* it, and the same statement clears `lease_owner`. |
| §9.2 `FABRIC_WORKERS` TTL | 15 s written out in three places | one `bus.WorkerTTL`, used as the bucket's `MaxAge`, the worker's `Announce` ttl, and `sched.WorkerDeadAfter` | Three literals for one number is three ways for "dead" to mean different things — and two of them (the bucket expiry and the coordinator's `last_heartbeat_at` filter) are deliberately redundant, so they have to be redundant about the *same* value. |
| §6 worker start | a KV that failed to read or watch was a `Warn` and the worker served anyway | `Serve` returns the error; only a transport with no KV at all degrades to the message-derived mark | Coming up anyway leaves Invariant XV's high-water mark at 0, and a worker at 0 obeys the first `Assign` any coordinator sends it — including one superseded hours ago — with a log line as the only trace. A worker that refuses to start is a visible outage its supervisor restarts. |
| §8 placement refusals | every refusal meant "try the next candidate" | `STALE_COORDINATOR` ends the pass | It is a worker asserting, from the epoch it read out of `FABRIC_CELLS`, that this coordinator has been superseded. Walking the rest of the candidates spends the 2.5 s budget to collect the same answer — except from a worker that has *not* yet heard from the new leader, which would accept, and that is the deposed coordinator placing work the current one knows nothing about. The pass stops; only the leadership lease (§13.1) decides whether the process ends. |
| §18 `cmd/fabricd` | one `run()` doing flags, wiring and the shutdown select | `run()` parses flags, `serve(ctx, stop, cfg, log)` is the whole lifecycle; losing the lease cancels the process context before returning, and a clean stop joins the renew goroutine before releasing | The lost-lease path returned with the signal context still live, and every `defer` above it is written against a dead one — `co.Close()` waits for the cycle goroutine only `ctx` stops — so a deposed coordinator deadlocked in `Close` and never exited at all: no exit code, no restart, and placement passes still running. That is the split brain the fence exists to prevent, reached through the fence. The split exists so a test can drive that shape rather than the one predicate inside it. |
| §6 `-adapters` | an unknown name was fatal, an empty list was not | a list that resolves to no adapter is fatal too | A worker with no capabilities comes up, heartbeats, and is never placed on: the operator who fat-fingered the flag sees a healthy process serving nothing. §6's advert is the contract and an empty one is not a worker. |
| §9.1 durable lane | one interface, two implementations, redelivery untested | the conformance test asserts NATS redelivers a message whose handler failed and that `inproc` drops it | The two transports genuinely differ here and callers will depend on it. Stating the ceiling in the shared test is what keeps "durable" from quietly meaning two things — and what will fail the day `inproc` grows a journal and this table goes stale. |

### 2026-09-02 — phase 3 (objects + streams)

Forced by the implementation of phase 3 and **not disclosed in that phase's own commit** (`git show --stat` for it lists eighteen files, none of them this one). Recorded here in the round-1 commit, one round late, which is itself the deviation §21's preamble exists to prevent.

| § | Was | Now | Why |
|---|---|---|---|
| §11 local CAS | `objects/<hex[0:2]>/<hex[2:]>` | `objects/<addr[4:6]>/<addr>` | The address is a cowrie multihash, so its first four hex characters are the constant `1220` (sha2-256, 32 bytes) — sharding on `hex[0:2]` puts every object in one directory, which is the one thing the shard exists to prevent. The full address stays in the filename so a file names its own content. |
| §11 transfer | the CAS index rides in the advert's `attrs["cas.bloom"]` | a typed `bytes cas_bloom = 10` on `Advert` | `attrs` is `map<string,string>`, and a 1 KiB bloom is not a string: it would have to be base64 on every heartbeat, and placement's locality term would parse text to get bits back. A wire break of a frozen file, taken because §8's locality term is unimplementable without it. |
| §10 command lane | `Do` publishes the marshalled request bytes | it publishes a marshalled `Envelope` carrying `payload` or `payload_ref` | §11's spill rule has nowhere to write on a lane that carries bare bytes, and a 4 MiB `Do` is undeliverable over NATS's 1 MiB default. **This makes a phase-2 worker and a phase-3 coordinator mutually incompatible on the command lane**; nothing has shipped, so it is taken rather than versioned. |
| §10 fingerprints | `Assign` `ecb68c73…`, `Advert` `896c886e…` | `Assign` `eb18154a…`, `Advert` `b53c1191…` | Invariant IX, disclosed: `cas_bloom` rotates `worker.proto`, and `task.proto` imports it, so `Assign` moves with `Advert`. Re-recorded in `internal/fp/fp_test.go` and `proto/frozen.binpb` in the same commits. |
| §9.1 `Bus` | one interface | plus an optional `bus.Limits` (`LimitStream`) a transport may also implement | §12's Reliable row is "JetStream stream + pull consumer", and a stream's bound is a server-side declaration `Publish`/`Subscribe` have no argument for. It is a second interface rather than four more methods on `Bus` because `inproc` has no durable queue to bound — its bound is the receiver's buffer — and a method that every implementation must define and one of them must no-op is a lie in the type system. |
| §4 `Config.Objects` | removed in phase 1 stage 1 ("returns in the phase that has something to put in it") | back, as a directory path, defaulted by `DefaultObjectDir` | This is that phase. |
| §17 row 3 criterion | "A 4 GB input never enters the coordinator (bytes-in counter < 1 MB for the run)" | asserted at 4 MiB in / 64 KiB of coordinator bytes-in, on one process and across two nodes | The ratio is what the criterion is about (the row must be a reference, not the payload) and 4 GB per run in `go test` is not a test anyone runs. Written down because a reader comparing the row to the test will otherwise find the numbers do not match. |
| §17 row 3 scope | "cowrie CAS, JetStream object store, `parakeet` (ObjectRef in, Reliable stream out), `halgw` cast as BestEffort/KeepLatest" | the two criteria ship and are tested; **neither adapter is built** — there is no `adapters/` directory in the repo at all | Same disclosure phase 2 made for row 2's two-host clause. The row's *mechanisms* are real and covered (`TestABigInputNeverEntersTheCoordinator`, `TestABigInputCrossesNodesAsAReference`, `TestAReliableStreamBlocksTheProducer`); the two named adapters that would use them are not, and neither is the `:7476` wire. |

### 2026-09-02 — phase 3 round 1 (review fixes)

Same phase, second pass. The wire moves once more here; `internal/fp/fp_test.go` and `proto/frozen.binpb` are re-recorded in this commit.

| § | Was | Now | Why |
|---|---|---|---|
| §10 `Envelope` | eleven fields | plus `uint64 stream_epoch = 12` and `bool stream_end = 13` | A stream frame is the one worker-originated write with no fenced statement behind it, so the fence has to ride on the frame: a retry keeps the task id and publishes into the flow the previous attempt already wrote, and the caller read the two attempts concatenated. `stream_end` is the producer saying it finished — without it a consumer that cannot know the frame count in advance (which is what a token stream *is*) can only wait out its own deadline. Pure field addition; the `Envelope` (`5c29e65a…` → `5722e45f…`) and `Assign` (`eb18154a…` → `d5a2a290…`) fingerprints rotate with it. |
| §12 Reliable row | "JetStream stream + pull consumer, explicit ack" | interest retention with `DiscardNew`, a cursor per **node**, so a named flow has any number of receivers | As built it was a work-queue stream, which JetStream lets exactly one filtered consumer read: the second `Stream[T]` failed with a raw NATS error while the same code on `inproc` fanned out to both. One API with two meanings (Invariant VII), and `bus.SubjStream`'s own comment already said "any number of receivers". The cost, stated: a frame published with no consumer is dropped, exactly as on `inproc`. |
| §12 spill | every frame over 64 KiB spills to the CAS | only a **Reliable** frame does; an oversized BestEffort frame is refused by the transport | §12's BestEffort rows are droppable by policy at frame rate; spilling turned every oversized H.264 access unit into a permanent CAS file plus an object-store entry that nothing evicts. A frame the cast cannot carry is a frame to drop. |
| §12 `Sender.Close` | closed the local write end | publishes the end-of-stream frame; a handler that *failed* discards instead, publishing nothing | See `stream_end` above. The failed attempt must not terminate the flow, or the caller accepts a truncated transcript as a whole one. |
| §12 per-call stream | created per `ProvideStream` call, never deleted | deleted 30 s after the handler returns (`bus.Limits.RemoveStream`) | Nothing else deletes one, so a streaming `fabricd` accumulated a file-backed JetStream stream and a durable consumer per task it had ever run until the disk decided it was done. *ponytail: a consumer more than 30 s behind the producer's last frame loses the tail; a reader-driven teardown needs a second protocol on this lane.* |
| §9.1 `bus.Limits` | `LimitStream` only | plus `RemoveStream`; a second `LimitStream` at a different depth is `bus.ErrStreamBound` | Both ends of a flow declare the bound, and as built whichever declared last silently rewrote the other's depth — a bound that depends on goroutine ordering is not a bound, and Invariant V is the only thing a Reliable stream promises. |
| §9.1 `bus.Msg` | `Subject`, `Data`, `Reply` | plus `Seq` (the transport's position; 0 where there is none) | Reliable backpressure is a delivery callback that does not return until the application has a slot, which is exactly what makes JetStream re-offer the frame past `AckWait` — measured: 40 frames, a 100 s stall, 72 deliveries. The receiver drops a position it has already accepted; a redelivery is the transport keeping its promise, and handing it to the caller twice would make a token stream repeat itself. |
| §11 default CAS | `os.TempDir()/fabric/objects` | beside the coordinator's store when there is one, else `os.UserCacheDir()/fabric/objects` | A task row is durability class A (§5.2) and a spilled `request_ref` is a pointer into the CAS, so the input has to survive whatever the row survives — `/tmp` is cleared on boot and shared with every other account on the machine, while `Has()` feeds the advert's locality bloom without verifying the file it stats. |
| §11 single-process fabric | every `Put` also uploads to `Bus.PutObject` | not when the bus is the private in-process one | `bus/inproc`'s object store is a map with no eviction, so the default fabric (Invariant VII) wrote §17 row 3's payload to disk and then pinned a second full copy in the coordinator's own heap, for a peer that cannot exist — with the bytes-in counter reading clean throughout. |
| §11 `Get` bus fallback | fetched from the bus, then `Put` (which re-uploaded it) | caches locally without republishing | A cache fill is not a publish; it doubled the transfer of every object on every miss. |
| §4.2 object failures | every failed fetch was `SCHEMA_MISMATCH` | `SCHEMA_MISMATCH` only for content that is not what its address says, `NOT_FOUND` for an object no store has, `TIMEOUT` (retryable) for the transport | `SCHEMA_MISMATCH` is what §8's placement means by a fingerprint disagreement; a caller branching on it — which is what §4.2 exists for — went to regenerate its protos over a bus hiccup. |
| §17 row 3 counter | `BytesIn` counted worker adverts as well as task data | only the task lanes and the local `Submit` path | With a 1 KiB bloom on every advert every 10 s, the criterion's counter measured uptime: ~1 MB of "bulk data" in a couple of idle hours. The bloom itself is now omitted when the CAS is empty. |
| §5.3 COMMIT | a worker spilled its result, then discovered the fence was gone | it checks the fence first and skips the spill; the `Complete` still goes, so the answer is still `LEASE_LOST` | §5.3's temporal rule one step further: a worker whose lease is gone stops rather than paying to store a multi-gigabyte result that the fenced COMMIT is guaranteed to refuse and nothing evicts. |

### 2026-09-02 — phase 3 round 2 (review fixes)

Same phase, third pass. No wire change: `proto/frozen.binpb` and `internal/fp/fp_test.go` are untouched by this round.

| § | Was | Now | Why |
|---|---|---|---|
| §17 row 3 | one row naming two adapters that do not exist | split into **3a** (the mechanisms, shipped) and **3b** (`parakeet`, `halgw`) | Round 1 disclosed that neither adapter was built but left the row claiming them, so the phase table said one thing and the amendment table said another. A scope that names work nobody did is a criterion that cannot fail; moving them into their own row is the honest version of the same plan. |
| §12 `StreamPolicy.Buffer` | declared on the transport by **both** ends of a flow | declared by the producer only (`bus.Limits.LimitStream`); the read end binds to the lane that exists (`bus.Limits.BindStream`) and claims no depth | Invariant V's bound is how far ahead of its consumer a producer may run, and only a producer can be blocked by it. As built, a caller that opened the read end with the `Buffer` §4.1 gives it — 8, against `ProvideStream`'s hard-coded 64 — got `ErrStreamBound`, the handler's own `Broadcast` then failed and the task died with zero frames delivered. The identical program worked on `inproc`, where there is nothing to declare: Invariant VII broken in the direction hardest to debug. `ErrStreamBound` now means what it says, two producers disagreeing about one flow. |
| §12 `ProvideStream` | published its first frame as soon as the handler ran | waits (bounded, `bus.Readers.StreamReaders`) for a reader before the first `Send` | §12's Reliable lane is interest-retained on both transports, so a frame published while nothing is subscribed is gone — and the only order §4 gives a caller is `Submit` then `Stream[O](StreamOf(cap, id))`, with `Submit` returning before the task is placed. The handler raced its own caller with no primitive for either to win with, and the loser was the whole transcript: an empty stream and the caller's own deadline, not an error. The wait is retryable and not the lease, so a caller that never subscribes cannot pin a worker slot. |
| §5.3 stream terminator | `Sender.Close` published end-of-stream whenever the handler returned | fenced on `worker.Holds(ctx)` first, and a receiver drops a terminator carrying a superseded epoch | The one worker-originated write with no fenced statement behind it, and `worker.run` checks the fence only *after* the handler returns — so an attempt that finished in the window between losing its lease and being cancelled ended the live stream. A receiver turns that into `io.EOF`, which cannot be taken back: the caller drains the void attempt's prefix as a whole transcript while the winner's frames arrive at a closed receiver. |
| §12 epoch fence | a higher `stream_epoch` drained the receiver's buffer | it also fails the receiver with `LEASE_LOST` (retryable) if any frame has already been handed to the caller | Draining cannot un-deliver a frame `Recv` already returned, so for a consumer that keeps up — which is what a token stream *is* — the fence had nothing to act on and the caller read the two attempts concatenated. That is the exact silent corruption the epoch was put on the frame to prevent. |
| §4.2 receiver failures | a frame the receiver refused (wrong `schema_fp`, an unfetchable `payload_ref`, a body that will not decode) went to the transport and nowhere else | latched on the receiver and returned from `Recv` in preference to `io.EOF` | NATS naked it five times and dropped it, `inproc` discarded it, and the caller read a hole in a Reliable transcript with no error at all. A schema disagreement is acked rather than naked because a publisher's type does not change on redelivery; a fetch or decode failure ends the stream because `r.seq` only advances on success, so a redelivery would arrive behind frames already accepted and be discarded as a duplicate — a frame lost *and* the rest delivered out of order. |
| §4.2 `Receiver.Close` | `io.EOF` | `CANCELLED` | End-of-stream is the *producer* saying the transcript is whole, which is what `stream_end` was added to the wire for. A reader that gave up must not be able to mistake its own teardown for a complete answer. |
| §5.3 `COMMIT` | a worker whose fence was gone sent a `Complete` with no outcome | it sends `LEASE_LOST`, and `sched.onComplete` refuses an outcome-less `Complete` | A `Complete` with neither result nor error takes `onComplete`'s *success* branch and commits `state='succeeded', result=NULL`: `Await` then hands the caller a zero-valued message for work that produced a real one. Round 1 added the fence check and left the message empty, which turned "the result is discarded" into "the wrong result is committed". |
| §11 `GetBytes` | read a `payload_ref` of any size fully into memory | bounded at 256 MiB (`object.ErrTooLarge` → non-retryable `SCHEMA_MISMATCH`) | An address proves what the bytes are, not how many there are, and §10's frozen `Envelope` has nowhere to carry the expected size — so until §9.4's principal auth lands, any publisher can name a multi-gigabyte object in a 68-byte message and OOM every worker that unspills it. Streaming callers use `Get` and are deliberately unbounded: §17 row 3a's input is meant to be read a chunk at a time. *ponytail: one number for every lane; the expected size beside the reference is a field on a frozen message.* |
| §4.2 transport refusals | every unclassified one became a retryable `TIMEOUT` | `nats: maximum payload exceeded` is a non-retryable `SCHEMA_MISMATCH` (`bus.ErrTooLarge`) | `Retryable` is what a caller loops on, and a BestEffort frame is not spilled (§12) — so a `halgw` cast re-offered one oversized access unit forever instead of dropping it and sending the next, wedging the one lane whose frames are worthless a moment later. |
| §12 durable cursor | `consumerName` punched `.`, `*`, `>` and `/` out of `<node>_<stream>` | a BLAKE3 hash of the pair | The filter is not injective: node `a_b` + stream `c` and node `a` + stream `b_c` both became `s_a_b_c`, which is two nodes sharing one cursor and each seeing half the frames — the fan-out failure `TestTwoNodesEachReadEveryFrame` exists to prevent, reappearing for names no test happened to use. |
| §13.1 `fabric.Open` | started an embedded coordinator on any bus, stamping `coord_epoch = 0` | refuses to open with a `Config.Store` when `FABRIC_CELLS/coord.<cell>` names a live coordinator | §13.1 allows the zero on the premise that "`Open` is one process with one coordinator by construction", which stops being true the moment `Config.Bus` is a NATS bus dialing a cell `fabricd` already runs. There the zero fails open in one direction (two coordinators placing onto one cell, Invariant XV fencing neither, because a worker refuses only an epoch *below* its mark) and closed in the other (every worker seeded at `fabricd`'s epoch refuses every `Assign` and the tasks silently never run). Refusing is the cheap half: claiming the lease is what `cmd/fabricd` does and cannot be done here, because `cell` imports the root package for §4.2's error type. |
| §9.1 `bus.Bus` | `Limits` (`LimitStream`, `RemoveStream`) | plus `BindStream`, plus an optional `bus.Readers` (`StreamReaders`) | The two halves of the fixes above, in the one place both transports have to agree: a read end that creates the lane without claiming a depth, and a producer that can ask whether anyone is listening. `Readers` is separate because a transport that cannot answer is not waited on — a fixed sleep would be a guess rather than a fact. |
| §12 `inproc` durable lane | a frame the handler refused vanished | logged, with the ceiling stated beside it | `bus/nats` already logged and naked; `inproc` did neither, so on the transport every laptop uses a dropped frame left no line anywhere. The drop itself stays: there is no journal here to redeliver from. |
| §12 Reliable spill | unmarked | `// ponytail:` on the spill branch | A spilled Reliable frame is as permanent as the BestEffort one round 1 refused to write: nothing evicts it (`object/` has no `Delete`), and `removeStreamLater` deletes the lane, not the objects its frames pointed at. The difference is that it is worth keeping until its task finishes — the sweep is by task state and belongs with the §5.2 retention prune, where the BestEffort case is already recorded. |

### 2026-09-02 — phase 3 round 3 (review fixes)

Same phase, fourth pass. No wire change: `proto/frozen.binpb` and `internal/fp/fp_test.go` are untouched by this round. Two of the rows below supersede rows in the round-1 table above — a fix that is itself wrong is a spec change twice.

| § | Was | Now | Why |
|---|---|---|---|
| §12 durable cursor | round 1: "a cursor per **node**" | a cursor per **receiver**: `consumerName(node, stream, ulid)`, and `bus/nats` deletes the consumer when the reader unsubscribes | Per node was the wrong unit in the same way per stream was: two `Stream[T]` calls in one process shared one JetStream consumer, so the frames were split between them — each caller reading half a transcript, with no error on either side, while `inproc` gave both of them everything (Invariant VII). Nothing in §12 asks for resume-after-restart, which is all a stable name bought. |
| §12 Reliable lane | a closed reader left its durable consumer behind | `Unsubscribe` deletes it; a consumer whose process died is reaped after `InactiveThreshold` (5 min) | An abandoned consumer on an `InterestPolicy` + `DiscardNew` lane keeps interest in every frame, so the lane fills to the producer's `MaxMsgs`, the server refuses new frames, and the *next* run's producer retries `ErrFull` until its context ends — one reader that closed early wedged the flow for everything after it. The threshold stays as the crash backstop; the ceiling it carries is that a reader away for longer than the grace loses its place. |
| §9.1 JetStream stream name | `<subject>` with `.`, `*`, `>`, `/` replaced by `_` | `"S_" + blake3-128 of the subject, hex` | Same non-injectivity as the consumer name one row down in the round-1 table, one level up: flows `cam.left` and `cam_left` mapped to one stream, so the second `ProvideStream` bound a lane the first had already claimed at a different depth and the two transcripts interleaved on one subject filter. Hashing is the only naming rule that cannot collide by accident. |
| §9.1 `LimitStream` | read the existing config, then wrote the new one | reads the config back after `UpdateStream` and refuses with `bus.ErrStreamBound` if it is not the depth it asked for | Read-modify-write on a shared stream: two producers coming up together both see the unbounded lane a receiver created, both update, and whichever landed last silently decided the depth for both — including the ordinary case of a retried attempt reusing the flow's name. *ponytail: no test drives the interleaving; two goroutines updating one stream trip a data race inside nats-server v2.11.10 itself, so the test would fail on the server's bug rather than on ours.* |
| §11 corrupt local object | a local file that failed verification stayed on disk and was served forever | the file is unlinked (`Store.forget`) and `GetBytes` retries once against the bus | `Get` answers out of the local directory whenever the file exists, so it never reached the intact copy in the object store, `Has()` kept advertising the address in this node's locality bloom, and §8's placement then *preferred* the one node that cannot serve it — every one of those tasks a non-retryable `SCHEMA_MISMATCH`. |
| §11 CAS write | write to temp + `rename` | `Sync` before the rename | The rename is what publishes the file. Without the flush a crash between the two leaves a file named after content the disk never received, which is the permanent-corruption case the row above only cleans up after. |
| §11 `Get` from the bus | the fetched bytes were committed under their own address, then compared | the fetch names the address it asked for and a blob that hashes to anything else is never committed | A peer serving the wrong bytes got them cached under the *correct* address for whatever they were, and this node then advertised that object in its bloom on the strength of a stranger's answer. The caller still gets `ErrMismatch`; what changes is that nothing is left behind. |
| §11 `object.Valid` | any 68 hex characters with the `1220` prefix | lowercase only | `Address` emits lowercase and a content address has to be canonical: `hex.DecodeString` accepts `A`–`F`, so an uppercase spelling of the same object missed its own file, was refetched from the bus, landed under the lowercase name and came back as a non-retryable `SCHEMA_MISMATCH` — one object with two addresses. |
| §4.2 object failures | `Put` and `Get` (§4) returned the CAS's bare filesystem error; a spill inside a stream handler did too | all three go through `objectError`, like `unspill` already did | Invariant VIII is that every failure a caller sees is one of the thirteen. `Get` of an object no store has was an `os.ErrNotExist` wrapper, which matches none of them — a caller branching on `ErrNotFound` (which is what §4.2 exists for) fell through to its default. |
| §13.1 `fabric.Open` | round 1: refuses to open with a `Config.Store` when the cell already has a live coordinator | claims `FABRIC_CELLS/coord.<cell>` itself, stamps the epoch it won on every `Assign`, renews at §16's cadence and releases on `Close` | Refusing was the half that could be done while `cell` imported the root package for §4.2's error type; §21's phase-2 table predicted this exact move ("phase 8, which needs `Open` to be a leader too, moves the sentinels rather than discovering the cycle"). A refusal still left the surviving process at `coord_epoch = 0`, which is a coordinator no worker can fence — the zero is the failure, not the second process. |
| §18 `errors.go` | §4.2's `Error` and its thirteen sentinels defined in the root package | defined in `internal/apierror`; the root re-exports them as aliases | The move is what breaks the cycle in the row above: `cell` needs to raise `LEASE_LOST` and the root needs `cell` to claim its lease. Aliases, so `fabric.Error` and `errors.Is(err, fabric.ErrLeaseLost)` are unchanged for callers — and `TestSentinelCodesAreTheSpecVocabulary` now reads the new directory, because an alias is not a definition and the guard would have passed on an empty package. |
| §12 `ProvideStream` on a lost lease | returned `(nil, ctx.Err())`, which is `(nil, nil)` in one window | returns a named `LEASE_LOST` | `worker.abort` drops the attempt from `held` *before* it cancels the context, so a handler that called `ProvideStream` in that window got no sender and no error — and a nil error out of a handler is a handler that succeeded. It was caught only by `worker.run` re-checking the fence afterwards, which is a second file deciding what this one already knows. |
| §12 `waitForReader` | deadline on `cfg.Now()`, poll on real time | one real-time `context.WithTimeout` for both | Two clocks that agree only by accident: with a frozen fake clock the wait spun on real 20 ms ticks until the attempt died, and with one fast-forwarded past the deadline it gave up before any reader could have subscribed. The wait bounds real API round trips on a real transport, so it is real time on both sides. |
| §12 stream epoch fence | a `handed` flag the receiver set after taking a frame off the channel | `gone`, a count kept by the delivery side under the same mutex as the buffer | `Recv` took the frame and *then* set the flag: an epoch bump in that window drained an empty buffer, read the flag as false, and let the caller keep a superseded frame and read the winning attempt's frames straight after it — the two attempts concatenated, which is what the epoch on the frame exists to prevent. |
| §12 oversized BestEffort frame | undocumented divergence | `// ponytail:` at the branch | `bus/inproc` has no maximum payload, so a frame NATS refuses is delivered in-process. Stated rather than equalised: the ceiling is the transport's, the frame is droppable by policy, and an invented limit on the in-process bus would refuse frames its own wire can carry. |
| §11 `Shard` / §18 `object/shard.go` | "a `Shard` container (cogs/shard, role `0x04` manifest) bundles a task's multi-file result into one `ObjectRef`"; `object/shard.go` in the tree | **not built**: `object/` is `cas.go` + `bloom.go`, and nothing in the repo produces or reads a manifest | Same disclosure as row 3a's two adapters. §17 row 3a's criteria are about one large input travelling as a reference, which a bare `ObjectRef` satisfies; a *multi-file* result has no producer until an adapter returns one, and `parakeet` (3b) is the first. Recorded because §17's Reuses column names `shard` and a reader checking the phase would read it as shipped. |

### 2026-09-02 — phase 4 round 1 (review fixes)

§17 row 4's queues, quota, budget correction, approval gate and the first real adapter. **The wire moves**: `Assign` gains a field, so `internal/fp/fp_test.go` rotates in this commit. `proto/frozen.binpb` is deliberately *not* re-recorded — adding a field is not a break, `buf breaking --against frozen.binpb` passes as it stands, and re-freezing in the same commit that changes the wire is what makes the guard decorative.

| § | Was | Now | Why |
|---|---|---|---|
| §10 `Assign` | `task_id`, `capability`, `request`, `epoch`, `reserve`, `coord_epoch` | plus `map<string, string> cap_attrs = 7` — the attrs of the capability *instance* placement chose (§8's `CapOf`) | A worker may advertise one name many times, and `adapters/llamaswap` does: one `llm.generate` per model, differing only in attrs, each with its own `requires_json`. `reserve` on the wire is *that instance's* VRAM, but the handler had no way to know which instance was priced, so it re-decided from the request body — 30 GiB of weights against a 4 GiB reservation, with the coordinator's ledger still believing the small model was what it booked (Invariant XI). The `Assign` fingerprint rotates (`d5a2a290…` → `e4a64ac0…`). |
| §15 `llamaswap` handler | took the model from `GenerateRequest.model`, falling back to whatever was resident | takes it from `fabric.Placed(ctx)["model"]` when the task was placed, and refuses a request body that names a different model with `SCHEMA_MISMATCH` | The other half of the row above. The refusal is a schema error because it is the caller's own two fields disagreeing — the submit constrained `model=small` and the body asked for `big` — and honouring either one silently is a reservation that means nothing. A `Do` has no placement and no reservation, so it keeps the resident-model fallback, with the double-booking ceiling stated at the branch. |
| §7 quota | "per queue": the ceiling was charged against that queue's own leased and eligible rows | charged against **every** queue's rows; the queue's own `quota` map is still what it is compared to | A quota key names a physical resource. VRAM is one card and all four queues draw on it, so a per-queue sum could not express "the card is full" at all: `interactive` holding 20 GiB was invisible to `batch`'s 24 GiB ceiling, `batch` was admitted, and the refusal — if it came — came later from the worker's ledger, in a different state, with no `ADMISSION_REJECTED` for an operator to read. This is §17 row 4's own headline criterion, so the deviation is the row rather than the wording. |
| §7 admission | a task held by the quota did not charge its requirement, so smaller tasks behind it were admitted | a held task's `requires` is added to the running total for the rest of the pass | Row 4's own case is ltx-video waiting behind smaller work. Without head-of-line reservation a trickle of 3 GiB tasks is admitted past a 20 GiB one forever, which is starvation on the path §7 calls "the oldest highest-priority pending". |
| §14 gate | applied at `Submit` only | applied in `worker.NeedsApproval`, which both `Submit` and the `Do` command lane consult | §15.2 puts `system.reboot` and every other destructive verb on `Do`, so a gate that only runs at `Submit` protected nothing in the mapping it was written for. `Do` has no task row to block and nobody to ask, so the honest answer is a refusal at the worker (`BLOCKED`, with a hint naming the approval lane). |
| §14 gate | an unrecognised `risk` or `side_effect` fell through as "not gated" | either axis, unrecognised, is gated | Both are free-form strings on the wire, so a peer on a newer build or a typo in an adapter is how an unknown value actually arrives — and the rung most likely to be added later is a dangerous one. Fail-closed is the whole point of §14; as built, the classification this build could not read was the one that ran unsupervised. |
| §4 API | `fabric.Approve` and `fabric.Resume` were two names for one function | `Resume` only | One verb, one name (Invariant VII). `Approve` read as if it were §14's own answer while `Resume` also releases a `blocked` non-idempotent retry (§5.3) — the same edge for two different reasons, and two names invited a caller to believe there were two edges. |
| §4 API | phase 4 added `ProvideAll` and `ReportCost`, undisclosed | both recorded here, plus `Placed` | The three §15's first adapter needs and §4's table does not list: one advert with several instances of a name published in one call (`worker.Register` replaced by name, so one `Provide` per model was not expressible), §8.5's actual reported from inside a handler, and now the placed instance's attrs read from the context. |
| §15 `Register` | `Register(f, cfg)` | `Register(ctx, f, cfg)` | The residency ticker's lifetime. An adapter that goes on polling llama-swap after its fabric is closed is a goroutine leak in every test that registers one. |
| §8 `score` | residency was 50 points and cold was flat | a cold candidate is charged up to 15 points scaled by its advertised `swap_cost_s` | §8.2 has the adapter publish what evicting costs precisely so the choice between two *cold* models is priced; scoring a 10 s reload and a 60 s one equal sends the task to the expensive one half the time. Capped below the residency term so it can never invert it — a swap avoided always beats a cheaper swap taken. |
| §18 `cmd/fabric` | `workers` only | plus `blocked`, `approve`, `reject`, `quota`, over a `-db` ledger path | §14's approval and §7's quota were reachable only from Go. A gate with no operator surface is a gate that is answered by editing the database by hand. |
| §4 `Fabric.caps` | a second map of capabilities beside the worker's, written by every `Provide` | deleted; §14's gate reads the advert, like placement does | Two registries for one fact, and they disagreed by construction: the map was keyed by name, so an adapter advertising one name per model overwrote its own entries and the gate classified `llm.generate` from whichever model registered last. |
| §14 provider disagreement | the first provider in `worker_id` order decided the classification | the strictest classification any provider claims wins (`stricter`) | Two nodes offering one capability, one of them on a build that has not classified itself, decided whether a destructive verb needs a human by which worker id sorted first. A disagreement about danger is not a tie to break arbitrarily. |
| §10 `proto/` | three files (`envelope`, `task`, `worker`) | four: phase 4 added `llm.proto` (`GenerateRequest`/`GenerateReply`/`Usage`) and re-recorded `proto/frozen.binpb` in the same commit | Recorded because it happened without a §21 row. The re-freeze is the part worth naming: `buf breaking --against frozen.binpb` can only fail against a baseline older than the change, so re-recording it in the commit that moves the wire is the guard checking the work against itself. This round does not repeat it — the new `Assign` field passes `buf breaking` against the *unchanged* baseline. |
| §7 admission cadence | "every 500 ms" | every 5 s (`sched.CycleEvery`), unchanged since phase 1 and never disclosed | The number an `ADMISSION_REJECTED` now hands back as `retry_after`, so it is no longer only an internal cadence — a caller loops on it. 500 ms of admission for a fabric whose leases are 30 s and whose swaps are 40-60 s is ten cycles per lease renewal; the cost of the slower tick is that a freed quota is noticed up to 5 s late, which is inside row 4's own 10 s. |
| §7 `Hold` | rewrote `error_json` on every cycle a task stayed held | rewrites only when the code *or the message* changed | The per-cycle write storm the code-only predicate was written to stop, reintroduced by the two admission refusals sharing one code: an operator raising `max_running` against a stale message that now says "quota" has been told the wrong knob to turn, so the message has to move with the blocker without the row being rewritten every 5 s. |
| §15.1 llama-swap config parse | assumed two-space indentation | learns each section's indent from its first indented line | llama-swap reads a four-space config happily; this parser found no models in one, and an adapter with no models refuses to register at all. A hostile failure for a file the proxy itself accepts. |
| §17 row 4 | one row naming `comfy`, a metered adapter and ltx-video | split into **4a** (shipped: queues, quota, budget, approvals, `llamaswap`) and **4b** (`comfy`, a metered adapter, ltx-video) | Same split as rows 2 and 3, for the same reason: neither `comfy` nor a metered adapter exists, and a criterion that names work nobody did cannot fail. |

### 2026-09-02 — phase 4 round 2 (review fixes)

Same stage, second pass: everything here was forced by a review finding against the round-1 code, or was already in the tree and undisclosed. No `.proto` file, `frozen.binpb` or fingerprint moved.

| § | Was | Now | Why |
|---|---|---|---|
| §7 quota | the queue's ceiling was compared against the whole cell's reservation map | compared **per key**, over only the keys the quota names | `res.Fits` reads a key missing from `have` as a ceiling of 0 — deliberately, so an undeclared exclusive unit is never silently available — but a quota is the opposite question. §7's "`quota_json` NULL = unbounded" is the same reasoning applied per key: under the whole-map check, one reserved `cpu_milli` anywhere in the cell overdrew a `vram_bytes`-only quota and made every later admission into that queue impossible forever. |
| §7 quota | fleet-wide reservations compared against one queue's quota, presented as correct | still fleet-wide, marked as a ceiling in `sched/admit.go` and pinned by a test that names the upgrade | Right across queues on one node (round 1's reason: one card, several queues) and wrong across nodes — work leased on depths-mac charges omen's card, so a two-node fleet leaves capacity unused. Nothing at admission knows which node a task will be placed on; the fix is `Reserved()` grouped by node, compared against the candidate's, and it wants the day a second GPU node advertises. |
| §7 head-of-line charge | the held head's `requires` was charged for the rest of that queue's pass | charged against a `used` shared by every queue in the cycle, in `Queues()` order | Round 1 stated the rule; the pass was still per queue, so the small tasks that overtook the 20 GiB head simply did it from the next queue. Marked as a ceiling: a held head only holds back the queues *after* it in that order, and the day the order decides who starves, admission gets its own §7 stride pass. |
| §8 RESERVE | the reservation was the task's `requires_json` | `max(task.requires, chosen capability's requires)`, per key (`res.Max`) | §8.2 has the adapter advertise what a model needs precisely so the caller does not have to know. A submit that asks for 8 GiB and is scored onto a 20 GiB instance booked 8 — so Invariant XI's one arbiter loaded weights nobody accounted for, and the next placement filled the card from a ledger that said it was free. The scored instance is what will actually run. |
| §8 `CapOf` | among instances of one name, residency won and the rest kept config order | residency still wins; among cold ones the cheapest `swap_cost_s` wins | Round 1 priced the cold reload in `score`, which ranks *workers*. The instance chosen on the winning worker was still the first one the adapter happened to publish, so on the one node that has two models the price §8.2 publishes was never read. |
| §5.3 / §6 | a worker that aborted its own attempt past `lease_until` reported the handler's error | it reports `LEASE_LOST`, and that outcome wins over the handler's error | The abort *is* the handler's error — `ctx.Err()`, an http client's "context canceled" — and reporting that under a fence the coordinator still considers valid wrote `CANCELLED`, which is not retryable, onto a task §5.3 would have sent back to the queue. Round 3 of phase 1 gave the worker the local deadline; this is the half of it that reaches the ledger. |
| §5.3 COMPLETE | a `Complete` carrying an error finalized or retried the task | a `Complete` whose error is `LEASE_LOST` is answered `LEASE_LOST` and leaves the row alone | A worker saying that is saying it has nothing to report: its own clock passed a deadline the coordinator's has not reached yet. Applying the three-way rule to it lets the worker overrule the reaper about a lease the coordinator still holds. The reaper reaches the same row on its own clock and applies §5.3 there. |
| §14 step 2 | `RESUMED` under `dedupe_key: "approval:<id>"` | `"approval:<id>:<attempt>"`, matching the request key one line above it | A task can be blocked more than once — the reaper parks every interrupted non-idempotent attempt (§5.3) — so an id-only key made the second human decision on the same task a silent no-op against `ON CONFLICT DO NOTHING`. The answer has to be scoped like the question. Same for `Reject`'s `reject:` key. |
| §14 step 2 | approve sets `eligible` | sets `eligible`, or `pending` when the task has never been leased (`lease_epoch = 0`) | Recorded because it is in the code and reads as a deviation. A task blocked at submission has not been admitted, so `eligible` would skip §7 entirely — the approved task would bypass `max_running`, the quota and the budget. |
| §14 | `fabric.RequireApproval(ctx, reason)` blocks from inside a handler | not implemented; the gate is applied before dispatch, from the advert (round 1's `worker.NeedsApproval`) | Disclosed, not fixed. The handler-side call needs a worker→coordinator request lane that does not exist: §10 has no message for "block this task and release my reservation", and the worker cannot write the ledger. The static gate covers §15.2's destructive verbs; the dynamic one (§14's `dynamicRisk` for `tool.bash`) arrives with the lane. |
| §14 gate | round 1: "either axis, unrecognised, is gated" | unrecognised is gated; **absent** is not, on both axes | The asymmetry is deliberate and was undisclosed. An unknown value is a peer or a typo the vocabulary does not cover; an empty one is an adapter that has not classified itself, which is most of them — gating those puts every task in the fabric behind a human. Marked in `worker/worker.go`; flip it when §15's adapter table is complete enough that a missing classification is a bug. |
| §15 `llamaswap` reply | `GenerateReply.model` echoed llama.cpp's `model` field | the alias placement chose | llama.cpp answers with the GGUF path it loaded (`/models/Bonsai-27B-Q4_K_M.gguf`), which is not the name any other part of the fabric uses: the capability attrs, the `Assign.cap_attrs` and the config's group key are all the alias. A caller comparing the reply against what it asked for saw a mismatch on every successful call. |
| §15.1 config parse | the parser read a `vram:` key per model into `Model.VRAM` | removed; the advertised requirement comes from the group's own `reserve` | llama-swap's config has no `vram` key. The parser invented one, so the number it read was whatever an operator had been told to write in a comment — and it fed `Capability.requires`, which is what the ledger books. Inventing config for the arbiter that already knows (Invariant XI) is the opposite of reading it. |
| §18 `cmd/fabric-worker` | "loads adapters from a YAML list" | `-adapters` (a comma-separated registry lookup) and `-resources` (`vram_bytes=24GiB,…`), on `fabric.Open` with no `Store` | A YAML file for two names is a config system for a value that fits in a flag. `-resources` exists because capacity a node does not declare is capacity placement cannot use — §8's filter reads a missing key as zero, so a GPU node with no `vram_bytes` is refused every `llm.generate` it exists to serve, and nothing here probes the card (that is cgo or `nvidia-smi`). Binary units only: 24GB answered as 24GiB books 1.6 GiB that does not exist. |
| §18 layout | the tree ends at `internal/telemetry/` | plus `examples/dayone/` | §15.1's day-one example is 40 lines of the blueprint's own prose; keeping it compiling is how that section stays true. It is outside the listed layout and is not imported by anything. |

### 2026-09-02 — phase 4 round 3 (review fixes)

Third pass over the same stage. Nothing here changes the wire: `llm.proto` gains a comment only, so `frozen.binpb` and every fingerprint stand.

| § | Was | Now | Why |
|---|---|---|---|
| §7 quota | enforced at admission only, against the task's own `requires_json` | also enforced inside placement, per candidate *instance*, against what LEASE will actually book (`res.Max(requires, instance.requires)`) | Round 2 made the reservation the scored instance's and left admission comparing the estimate. For the adverts §8.2 publishes — one name, N models, different `vram_bytes` — those are routinely different numbers, so two 4 GiB submits reserved 40 GiB against a 24 GiB quota with no `ADMISSION_REJECTED` anywhere: §17 row 4a's headline criterion unreachable through the front door, and `fabric.Needs(Resources{})` walked in through it. The alternative was freezing `requires` at Submit as the worst case over matching instances, which cannot work: `t.Requires` is also the *floor* fed into `res.Max`, so a worst-case freeze makes every instance book the maximum and undoes the per-instance sizing. Admission stays the cheap pre-filter; placement is the fence, because placement is the only place the booked number is known. |
| §8 `CapOf` | chose the instance (resident, then cheapest swap), and the caller then asked whether it fits | takes the caller's feasibility test as a predicate and applies it *before* the preference | The filter is per instance — free capacity, the queue's quota, the request fingerprint — so choosing first threw the whole worker away whenever the preferred instance was the one with no room. On omen the resident model is usually the biggest, which makes that the normal case: the task stayed `eligible` with `error_json` NULL and nothing anywhere said why. |
| §8.1 cold penalty | an instance with no `swap_cost_s` was charged nothing | charged 60 s, the section's own upper bound, in both `score` and `CapOf` | "Nobody told us" is not the claim "free". Reading it as zero made the advert carrying the least information win every cold contest; llama-swap prices 4 of 7 models on this machine, so the three silent ones beat an honestly declared 10 s reload. Same for a value that will not parse. |
| §7 head-of-line charge | round 2: charged into a `used` shared by every queue, once per refused task | charged once, into a map local to that queue's pass | Two bugs in one line. Per *task* meant the phantom was N × requires for a backlog of N — and since the backlog is recomputed from the table every cycle, it never drained. Shared across queues meant a queue that admitted nothing spent another queue's ceiling: a second queue with its own quota and a free GPU sat at `ADMISSION_REJECTED` forever. The rule §7 wanted is one head, holding its own queue's place. |
| §14 provider disagreement | round 1's `stricter()` returned the strictest *capability*, so the whole advert used for dispatch came from whichever provider was most cautious | the gate is computed as a fleet-wide OR over every provider's two axes; the capability returned is the first provider's, untouched | The two are different questions. `stricter` swapped `requires`, `cost` and `timeout` along with the risk axes, so one node classifying itself as dangerous silently re-priced the capability for everyone. The gate still fails closed across providers, which is the part §14 asked for. |
| §4 Deadline | `ExpireDeadlines` swept `pending` and `eligible` | also `blocked` | A human who did not answer inside the deadline is exactly the case a deadline exists for. As built, an approval-gated task sat in the operator's queue forever asking for a decision about work whose answer was already too late, and its caller's `Await` never returned. Nothing is refunded — a blocked task holds no reservation. |
| §13.1 / §4 `Watch` | in-process `Watch` subscribers woke only on writes made by this process | the cycle also wakes them (`store.Wake`) | `fabric approve -db …` is a second process writing the same SQLite file, and §18 ships it. The row changed, the coordinator picked it up on its next cycle, and every in-process waiter still blocked until something else happened to write. One wake per cycle is the cheap version of the notify the ledger has no cross-process channel for. |
| §15.2 Command lane | the `BLOCKED` refusal told the operator to use `Submit` instead | it names the missing lane: §10 has no worker→coordinator block message, so a gated verb runs on neither lane in v0 | §15.2 puts every destructive verb on the Command lane precisely because Invariant XII forbids retrying them, and `Submit` retries. Sending an operator there to get `system.reboot` past the gate was advice against the invariant the refusal exists to serve. |
| §14 / §18 approvals surface | §14 step 2 is `POST /tasks/<id>/approve`; §18 lists an HTTP server in `cmd/fabricd` | not built; approvals are answered by `fabric approve\|reject -db <ledger>` against the SQLite file | Disclosed, not fixed. The CLI is the whole operator surface phase 4 needs and it writes the same rows through the same `store` calls the handler would. An HTTP server also needs auth, a listen address and a §14 identity for the approver — none of which §14 specifies — so building it now is inventing three things to serve a verb one flag already covers. It arrives with the phase that has a second consumer for it. |
| §15.1 config parse | `-m` and `-c` only | also `--model` and `--ctx-size` | llama.cpp takes both spellings and llama-swap execs the command verbatim, so a config written the long way is a working config. It failed quietly in the worse direction too: with `--ctx-size`, `Ctx` read 0 and the reservation was the weights file alone — the adapter that exists to keep the ledger honest under-booking the KV half. This machine uses short forms everywhere, so nothing local would have caught it. |
| §8.2 residency probe | a failed `GET /running` left the last good `loaded` snapshot standing forever | three consecutive failures drop it to "nothing is known to be resident" | `loaded` is +50 in §8's score, so a stale `true` does not merely age: it aims every `llm.generate` on the fabric at a server that is not answering, for as long as the worker itself keeps heartbeating. Three probes is 15 s — the same window §6 gives an advert — so a llama-swap restart does not cost the fleet its residency scores. |
| §10 `GenerateRequest.model` | documented as naming the instance to run | documented as an assertion, with the Task lane's selector named: `fabric.Attr("model", …)` | Comment only, no wire change. On the Task lane placement chooses and reserves before the handler runs, so the body field cannot select — a submit that set it and nothing else got a non-retryable `SCHEMA_MISMATCH` from the very check that keeps the reservation honest. §15.1's example now shows the attr. |

### 2026-09-02 — stage R1 (two real nodes)

§17 row 2b, run against omen (RTX 3090 behind llama-swap) and depths-mac (M3 Ultra behind mlx) over Tailscale. No `.proto` changed, so `frozen.binpb` and every fingerprint stand and nothing was re-frozen.

| § | Was | Now | Why |
|---|---|---|---|
| §15 adapter table | `mlx` and `llama-app` are two rows | one `adapters/openai`, pointed at a base URL with a `server` name | Both rows are the same two HTTP calls — `GET /v1/models`, `POST /v1/chat/completions` — against the same schema; a package each would be one `Register` copied twice and a second place for the retry and usage handling to drift. `-openai.base` + `-openai.server` is the whole difference, and `vllm` (a third row in spirit) needs no code at all. The adapter is for servers that hold every model they list; a lazily-loading server needs a residency probe first, which is llamaswap's job and is written into the package doc. |
| §18 package layout | `cmd/`, `bus/`, `worker/`, `sched/`, `store/`, `adapters/` | plus a top-level `live/`, every file `//go:build live` | The tests that make row 2 a real row cannot run in a package's own directory: they build cross-compiled binaries, scp them to another machine and hold port 4222. Keeping them behind a tag and outside the packages they exercise means `go test ./...` stays hermetic and `go test -tags live ./live/...` is the only thing that ever touches the fleet. |
| §6 advert on depths-mac | every `llm.generate` declares `vram_bytes` | the mlx node declares none (`-openai.vram` unset) | Unified memory: the M3 Ultra's GPU pool *is* its system memory, and mlx has already spent the weights before fabric connects. There is no second pool to double-book, so an invented number would only make §8's filter refuse work the machine can run. The consequence is disclosed rather than hidden: that node has no VRAM ceiling in the ledger, so §7's per-queue quota is the only thing bounding concurrent generations on it. A discrete-GPU server behind the same adapter sets the flag and gets the filter back. |
| §17 row 2b "per-node tok/s in the trace" | from the OTel trace | from the ledger — `completion_tokens` from each reply against the `STARTED`→`COMPLETED` span of the winning epoch, printed per node | The number §17 wants is the number; the transport for it is not the criterion. The ledger already records both halves under the epoch that actually committed, which makes the measurement immune to the double-count a trace of a re-placed task would show. The OTel half of the row is deferred, not met: there is no collector on either host and standing one up buys nothing this stage can assert on. |
| §9.3 example address | omen's LAN address would do | the tests dial the tailnet address (`100.108.6.13`), and the reason is written down | Not a preference. macOS 15+ gates local-network access *per executable*: a worker scp'd in and started over `ssh` has nobody to grant it, so every dial to a `10.0.0.0/24` peer fails `EHOSTUNREACH` while `/usr/bin/nc` from the same shell connects. Tailscale traffic is not "local network" and is not gated — which is also §9.4's v0 trust boundary. Any future two-host stage involving a Mac hits this on its first run. |
| §7 queue for the live batches | `batch`, the default | `agents` | Arithmetic, not taste: `batch` caps `max_running` at 2, which serialises a two-node fleet through one attempt per node and makes the measured tok/s a fact about §7's table. `agents` allows 8, two nodes' worth of the workers' default concurrency. |

### 2026-09-02 — stage R1 round 2 (review fixes)

Second pass over the same stage. No `.proto` file moved, so `frozen.binpb` and every fingerprint stand and nothing was re-frozen; `tasks.trace_json` was already in `store/schema.sql` and had never been written.

| § | Was | Now | Why |
|---|---|---|---|
| §10 trace propagation | specified (`map<string,string> trace = 7`, a composite `TraceContext`+`Baggage` propagator) and unimplemented — nothing populated or read `Envelope.trace` | `internal/telemetry` (§18's own name) injects the caller's carrier at `Submit`, `Do` and the object lane, `store` persists it in `tasks.trace_json`, placement copies it onto `Assign.task`, and the worker extracts it before the handler runs | Row 2b's scope column names the propagator, so the row could not be met by annotating its criterion. The gap that mattered is the ledger: `Submit` and the handler are a placement cycle and a network hop apart, so without the column the worker's work is a *new* trace — which looks complete and cannot be joined to the queue time it is supposed to explain. New dependency `go.opentelemetry.io/otel` (on the brief's allowed list). |
| §10 spans | "`tracer.Start(ctx, "fabric."+kind)` per handler" | carrier only; no `TracerProvider`, no exporter, no spans | Marked `// ponytail:` in `internal/telemetry`. Without a collector a span is a no-op object allocated per call; the propagation is the half that cannot be added later, because it is what makes every span started after a collector exists a child of the submitter's rather than a root. |
| §17 row 2b OTel half | "deferred, not met" (round 1) | propagation met and unit-tested end to end through a real fabric (`trace_test.go`); the *live* suite still asserts tok/s from the ledger and does not assert the trace across the link | Disclosed rather than claimed. Observing the extracted context on the far side needs the remote worker to say what it extracted, which is a log line written for a test — and the code path over Tailscale is the same proto field the in-process test already fails on when `Assign` drops it. |
| §18 shared llm wire | `adapters/llamaswap` imported `adapters/openai` for the OpenAI wire shape and Invariant XI's placed-model rule | `internal/openaiwire`, imported by both | §18's convention for code more than one package needs is `internal/`. An adapter that is also its siblings' library made obeying an invariant an import of a peer backend, and kept the wire types unexported — so `llamaswap`'s own test had redeclared `chatRequest`/`chatMessage`, a second definition of the shape the sharing existed to remove. `refreshEvery`/`probeGiveUp` stay duplicated on purpose, now said so in a comment: they are each backend's policy, and what they probe differs. |
| §15 / §18 `cmd/fabric-worker` | `-adapters` accepted any registry names in any combination | the registry declares the capabilities each adapter serves, and two adapters claiming one name is a startup error | `worker.RegisterAll` replaces *every* capability of a name and the shared handler, so `-adapters llamaswap,openai` did not compose the two backends: the second erased the first's models and took its handler, and because both re-publish on their own 5 s tickers the advert and the handler flapped between the backends. One worker serves one backend per capability; the refusal names both adapters. |
| §18 `-openai.vram` | round 1 changed it from raw bytes to `-resources`' suffix parser, untested, and it could be set alone | pinned by a table row, and `run()` refuses `-openai.vram` without a `vram_bytes` in `-resources` | Same class as `24GB` read as `24GiB`: a flag that silently means something else. The startup check is the other half — a capability that requires VRAM on a node that declares none is a node §8's filter refuses every task on, which looks exactly like a fabric that lost the worker. |
| §8.2 residency republish | a failed `ProvideAll` on the give-up tick was logged and dropped, and no later tick reported a change | both adapters retry the publish until it succeeds | The one-shot lost the whole point of round 1's ticker: a bus hiccup at exactly that tick left `loaded=true` on the wire for a dead server until the model list happened to move, and `loaded` is +50. |
| §8.2 model list | `adapters/openai` compared the list in the server's order | sorted before the comparison | `slices.Equal` is order-sensitive and several OpenAI-compatible servers build `/v1/models` by ranging a map, which republishes the entire advert every 5 s for a set that never moved. |
| §8 assign refusals | an `ADMISSION_REJECTED` from a saturated worker logged at Info | Debug for that code, Info for every other refusal | The coordinator's view of a worker's ledger is one dispatch old, so the refusal is the designed race and there is about one per task in a batch — 113 lines for 100 tasks in the round-1 live run, drowning the refusals that mean something. |
| §17 row 1 live ceiling | the live crash test bounded the reap at `LeaseTTL + 2*CycleEvery` (40 s) | 35 s, row 1's own number | The one test that exercises the rule against real hardware was the looser of the two: a coordinator that regressed to 38 s passed live while violating the written criterion `sched/redteam_test.go` enforces on an injected clock. |
| §17 row 2a residency, live | every live submit carried `Attr("model", …)`, so §8's filter left exactly one candidate and the residency preference contributed nothing | the placement batch also submits 10 tasks with no constraint and asserts each reply names the model its node advertised `loaded=true` | "≥ 90 % of tasks whose model is resident land on the resident node" is a statement about preference among candidates. With one candidate per task, deleting §8.1's +50 or `CapOf`'s residency early-return left the live suite green while really sending work to a cold model and paying a 40-60 s weight swap. |

### 2026-09-02 — stage R1 round 3 (review fixes)

Third pass over the same stage. No `.proto` file moved, so `frozen.binpb` and every fingerprint stand and nothing was re-frozen.

| § | Was | Now | Why |
|---|---|---|---|
| §6 advert cadence | `fabric.Open` passed `worker.RenewEvery` (10 s) as the worker's single `Interval`, which drives both the advert and the lease renewal | `worker.HeartbeatEvery` (5 s) | §6's bucket has a 15 s TTL. Announcing every 10 s survives no lost announce at all: one reconnect backoff and a live, working node is out of placement until its next tick, which reads from outside exactly like the node dying. `HeartbeatEvery` had been declared since phase 0 and referenced by nothing but its own const block — the two constants existed, and the wrong one was wired. The price is renewing a 30 s lease twice as often as it needs, one batched request per worker per tick. |
| §17 row 1 live floor | the live crash test's reap floor was `LeaseTTL - RenewEvery` (20 s) | `LeaseTTL - HeartbeatEvery` (25 s) | Consequence of the row above: renewals land every 5 s, so a lease renewed at most one tick before a kill is guaranteed 25 s. The old floor accepted a reap 5 s inside the window a live worker is promised — the window whose whole purpose is that the coordinator cannot steal an attempt from a worker that is merely slow. |
| §6 drop-out, live | the crash test bounded only the ceiling (`WorkerDeadAfter + 1 s`) | also the floor, `WorkerDeadAfter - HeartbeatEvery` | A ceiling-only check calls a coordinator that drops workers too eagerly a *fast* fabric. The 15 s window exists so a wifi hiccup or a GC pause does not cost a live node its place; dropping before 10 s means the window is not being honoured. |
| §8 dead candidate, live | asserted with `assignedAfter`, which counts `ASSIGNED` ledger events | also asserts on the coordinator's own log, through a recording `slog.Handler` | `ASSIGNED` is written when the assignment is acked, so a coordinator that went on *choosing* a killed worker every cycle leaves the ledger untouched: the assign fails, the task goes back, and the count is zero while the fleet burns a placement pass per cycle on a machine that is not there. `sched` logs each failed or refused assign with the worker it picked, and that is the only witness. Slack is one `CycleEvery`, which is longer than the budget a single pass gets. |
| §17 row 2a, live | the unconstrained batch asserted "each task ran its node's resident model" | also asserts both nodes won at least one of them | The per-task loop passes vacuously for a node that received nothing, so a fabric where §8 had stopped considering one of the two workers entirely was green on a claim about *choosing* between them. |
| §17 row 2b "per-node tok/s" | the live suite printed two rates and named `tok/s_node` (tokens over the node's wall window) as row 2b's figure | `tok/s_stream` (tokens over the summed `STARTED`→`COMPLETED` spans) is row 2b's figure; `tok/s_node` is labelled a throughput diagnostic | The 2026-09-02 row above already defines the criterion as "`completion_tokens` against the `STARTED`→`COMPLETED` span of the winning epoch". `tok/s_node` moves with the node's concurrency and with how the queue fed it, so reporting it as the criterion makes a hardware number into a fact about §7's `max_running`. |
| live preflight | `depths-mac` got `MustIdle`; omen got only the port-4222 check | omen gets the same `pgrep` precondition | A worker left by a previous run keeps its connection to a coordinator that is gone, so 4222 is free while the stale process is still subscribed for node `omen` in the same cell — two omen workers, and the placement split the suite measures means nothing. |
| live `LEASE_EXPIRED` measurement | `min(ts)` over the whole in-flight batch | `min(ts)` at or after the kill | The measurement is "how long after this kill". An expiry that predated the kill dated the reap earlier than the kill itself, which the floor check then reported as a coordinator stealing attempts from live workers. |
| live timeouts | the two cross-compiles were unbounded and left out of `drainBudget`'s arithmetic | `buildTimeout` (2 min each), and the sum recomputed with the builds, the scp and the ssh calls in it; `drainBudget` 4 min → 3 min | A `go test` timeout is a panic: `t.Cleanup` does not run and both hosts are left with a worker on them, which is the one thing the brief forbids. Every step that can block now carries a ceiling and the declared worst case is ~22 min against `-timeout 25m`. |
| §15 `-openai.vram` startup check | refused only when `-resources` declared no `vram_bytes` at all | refuses whenever the per-call reservation exceeds the declared total, naming both numbers | §8's filter is `Fits(total-reserved, need)`, so it refuses *every* task whenever `need > total`. A missing `vram_bytes` was the loudest case of that; `-openai.vram 16GiB -resources vram_bytes=8GiB` produced the identical symptom — a worker that comes up healthy, heartbeats, advertises and is never placed on. The check was moved into `checkVRAM` so it has a table test. |
| §18 `internal/openaiwire` | `ChatResponse` exported | unexported | Only `Chat` ever decodes one; the adapters' stubs write their replies as JSON literals. Exported it was API surface for nobody. |
| §18 dependencies | `go.mod` carried five indirect OTel entries the tidy graph does not need, and `otel`/`otel/trace` sat in the indirect block | tidied, and `make check` runs `go mod tidy -diff` | The allowed-dependency list is a rule the build should enforce, not one a reviewer re-derives. |
| round 2 disclosure | the round-2 amendment did not mention `cmd/fabricd/main_test.go` | it changed the test coordinator's renew interval from 20 ms to 200 ms | Disclosed here rather than left in a diff. Under `-race` the CAS window between two 20 ms renewals was too narrow for a `Get`→`Update` round trip, so the revision moved under every attempt for the full 15 s and the suite went red on a coordinator that was behaving correctly. 200 ms still notices a takeover in milliseconds. The round-2 report also named this file `live/host.go`; the file is `live/host_test.go`, since the `live` package has no non-test code. |
| §10 trace, Command lane | `trace_test.go` covered `Submit`→handler only | a third test covers `Do`→handler | The two carriers are written in different files by different code (`fabric.go` at `Submit`, `objects.go` at `envelope`), so neither test exercises the other's path. `Do` is the lane where a restart is hardest to notice: the caller's span is still open while the handler runs, so two traces still render as a complete-looking pair. |
| §8.2 republish retry | round 2 added the retry; nothing tested it, because `fabric.ProvideAll` against a live fabric cannot be made to fail | one iteration of each adapter's ticker is `tick(ctx, pending) bool`, and `publish` is a field a test replaces | The behaviour that matters is what happens on the tick *after* a failed publish, which a real clock cannot be asked about. Both adapters get the same test: a publish that fails on the give-up tick is retried on the next one and stops once it lands. |

### 2026-09-02 — stage R2 (heterogeneous fleet: Pi 4 + fedora-1)

Four nodes on one cell: omen (linux/amd64, llama-swap), depths-mac (darwin/arm64, mlx) over Tailscale, a Raspberry Pi 4 (linux/arm64) over the USB gadget link, and fedora-1 (linux/amd64, CPU only) over Tailscale. **`proto/fabric/v0/probe.proto` is new and `proto/frozen.binpb` was re-recorded through the Makefile in the same commit.** The change is purely additive — a new file with two new messages — so `buf breaking` passes against the *old* baseline as well, and the three fingerprints in `internal/fp/fp_test.go` are unchanged (a new file is not in any existing file's import closure).

| § | Was | Now | Why |
|---|---|---|---|
| §15 adapter table | eleven adapters, every one of them a wrapper around a running HTTP server | plus `adapters/probe` (`probe.echo`) | Every claim §17 row 2 makes about *placement* — spread, ceilings, reaping, link latency — needs a capability every node can serve, and on this fleet no model server can be. Tying the fabric's smoke test to a backend meant a node with no GPU could not be tested at all. It reserves a real `cpu_milli` core and sleeps for `sleep_ms`, which is what makes §8.3's reservation ledger observable from outside: with an instant handler no two attempts overlap, so a node that over-booked itself would look identical to one that did not. |
| §10 | three files, then `llm.proto` | plus `probe.proto` (`ProbeRequest`, `ProbeReply`) | Invariant VI: a caller must not import a node's adapter to name a message. `probe.echo` is the one capability every node in the fabric serves, so its wire belongs in `v0` with the rest. |
| §4 `Prefer` | a `CallOption` that set `CallSpec.Prefer`, which nothing read — marked `// ponytail: Prefer is not honoured on this path` | `Do` requests on `fabric.<cell>.at.<node>.cmd.<cap>` when `Prefer` is set, and every worker subscribes that subject beside its `SubjCmd`, **under the same queue group** (see the R2 round 1 row below) | §17 row 2's latency criterion is per-link, and the Command lane's queue group hands the request to whichever subscriber NATS picks — a "USB link" number that is really the Mac's. The Task lane already pins by `fabric.Attr` against an advertised attribute, and that is still the right tool there because placement has a ledger to respect; the Command lane has no placement to constrain, so the address is the only mechanism. Node before capability in the subject because capability names contain dots and node names do not. It does not put a host into capability identity (Invariant VI) for the same reason `task.assign.<worker_id>` does not: it is an address, not a name. Unreachable node ⇒ the existing `NO_WORKER`, now naming the node. |
| §7 `agents.max_running` | 8, in the live suite as in the defaults | raised to 24 by the four-node suite's own `store.SetQueue` before the coordinator opens the ledger | 8 is two nodes' worth of concurrency. On four nodes it is *below* every node's own `cpu_milli` ceiling, so "no node ran more probes at once than it advertised" would have been true of a fabric that enforced nothing, and the Pi could never be filled to the four concurrent probes the unplug criterion needs. `SetQueue` is §7's own API and `seedQueues` is `DO NOTHING`, so the widened row survives the coordinator's open; the default table is untouched. |
| §17 row 2 live suite | `live/two_node_test.go`'s `outcome` decoded a `GenerateReply` inline | split into `history` (the part of a task's story that is the same whatever ran it) + `outcome` (`history` plus the llm reply) | The four-node suite checks exactly-once over `probe.echo`, whose reply is not a `GenerateReply`. A second copy of the journal walk would have been a second definition of what "exactly once" means in the ledger, free to drift from the first. |
| live `Host.Start` | `cd ~/fabric && nohup ./worker … & echo $! > worker.pid` | the background job is braced so only the worker is backgrounded: `cd ~/fabric && { nohup ./worker … & echo $! > worker.pid; }` | `&` binds looser than `&&`, so the whole `cd && nohup` list was backgrounded — and a shell cannot `exec` a two-command list, so it forked one that lived as long as the worker and still held the stdout and stderr `ssh` gave it. `ssh` then waited for an EOF that would not come until the worker exited, and the call died at `sshTimeout` with the worker already running and no pid file — a leaked worker on the host, which is the one thing the brief forbids. macOS's shell happens to `exec` through the list and the Pi's bash does not, so two nodes' worth of green runs never showed it. Found on the Pi's first start. |

Measured on this fleet (four-node suite, `-race`, one run): 200 `probe.echo` at `sleep_ms 200` drained in 31.3 s, split depths-mac 57 / fedora-1 57 / omen 51 / pi 35, peak concurrent per node 7 / 7 / 6 / 4 against advertised ceilings of 28 / 8 / 16 / **4** — the Pi is the only node the ledger actually bound. What that measurement falsifies is resource accounting end to end (the coordinator deriving free capacity from `reserved_json`, §8, *and* the worker re-checking `Fits` at Assign, §8.3); either half alone holds the bound, and the two are isolated by `worker/ledger_test.go` and `TestMaxConcurrencyIsEnforcedByTheWorkerNotJustAdvertised`. 20 unconstrained `llm.generate` split omen 10 / depths-mac 10 and neither CPU node was offered one. The Pi advertising no `vram_bytes` total at all is §21's Frac = 1 rule against real hardware, and it is exercised by the *spread* batch, not by this one: `probe.echo` makes the Pi a scored candidate, whereas a node that does not advertise `llm.generate` is dropped in the filter step and never scored (corrected in R2 round 1). `kill -9` on the Pi holding 4 probes: first lease reaped 29.7 s later, all four completed on other nodes, one `COMPLETED` each. Pinned `Do[probe.echo]` round trip, 50 calls each: **pi p50 0.3 ms / p95 1.6 ms** over the USB link, **fedora-1 p50 3.4 ms / p95 7.0 ms** over Tailscale — an order of magnitude, which is why the pin had to be real.

### 2026-09-02 — stage R2 round 1 (review fixes)

| § | Was | Now | Why |
|---|---|---|---|
| §4 `Prefer` / §9.2 | every worker subscribed `fabric.<cell>.at.<node>.cmd.<cap>` with **no** queue group, on the reasoning that "a group would mean a second worker for the same node could answer for it" | the pinned subject carries the same queue group `<capability>` as `SubjCmd` | The reasoning was inverted. On NATS an empty group is a plain subscription: *every* subscriber runs the handler and `Request` keeps the first reply and drops the rest. Two workers on one node is a supported shape — §21 (R1 round 2) makes `-adapters llamaswap,openai` a startup error, so a node serving two backends runs two processes and `probe` composes into both — so one pinned `Do` ran the handler twice. §4 calls `Do` at-most-once and Invariant XII says a Command to a device is never auto-retried; `Prefer` exists for §15.2's `display.*` / `system.reboot` lane, where the duplicate is a second reboot. The subject already names one machine, so the group can only collapse same-node duplicates; the pin is unchanged. Covered by `TestAPinnedCommandRunsOnceWhenTwoWorkersShareTheNode` on the embedded NATS server — `bus/inproc`'s `Request` hands a request to exactly one subscriber whatever the queue group, so no in-process test could have failed on it. |
| §9.2 subject table | listed only `fabric.home.cmd.<capability>` for the Command lane | plus the `at.<node>` row; §9.4's worker permissions now name both command subjects | §9.2 is the canonical subject map and phase 8's nkey work enumerates from it. A worker granted exactly §9.4's old set could not subscribe the pin subject, and `Prefer` would degrade to `NO_WORKER` — indistinguishable from a dead node. |
| §6 / `cmd/fabric-worker` | `-node` was whatever the operator typed, defaulting to `os.Hostname` | a startup error if it contains `.`, `*`, `>` or whitespace | `bus.SubjCmdAt` builds its subject by concatenation and reasons from "a node name is one token". A dot silently adds a subject token; `*` or `>` subscribes a wildcard that answers every *other* node's pinned `Do`, which is precisely what the pin prevents and would fail silently. One guard on the only path that mints a node name. |
| §15 adapter table | `probe` beside an inline `echo` capability in `cmd/fabric-worker`, which was also the `-adapters` default | `echo` deleted; `-adapters` defaults to `probe` | `probe.echo` is a strict superset — a real `cpu_milli` reservation instead of a token 100, held for `sleep_ms`, naming the node that ran it, classified `read_only`/idempotent, with a frozen wire in `proto/fabric/v0`. After R2 nothing referenced `echo` but its own registry entry, the flag default and one table row, so "the capability every node serves" had two spellings and the default pointed at the weaker one. `probe.echo` with `sleep_ms 0` is the backend-free, instant case. |
| `adapters/probe` | advertised `attrs{node, arch}` | advertises `attrs{node}` only; `arch` stays on `ProbeReply`, where it is read | Nothing filters or scores on `arch`, so on the advert it rode every worker's 5 s heartbeat to be read nowhere. The live suite now asserts it from the reply instead — per-node, against the machine each node is — which is the cheapest proof the batch crossed a machine boundary at all: four processes on omen with `-node pi` would otherwise give an identical split, identical ceilings and an identical reap. |
| §17 row 2 live suite | `drainBudget`'s comment held the cleanup guarantee as arithmetic: every declared ceiling in the file summed by hand against `-timeout 25m`, totalling ~22 min | one `until(t, budget)` helper clamps every declared ceiling against `t.Deadline()`, keeping `cleanupMargin` (4 min) back for the cleanups | A go-test timeout is a panic in the test binary and `t.Cleanup` does NOT run, so a wait that outlives it leaves a `fabric-worker` on depths-mac, the Pi, fedora-1 and omen — the one thing the brief forbids. The hand-sum went stale the moment `TestFourNodes` was added in front of it: three more cross-compiles, three more `scp`s, four more advert waits, two more drains and 100 pinned `Do` calls at a 10 s ceiling each put the package's declared worst case past 45 min while the comment still said 22. Clamping needs nothing kept in sync. `latency`'s per-call `fabric.Timeout` also dropped 10 s → 2 s, against a measured p95 under 10 ms. |
| §17 row 2 live suite | `occupancy` opened each attempt's interval at its `STARTED` event | opens it at `ASSIGNED` | §8.3's reservation is taken when the worker ACKs the Assign and released on the COMMIT/FAIL ack, so a `STARTED`-based interval is strictly *inside* the reservation it stands in for — the unsafe direction for a `held > allow` check, since a node holding five reservations with four handlers past `STARTED` reads as four and passes. The `ASSIGNED`→`STARTED` leg is a full bus round trip to depths-mac or fedora-1. An attempt that was assigned and never started now counts too: it booked its reservation. |
| §17 row 2 live suite | `spread` checked only `held[node] <= advertised`; `unplug` counted reaped attempts and only logged the number | `spread` also fails if the Pi never reached its four-probe cap; `unplug` fails if any lease was reaped off a worker other than the killed one, checks the untouched 20 for a single attempt, and checks that placement stopped choosing the dead worker | Both were one-sided. Nothing asserted any node ever pressed a ceiling, so the `<=` goes vacuous the day the fleet grows or the batch shrinks. And 20 of `unplug`'s 24 tasks were checked for nothing but a single `COMPLETED`, so a reaper that also took leases off the three live nodes — ignoring `last_heartbeat_at`, a clock skew, a renew path that stops acking under load — produced exactly the same PASS and the same reap delay. The reap check is stated as "every reaped lease came off the Pi" rather than as a count, because the Pi may hold an assigned-but-not-started probe when the kill lands. |
| §17 row 2 live suite | `awaitProbe` accepted any advert row for the node | it takes a `worker_id` that does not count, and `unplug` passes the dead process's | A killed worker's row survives `workerRetention` (60 s) and its advert still carries `probe.echo`, so the restart at the end of `unplug` — ~50 s after the kill in the measured run — was satisfied by the corpse, and `latency`'s pinned `Do` could reach a process that had not subscribed yet and fail as `NO_WORKER`. |
| §17 row 2 live suite | three copies of "the latest advert for this node" (`advertised`, `awaitProbe`, `total`), plus a `node` knob on `submitProbe` that every caller passed `""` | one `fleet.advert`; `filter` now submits 8 probes with `Attr("node", pi)` and asserts they all land there | Three readings of one column are free to disagree about which row counts. And the Task lane's node pin — the thing §21 contrasts with `Prefer` on the Command lane — had no test on hardware at all; it is one batch and it makes the advertised `node` attr load-bearing. |

### 2026-09-02 — stage R2 round 2 (review fixes)

| § | Was | Now | Why |
|---|---|---|---|
| §10 `Assign` / §5.3 | the grant travelled only as `lease_until`, an instant on the coordinator's clock, and the worker set `expires = lease_until`, `ttl = expires − now()` | `Assign.lease_ms` (field 8, additive) carries the grant as a **duration**; the worker sets `ttl = lease_ms`, `expires = now() + ttl`. `lease_until` stays: it is what §5.3's reaper compares against and what an operator reads | Both edges of a worker's deadline must be read from one clock. `expires − now()` subtracts this fleet's coordinator clock from the worker's, and the Pi here measures **4 d 15 h behind omen** (`live` now reports every host's skew): a 30 s grant landed 4.6 days out and `RenewAll` — the *only* worker-side expiry there is, `holds()` has no temporal term — could never fire. What that costs is the second half of Invariant XII: the renew round trip is exactly what a partitioned or frozen worker cannot complete, so nothing aborts and the handler runs to completion past a lease the coordinator has already re-placed. The mirror is as bad — a clock that far *ahead* gives `now > expires` on the first renew tick, `ttl <= 0` skips the renew push, and every attempt is aborted at once. No test could see it: `worker/*_test.go` injects one clock for both sides. `proto/frozen.binpb` was re-recorded through the Makefile in this commit and `internal/fp`'s `Assign` fingerprint rotated with it; `buf breaking` passes against the old baseline too. |
| §6 / §13 name guard | `cmd/fabric-worker.checkNode` refused `.`, `*`, `>` or whitespace in `-node`, and `-cell` was unchecked everywhere | `bus.CheckToken`, called by `fabric.Open` for **both** `Config.Node` and `Config.Cell` and by `cmd/fabricd` for `-cell`; a dot is legal, an *empty token* (`a.`, `.a`, `a..b`) is not | Two bugs, one guard. Refusing a dot made the `-node` default a startup error on a real node: `ssh depths-mac hostname` is `Depths-Mac-Studio.local`, and `os.Hostname` is the same call. A dot only adds a subject token, and both ends of every subject carrying these names build the identical literal by concatenation, so an extra token matches an extra token; what actually changes who is subscribed is a wildcard, whitespace, or a token NATS will not accept. And the guard sat in `cmd/` while the premise is consumed in `worker.bindCmd` via the public `fabric.Config.Node` — `cmd/fabricd`, `examples/dayone` and every embedder reached `SubjCmdAt` unguarded, so `Node: "*"` still answered other nodes' pinned `Do`. `-cell` lands in the same subjects *and* in the KV keys, and §13's cell is the isolation boundary: `-cell '*'` serves every cell's commands. |
| §18 layout | `adapters/{llamaswap,camofox,parakeet,voiceapi,vectordb,miniexa,comfy,mlx,agentd,halgw,deck}` | plus `adapters/probe`; `adapters/openai` replaces the `mlx` entry (R1 folded `mlx` and Llama.app into one OpenAI-compatible adapter) | §18 is the frozen layout a reviewer checks "is there a package outside this list" against, and two real adapters were missing from it while a package that no longer exists was still named. Every other divergence (`internal/res`, `examples/dayone`, `live/`, `cell/cell.go`) got its own row. |
| §17 row 2 live suite | `TestFourNodes` built its coordinator with no `Log:`, so `quad.assigns` was nil; `unplug` asked the *ledger* whether placement had stopped choosing the killed worker, and `filter` asked it whether the two CPU nodes were ever offered `llm.generate` | `setup4` wires the same `assignLog` R1's `setup` does, and both questions are asked of the coordinator's own placement log | Neither could ever fail. `store.Lease` writes `ASSIGNED` only inside the transaction after a successful `AssignAck` (`sched/place.go`), so a `kill -9`'ed process and a node that does not serve the capability both produce **zero** rows by construction — a coordinator burning a placement pass per cycle on a corpse is invisible to every ledger query, and the run that found this logged three `assign … err="no responders"` for the dead Pi over 8 s. `filter`'s new check is by node prefix rather than by worker id, since it never saw the process; the refusals it would catch (`SCHEMA_MISMATCH`) are logged at Info, and only `ADMISSION_REJECTED` is Debug. |
| §17 row 2 live suite | `occupancy` swept its edges once, ends-before-starts, and both the ceiling (`held > allow`) and the floor (`held >= pi cap`) were read off that number | it returns **both** bounds from the same edge list — `low` (ends first) for the ceiling, `high` (starts first) for the floor | The sweep is explicitly a bound, not a measurement: journal timestamps are milliseconds and a busy node's edges collide. The conservative tie-break is the safe one for a ceiling, and the *unsafe* one for a floor — the measured run came back at exactly 4 of 4 on the Pi, so a single coincident millisecond would have turned a healthy fleet red with a message accusing the fabric of never filling the node. |
| §17 row 2 live suite | R1's `stall` froze a worker on depths-mac only | a fifth sub-test, `freeze`, does it on **the Pi** and asserts the worker's own `lease expired` line per frozen task | The Mac's clock is in sync, so its freeze is passed either by the worker's own expiry or by the coordinator's fence refusing the late `Complete` — it cannot tell the two apart, which is why `leaseLost` accepts both. The Pi is the node that makes the property falsifiable, and the assertion is deliberately *not* the task outcome: it is the log line `RenewAll` writes before it even tries to renew, the one path that does not need the round trip a frozen worker cannot make. Its probes sleep 60 s against a 40 s freeze so the handler is still running at thaw; otherwise the finished handler races the renew tick and the abort may never be what ended the attempt. |
| §17 row 2 live suite | `runningOn`/`awaitRunningOn` (four-node) beside `runningIDs`/`awaitRunning` (two-node), ~45 lines of the same SQL and the same poll loop | one `fleet.runningIDs(t, ids, node)` and one `fleet.awaitRunning(t, ids, node, n, budget)`, where `node == ""` means anywhere | The same collapse the R2 round-1 row made for "the latest advert for this node". Two readers of "which of these is running right now" are two definitions of running, and these two already disagreed: one counted `tasks` rows, the other joined `ASSIGNED` and silently dropped a running task whose row was missing. `assignedAfter` now fatals on an empty worker list — SQLite evaluates `IN ()` as false, so it answered 0 for "nobody was assigned to nobody" and its caller passed vacuously. |
| §17 row 2 live suite | `spread` asserted each reply's `arch` and claimed it caught "four processes on omen"; `latency` asserted the reply's node but not its arch | `spread` asserts the reply's `node` against the ledger's too and fails once, up front, for a fleet node missing from `arches`; `latency` asserts the arch; the comment now says what `arch` can and cannot separate | omen and fedora-1 are both `linux/amd64` and are shipped the same binary, so `arch` separates only the two non-amd64 nodes — what puts fedora-1 on another machine is that `setup4` starts it over `ssh omen@fedora-1` and (d) measures its round trip. And a fifth node absent from `arches` would have failed 200 probes against an expectation of `""` rather than saying so once. |

The R2 measured paragraph above describes the code at `b5a2a95` (stage R2), not the tree: R2 round 1 changed what is measured (occupancy opens at `ASSIGNED`, `filter` submits 8 extra pinned probes, `latency`'s per-call timeout is 2 s). Measured on this commit, `go test -race -tags live -count=1 -timeout 25m ./live/...` — and **the `-timeout` is an input, not a kill switch**: `until()` clamps every declared ceiling against `t.Deadline()` minus a 4 min `cleanupMargin`, so the suite must be run at the 25 min the brief prescribes. 200 `probe.echo` at `sleep_ms 200` drained in **28.3 s**, split fedora-1 58 / depths-mac 56 / omen 51 / **pi 35**, peak concurrent 7 / 7 / 6 / **4** against advertised ceilings 8 / 28 / 16 / **4** — the Pi is still the only node the ledger binds, and it reached its cap. 20 unconstrained `llm.generate` split omen 10 / depths-mac 10, with neither CPU node offered one *in the coordinator's own log*. `kill -9` on the Pi holding 4 probes: first lease reaped **32.8 s** later, all four completed elsewhere, one `COMPLETED` each. Pinned `Do[probe.echo]`, 50 calls: **pi p50 0.5 ms / p95 1.7 ms** over the USB link, **fedora-1 p50 4.0 ms / p95 13.6 ms** over Tailscale. `SIGSTOP` on the Pi (measured skew **−111 h 28 m**) past a 30 s lease: both frozen attempts were expired by the worker itself and re-committed at a later epoch. The Pi advertising no `vram_bytes` total at all **exercises** §8's VRAM-pressure term against a real advert with a missing denominator — scoring a candidate whose denominator is absent must not take the pass down with it — but it does not *assert* the value: `Frac = 1` is pinned by `internal/res`'s `TestFractionOfAnUndeclaredTotalIsFullNotEmpty`, since a regression to 0 would only cost the Pi 10 score points and it would still be chosen.

### 2026-09-02 — stage R2 round 3 (review fixes)

| § | Was | Now | Why |
|---|---|---|---|
| §10 `Assign` / §5.3 | `worker.start` set the deadline only `if lease_ms > 0`, with no else | `assign` **refuses** an Assign with no `lease_ms` (`SCHEMA_MISMATCH`, retryable), and `start` dates the deadline unconditionally | The silent branch restored, byte for byte, the failure round 2 had just fixed: with the field absent `expires` stays the zero time, `RenewAll`'s `!expires.IsZero()` test can never fire, and `RenewAll` is the *only* worker-side expiry there is. Invariant XII's second half would then be off on that node with no log and no error — and `lease_until` is deliberately no longer read as a fallback, so nothing else could date the deadline. Field 8 is additive by design, so any second producer of `Assign` (an older coordinator on a mixed-version fleet, a replay tool, a test harness) reintroduces it. A worker that cannot enforce a lease must not hold one; retryable, because a differently-versioned coordinator is not that task's fault. The producer's obligation is now asserted too: `sched/place_test.go`'s stub worker checks `Assign.lease_ms == LeaseTTL` on the wire, so a coordinator that stops sending the grant fails on the sentence that describes it. |
| §6 / §13 name guard | `bus.CheckToken` was called by `fabric.Open` and `cmd/fabricd`, and covered only as a pure function in `bus/subject_test.go` | `fabric_test.go`'s `TestOpenAndProvideRefuseANameThatWouldSubscribeSomebodyElsesSubjects` drives `fabric.Open` and `fabric.Provide` with `*`, `>`, `a..b`, `a.` and `has space` on **all three** names, plus the legal `Depths-Mac-Studio.local` | Round 2 moved the guard into the public path and nothing asserted it was there: deleting the five-line loop from `fabric.Open` left `go test ./...` fully green in every package, so the exact regression the round-2 row describes could come back with zero red. The dotted-hostname case is the other half — it is what stops the guard being re-tightened into the startup error round 2 removed. |
| §4 `Provide` / §9.2 | `ProvideAll` validated only that a group's capabilities shared a `Name` | it also runs `bus.CheckToken` over that name | The capability name reaches the identical concatenation `Config.Node` does — `worker.bindCmd` builds both `bus.SubjCmd(cell, name)` and `bus.SubjCmdAt(cell, node, name)` from it — and it was the one of the three that no caller guarded. `fabric.Provide(Capability{Name: ">"})` subscribed `fabric.<cell>.cmd.>`, i.e. this worker answering *every* capability on the cell: the round-2 escape, one token over. |
| `bus.SubjCmdAt` doc | justified the layout on "a node name is one token" | says what actually makes it safe: the fixed `cmd` token between the two variable names, and both ends building the identical literal by concatenation | Round 2's `CheckToken` deliberately legalised `.` in both names, which retired the premise the comment still reasoned from. |
| §18 layout | still `adapters/{…,mlx,…}` with no `probe` and no `openai` | the list round 2's own row says it is | The round-2 row described an edit that had not been made, so the one artifact it exists to fix was still wrong. |
| `store.Watch` | logged `ERROR fabric/store: watch read … "sql: database is closed"` on every orderly `Close` with a watcher in flight | `Store.closed` is set before either pool is torn down, and the watcher returns quietly on that (or on a cancelled ctx); every other read error keeps the ERROR | A green `go test ./sched/... ./store/... .` printed that line routinely, so the loudest signal in the package fired on the happy path. Under a suite whose whole discipline is fail-loud, a recurring benign ERROR is how a real one gets skimmed past. |
| §17 row 2 live suite | `arches` could not separate omen from fedora-1 (both `linux/amd64`), and `q.cpu` was logged but never asserted | a `cpus` map beside `arches`; `spread` fails if any node's advertised `cpu_milli` is not its machine's core count | `cmd/fabric-worker` derives `cpu_milli` from `runtime.NumCPU()*1000`, so the advert already carried the per-machine discriminator for the one pair `arch` cannot separate — omen 16000 against fedora-1 8000 — and it was only being printed. An ssh alias change, a stale `~/.ssh/config` or a hand-started omen worker wearing `-node fedora-1` produced exactly the green run and exactly the split the report quoted. |
| §17 row 2 live suite | `assignLog` embedded `slog.Handler`, so `Enabled` deferred to the process handler's level (Info) | its own `Enabled` returns true; what is recorded is decided by the message prefix in `Handle` | The ledger cannot witness a placement the worker never acked, so this log is the *sole* witness for `unplug`'s "it stopped choosing the corpse" and `filter`'s "the CPU nodes were never offered llm.generate" — and its visibility was coupled to a level chosen in another package. The day a refusal branch is demoted to Debug both assertions pass on an empty slice and nothing says so. |
| §17 row 2 live suite | `unplug` bounded the *reaps* on the interrupted probes (`expired <= 1`) but never their `attempts` | `attempts == expired + 1` | §17 row 2's criterion is "re-placed exactly once", and `attempts` is not derivable from `expired`: a worker that acks and then hands the task straight back with a retryable error writes an ASSIGNED with no LEASE_EXPIRED, so a probe that cost three attempts passed. The untouched half of the same batch already had the exact check; the gap was in the one set the sub-test exists to measure. |
| `proto/fabric/v0/task.proto` | `lease_until` carried no comment while `lease_ms`'s explained it | `lease_until` says it is the coordinator's own clock, for the reaper's column and for operators, and that the worker's deadline is `lease_ms` measured locally | A field a reader takes for the deadline and that no production code reads is the next reader's wrong assumption. Comment only: `make proto` regenerated the descriptor, and `buf breaking` does not compare comments, so `frozen.binpb` was **not** re-frozen and the drift test is green against it. |

Measured on this commit, `go test -race -tags live -count=1 -timeout 25m ./live/...` — green, 454.1 s. 200 `probe.echo` at `sleep_ms 200` drained in **31.3 s**, split depths-mac 58 / fedora-1 56 / omen 51 / **pi 35**, peak concurrent 7 / 7 / 6 / **4** against advertised ceilings 28 / 8 / 16 / **4**, and every node's advertised `cpu_milli` now checked against its machine's core count (16000/28000/8000/4000). 20 unconstrained `llm.generate` split omen 11 / depths-mac 9, with neither CPU node offered one in the coordinator's own log; 8 probes pinned with `Attr("node","pi")` all landed there. `kill -9` on the Pi holding 4 probes: first lease reaped **31.6 s** later, all four completed elsewhere, one attempt each beyond the one they lost. Pinned `Do[probe.echo]`, 50 calls: **pi p50 0.3 ms / p95 2.0 ms** over the USB link, **fedora-1 p50 3.0 ms / p95 12.6 ms** over Tailscale. `SIGSTOP` on the Pi (measured skew **−111 h 28 m 34 s**) held 40 s past a 30 s lease: both frozen attempts were expired by the worker itself and re-committed at a later epoch. Two-node: 110 tasks in 74.4 s, depths-mac 56.4 tok/s node-side against omen 27.1; crash reap 33.6 s, advert aged out 14.3 s after the kill; stall lost 4 of 5 attempts to the freeze, each re-committed once.

### 2026-09-02 — phase 5 commit 1 (`C1`: the single-truth decision, in code)

§17 row 5's first commit (NORTHSTAR.md). The decision it pins: **an agentd
run's journal is its task's `task_events` ledger** — agentd's semantic events
(RUN_STARTED, LLM_CALL_COMPLETED, TOOL_CALL_*, CONFIRMATION_*) are rows in the
run task's journal, written by the lease holder through one fenced statement,
with agentd's **per-run** dedupe keys. No `.proto` in an existing file's
closure changed, so the three fingerprints in `internal/fp/fp_test.go` stand;
`agent.proto` is new and `frozen.binpb` was re-recorded through the Makefile in
the same commit (additive — `buf breaking` passes against the old baseline,
the probe.proto precedent).

| § | Was | Now | Why |
|---|---|---|---|
| §10 message list | `envelope worker task llm probe` | plus `agent.proto` (`RunRequest`/`RunReply`, the `agent.run` capability's wire) | `tasks.request_fp` is NOT NULL (schema.sql:34) and placement filters on it, so a task cannot exist without a fingerprinted request descriptor; the capability is one contract and a caller must not import an adapter package to speak to it (Invariant VI). Field set is v0-minimal; additive evolution is non-breaking. |
| §17 row 5 journal seam | agentd's own store writes `run_events` | `store.AppendRunEvent` — one fenced statement: touch the task row only as its lease holder at its current epoch, then append the event with gapless SQL-assigned seq and an idempotent dedupe key | The single-truth decision. agentd's vocabulary and per-run keys (`llm:<step>`, `tool:<step>:<id>`, `approval:<requestID>`) ride the existing `task_events` shape (open `type`, opaque `payload_json`) — no schema change — and the decision is pinned by `TestAnAgentRunsJournalIsItsTasksEventLedger`, which would fail if seq-in-SQL, the dedupe index, or the fence were deleted. |
| §14 approval keying | fabric's own decision rows are `approval:<id>:<attempt>` | agentd-run decisions are keyed by the agentd `requestID` (`approval:<requestID>`) across attempts | The human approves once under attempt N; the resume that consumes the decision runs under N+1. Scoping the key to the attempt would make the second epoch's re-delivery a second row and the run would ask the human again. Pinned in C1's test (decision re-delivered at epoch 2 dedupes to one row). |
| §17 row 5 run semantics | (not yet written) | `agent.run` is declared idempotent so REAP re-places and resumes; a *specific* interrupted non-idempotent tool parks the run in blocked as agentd's own decision, not fabric's task-level auto-block | Run-level resume is safe by journal dedupe (step-level exactly-once); fabric's `INTERRUPTED_NON_IDEMPOTENT` auto-block stays for other capabilities. (Recorded at C1; enforced from C4.) |
| §17 row 5 environment fact | (not yet written) | a run resumed on node B runs against B's `WorkspaceRoot` (journaled at RUN_STARTED, immutable) | Multi-node agentd presumes the workspace is shared/replicated (or tools tolerate absence); flagged here so it is a decision, not a discovery. |

Keyed by the dossier `.phase5-recon/03-gate-and-single-truth.md`; commits C2-C7
(agentd importable + store interface, ledger-backed adapter with agentd's four
resume/approval tests unchanged, fence/reap/approval semantics, `/runs` on the
ledger, the two-node live gate, snapshot fast path) follow from here.

### 2026-09-02 — owner: two steals from Cua Fleet (trycua/cua, Cyclops backend)

Owner decision after reviewing [trycua/cua](https://github.com/trycua/cua) (the
`@trycua` TTL-cleanup announcement, 2026-09-02): two of its ideas earn a row
here; the rest of Cua is a different product (Kubernetes sandbox provisioning
for computer-use agents — pools of VMs + Keycloak/OPA, Terraform provider) and
is NOT a model change. These two land as additive rows on existing sections;
nothing in §0–§20's frozen core is replaced.

| § | Was | Now | Why |
|---|---|---|---|
| §14 / §17 row 8 (auth, later) | bus auth = per-principal nkeys + least-privilege subjects (§9.4), identity checked against the connection | plus a **policy-decision layer in front of approvals/risk**, taken from Cyclops's authz shape: tenant/scope check (Rego-style rules over principal + capability + scope, not hand-rolled `if`s in handlers), and **every denial journaled as its own event row** (Cua: OPA evaluates access by user identity + namespace ownership, exports metrics; fabric: `authz` decisions keyed by principal + capability, denials → `task_events`) | Cua's fleet runs thousands of sandboxes with per-tenant isolation and its authz is a *declarative policy artifact* (`.rego`), not code — the same discipline fabric's frozen-wire philosophy wants for the moment a router/rented box/third-party node joins (§9.4's own trigger: "wrong the moment … a rented box … joins"). Steal the shape now while §9.4 is still deferred to phase 8: identity (nkey) stays the wire check, policy (who may Do/Submit what capability in what scope) becomes data an operator edits without recompiling. |
| §5.3 REAP / §17 row 8 (later) | reap fires on **lease expiry and worker death** (crash → re-eligible ≤35 s); nothing reaps a task for being **too old** | add a **creation-age TTL** on Task/Queue: `Submit(..., TaskTTL(d))` or a queue-level default — the coordinator marks `EXPIRED_AGE` and reaps (fails or cancels) any task whose `created_at` passes the deadline regardless of state (pending/admitted/queued; leased tasks get a coordinated cancel via the existing §14 path) | Cua's exact announcement: "Set a creation-age TTL on a pool or claim, and Fleet deletes it automatically when the deadline arrives. Useful for CI, eval runs, and temporary agent workloads." Fabric's use case is identical: eval runs, model-download staging, one-shot crawls — work that must not linger in a queue for hours if the fleet was down when it was submitted. Reap-on-crash is a liveness fence; TTL is a **freshness fence**, and they compose (a stale queued eval must not be admitted at 3 AM onto a VRAM card the operator reserved for something else). |

### 2026-09-02 — phase 5 commit 2 (`C3` write half: the run journals through the fence)

§17 row 5's journal write is now a real worker→coordinator op, not a seam
waiting to be used. `task.proto` gained `RunAppend` (task id, epoch, worker,
type, payload, dedupe key) and `frozen.binpb` was re-recorded; the closure
fingerprint rotated with the file's bytes and `internal/fp/fp_test.go` was
updated in the same commit (Invariant IX). Additive — `buf breaking` passes
against the old image.

| § | Was | Now | Why |
|---|---|---|---|
| §9.2 subject table | `…task.{start,renew,complete,progress}` | plus `…task.runappend` | A worker's run-journal write needs the same serialized, fenced statement path as every other op; a new subject is one binding, not a branch inside an existing one. |
| §10 message list | `Cancel Start Renew RenewAck Complete Progress` | plus `RunAppend` | The single-truth decision needs a producer of agentd-vocabulary rows that the fence can vouch for: the coordinator executes `store.AppendRunEvent` (C1's seam) under {task_id, lease_epoch, worker_id}, exactly like Start/Progress/Complete. |
| §17 row 5 handler lane | handlers had no way to journal their run's events | `worker.JournalRunEvent(ctx, type, payload, dedupeKey)` + `fabric.JournalRunEvent` re-export; the task id and epoch come from the handler's ctx (WithCallID/WithCallEpoch), the worker id from the worker that owns the attempt — never the handler's guess | A handler can only journal to its own task under its own lease; outside an attempt the call fails loudly. Pinned by `TestARunJournalsThroughTheFenceToItsTasksLedger`, which sends the same fact twice and asserts the dedupe index held over the real worker→coordinator path. |

The read half (the loop's replay/dedupe lookups over the same lane) and the
`adapters/agentd` embedding are C3's second half, to follow.

### 2026-09-02 — phase 5 commit 3 (`C3` embed: an agentd runtime runs inside a fabric worker)

The milestone's "agentd runtime runs inside a fabric worker" is now literally
true in one process. `adapters/agentd` (new package, §18's row finally
existing) hosts `agent.run`; `LedgerStore` implements the facade `RunStore`
against the task's ledger — appends through the C3-write fence, the loop's
lease calls answering "yes, we hold the task lease" because the task lease IS
the run lease, snapshots advisory no-ops (C7 restores the fast path). The
fabric module now `require`s `github.com/phenomenon0/agentd` with a local
`replace` (the C2 import direction, made real).

| § | Was | Now | Why |
|---|---|---|---|
| §15 adapter table | `agent.run` row without a package | `adapters/agentd` exists | §18's layout named it; the row needs code before the milestone row can be judged. |
| §17 row 5 run identity | a run's id unspecified on the wire | the run IS the task: `RunID = task_id`, read from the handler ctx (fabric.CallID) | One durable identity — the task row and its journal are the run. CallID/CallEpoch re-exported on `fabric` so a handler can bind its run. |
| §17 row 5 loop lease | (agentd's own lease machinery) | `LedgerStore.TryAcquireLease` returns true; Extend/Release no-op; FindRecoverableRuns empty | The run's lease IS the task's lease, which the fabric worker holds and renews on its own clock; agentd must not self-recover in fabric mode — the coordinator's reaper is the only re-placer. |
| §17 row 5 journal writes | (C3 write half) | `LedgerStore.Append` marshals the event payload as agentd does and journals through `fabric.JournalRunEvent` with the event's per-run dedupe key | Single truth: the run's rows land in the task's task_events; re-delivered appends dedupe. |
| §18 dependencies | fabric had no agentd dependency | `require github.com/phenomenon0/agentd` + `replace => ../agentd` | The C2 decision, executed: fabric hosts agentd through its public facade. |

Pinned by `adapters/agentd/embed_test.go`: a real loop (fake LLM driving one
tool step) runs inside an `agent.run` task, completes, and its journal —
RUN_STARTED, two LLM_CALL_COMPLETED under llm:1/llm:2, one
TOOL_CALL_COMPLETED, RUN_COMPLETED — is read back from the task's own
task_events ledger through a second store pool. LLM calls = 2, tool effects =
1.

ponytail, disclosed: the RunStore read half (replay/dedupe/status lookups) is
not wired — LedgerStore's reads fail loudly until C4 adds the read lane; a run
here runs to completion in one attempt, and the four resume/approval milestone
tests land with C4. Redaction of journal payloads (agentd's M3 redaction sits
in its SQLite Append) is pending on this write path.

### 2026-09-02 — phase 5 commit 4 (`C4` read half: the run's journal reads back)

LedgerStore's reads are real (in-process): the run's events journaled through
the fence decode back into run events — correlation/conversation/agent id and
metadata ride the opaque payload envelope (task_events has no columns for
them), fabric lifecycle rows are filtered out of the agentd view, and the
run's own status derives from what it journaled (terminal event wins, then
the latest RUN_STATUS). SetRunStatus journals the run's status instead of
writing a second row.

| § | Was | Now | Why |
|---|---|---|---|
| §17 row 5 read lane | LedgerStore reads failed loudly | reads over an injected reader (in-process: a second pool on the coordinator's ledger file); the bus read lane for two-node cells is C5 | Recovery replays the ledger on resume; the in-process shape is Invariant VII's "same script, network later". |
| §17 row 5 event columns | correlation/conversation/agent_id/metadata have no task_events column | they ride the opaque payload envelope; the payload itself stays agentd's typed JSON | The ledger row must reconstruct the event faithfully or recovery's tool classification (keyed by correlation/step) misreads. |
| §17 row 5 vocab | agentd sees every task_events row | fabric lifecycle rows (SUBMITTED, ASSIGNED, ...) are filtered out of the run's view | The run and the fabric share one seq stream but not one vocabulary; agentd treats seq gaps as monotone. |
| §17 row 5 status | agentd's status lived in its own runs table | the run's status is journaled (RUN_STATUS events); the task row's state stays the fabric's coordination state | Single truth: the run's own status is part of its journal; mapping needs_review onto the task's blocked state is the C4 approval lane, still to land. |

Pinned by `adapters/agentd/read_test.go`: a run journals through the fence,
and a fresh ledger-backed store with a reader decodes RUN_STARTED /
LLM_CALL_COMPLETED / RUN_COMPLETED back with seqs intact, no fabric lifecycle
rows leaking, and status derived as completed.

### 2026-09-02 — phase 5 commit 5 (`C4`/`C5` read lane: the journal reads over the bus)

The run's journal now reads back over the bus: `RunRead`/`RunReadReply` on the
wire (task.proto; frozen + closure fingerprint re-recorded, Invariant IX), a
dedicated coordinator binding that answers a task's task_events rows after a
seq with the task's coordination state, `worker.ReadRunJournal` +
`fabric.ReadRunJournal` for handlers, and LedgerStore's reads go over that
lane by default (the second-pool reader remains for tests outside an
attempt). This is what a resume replays over on a later attempt, and what
"any node answers any run" (C5's /runs) will read through.

| § | Was | Now | Why |
|---|---|---|---|
| §9.2 subject table | run writes only | plus `…task.runread` | Reads are a coordinator service, not a worker's local file: a node replays a run's journal by asking the coordinator. **Superseded 2026-09-03 (§A.3.6): "any node that can reach the coordinator" was the hole — a reader must hold the task's lease.** |
| §10 message list | RunAppend | plus `RunRead`/`RunReadReply` | The reply is a dedicated message (the RenewAck precedent): rows are data, not "it landed", so errors ride inside the reply rather than colliding with the error-bytes convention. |
| §17 row 5 read path | injected second pool (tests) | the bus lane, bound by default in LedgerStore | The in-process and two-node shapes now share one read path; the pool remains for tests constructed outside an attempt. |

Pinned by `TestAHandlerReadsItsRunJournalBackOverTheBus`: inside one attempt,
a handler journals four events (one deduped) and reads its own journal back
over the bus — the rows are there, the dedupe held (one LLM_CALL_COMPLETED on
the wire), and the task's coordination state comes back with them.

### 2026-09-02 — phase 5 commit 6 (`C4` resume: an interrupted run resumes from the ledger)

The milestone's core semantic, in-process and over the real path: attempt 1
starts a run and is interrupted mid-tool (its lease is reaped — what a node
death does); the task is re-placed; attempt 2's handler reads a journal that
started but never ended and RESUMES through agentd's RecoveryService over the
ledger-backed store, instead of starting the run over. Read rows now carry
their dedupe keys (store.Event gained DedupeKey; the wire and the decode
follow), which is what makes agentd's no-recall lookup find the journaled LLM
turn — without it every resume re-asked the model.

| § | Was | Now | Why |
|---|---|---|---|
| §17 row 5 handler | always ran the run fresh | `isResumable` decision + `resumeRun` (RecoveryService over the ledger with the tool registry wired) | A re-placed task whose journal started but never ended must resume, never restart — restarting re-calls the model and re-runs tools. |
| §17 row 5 interruption | a lost lease returned an ordinary error | `context.Canceled` maps to a retryable WORKER_LOST-style error | An interruption is not a failure: the attempt was re-placed; a FAIL that lands before the re-lease must send the task back through admission, not finalize it. |
| §10 / store reads | dedupe keys invisible on read | store.Event carries DedupeKey; the RunRead wire and decode thread it through | agentd's no-recall/no-rerun is a dedupe-key lookup (GetEventByDedupeKey); a row whose key never came back reads as "never journaled" and the model is re-called. |
| §17 row 5 recovery tools | recovery built with an empty registry | `resumeRun` seeds RecoveryConfig.Tools from the adapter's tools | agentd classifies interrupted tools by idempotency from the recovery's own registry; an empty registry reads as "everything non-idempotent" and every interruption parks in needs_review. |

Pinned by `TestAnInterruptedRunResumesFromTheLedgerOnTheNextAttempt`: attempt 1
is interrupted mid-tool (pool Reap at LeaseTTL), attempt 2 resumes from the
ledger — LLM calls == 2 (step 1 replayed, never re-called), tool effects == 1
(the interrupted idempotent tool re-run exactly once), run completes.

### 2026-09-03 — stage R3 (coordinator restart)

§13.1, run against the real four-node fleet (omen, depths-mac, pi, fedora-1).
No `.proto` changed, so `frozen.binpb` and every fingerprint stand and
nothing was re-frozen.

| § | Was | Now | Why |
|---|---|---|---|
| §13.1 `claimLeadership` | one `cell.Claim`; any `ErrHeld` (including the old owner's own not-yet-expired lease) exited the process with status 1 | retries `cell.Claim` on `ErrHeld` every `claimRetry` (500 ms) until it succeeds or `ctx` is done | §13.1 says the coordinator is itself a Cell, and §16's rule for every other lease holder in this system is "retry while the key is held, don't die" — a `kill -9` leaves the dead owner's own lease live in the KV bucket for up to its TTL, so a supervisor that restarts fabricd within that window (systemd, an operator's script, this stage's own test) hit `ErrHeld` on the very first attempt and exited immediately instead of becoming the next coordinator once the old lease actually expired. |
| §18 `live/` | two live test files (`two_node_test.go`, `four_node_test.go`) | plus `coord_restart_test.go`, a real `cmd/fabricd` child process killed with a real SIGKILL and restarted, never an in-process `Run`/`Close` | `cmd/fabricd` already is the whole of what §13.1 says dies and restarts; a second, in-process entry point built for the test would exercise a `serve()` the library has and the binary an operator actually runs does not. The test submits through `Store.Submit` directly rather than `fabric.Submit`, because `fabric.Submit` needs `Config.Store` — wiring that would make the test client a second coordinator over the same db. |
| `cmd/fabricd/main_test.go` restart harness | n/a | `startCoord`'s `cmd.Wait` is owned by exactly one goroutine (closing a `done` channel), and every other caller reads that channel | `os/exec.Cmd.Wait` is not safe to call twice; an early `t.Fatalf` before the restart step previously raced a second `Wait` against the first under `-race`. |
| live `leaseLost` helper | matched only a `LEASE_LOST` code on `Complete`'s error | also matches the plain transport error a `Complete` returns when the coordinator's *process*, not just its lease, is gone (`"fabric/bus: no responders"`) | Confirmed against a real run's `worker.log`: a coordinator restart, not just an expiry, is the shape this stage's own kill produces, and the old check did not recognize it — the test failed on a fabric that was recovering correctly. |

Measured by `TestCoordRestart` against the real fleet (`kill -9` to the
fabricd child, 8 tasks in flight, 60 total): new fabricd started 5.0s after
the kill; `coord_epoch` 1 → 2; every worker's advert reappeared 20.1s after
the restart; recovery (restart → first new assign) 25.1s; 8/60 tasks
re-run (the 8 that were running at kill time), the other 52 committed once.
`go test -race -tags live -count=1 -v -timeout 25m ./live/...`:
`TestCoordRestart` 141.60s, `TestFourNodes` 236.96s, `TestTwoNodes` 223.46s,
all `PASS`, all three remote hosts confirmed clean of `fabric-worker`
afterward.

### 2026-09-03 — live harness: one run is no longer the only run

Test harness only. No `.proto`, no package under `§18` outside `live/`, and no
production code changed; `frozen.binpb` and every fingerprint stand.

Every name this suite planted on a machine it does not own was a constant, so
a second `go test -tags live` could not share the fleet with a first. That was
invisible while the suite was the only thing on the fleet and became the
blocker the moment stages were to be run in parallel — which is also the only
way this fabric gets exercised under concurrent load at all.

| § | Was | Now | Why |
|---|---|---|---|
| `live/` remote footprint | `remoteDir = "fabric"`, `remoteBin = "fabric-worker"`, both `const` | `fabric/run-<runTag>` and `fabric-worker-<runTag>`, where `runTag` is `<pid>-<3 random bytes>` per test process | A second run's `Send` truncated the first's `worker.log` and overwrote its binary, and its `Start` overwrote `worker.pid` — the only handle a run has on its own worker — so the *first* run's cleanup killed the *second* run's worker. The tag is in the binary name and not only the path because the process name is what `pgrep` reads. |
| `Host.MustIdle` | fatal on any `fabric-worker` on the host | fatal on this run's own `remoteBin`; other runs' workers are logged, not refused | The stated reason for fatalling was "two workers would answer for one node". A concurrent run's worker is in its own cell on its own port and cannot answer for this run's node, so refusing to start beside it bought nothing and made parallel stages impossible. |
| live coordinator port | `4222`, hardcoded in three files | one kernel-assigned `coordPort` per test process; `piNats`/`fedNats` became `coordURL(host)` | The port was the hardest blocker: the second run's own preflight found the first run's coordinator and fatally refused to start. Per process, not per test, keeps the dial-back addresses plain package-level values. |
| local preflights | `pgrep -fl "[f]abric-worker-linux-amd64"`, `"[f]abricd"` | `bracket(localBin(goos, goarch))` and `bracket(coordName)`, both tagged | Same collision as `MustIdle`, on omen. |
| `live` cell | `"live"` | `"live-<runTag>"` | Defence in depth only — each run already has its own embedded NATS and its own SQLite, so the cells never met. The tag makes that isolation readable in a log line instead of a property reconstructed from the topology. |
| host cleanup | `Stop` + `Idle` | plus `Host.Purge`, which removes the run dir and refuses to run while that run's worker is still up | Per-run directories that are never removed leave a ~31 MB binary each on the Pi's card. Isolation that fills the disk is interference with a slower fuse. |
| load reporting | n/a | `MustIdle` and `Idle` each log the *other* runs' workers on the host | A throughput number measured beside three other workers means something different from one measured on an idle box. Sampled at both ends, because the setup-time sample alone truthfully reports "none" for a run whose neighbour started moments later — which reads as "this ran on an idle fleet" and is the opposite of the truth. |

Proven by running `TestTwoNodes` twice concurrently against the same fleet:
both `PASS` (291.20s and 289.69s, against a 232.80s solo baseline — ~25%
slower under 2× load), depths-mac carrying two distinct worker identities
under two separate coordinators, and both hosts confirmed clean afterward.

Two things the doubled load did *not* move, both worth recording:

- **The reap margin is structural, not a load artifact.** First lease reaped
  32.5s and 33.2s after the kill, against 32.9s solo — under §17 row 1's 35s
  ceiling by 1.8–2.5s. It does not move because it is a timer
  (`LeaseTTL` 30s + `CycleEvery` 5s), which is also exactly the ceiling. §17
  row 1's criterion therefore has no engineering margin by construction, and
  no recovery-time target is specified anywhere else in this document. Open.
- **Assign refusals scale with contention, as §8.3 predicts.** 155 per run
  against 115 solo. The two-sided reservation ledger re-checking `Fits` at
  Assign is the intended behaviour under saturation, not a busy loop. Under
  the doubled load the scheduler additionally logged three
  `assign … err="context deadline exceeded"` retries for one task per run
  before placing it — the retry path working against a genuinely saturated
  Mac, and the first time it has been observed on real hardware.

### 2026-09-03 — `task_events.payload_json`: one encoder, not three

The journal had three writers and three disciplines, and nothing in this
document said which bytes a given value should produce.

| § | Was | Now | Why |
|---|---|---|---|
| `store/tasks.go` journal rows | seven `` `{"k":"`+v+`"}` `` literals, three of them interpolating a variable | `canonObj("k", v)` | `sub.BlockReason` is caller text. One double quote in an approval reason wrote a row no reader can parse back, into a table that is append-only by design and has no repair path. The other four literals were constants and already canonical; they are left alone. |
| `sched/coordinator.go` `onProgress`, `store.errJSON` | raw `protojson.Marshal` output stored as the column | `store.CanonJSON` | protobuf-go's `internal/detrand` varies protojson's whitespace **per binary build**, deliberately, so that nobody byte-compares it. Storing it means the same logical event is different bytes after a rebuild. |
| `adapters/agentd` run-event envelope | `encoding/json` on a struct | `store.CanonJSON` | Correct, but field-declaration order rather than sorted keys — a third answer to "what are the bytes for this value". |

`store.CanonJSON` is sorted keys, no whitespace, exact digits (`UseNumber`, so a
64-bit id does not detour through `float64` on its way through `any`).
protojson already emits 64-bit ints as strings, so the two rules agree rather
than fight. It is off the hot path by construction: the wire stays binary
protobuf and this runs only where a payload becomes a durable row.

**Not done, and deliberately.** No payload fingerprint column. Canonical bytes
are the prerequisite for `sha256(row) == fingerprint(value)` — and `object/cas.go`
already has sha256-over-canonical-bytes — but nothing in this fabric verifies a
payload hash today, and a hash column nobody checks is a claim rather than a
guarantee. It is the kind that rots silently. Add the column with its verifier
or not at all.

### 2026-09-03 — §9.4 bus auth: the subject is the identity (Appendix A, Appendix B)

Landed in `24758c3` together with the C4 row below, because the approval lane's
`Block` subject is built on the shape this row changed. Two appendices are new,
and they are new because the code had been citing them for a while: 49
references to §A.2.1–§A.7 and §B.3.1–§B.3.4 across `enroll/`, `bus/nats/`,
`sched/`, `store/` and `cmd/fabric` resolved to nothing. Appendix A is bus
authentication in the detail §9.4's six sentences do not carry; Appendix B is
run workload identity, which is a different question (what a run is and who may
decide about it) that happens to share the word "identity".

The load-bearing discovery is that **§9.4's permission sentence could not have
worked as written.** It grants a worker publish on the shared
`fabric.<cell>.task.{renew,progress,complete,fail}`. The coordinator is a NATS
client and never learns another client's authenticated identity, so on a shared
subject the only identity a handler can read is the `worker_id` in the body —
the one field an intruder controls — and `task_id` and `epoch` are both visible
on the assign subject. The one thing the *server* can enforce is a publish
permission, and the only thing a publish permission can name is a subject. So
the subject had to become the identity.

| § | Was | Now | Why |
|---|---|---|---|
| §9.4 permissions | worker publishes `fabric.<cell>.task.{renew,progress,complete,fail}` — one shared subject per op | per-worker `fabric.<cell>.task.<op>.<worker>` for all seven ops (`bus.SubjTaskOp`), and no `fail` op at all — a failure is a `Complete` carrying an `Error` | Above: a shared subject cannot carry an identity a server can enforce. Recorded as a spec change and not a detail, because the negative control (§A.6.2) shows the fence alone does not stop a forged `Complete` — the per-worker *permission* is what does. |
| §9.4 identity check | "the coordinator checks the identity claim" | `checkWorker` parses the worker out of the delivery subject (`bus.TaskOpWorker`) and compares it to the body before six of the seven ops, with `onRenew` doing it inline (per-lease epochs, so one row per lease); a mismatch is `UNAUTHORIZED`, logged, and journaled as an `UNAUTHORIZED` `task_events` row. | §9.4 asks for the journal row by name. On an auth-enabled server this is belt to the server's braces; on `bus/inproc` (no auth by construction) it is the only gate. `lease_owner=:worker` is a fence, not an authentication. |
| §9.4 principal table | one file, `fabricd`'s `auth.json` (nkey → worker_id → allowed capabilities) | an authority directory `<db-dir>/auth/` (operator + system + business seeds and JWTs, 0600) plus one `<node>.creds` per node; **the capability half is not represented at all** | Two accounts because `nats-server` refuses JetStream on the operator's system account and refuses an unsigned `$SYS`. The capability half has no consumer yet: nothing reads a per-principal capability list, and a table nothing reads is a file to keep in sync. Named in §A.5 rather than built. |
| §9.4 rotation | `fabric enroll --rotate <node>` | not built | Re-enrolling mints a new user but revokes nothing: the old JWT stays valid until the account key changes, and changing it invalidates every worker at once. Rotation needs either a revocation list in the resolver or per-worker accounts, and both are a decision this row does not make. §A.5. |
| §9.4 enablement | — | `natsbus.Config.ServerAuth` (nil = today's no-auth server), set only by tests; **`fabricd` has no flag and no boot self-mint** | The honest disclosure: the mechanism is complete and tested end to end on a live coordinator, and a real `fabricd` deployment still embeds a server with no auth. This is why §9.3's `-host` still defaults to `127.0.0.1`. §A.5. |
| §14 approval edges | `Resume`/`Reject` took no principal | optional trailing `caller`; `authorizeDecision` allows the task's own `principal` or the operator, refuses anything else `ErrUnauthorized` and journals it | §B.3.3. Immutable `tasks.principal` written once at Submit is what makes the check race-free; the `state='blocked'` predicate stays the fence for the move. The principal-less form is unchanged. |
| §5.2 `tasks` | — | `principal` and `run_token` columns; `store.RunClaim` minted before the INSERT | §B.3.1/§B.3.2. The token is `identity.ValueHash` over the claim's canonical JSON — an audit label, not a credential: same value ⇒ same token across nodes and binaries, with integrity borrowed from the ledger row it sits in. Nothing verifies it yet (§B.4). |

Pinned by `sched/auth_test.go` (§A.6): worker B with B's own creds cannot forge
A's `Complete` — the server refuses the publish, the store never moves; the
same forged bytes from a `WorkerPermissionsAnyLane` mint **do** land and commit,
which is the negative control that makes the per-worker permission the thing
under test; and the coordinator's own check journals the mismatch.
`bus/nats/auth_test.go` (§A.4/§A.6.1) covers the embed, `enroll/enroll_test.go`
(§A.7) asserts the minted allow lists equal the helper-derived ones element for
element — a hand-written subject fails there rather than in production.

### 2026-09-03 — phase 5 commit 7 (`C4` approval: a dangerous interruption parks the task, it does not fail)

The other half of C4 resume, and the case where "resume from the ledger" is
the wrong answer. A NON-idempotent tool interrupted mid-flight may already
have done its thing without journaling it, so replaying the call would do it
twice; agentd refuses to guess and parks the run `needs_review`. Until now
that parking had nowhere to go: `resumeRun` returned a plain error, so the
task retried straight past the human and burned its attempts, and §14's
approval state was reachable only at Submit (the risk gate) — a handler that
discovered mid-run that *this* call needs a person had no way to say so.

`Block` is that way: one more fenced worker to coordinator statement, built on
the same template as `RunAppend`. `fabric.RequireApproval(ctx, reason)` is
what a handler calls; it parks its own task and returns `ErrParked`, so a
handler only ever writes `return nil, fabric.RequireApproval(...)`.

| § | Was | Now | Why |
|---|---|---|---|
| §10 / §9.2 op table | six fenced task ops | plus `Block` / `fabric.<cell>.task.block.<worker>` (proto message, `bus.SubjBlock`, the 7th `enroll` publish lane) | §14 makes approval a Task *state*; a lease holder that needs a human must be able to move its own row into it, and only its own — same fence and same per-worker subject as the other six. |
| §14 approval trigger | Submit-time risk gate only | plus `fabric.RequireApproval`, callable from inside a handler | The gate that matters most fires on what a run *discovers*, not on what it declared. A risk classification made before the work started cannot see the `rm -rf` the model proposed at step 4. |
| §14 park semantics (unwritten) | — | `store.Block` clears the lease and sets `state='blocked'`, `attempt` unchanged, `BLOCKED` under `approval-req:<task>:<attempt>` | Parking hands capacity back to the fleet (`Reserved()` counts `leased`/`running` only), and NOT advancing `attempt` is what makes waiting for a person free: a task can sit blocked for a day without spending a retry. |
| §17 row 5 review | `needs_review` returned "produced no result" | mapped to `RequireApproval` with agentd's category *and* detail as `block_reason` | `block_reason` is the whole of what the human is shown; "tool_review" alone never says which tool they are being asked to rule on. |
| §17 row 5 approval | no way for a `Resume` to mean "go on" | a parked run's next attempt calls `FailInterruptedTools` first | The only exit from `blocked` is a human's `Resume`, so a parked run that is running again has been approved. Approval means continue *without* the half-done call — agentd journals it `TOOL_CALL_FAILED` under its own dedupe key so replay reads it as failed and never re-runs it. Without this the run re-parks on the same review forever. |

Pinned by `TestANonIdempotentInterruptionParksTheTaskUntilAHumanApproves` (the
whole path: effect lands, lease reaped, task parks `blocked` naming the tool,
lease handed back, one `Resume` completes the run, effects == 1, tool
invocations == 1, LLM calls == 2, double-approve is `NOT_FOUND`) and by
`TestBlockIsFencedOnTheLeaseAndReleasesTheReservation` (stale epoch, future
epoch, and another worker are each refused `ErrLeaseLost` and leave the row
`leased`; the reaper cannot re-park a parked row). Deleting the
`FailInterruptedTools` call leaves the first test blocked forever; deleting
the `RequireApproval` mapping lets it silently succeed on a later retry
without any human ever seeing the review.

### 2026-09-03 — phase 8a (failover): the fence holds, the op lane has no fence

§13.1's second half, run on real hardware for the first time. No `.proto`
changed, so `frozen.binpb` and every fingerprint stand.

R3 covered a coordinator that died and came back — one opinion in the fleet
at every instant, and only the question of whether the next one picks up
cleanly. This covers the window the fence was written for: a leader still
running, still holding a ledger handle, still able to reach every worker,
whose lease has expired underneath it.

| § | Was | Now | Why |
|---|---|---|---|
| `cmd/fabricd` `-renew` | leadership renewed at `cell.RenewEvery`, not configurable | `-renew <d>`; 0 keeps `cell.RenewEvery` | SIGSTOP cuts a coordinator off from the KV and from its workers alike, so the renewal interval is the only knob that decides how long a thawed leader goes on believing it leads. At the §16 default it races its own scheduler cycle on the way back and usually exits before placing anything — which tests that a deposed leader dies politely, not the invariant in question. |
| §18 `live/` | `two_node`, `four_node`, `coord_restart` | plus `failover_test.go`: two real `fabricd` processes, leader SIGSTOPped not killed, bus hosted by the test process | A standby has to watch `FABRIC_CELLS/coord.<cell>` while the leader is frozen. If the leader hosts that KV, freezing it freezes the key, and the lease can never be observed to expire in front of a witness. `-nats` (committed separately) is what makes a standby structurally possible. |

**Measured** (omen + depths-mac, `probe.echo`, 60 tasks in three batches):
standby claimed `coord_epoch` 1 → 2 12.9 s after the freeze — the *remaining*
lease, not an RTO; with `-renew 10m` the leader's only renewal was at claim
time, so the worst case is the full `cell.LeaseTTL` (30 s). It resumed
placement on the backlog submitted into the partition. The thawed leader
issued stale assigns and every one came back refused as `STALE_COORDINATOR`
(Invariant XV at the worker, logged by `sched/place.go`). All 60 tasks across
the partition ended with exactly one `COMPLETED`. `TestFailover` 141.37 s,
`PASS`, both hosts confirmed clean afterward.

**Spec debt, found by this test and deliberately not patched.** §13.1 rule 2
says the `coord_epoch` fence makes phase 8 "a config change, not a wire
change". That is true for `Assign` and false for the op lane. Every
coordinator op — `start`, `complete`, `progress`, `run.append`, `renew`,
`run.read` — is subscribed with
`c.bus.Subscribe(subj, "coordinator", …)` (`sched/coordinator.go`), a NATS
**queue group**. A deposed-but-live leader keeps receiving its share of every
worker's ops and answers none of them. `coord_epoch` rides coordinator →
worker; the worker → coordinator lane is load-balanced by subject and knows
nothing about leadership.

Measured over a fixed 45 s dwell with the leader frozen and the standby
placing into it: **15 worker op timeouts, 4 of 12 tasks drained**, where an
unimpeded fleet drains that batch in seconds. That makes §13.1's "exit on lost
lease" load-bearing for *correctness of service*, not tidiness — it is the only
thing that closes this lane today, and `failover_test.go` kills the deposed
leader explicitly to stand in for it.

Three ways out, in preference order:

1. **Epoch in the op subject** (`fabric.<cell>.<epoch>.task.start`, …). A §9.2
   subject-table change, so it is a wire change, and the honest one: a stale
   coordinator is not subscribed to the live subject at all.
2. **Per-epoch queue group name.** Rejected: renaming the group makes *both*
   coordinators receive *every* op rather than half — strictly worse.
3. **Tighten NATS's ping timeout.** `bus/nats/nats.go` sets no `PingInterval` /
   `MaxPingsOut`, so a stalled client is evicted at the ~4-minute default,
   two orders of magnitude off this fabric's own 15 s scale. It only helps a
   leader that cannot self-detect, which the default `-renew` already handles
   in ~10 s. A mitigation, not the fix.

Not done here because (1) is a subject-table decision, and this document owns
the subject table.

### 2026-09-03 — `run.read` gets a fence: a worker reads only the task it holds

The read hole named in §A.5 the day it was written, now closed. `task.proto`
changed (`RunRead` gained `epoch` and `worker_id`), so `frozen.binpb` and the
`Assign` fingerprint rotate with it — additive, `buf breaking` clean.

`run.read` was the one worker→coordinator op with no identity check on either
side. §9.4's per-worker subject permission cannot see this one: a worker asks
on **its own** lane, with a body that truthfully names itself, for a task
belonging to someone else. Nothing is forged, so nothing is refused — and a
task's ledger holds §14 block reasons, tool arguments, and the run's whole
transcript.

| § | Was | Now | Why |
|---|---|---|---|
| §17 row 5 `RunRead` | `{task_id, after_seq}` | plus `{epoch, worker_id}` | The same `{task_id, lease_epoch, worker_id}` triple as every other op, filled in `worker.ReadRunJournal` from the handler's ctx and the worker that owns the attempt — never from the caller's argument, exactly as `JournalRunEvent` (§10). |
| §A.3.5 Tier 1 | five of seven ops through `checkWorker`, `onRunRead` none | six, `onRunRead` included | A body claiming another worker is denied on the read lane as on every write lane. On `bus/inproc` this is the only gate. |
| §A.3.6 Tier 2 (new) | — | `Coordinator.leaseHolder` | Tier 1 proves *who sent it*; the fenced `UPDATE` proves *they hold it*. A read has no `UPDATE`, so the fence is made explicit. Owner matches with a stale epoch → `LEASE_LOST` (the ordinary reaped-mid-handler race); a different owner → `UNAUTHORIZED`, journaled under the task reached for. |
| §9.2 subject table note | "any node that can reach the coordinator can replay a run's journal" | superseded: the reader must hold the lease | It read as a design statement and was in fact the hole. Every real caller already conformed — agentd's `LedgerStore` replay and `workspaceSync`'s manifest read both run inside the handler, under the attempt's lease. A read-only observer (`/runs`, C5) reads `store.Events` coordinator-side, not over this lane. |
| denial reply | n/a | `events_json`, `task_state`, `block_reason` all empty | `blocked: reboot prod-db` is itself the sensitive part; a denial that returned the state would leak most of what the rows were protecting. |

**Pinned by** `sched.TestWorkerCannotReadAnotherWorkersJournal`, on the real
auth-enabled embedded server, two enrolled workers, one lane each. Two probes:
B asks honestly as B for A's task, and B asks as A on B's lane. Mutation-verified
red both ways — replace `leaseHolder` with a plain `st.Get` and the first probe
returns A's five ledger rows; drop `checkWorker` and the second does. The test
asserts the server does **not** refuse either publish, which is the point: this
is the read the permission tier is structurally unable to see.

### 2026-09-03 — `fabricd -auth`: the switch §9.4 was missing

§A.5's first bullet, closed. No `.proto` changed, so `frozen.binpb` and every
fingerprint stand.

The §9.4 tier was complete and tested end to end — authority, minting,
per-worker subject permissions, the `checkWorker`/`leaseHolder` checks — and
`fabricd` never constructed a `ServerAuth`. Only tests did. So every real
deployment embedded a **no-auth** server: anything that could reach the port
got full JetStream admin, and could write `coord.<cell>` to forge a higher
`coord_epoch` or publish on any worker's assign subject. The appendix described
a fleet nobody was running.

| § | Was | Now | Why |
|---|---|---|---|
| `cmd/fabricd` | `-creds` only | plus `-auth` (§A.3.7) | The flag constructs `ServerAuth` from the host authority and dials with a user it signs for itself at boot. Off by default: turning it on makes every worker without a `.creds` file unable to connect, which is a migration, not a flag. |
| `enroll` | `CLI` held the load-or-mint inline | `enroll.Host(db)` extracted; `enroll.Coordinator(cell, db)` added | One entry to the host authority, so `fabric enroll` and the boot self-mint cannot mint two accounts. Two accounts is the failure that looks like working auth and a dark fleet — the server refuses every worker enrolled on the host that booted it. |
| `-auth` + `-nats` | — | error naming `-creds` | A joiner hosts no server to make operator-trusted, and its own host authority is not the one the leader trusts. An authenticated standby is enrolled like any other principal. |
| §9.3 `-host` default | loopback "until `fabric enroll` mints credentials" | loopback still, now because `-auth` is opt-in | The reasoning moved: the credentials exist, so the default is about the flag being off, not the mechanism being absent. |
| `bus/nats/nats.go` `TODO(§9.4)` | "until it exists, an embedded server here runs with no auth at all" | the TODO is retired; the sentence about `-auth` being off is kept, because it is still true | The TODO outlived what it was waiting for. |

**Pinned by** `TestAuthTurnsTheEmbeddedServerOn`: fabricd booted with `-auth`,
then a worker enrolled *after* it against the same ledger dir, and both halves
asserted — the enrolled worker connects, and an anonymous client does not. The
anonymous check runs only after the enrolled dial has succeeded, so a refusal
is a refusal and not a race with startup. Mutation-verified red both ways: drop
`bcfg.ServerAuth` and the anonymous client gets in; make `enroll.Coordinator`
mint a fresh authority instead of the host's and the enrolled worker gets
`Authorization Violation` from its own coordinator. `TestAuthOnAJoinerIsRefused`
pins the third.

### 2026-09-03 — the worker id's separator is a dot, and an enrollment covers a node's every boot

`fabricd -auth` landed the same day and was verified only in-process, where the
tests mint credentials for a worker id they already hold. The first time a real
fleet came up under it, the worker connected and then served nothing:

```
Permissions Violation for Subscription to "fabric.home.task.assign.omen/01M1MCVG49W803HYVPRRQQP7Y4"
Permissions Violation for Subscription to "fabric.home.task.cancel.omen/01M1MCVG49W803HYVPRRQQP7Y4"
Permissions Violation for Publish to "$KV.FABRIC_WORKERS.fabric.home.worker.omen/01M1MCVG49W803HYVPRRQQP7Y4"
```

`fabric enroll omen` had minted for `omen/boot`, from a `-boot` flag defaulting
to the literal string. No worker is ever called that. §5.2's id is
`<node>/<boot_id>` and the boot half is a ULID the process mints at startup, so
the id is unknown when the node is enrolled and different after every restart —
and the operator has no way to name it. The `-boot` flag was a placeholder for
a value that cannot be supplied.

The fix an enrollment needs is a wildcard over the boot, and NATS matches
wildcards a whole token at a time. With a slash the boot sat *inside* the
trailing token, so no minted permission could match a live worker: §9.4 was not
merely untested end to end, it was unusable end to end. Hence the separator.

| Was | Is | Why |
|---|---|---|
| worker id `<node>/<boot_id>` | `<node>.<boot_id>` | The id is the trailing part of every subject and KV key the worker owns. Only a dot puts the boot in a token of its own, which is what makes a per-node permission expressible. |
| `enroll.CLI(node, cell, boot, db)` mints `<node>/<boot>` | `enroll.CLI(node, cell, db)` mints `<node>.*` | The unit an operator enrolls is a machine — one `.creds` file, shipped to one host. The boot is not something they can know. |
| `fabric enroll -boot` | removed | It named a value no caller can supply; its default silently produced a credential no worker could use. |
| `live/*_test.go` node extraction split the id at the first `/` | `workerNode` cuts at the last `.` | A node name may hold dots (`Depths-Mac-Studio.local`); a ULID never does, so the boot is always the last token. |

**The trust boundary did not move.** `*` is one token: `pi` cannot reach
`pi.local`'s lanes, let alone another node's, so §A.3.2's "one node cannot forge
another's Complete" is untouched. And the per-boot fence the id's boot half
exists for was never a bus permission — it is `lease_owner`/`lease_epoch` in the
fenced statements, which a stale boot fails whether or not the server passed the
publish.

**Pinned by** `TestCLIMintsOneNodesEveryBoot` (reads the shipped `.creds` file,
not a re-mint of the builder: asserts `<node>.*` is present for assign,
complete and the advert key, and that `pi.local.<boot>` and `other.<boot>` are
not) and by `TestAuthTurnsTheEmbeddedServerOn`, extended from "an enrolled
worker connects" to "an enrolled worker announces". Connecting was never the
guarantee — the account was always fine and the refusals arrive asynchronously
on the worker's error handler, which is exactly why a connect-only assertion
shipped a fleet that could not work. Mutation-verified: restore the literal
boot and the enroll test names all three missing lanes while the fabricd test
reproduces the original three violations verbatim.

**Verified live**, which is what found it: `fabricd -auth` on a real ledger,
`fabric enroll omen`, `fabric-worker -creds`, one `probe.echo` through the full
lane — `SUBMITTED → ADMITTED → ASSIGNED (omen.01M1MD87CGVVWNZQ68KY9Z2AWA, coord
epoch 1) → STARTED → COMPLETED`, no permission violation in either log, and an
anonymous `fabric workers` refused with `Authorization Violation`.

### 2026-09-03 — the separator change missed three live call sites, and nothing could tell us

The row above claims `live/*_test.go` node extraction moved to `workerNode`. Two
sites did. Three did not, and they are the ones the flagship tests rest on:

| Site | Was | Consequence |
|---|---|---|
| `two_node_test.go` `assignedWorkers` | `HasPrefix(w, node+"/")` | returns nil, so both kill-a-node tests abort on their own empty-list guard |
| `two_node_test.go` `assignLog.sinceOn` | `HasPrefix(w, n+"/")` | returns nothing, so every assertion asked by node passes vacuously |
| `four_node_test.go` reap check | `!HasPrefix(w, piNode+"/")` | negated, so it errors on every reaped worker including the one that was killed |

All three now ask `workerNode(w) == node`: the whole node half, not a prefix.
A prefix cannot separate `pi` from `pi.local`, and both are real names here.

The reason this survived a green suite is the reason it is worth a row. Every
file in `live/` carries `//go:build live`, so a default `go test ./...` compiles
none of it — the separator change could not break anything it could see. And the
one vacuous helper, `sinceOn`, fails by finding no rows to disagree with, which
reads identical to a passing assertion.

So `workerNode` moved out of the tagged `host_test.go` into an untagged
`live/workerid_test.go`, alongside `TestWorkerNodeNamesTheMachineAndOnlyIt`.
It is the only part of the live suite that can be wrong without hardware, and
it is now the only part that runs without it. Mutation-verified: cut at the
first dot instead of the last and both halves fire — the dotted node loses its
own workers, and `pi` claims `pi.local`'s.

Found by an audit fan-out, not by a run. The live gate itself is still unrun
since the separator landed.

### 2026-09-03 — a worker's `$JS.API.>` was JetStream admin, and its ack was refused

Two holes on the same line of `WorkerPermissions`, both found by audit rather
than by a run, and both of the shape §9.4 keeps producing: a permission that is
wrong in a direction nothing reports.

**The ack.** `$JS.API.>` does not cover `$JS.ACK.>` — NATS matches one token at
a time and `ACK` is not `API`. §9.2's durable consumer is `AckExplicit`, so a
principal without the grant acks into a refusal; `nc.Publish` is async and
returns nil either way, the `if err := m.Ack()` log never fires, and the lane
stalls into endless redelivery in silence. Added to both tables.

**The admin.** `$JS.API.>` on its own is account-wide JetStream administration:
one business account, and nats-server authorizes the API purely by subject. Any
enrolled worker could `$JS.API.STREAM.DELETE.KV_FABRIC_CELLS` and erase the
coordinator epoch counter — after which §13's next holder starts again at 1
while a partitioned worker still remembers 7, and Invariant XV's fence stops
being one. Fixed with a `Deny` list rather than a narrower `Allow`, for the
reason A.2.3 now records: the JetStream API's read verbs vary in arity by client
version, so an enumerated allow list silently stops covering a lane the next
`nats.go` release starts using. Destructive verbs are a closed set.

That `Deny` is only safe because a worker creates nothing — and one path broke
that rule. `objectStore` called `CreateOrUpdateObjectStore` unconditionally,
unlike `openKV` two hundred lines above it, so §11's spill bucket was made by
whichever process spilled first and every worker in the fleet needed
`STREAM.CREATE` account-wide to do what a bind does. `objectStore` now takes
`openKV`'s branch and `fabricd` creates `FABRIC_OBJECTS` at boot beside the two
KV buckets.

**And the reason neither was visible.** `bus/nats.Open` installed no
`natsgo.ErrorHandler`, so async errors — above all permission violations —
arrived nowhere. It now logs them. That single option is worth more than either
fix: it is what turns the next mismatch from a lane that quietly stops into a
line that says which subject was refused.

**Pinned by** `TestWorkerCredsServeTheWholeWorkerPath`, which opens a real `Bus`
under a *worker's* credentials against an auth-enabled server and takes every
path a worker takes on boot — bind both buckets, announce, read and watch the
coordinator key, spill and read back. Every other test in that file dials a raw
`nats.Conn` and asserts one subject, which is a statement about the permission
table; this one is a statement about the code, and it is the assertion whose
absence let `-auth` ship connecting-but-not-serving. Paired with
`TestWorkerCredsCannotAdministerJetStream` for the deny side, which also asserts
`STREAM.INFO` stays *allowed*: a deny wide enough to refuse it takes every
worker dark at startup, and that failure looks like nothing from the client.
Mutation-verified three ways — drop the deny list and the admin test finds no
violation; drop `$JS.ACK.>` and the ack raises one; restore `objectStore`'s
unconditional create and the worker path fails on the spill.

### 2026-09-03 — two more separator sites, in SQL, and the gate is green

The row above fixed three `HasPrefix(w, node+"/")` sites and closed with "the
live gate itself is still unrun since the separator landed." It has now been
run, and it found two the sweep could not see: the separator was inside a SQL
`LIKE` pattern, not a Go prefix test.

| Site | Was | Consequence |
|---|---|---|
| `coord_restart_test.go` `assignedSince` | `node+"/%"` | count 0 for every node; `failover_test.go:134` and `coord_restart_test.go:106` fatal on it |
| `two_node_test.go` `runningIDs` | `like = node + "/%"` | empty for every node; `four_node_test.go`'s Pi unplug and freeze sub-tests assert over an empty in-flight set and pass |

The two failure modes are the point. `assignedSince` fails **loud** — the
standby had taken over and resumed placement, `awaitEvent` proved it on the line
above, and the count still came back 0, so `TestFailover` died at 41.8s reading
a working fence as a broken one. `runningIDs` fails **vacuous**: "which of these
was running on the node I am about to kill" answered with nothing, so the reap
assertions had nothing to judge and reported success. Same bug, opposite
symptoms, and the vacuous one is the more expensive.

Neither is now expressed in SQL. Both select the worker and ask
`workerNode(w) == node` in Go — the one definition, the one with an untagged
test. A `LIKE '<node>.%'` repair was available and is wrong for the reason the
old prefix test was wrong: it also matches `pi.local`.

**Gate, warmed, all four hosts up** (`go test -race -tags live -count=1
-timeout 25m ./live/...`, 766.3s, PASS):

| | | |
|---|---|---|
| `TestCoordRestart` | 151.5s | recovery 25.1s, 8/60 re-run against 8 in flight at kill |
| `TestFailover` | 138.2s | was 141.4s at `a680a65`, 41.8s fatal before this fix |
| `TestFourNodes` | 229.5s | unplug: **4 in flight on pi**, 4 reaped at 31.7s, 4/4 finished elsewhere, one COMPLETED each; freeze: 2 in flight, 2 reaped |
| `TestTwoNodes` | 246.2s | crash: 20/20 survived, 4 reaped of the 4 in flight; stall: 4 and 4 |
| `TestWorkerNodeNamesTheMachineAndOnlyIt` | 0.00s | the untagged guard |

Every "N in flight" above was 0 before this commit. Those are the two chaos
cases that matter most — kill a worker mid-job, sever a node mid-job — and the
suite has been reporting them green while measuring nothing since `e43cf5c`.

One environment note, because it cost the previous run three of four tests: an
orphaned `fabric-worker` from a run 13h47m earlier was still alive on
`fedora-1`, pointing at a coordinator long dead. `MustIdle` catches it and says
so; nothing reaps it, because nothing supervises a worker — which is its own
row, below.

### 2026-09-03 — NORTHSTAR decision #1, ratified: the runlog is the ledger

The decision has been made in code for three commits and never written down.
`adapters/agentd/store.go` — `SaveSnapshot` returns nil having stored nothing,
`LoadLatestSnapshot` says "none", both with the reason in the doc comment:
*replay from the ledger covers [afterSeq+1..], so a dropped snapshot loses
nothing*. Both `CheckpointStepInterval: 1` call sites carry
`// advisory; LedgerStore drops snapshots`. This row ratifies that as the answer
to NORTHSTAR's first open decision: **runlog *is* the ledger.** A snapshot may
exist as an acceleration (C7's ObjectRef fast path) and may be lost without
consequence; the journal is the only durable truth about a run, which is the
house rule — two durable truths about one run is a bug waiting to happen.

The decision was tested against an external field list (a survival-core design
note for fleets of this size: what an agent must persist to continue on another
machine after an abrupt stop). Seven of its eight items fabric already holds,
and holds *by replay* rather than by snapshot:

| Must survive | Where it lives |
|---|---|
| last applied sequence | `task_events.seq`, per task and gapless (`store/events.go`) |
| completed tool-call receipts | `task_events` rows + `dedupe_key` |
| idempotency keys | `llm:<step>`, `tool:<step>:<id>`, `approval:<requestID>` — keyed per *run*, not per attempt, so they survive an epoch change |
| unverified effects | `Reap` routes a non-idempotent interrupted task to `blocked{INTERRUPTED_NON_IDEMPOTENT}` rather than re-placing it |
| reserved resources | `tasks.reserved_json` |
| pending plans | the journal |
| compiled context / references | workspace `MANIFEST` rows into CAS |
| durable state snapshot | deliberately absent — this row |

**The consequence, which is the part worth recording.** If replay is the resume
path then **replay length is the RTO**. Recovery time for a run is O(journal
length), and `store/events.go` already admits the other half: `task_events` has
no retention and nothing prunes it. Today that is a few rows per task on one
box. It is a run that resumes slower every hour it has been alive, and there is
no point at which it stops getting worse on its own.

Two bounds, neither built here. **(1)** C7's fast path — compact a run's journal
into a snapshot Object and read it as a starting point. Safe under this decision
precisely because the snapshot stays advisory: the ledger remains authoritative,
so losing it costs time and never correctness. **(2)** A retention policy on
`task_events`, one DELETE against `finalized_at` on the reaper's cycle. (2) is
smaller and bounds the table; (1) is what bounds a *single long-lived run*,
which is the case that actually breaks. Do (1) when a run's replay is measurably
slow, not before — the measurement does not exist yet, and that is the first
thing to build.

**And the term the RTO formula exposes that is not about replay at all:
detection.** A resume path only helps once something decides the current attempt
is dead. Fabric decides that from the lease, and the lease is renewed
unconditionally on a timer (`worker/worker.go`) by a `Renew{worker_id, leases}`
that carries no evidence of progress. The task lane's handler context is
`context.WithCancel` (`worker.go:1131`) where the Command lane's is
`context.WithTimeout` (`:475`). So a handler that is running but not advancing
renews forever, holds its reservation forever, and no part of the system
disagrees — the detection term is unbounded, and the fenced replay behind it
never gets to run. `PROGRESS` is the shape of the answer and it is already
built end to end — wire message, subject, coordinator handler, fenced store
write — with **no producer anywhere in production code**; `UpdateRunProgress`
is `unreadable`. The cheapest bound is a deadline on the task-lane handler
context, mirroring the Command lane. Debt, named, not built.

### 2026-09-03 — fabricd is written for a supervisor that does not exist

`cmd/fabricd/main.go` exits **non-zero** when it loses the coordinator lease,
and the comment says exactly why: *reporting success on the way out would let a
supervisor treat it as a clean shutdown and not restart it.* There is no
supervisor. No `*.service`, no `Restart=`, no `WatchdogSec`, no `sd_notify`
anywhere in this repo. Workers start as `nohup ./fabric-worker &` over ssh from
the live harness, and the only thing that has ever restarted a fabric process
is a `t.Cleanup`.

That is not a deployment nicety filed under §20. §21's failover row records that
**the only thing which closes the op lane today is the leader exiting** — the op
lane has no `coord_epoch`, so a deposed leader's in-flight ops are bounded by
its own death and nothing else. The safety of that exit is therefore paid for by
something bringing the process back, and nothing does. Half a mechanism fabric
already ships is missing, and it is the half that lives outside the binary.

Not built here — it is a unit file per host, not a code change, and it belongs
with whatever installs the binaries. Recorded so the next person does not read
that non-zero exit as defensive and leave it alone.

The same absence explains the orphan in the row above: a worker whose
coordinator died keeps running, holds its node's advert, and fails the next
run's preflight. `MustIdle` names it and an operator clears it by hand. With a
unit that is `Restart=on-failure` plus a coordinator it cannot reach, the worker
would still be wrong — but it would be wrong loudly, on a timer, in a journal.

### 2026-09-03 — the supervisor now exists, and building it found the exit code it reads

`deploy/systemd/` — `fabricd.service`, `fabric-worker.service`, and a README
naming what is still absent. The two rows above are closed.

`fabricd` gets `Restart=on-failure`, not `always`, and that is the whole file:
the binary already distinguishes a lost lease (non-zero, must come back as a
standby) from a signalled stop (zero, must stay down), and `on-failure` is the
only `Restart=` that preserves the distinction. `RestartSec=5` is chosen against
systemd's default limit of five starts per ten seconds — at five seconds the
limit is unreachable, so restarts are effectively unbounded without being a hot
loop. A shorter delay would let a genuine crash loop burn the burst in one
second and leave the node with no coordinator and no further attempts.
`fabric-worker` gets `Restart=always`, because a worker has no exit that means
stay down, and a restart mints a fresh boot ULID (§5.2) so the coordinator sees
a new worker rather than a second claimant on the old one's leases.

**Installing it found a bug the code could not show on its own.** Under a real
unit, `systemctl stop` on a *standby* fabricd left the unit `failed`: a process
still inside `claimLeadership`'s retry loop returned `ctx.Err()`, so a
deliberate stop exited 1. The lost-lease exit is deliberately non-zero so a
supervisor restarts a deposed leader — and that signal is worth nothing if every
routine stop of a standby raises the same flag. Fixed at the call site; the
clean exit is now pinned by `TestStoppingAStandbyIsACleanExit`, the mirror of
`TestLosingLeadershipExitsTheProcess`. The pair is one contract read in both
directions, and neither half is safe without the other.

Nothing here is `sd_notify` or `WatchdogSec`. A watchdog can only see a process
that stopped scheduling, which `Restart=` already catches. The case it would
actually add — a live process that has stopped making progress — is the row
below, answered at the attempt rather than at the process, because dropping one
wedged attempt is cheaper than killing a worker running three healthy ones.

### 2026-09-03 — PROGRESS has a producer, and a lease finally has evidence under it

Renewal is a ticker. It says the worker process is scheduled, not that the work
is moving, and every liveness check fabric had was downstream of it: `RenewAll`'s
expiry, the coordinator's reaper, §13.1's takeover. A handler wedged inside a
call that never returns renews forever, so the lease reads healthy, the reaper
never fires, and the reservation is held until a human notices. The row above
named this and did not build it.

Two halves, and neither is worth anything alone.

**The producer.** `fabric.ReportProgress(ctx, fraction, note)`, shaped like
`JournalRunEvent`: it reads the attempt off the ctx and is fenced on the same
`{task, epoch, worker}` triple as `Complete`. `adapters/agentd`'s
`UpdateRunProgress` — which returned `unreadable` while agentd ignored the
error, so the one hook that knew whether a run was advancing said nothing and
nobody noticed — now calls it, once per agent-loop step. Nothing durable is
written there on purpose: the step counter is derivable by replay from the rows
`Append` already writes, and persisting it would be the second durable truth the
runlog-is-the-ledger decision forbids. What it adds is the liveness statement,
which replay cannot reconstruct, because it is about *now*.

**The consumer.** `attempt.advanced` — stamped at dispatch, pushed forward by
every report — and `Config.StallTimeout`, read in `RenewAll` beside the existing
expiry branch: an attempt silent for longer than the timeout drops out of the
renew list and is aborted locally, so the coordinator's reaper can do its
ordinary job on a row nobody is running. `fabric-worker -stall-timeout` exposes
it, **default zero, meaning off**, and it has to default off: the check can only
judge a handler that reports, so any fleet-wide default would abort every
attempt whose adapter simply never calls it — today, all of them but agentd.

The second direction is what makes the first safe to ship. Giving up a lease
drops running work, so a check that cannot tell a slow handler from a wedged one
destroys work instead of recovering it.
`TestASilentHandlerLosesItsLeaseAndAReportingOneKeepsIt` asserts both on two
otherwise identical attempts, distinguished only by one having reported;
mutation-checked in both directions — disabling the stall branch leaves the
quiet handler running, and dropping the report's stamp aborts the chatty one.
`TestWithNoStallTimeoutASilentHandlerIsLeftAlone` pins the default. The end-to-end
`TestAnAgentRunReportsProgressPerStep` runs a real two-step agent through Submit,
placement, lease and the fence, and reads the `PROGRESS` rows back out of
`task_events`.

Still open, unchanged: the op-lane epoch fence (spec debt by decision), the
unbounded replay length that is the other half of the RTO, and `task_events`
retention.

### 2026-09-03 — replay length is the RTO, and now it has a bound

"NORTHSTAR decision #1, ratified" above named the consequence that ratification
carries: replay is the resume path, so a task's journal length *is* its recovery
time, and `task_events` had no retention at all. Self-documented at
`store/events.go` and left there.

`Store.PruneEvents(before)` is the whole of it — one set-based `DELETE` over the
journal of tasks whose `finalized_at` is non-NULL and older than the cutoff,
with a partial index (`tasks_finalized`) on exactly that predicate so the sweep
never walks a running row. `sched.Config.EventRetention` calls it once per
coordinator cycle beside the worker reaper, and `fabricd -event-retention`
exposes it.

**Only finalized rows go, and that is the entire design.** A finalized task is
one of succeeded, failed or cancelled — §5.2's CHECK ties `finalized_at` to
exactly those — and none of them resume. `blocked` is the case that proves the
predicate is load-bearing: it looks finished, holds no lease, and can sit for
days waiting on a human, but it resumes by replay the moment the human answers,
so its journal is live state, not audit trail. Deleting it deletes the run, and
the resumed attempt redoes every effect the first one already committed. The
task row itself always stays: it holds the result a caller may still Await, and
it is one row against a journal of many — what grows without bound is the
journal, and that is the only thing this removes.

**Zero is the default and means keep forever.** How long an operator must retain
an audit trail is not a question this code can answer, and answering it wrongly
deletes evidence rather than leaking it — so an unset duration does not run the
sweep at all, and `TestTheSweepOnlyRunsWhenAnOperatorAsksForIt` pins both halves
of that. `TestPruningKeepsTheJournalOfEveryTaskThatCanStillResume` is the one a
critic mutates: drop `finalized_at IS NOT NULL` from the DELETE and the blocked
task's journal goes with it, which is precisely the loss that is silent in
production.

### 2026-09-03 — `draining` had four readers and no writer, and `systemctl stop` was the cost

`Advert.draining` has been in the wire since §6, persisted by `store.SeeWorker`,
and read by `sched/place.go` to skip a candidate. Nothing ever set it. Grep
found four layers of plumbing and zero producers, and `fabric drain` did not
exist.

That was hygiene right up until "the supervisor now exists" shipped a systemd
unit with `Restart=always`. `Close` is the abrupt shutdown — it cancels every handler ctx,
the attempt fails, and `Reap` routes a **non-idempotent** one to `blocked` with
`INTERRUPTED_NON_IDEMPOTENT` rather than re-placing it, because nothing can know
how far its side effects got (§5.2). That is the correct answer to a node that
died. It is the wrong price for a planned restart, which now happens on purpose,
under a supervisor, on every upgrade — one human-gated task parked per in-flight
attempt, per node, every time.

`Worker.Drain(ctx)` is the graceful half: set the flag, announce it once, refuse
new work, wait for what is held. Both refusals exist because either one alone is
stale — the advert stops §8 scoring this worker from the next cycle on, and the
local `onAssign` refusal catches the Assign that was already decided against the
previous advert. The refusal is retryable: nothing is wrong with the task, this
node is leaving. `ctx` is the deadline and it belongs to the caller, because a
drain that never finishes is a node that never restarts;
`fabric-worker -drain-timeout` defaults to 30 s and the unit file's
`TimeoutStopSec=60` is set above it, since a drain systemd SIGKILLs through is a
drain that bought nothing.

Verified on real processes rather than only in the harness — fabricd, a worker,
a 20 s `probe.echo` in flight, one real SIGTERM:

| worker | SIGTERM mid-task | task outcome |
|---|---|---|
| `-drain-timeout 30s` | logged `draining`, stayed up 20 s more | **succeeded** |
| `-drain-timeout 0` | logged `stopping` at once, `complete … err="context canceled"` | **failed**, `WORKER_LOST` |

Three separate things can go wrong and each has its own assertion, all three
mutation-checked: `TestADrainingWorkerFinishesWhatItHasAndRefusesWhatItDoesNot`
(it must not cancel what is running — a drain that cancels is `Close` with a
longer name; it must refuse retryably; it must actually wait, or the caller
reaches `Close` while the handler is still going),
`TestDrainGivesUpRatherThanHangingForever` (the deadline), and
`TestADrainingWorkerReachesTheCoordinatorAsDraining` (the flag survives the
heartbeat and the store round trip into the coordinator's view, which is the hop
where losing it costs nothing visible).

Still open, unchanged: the op-lane epoch fence (spec debt by decision), and the
unbounded replay length itself — retention bounds the journal of tasks that are
*over*, not the journal of one long-running agent, which is the compaction
question the ratification row left ranked and deferred.

### 2026-09-04 — §22: the control surface, and the tape

§18's HTTP line, frozen since phase 0 and never built, is built. Two gaps
closed together because they were one gap: nothing could call a capability
except a Go program that imported this module, and therefore there was no place
an action could be *seen* on the way past. A fabric with no surface of its own
writes nothing to the corpus — 3,018 runs across six harnesses and zero fabric
rows, measured the day before this landed.

What it cost, before: seven separate probes (NATS, HTTP, `ss`, `pgrep`,
sqlite, `claude mcp list`, a throwaway coordinator) to answer "what is
running?", and a temporary fabricd on a temporary port to invoke one
capability. §22 has the whole argument; the table below is only what changed.

| § | Was | Now | Why |
|---|---|---|---|
| §18 layout | `cmd/fabricd/ … + HTTP (/tasks /workers /queues /approve)`, unbuilt | `cmd/fabricd/http.go`, plus `control.go`, `sched/explain.go`, `cmd/fabric/mcp.go`, `cmd/fabricd/tape.go` | Six verbs defined once in `package fabric`; three renderings that only marshal. |
| §18 `adapters/deck` | an adapter | **superseded** | The deck has no NATS client and never did. It becomes a client of fabricd's HTTP, which is the surface it needed all along. |
| §17 | no row for any of this | phase 9 | — |
| §9.2 `fabric.<cell>.task.submit` | refused (no subscriber, no client principal) | **still refused** | HTTP is a different trust boundary: a socket has a peer, a subject does not. Loopback-checked at bind, 0600 bearer token, and strictly more controlled than the filesystem access `fabric approve` already needs. |

**Two corrections this work forced**, both caught by running it against real
data rather than by reading:

1. **The grading key is not the run token and not the request fingerprint.**
   The plan prescribed `identity.ValueHash` over the run claim; `store.RunClaim.RunToken`
   hashes `run_id` and `minted_at_ms`, so every task's token is distinct by
   construction and `GROUP BY (task_id, harness)` would return one row per run —
   the exact query the tape exists to make answerable. The obvious substitute is
   worse: `store.Task.RequestFP` is `Capability.request_fp`, the digest of the
   request *type*, so it is identical for every call to a capability and would
   collapse a whole capability into one task. It is `capability + ":" +
   sha256(request)`, with `RequestRef` used when the request spilled to an
   object. Ceiling, stated in the code: two encodings of the same logical
   message hash differently.
2. **A finalized task cannot say where it ran.** `Commit` and `Fail` null
   `lease_owner` and `lease_node`, so the terminal row has no node — and a
   `PLACEMENT_DECIDED` with an empty node is not a placement record. The worker
   is lifted out of the `ASSIGNED` journal row, which is the only row that names
   it (`canonObj("worker", worker)` in `LeaseAt`), and the node is its first
   token. Lifting one field out of one row is not forwarding payloads.

**Metadata only, by decision.** Capability, node, worker, queue, attempt,
duration, §4.2 code, cost. No request or reply bytes ever: a forwarder that
shipped handler payloads would be an egress path sitting outside agentd's
`Append` redaction, which is the choke point that has to stay the only one.
The terminal event carries `task.Error.GetCode()` and not its message, because
the code is what a query groups on and the message is where a handler's own
words would leak. `-tape` is off by default — a coordinator that posts to a
daemon nobody asked for is a surprise, not observability.

**Pinned by** thirteen tests, every one mutation-checked.
`TestEveryAdvertisedToolReachesItsRoute` is the one that holds the invariant:
it asserts the tool count and then that each advertised MCP tool produces the
exact HTTP route it claims, so a tool that grew its own logic fails. Beside it,
`TestTheControlSurfaceRefusesToBindOffLoopback` (passed a nil fabric on
purpose: reaching route construction means the socket is already bound, and a
nil panic is a louder failure than a missed assert),
`TestNoTokenNeverReachesAHandler`, `TestATokenOtherUsersCanReadIsRefused`,
`TestAFabricRefusalIsAToolResultNotAProtocolError`,
`TestTheCursorPassesTasksThatFinishInTheSameMillisecond` (finalized_at is
milliseconds and ties are ordinary, so the cursor is the pair),
`TestTheTapeCarriesTheCodeAndNotTheMessage`,
`TestTheGradingKeyGroupsTheSameCallAcrossRuns` (holds `RequestFP` constant
while varying the request, so it cannot pass through the type fingerprint), and
`TestPlacementAndOutcomeBothNameTheNodeThatRanIt` (first asserts the finalized
row's lease columns are empty, so it would fail if it stopped reading
`ASSIGNED`).

**Verified live**, end to end, which is what found both corrections: MCP stdio
→ fabricd HTTP → a real probe worker → `{"text":"hello over mcp"}`, and the
corpus then reading

```
fabric|2|2                            -- harness, runs, runs with a task_id
probe.echo:cfee3cb1…|2                -- two identical requests, one task id
probe.echo:fd856ab2…|1                -- a different request, its own
```

with the run's events reading `RUN_STARTED → STEP_STARTED → PLACEMENT_DECIDED →
TOOL_CALL_STARTED → TOOL_CALL_COMPLETED → RUN_COMPLETED`, every row carrying
`native` (the fabric name), `capability`, `queue`, `node` and `worker`.

Still open: observed latency from the tape feeding back into `Explain`'s
scoring — the tape is the prerequisite, the scoring change is its own decision
once there are enough rows to learn from. And cross-run dedupe of tool results
remains permanently out of scope: the fingerprint groups, it never skips work.

### 2026-09-04 — a scrape surface, because both live-gate findings were invisible from outside the process

fabric had no observability surface at all: no prometheus, no expvar, no
`/metrics`, no pprof, no HTTP *server* anywhere, and `internal/telemetry` is
propagator-only by deliberate design. That is not academic. The deposed leader
on the op lane — 15 worker op timeouts, 4 of 12 tasks drained over a 45 s dwell
— was measured by a purpose-written test, because nothing in a running fleet
reports an op timeout. `placeBudget` exists precisely because a long cycle
stalls every worker op, and there was no way to see a cycle's duration.

`fabricd -metrics 127.0.0.1:9100` (empty default, so no listener unless an
operator asks) serves Prometheus text format, hand-written, no new dependency.
Coordinator only: the ledger already knows per-node worker health
(`last_heartbeat_at`, `lease_node`, `reserved_json`) and a worker stall surfaces
as a failed completion, so a second listener per node would be N scrape targets
duplicating one.

**Counters come from memory, gauges come from SQL.** A counter must never be
derived from `task_events`, because `PruneEvents` deletes rows: a counter read
off that table decreases, and `rate()` reads a decrease as a reset that never
happened — the alert on "completions stopped" fires because the retention sweep
ran, and the real outage it was written for is indistinguishable from the false
one. `TestPruningTheJournalNeverMovesACounterBackwards` is that rule made
executable, and the sweep in it has to delete a nonzero number of rows or the
assertion holds for the boring reason.

**The scrape goroutine never touches cycle-goroutine state.** `c.sick` and the
`pass` maps carry no lock because one goroutine owns them (§8's `serial()`), so
gauges come off `store`'s read pool — which exists for this ("r is a read-only
pool so Watch, Await and the HTTP surface never queue behind the scheduler's
writes") — and the one number that lives only in the cycle's head, how many
nodes are quarantined, is published to an atomic at the end of every cycle
rather than read. Published from `cycle()` and not from `expired()`: a
quarantine window *ends* with no reaping to notice it, and a gauge that only
moves when something expires would read 1 forever on a quiet fabric.

**Every label value comes from a bounded set.** Queue ids are seeded, task
states carry a CHECK, node names are the fleet, outcomes are literals in
`sched/metrics.go`. Never `worker_id`: it is `<node>.<boot_id>` and mints a
fresh value on every worker restart, so a series labelled by it grows without
bound on exactly the flapping node that most needs watching.

The names are a contract the same way the subject table is — a dashboard
written against `fabric_tasks{queue,state}` breaks if one is renamed:

| Metric | Type | Source |
|---|---|---|
| `fabric_sched_cycles_total` | counter | `cycle()` |
| `fabric_sched_cycle_seconds_total` | counter | `cycle()`, wall clock; float, because a truncating integer counter reads 0 for hours on millisecond cycles |
| `fabric_sched_place_budget_exhausted_total` | counter | `place.go`, where the Warn already fires |
| `fabric_coordinator_bytes_in_total` | counter | existing `BytesIn()` (Invariant III's spill rule) |
| `fabric_store_write_txns_total` | counter | existing `Txns()` (§5.3's RENEW batching) |
| `fabric_nodes_quarantined_total` | counter | per node per cycle, beside the quarantine Warn |
| `fabric_leases_expired_total{outcome}` | counter | the reaper's three-way CASE: `requeued` \| `blocked` \| `failed`, per **task** |
| `fabric_assign_total{outcome}` | counter | `placed` \| `unreachable` \| `malformed` \| `refused` \| `stale_coordinator` |
| `fabric_unauthorized_total{op}` | counter | `journalUnauthorized`, the one funnel all three §A.3.5/§A.3.6 denial sites meet at |
| `fabric_tasks_completed_total{outcome}` | counter | `onComplete`'s two branches, past the fence |
| `fabric_tasks{queue,state}` | gauge | `Store.TasksByQueueState()` |
| `fabric_node_running{node}` | gauge | `Store.RunningByNode()`, off `tasks.lease_node` |
| `fabric_node_reserved{node,resource}` | gauge | existing `Store.ReservedByNode()` |
| `fabric_worker_heartbeat_age_seconds{node}` | gauge | freshest heartbeat on the machine |
| `fabric_worker_draining{node}` | gauge | 1 only when *every* worker on the node is draining |
| `fabric_nodes_quarantined` | gauge | published by the cycle |
| `fabric_queue_weight`, `_max_running`, `_spent_micro{queue}` | gauge | `Store.Queues()`; budget exhaustion was invisible before |

The two granularities in that table are the point of
`TestExpiriesCountPerTaskAndQuarantinesCountPerNode`: a machine that dies
holding four leases produces four expiries and **one** quarantine charge.
Charging per task would quarantine on the first death, which is the ordinary
event the threshold exists to look past.

Writing the tests against the exposition **text** rather than against struct
fields is what found the one real bug in the first draft: `_heartbeat_age` and
`_draining` iterated over workers, so three adapters on one GPU emitted the same
label set three times — and Prometheus rejects a scrape with a duplicate series
*whole*, so one repeated line would have cost every other metric too. Label
values are escaped by hand (`\`, `"`, `\n`) and emitted with `%s` inside literal
quotes, never `%q`, which would escape the escaping a second time.

Verified on real processes, not only in the harness — fabricd with
`-metrics 127.0.0.1:9109`, a real worker over NATS, `probe.echo` in flight:

| action | what the scrape said |
|---|---|
| two 120 s probes placed | `fabric_assign_total{outcome="placed"} 2`, `fabric_node_running{node="omen"} 2`, `fabric_node_reserved{node="omen",resource="cpu_milli"} 2000` |
| `kill -9` the worker, wait past `LeaseTTL` | `fabric_leases_expired_total{outcome="requeued"} 2`, both tasks back to `eligible` |
| two 3 s probes to completion | `fabric_tasks_completed_total{outcome="succeeded"} 2`, `fabric_sched_cycle_seconds_total 0.006078893` |
| `POST /metrics` | 405 |

Mutation-checked: point the quarantine counter at the expiry family and
`TestExpiriesCountPerTaskAndQuarantinesCountPerNode` goes red; group
`RunningByNode` by `lease_owner` and `TestNodeGaugesAreLabelledByNodeNotByWorkerID`
reports three series where the fleet has one machine; read `c.sick` from the
handler instead of the atomic and
`TestScrapingNeverReadsTheCycleGoroutinesState` fails under `-race`.

Skipped on purpose: histograms (`_seconds_total / _cycles_total` gives the mean
per scrape via `rate()`, which is what `placeBudget` is judged against — add
buckets when someone alerts on a percentile); `capability` as a label
(operator-defined, unbounded in principle); a worker-side listener; an OTel
exporter, which is a separate decision with its own dependency question; and
`/debug/pprof`, a different endpoint with a different threat model that should
never be folded into `-metrics`.

Still open, unchanged: the op-lane epoch fence (spec debt by decision) — worth
noting that `fabric_assign_total{outcome="unreachable"}` and
`fabric_unauthorized_total` are the two series that would have shown the deposed
leader in production rather than in a bespoke test.

## 23. Integration blueprint: one durable agent-to-model-to-device path (2026-09-04)

This section is the outcome of a ponytail review across `fabric`, `agentd`, the
`realnode-fleet` checkout, and `ipad-lab/host/halgw`. It is the one plan for
making those pieces a user-visible system. It does not replace the ownership
split in NORTHSTAR; it makes the split real at the seams.

### 23.1 Verdict

**Keep halgw. Do not rewrite it wholesale before integration.** It is the
anti-corruption layer around three physical transports, mixed firmware,
connection pooling, the presentation lease, and at-most-once device calls.
Fabric should place and fence work; halgw should continue to know how a pad or
camera is actually spoken to.

The present pieces are adjacent, not composed:

```
caller -> Fabric -> agent.run -> worker-local HTTP LLM -> agentd built-ins
       -> Fabric -> llm.generate
       -> Fabric -> device.{query,command,admin} -> halgw -> device
```

The target is one chain:

```
user / deck / MCP
        |
        v
durable agent.run task + fenced agentd journal
        |
        +-> delegated child llm.generate task -> placed model -> token stream
        |
        +-> delegated child device.query / command / admin task
                |             admin parks here for durable approval
                v
              halgw -> nodehald / noderender / vizvim -> physical device
```

Every child call is named by `{parent run, step, tool_call_id}` and linked to
the parent task. A resumed agent retrieves the same child task/result; it does
not submit a second model call or actuator command because its own journal was
temporarily unreadable.

### 23.2 Stop-ship correctness gates

These precede new composition. Metrics are not a prerequisite.

1. **Bind built-in tools to the per-run durable workspace.** The deployed worker
   currently builds `facade.Builtins` once against the shared
   `-agentd.workspace` (`cmd/fabric-worker/main.go`), while the adapter creates
   and mirrors `<base>/.fabric-agentd/<task-hash>` (`adapters/agentd/workspace_gate.go`).
   The prompt names the child but the tool closures retain the parent. Replace
   `Config.Tools []Tool` with a per-attempt factory, constructed only after
   `ws.root` exists. The real built-in `write_file`, `edit_file`, `read_file`,
   `grep`, and `bash` must all use and mirror the same child root.

2. **Make the agent journal fail closed.** A dedupe-read error must stop the
   step before an LLM or tool call. A committed `TOOL_CALL_STARTED` row must be
   a precondition for executing the tool. A terminal append error must be
   returned, not discarded. After a non-idempotent effect, failure to persist
   its result is `needs_review`, because the physical/external outcome is
   ambiguous. `EndRun`, status, progress, and checkpoint events must not claim
   success when their writes failed. An advisory snapshot may fail without
   correctness loss, but its `CHECKPOINT_SAVED` event may only follow an actual
   save.

3. **Cancel standalone execution when its lease is lost.** The standalone
   heartbeat currently exits on `ExtendLease` failure without cancelling the
   active run. Renewal failure must cancel the run context, and standalone
   journal writes need an owner/generation fence so an old and recovered worker
   cannot both append.

4. **Close standalone agentd's default network boundary.** Default to loopback.
   Refuse a non-loopback bind without a bearer token, remove wildcard CORS, and
   constrain a request-selected workspace to a configured root. The current
   `0.0.0.0`, empty-token default plus caller-selected workspace and shell/file
   tools is remote agent execution as the daemon user, not a local default.

5. **Make a halgw boot fence atomic with dispatch.** The Go adapter currently
   calls `/describe`, compares `boot_id`, then calls `/call`; a reconnect can
   occur between the two. Add `expected_boot_id` to `/call`. Under one endpoint
   lock, halgw verifies the current device/connection generation, sends once,
   and returns the generation attached to that exact call. The Go adapter must
   never label an already-completed call with a later `/describe` result.

The gate is falsifiable: inject a failure at every journal read/write boundary,
reconnect the device between fence and send, and kill a worker after a real
built-in file write. No unjournaled effect runs, no completed effect repeats,
and the resumed node sees exactly the private workspace the first node wrote.

### 23.3 Harden halgw without replacing it

Do these small changes before a new implementation language:

1. Replace `HTTPServer` with `ThreadingHTTPServer`. Per-endpoint locks already
   preserve serialization at the device; the HTTP process should not serialize
   unrelated pads, `/list`, and `/describe` behind a 20–60 second operation.
2. Reload `fleet.json` atomically on revision/mtime change. `REGISTRY` is built
   only at process start today, so enrollment changes require a restart.
3. Add Fabric capability withdrawal/replacement. After the reachable roster is
   empty, the adapter currently clears its private list but cannot remove the
   old advert; status can say a provider exists while every handler refuses it.
   The store and placement view need a tombstone or atomic
   `ReplaceCapabilityInstances`, not a log-only degraded state.
4. Route only to a compatible door. A caller that names `time.now` should not be
   placed on a render or camera endpoint. The agent/device client derives the
   required `kind` from the reviewed verb table or a live description and sends
   it as a placement attribute. Actuator calls must name an endpoint explicitly.
5. Add `-halgw.token-file`; do not infer a service credential through `$HOME`.
   The shipped systemd template deliberately does not choose `User` or `HOME`.
6. When Go loses the gateway response after dispatching a command/admin call,
   report `INTERRUPTED_NON_IDEMPOTENT` / effect unknown. Fabric already clamps a
   non-idempotent task to one attempt, so it will not auto-run twice; the missing
   part is telling the operator not to resubmit blindly.

### 23.4 The delegated child-call boundary

A Fabric worker principal is intentionally not a general client principal, and
a worker-only `Fabric` has no coordinator store. Do not solve composition by
granting every worker permission to submit or publish every command subject.

Add one coordinator-mediated delegated-call operation with this contract:

- caller proves its live parent `{task_id, lease_epoch, worker_id, run_token}`;
- requested capability is allowed by the parent capability's delegation policy;
- coordinator creates/returns a child task with `parent=<cell>/<task_id>`;
- idempotency key is derived from the parent run and semantic step/tool key;
- the child carries the parent's trace and a narrower principal;
- losing the parent lease cancels its wait, not the already-durable child row;
- resume looks up the child by idempotency key and observes the original result;
- child admin approval remains a coordinator decision and cannot be answered by
  the worker that requested it.

This boundary is useful beyond agentd: a cell adapter, workflow, or future UI
automation can compose capabilities without turning a worker credential into a
fleet-wide ambient authority.

### 23.5 Route agent LLM turns through Fabric

Agentd needs a `ChatCompleter` interface instead of constructing one concrete
HTTP client inside every loop. Keep the direct HTTP implementation for
standalone mode and add a Fabric implementation backed by delegated
`llm.generate` child tasks.

The current LLM proto is too narrow for this: it must represent tool
definitions, assistant tool calls, tool results, finish reason, usage, and the
servers' optional reasoning content without flattening them into text. Extend
the additive v0 wire before replacing the client. `RunRequest.model` must become
the `model` placement constraint it already claims to be; it is currently
ignored in favor of the worker's fixed config.

The selected capability owns timeout policy. Agentd's fixed 60-second model
deadline is shorter than llama-swap's documented 40–60 second cold swap plus
generation. Carry separate queue/swap/generation deadlines or use the selected
capability timeout; never make a healthy cold load indistinguishable from a
wedged backend.

The child LLM task's result is the durable response. Token streaming is a UX
projection of that task, not a second durable truth: stream partial text through
Fabric's Reliable/Block lane, assemble and commit the final response, then let
agentd journal `LLM_CALL_COMPLETED` before executing any returned tool call.

Routing hosted models this way also removes provider API keys from `agent.run`.
The OpenAI-compatible worker owns its provider credential; a resumed agent on
another node only needs authority to request `llm.generate`, not access to the
coordinator's SQLite vault.

### 23.6 Give agentd typed device tools

Expose three tools, not one arbitrary escape hatch and not one tool per firmware
verb:

| agent tool | Fabric capability | delivery | policy |
|---|---|---|---|
| `device_query` | `device.query` | durable child or low-latency delegated query | read-only, idempotent |
| `device_command` | `device.command` | durable child, one attempt | external/reversible, non-idempotent |
| `device_admin` | `device.admin` | durable child, initially blocked | dangerous/destructive, non-idempotent, human approval |

Each takes `endpoint`, `method`, `args`, and optional `boot_id`; the wrapper
checks the reviewed lane table and live description before delegation. Unknown
verbs fail into admin. The child task id is journaled as the tool receipt. A
replay awaits the same child and never issues the physical command again.

For admin, agentd parks while the child is blocked. The deck/MCP surface shows
the endpoint, method, risk, parent run, and exact approval command. Approval
releases the child once; rejection returns a durable tool failure to the parent.

### 23.7 User surface and timeout recovery

The minimum valuable journey is:

1. user starts one run and selects a model constraint, not a host;
2. Fabric shows which model/provider was selected and why;
3. the agent queries a device through halgw;
4. a normal device command executes once;
5. an admin command appears in one approval queue and executes once after
   approval;
6. killing the agent node resumes the run elsewhere without recalling a
   completed model turn or repeating a completed device command;
7. the event stream ends explicitly and the same run/task identifiers remain
   visible in CLI, HTTP, MCP, and the deck.

`POST /call` also needs an idempotency key and must return `task_id` after submit
even when Await times out. The task continues durably today, but HTTP/MCP drops
the identifier on that error, leaving a user unable to inspect/cancel it and
tempting a duplicate manual submission.

### 23.8 Raw latency baseline and budgets

These are review evidence, not a replacement for the metrics work:

| path | observed | interpretation |
|---|---:|---|
| local Fabric `/status`, 30 reads | 0.00049 s min / 0.00058 s mean / 0.00086 s max | control HTTP is not the bottleneck |
| local agentd `/health`, 30 reads | 0.00048 / 0.00058 / 0.00098 s | daemon HTTP is not the bottleneck |
| local llama-swap `/v1/models`, 30 reads | 0.00014 / 0.00018 / 0.00043 s | model listing is cheap locally |
| live halgw `/list`, devices unavailable | 4.02 s | two safe probe attempts dominate |
| two concurrent halgw `/list` reads | 4.02 s and 8.04 s | single-threaded HTTP head-of-line blocking is real |
| current live task ledger, local probe | 0.154 s end-to-end with a 0.150 s handler | about 4 ms fabric overhead in this sample |
| current live task ledger, remote probes | 0.198–0.210 s with 0.156 s handlers | about 42–54 ms queue/placement/link overhead in these samples |
| current live hosted LLM success | 1.016 s end-to-end | one sample; almost all backend generation |
| prior real-fleet pinned `Do`, 50 calls | Pi p50 0.3 ms / p95 2.0 ms; Fedora p50 3.0 ms / p95 12.6 ms | direct command lane is already cheap |
| prior kill/failover gate | first reap about 31.6–33.6 s | lease detection dominates recovery |
| device evidence | cast p50 22.9 ms to glass; capture about 535 ms | physical/device work dominates its healthy path |

First latency goal: stream the first useful token/event instead of waiting for
the full LLM response. Second: remove gateway-wide head-of-line blocking. Do not
trade either for unfenced execution. Record queue delay, model swap, TTFT,
generation, tool time, workspace sync, approval wait, and recovery as separate
boundaries when the metrics layer is ready.

### 23.9 Delivery order and acceptance gates

1. **Correctness repair:** per-attempt built-ins, fail-closed journal, standalone
   lease cancellation/fencing, safe standalone bind.
2. **Gateway hardening:** atomic boot fence+call, threaded HTTP, registry reload,
   capability withdrawal, ambiguous-effect classification.
3. **Composition primitive:** scoped delegated child calls with stable
   idempotency and parent linkage.
4. **Fleet LLM:** complete wire, Fabric `ChatCompleter`, model constraint,
   backend-aware timeout, then tokens over the reliable stream.
5. **Fleet tools:** query, command, admin; durable child receipts and one approval
   path.
6. **Portability:** remote secrets no longer needed for model calls; add a
   Darwin secure-workspace implementation before advertising `agent.run` on the
   Mac. Until then, only Linux workers may advertise it.
7. **Operations:** canary/drain/update workflow, automated credential renewal,
   and replicated coordinator recovery. These follow the end-to-end product
   gate, not precede it.

The final gate is NORTHSTAR's two-node kill test plus a real device:

- a completed LLM turn is not recalled;
- a completed built-in write is present on the survivor;
- a completed device command is not resent;
- an interrupted non-idempotent command is marked effect-unknown and parked;
- `device_admin` remains blocked across coordinator/worker restart, and one
  approval causes one physical send;
- a stale boot id prevents the send under an adversarial reconnect;
- cancellation reaches model, child task, stream, and device wait;
- the user receives the same run id, child task ids, streamed tail, and terminal
  event after failover.

### 23.10 Go rewrite trigger and source of truth

Reconsider a Go halgw only after the changes above if at least one is true:

- the hardened gateway remains material in measured p95/p99 call latency;
- cast or another high-rate stream must move through the gateway process;
- Python cannot make generation-check plus one physical send atomic;
- deployment/crash behavior, rather than a device, is a demonstrated outage
  source.

Until then, a rewrite risks re-learning the mixed-firmware and at-most-once
rules already encoded in `halgw.py` without creating the missing agent/LLM/tool
composition.

This file is the design source. `../fabric-fleet` is a checkout of the
`realnode-fleet` branch used for live-provider work, not a second blueprint.
Hosted-provider changes on that branch and fixes on `main` must merge through
normal commits before a release; neither checkout should receive a hand-kept
copy of this section.
