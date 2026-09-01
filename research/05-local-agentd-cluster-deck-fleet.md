# Research 05 — What already exists locally: agentd, Agent-GO/cluster, model router, control-deck gate, machine fleet (2026-09-01)

## A. `agentd` — the live runtime (10,100 LOC Go, running on `:4244` right now)

Extracted from Agent-GO at `c487bde3f`; the actor/scheduler/cluster world was deliberately **not** carried over (`agentd/ORIGIN.md`).

### 1. SQLite journal schema — `internal/core/runlog_sqlite.go:120-241`

```sql
run_events(run_id TEXT, seq INTEGER, ts INTEGER, type TEXT, payload_json TEXT,
           agent_id INTEGER, correlation INTEGER, conversation INTEGER,
           metadata_json TEXT, dedupe_key TEXT, PRIMARY KEY (run_id, seq))
runs(run_id PK, started_at, ended_at, status DEFAULT 'running', last_seq,
     thread_id, lease_owner, lease_expires_at, last_heartbeat_at,
     current_step, max_steps, run_timeout_sec, waiting_reason, last_error)
snapshots(id PK AUTOINCREMENT, run_id, seq, created_at, schema_version,
          codec DEFAULT 'gzip+cowrie', payload_blob BLOB, size_bytes, UNIQUE(run_id,seq))
```
Indexes: `idx_run_events_{ts,type,correlation}`, `idx_runs_{status,thread,lease}` (`runs(status, lease_expires_at)`), `idx_snapshots_run(run_id, seq DESC)`, and the load-bearing one — `CREATE UNIQUE INDEX idx_events_dedupe ON run_events(run_id, dedupe_key) WHERE dedupe_key IS NOT NULL` (`:214`). Seq is assigned *inside the tx in SQL* (`:348` `SELECT COALESCE(MAX(seq),0)+1 ... RETURNING seq`). WAL + `synchronous=NORMAL` + 5s busy timeout (`:60`). Secrets redacted at the single write path (`:326`).

**Leases already exist and are correct.** `TryAcquireLease` (`:735`) is a conditional `UPDATE ... WHERE (lease_expires_at IS NULL OR < now) AND status IN (...)` checking `RowsAffected()==1`; `ExtendLease` (`:759`) requires `lease_owner = ?`; `FindRecoverableRuns` (`:802`) picks up expired-lease runs. Defaults: 30s lease, 10s heartbeat, 15s scan (`recovery.go:60-66`).

**Gap for the fabric:** owner is a string UUID with no **epoch/fencing token**. A slow worker whose lease expired can still `Append` events. Adding `runs.lease_epoch INTEGER` and an epoch predicate on the event insert is a ~15-line change.

### 2. Run/step/event model — `runlog.go:29-78`, `agent_loop.go`, `recovery.go`
36 event types (`RUN_*`, `STEP_*`, `TOOL_CALL_*`, `LLM_CALL_*`, `TEXT_MESSAGE_*`, `CONFIRMATION_*`, `PLACEMENT_DECIDED`, AG-UI-shaped). 11 run statuses (`runlog_sqlite.go:701`): queued/running/paused/paused_requested/awaiting_approval/completed/failed/cancelled/timed_out/stuck/needs_review.

Replay is **dedupe-key-driven, not pure event-sourcing**: `llmDedupeKey(step) = "llm:<n>"` (`agent_loop.go:411`), `toolDedupeKey(step, toolCallID)` (`:585`). Resume = load latest gzip+json `Snapshot` (`snapshot.go:29-63`), then `analyzeEvents` (`recovery.go:370`) classifies every post-snapshot tool call as completed / incomplete-idempotent / incomplete-non-idempotent. Non-idempotent interrupted calls park the run in `needs_review` until a human posts `resume?interrupted=fail` (`FailInterruptedTools`, `recovery.go:443`). **`Tool.Idempotent` is what makes crash-resume safe, and the fabric's Capability trait must carry it.**

### 3. Tool registry — `core/tool.go` (71 lines)
```go
type Tool struct {
	Name, Description string
	Parameters map[string]any // JSON Schema
	Risk       ToolRisk
	Idempotent bool
	Run        func(ctx context.Context, args map[string]any) (string, error)
}
type Registry struct { names []string; tools map[string]Tool }
```
Insertion order preserved for prefix-cache stability. `tools/builtin.go:15-40` defines all 8 built-ins in 25 lines. Remote tools discovered from control-deck's `GET /api/tools/catalog` and registered as bridge tools (`agent_loop.go:663-717`). **This is already 90% of "Capability".**

### 4. Approval broker — fully persisted, no broker object (README "in-memory until M3" is stale)
`agent_loop.go:612 requestApproval` journals `CONFIRMATION_REQUESTED` with dedupe key `approval-req:<step>:<toolCallID>`, checkpoints the pre-step state, sets `status=awaiting_approval`, and returns `ErrSuspended` — goroutine exits, **lease is released**. `POST /approve` journals `CONFIRMATION_APPROVED` under dedupe key `approval:<requestID>` (`server.go:1187`) and re-queues; replay reads the decision instead of asking twice. Survives reboot. **Durable HITL pattern the fabric should copy verbatim.**

### 5. HTTP surface — `server.go:154-181`
`/health`, `/providers`, `GET|POST /runs`, `/runs/*/events` (SSE + AG-UI mapping), `/pause`, `/resume`, `/status`, `/approve`, `/reject`, `/cancel`, `GET /runs/*`. Optional bearer (`AGENTD_TOKEN`), egress guard at boot (`server.go:110`).

### 6. `llm_client.go` — OpenAI-compatible only, **no streaming**
`ChatCompletion` (`:142`) is a single POST + `io.ReadAll`; `Stream bool` (`:97`) never set. Provider presets (`server.go:262-345`): ollama, deepseek, cerebras, openrouter, anthropic, llama.cpp. `ChatMessage` carries `ReasoningContent`.

### 7. `dag.go` — 129 lines, dead code.

### 8. Workers / children / GPUs
`RecoveryConfig.WorkerID` is a per-process UUID (`recovery.go:32`); no worker table, no capability advertisement, no discovery. Two agentd processes on the same DB file would correctly compete for leases. **Parallel child runs across GPUs exist only in README.** No fan-out, no placement beyond `PLACEMENT_DECIDED`.

**REUSE:** journal schema, dedupe/idempotency, lease+recovery, durable approvals, `Tool`/`Registry`, snapshot codec, run status enum. **REPLACE:** `llm_client` (streaming; `llm.generate` as capability), routing switch, worker identity (table + epoch). **IGNORE:** `dag.go`, `brokerStats`.

## B. `Agent-GO/cluster` — superseded

```go
// cluster/bus.go
type MessageBus interface {
	Publish(ctx context.Context, targetNode NodeID, msg *core.Message) error
	Subscribe(ctx context.Context, nodeID NodeID, handler func(*core.Message)) error
	Close() error
}
// cluster/types.go:33
type Capability struct { Kind string; Name string; Tags []string } // kind: "agent"|"tool"; tags: ["llm","gpu"]
type NodeInfo struct { ID NodeID; Role NodeRole; Addr string; Capabilities []Capability }
```
`Registry` (`registry.go:8-58`) is a 17-method interface mixing discovery, consistent-hash placement, health. Nodes advertised by a `[]NodeInfo` literal passed to the constructor; `DynamicRegistry` adds Register/Unregister but no gossip, no persistence.

Heartbeats: POST every 5s, 3s timeout (`heartbeat_client.go:29-33`). `HealthManager` ticks 5s, degraded at 10s, unhealthy at 30s. **No leases, no fencing.**

`load_balancer.go`: RoundRobin / LeastPending / WeightedHybrid (0.4 health + 0.4 pending + 0.2 tools). No GPU/VRAM/residency awareness.

`tls_config.go:11-25` is a clean `disabled|enabled|mutual` TLS loader + cert generator (`tls_cert_gen.go`).

**SUPERSEDED.** Carry the `Capability{Kind,Name,Tags}` vocabulary and `tls_config.go`; ignore bus/gateway/registries/delta_bus. Message vocabulary is transport-typed (`MsgToolRequest/...`), not Command/Event/Query.

## C. Smart Model Router — `Agent-GO/tools/llm_router.go`

```go
type ModelTier string // local, free, superfast, fast, balanced, reasoning, coding, elite, vision
type ModelPreset struct {
	Name, Provider, Model, BaseURL, Description string
	Tier        ModelTier
	AvgLatency  time.Duration
	CostPer1k   float64
	ContextSize int
}
```
`GetBestFor(useCase)` (`:503`) is a hardcoded switch. Nothing knows whether a model is *resident in VRAM* — on llama-swap the dominant cost (cold 35B load ~60s per `evict_costs` in `~/.config/llama-swap/config.yaml`).

**REUSE the descriptor, REPLACE the selector.** Add `Resident bool` + `LoadCostSec int`.

## D. control-deck — `~/Documents/INIT/control-deck`

**`lib/approvals/gate.ts`** — `gateToolCall(options) → GateVerdict{decision:"approved"|"denied", reason, approvalId?}`. Modes: `never`, `ask`, `cost` (threshold default 0.05 USD), `side-effect` (gate when risk > `low_write` or `requiresApproval`). `perTool[name]` overrides; `runs.autoExecuteTools=false` master switch (`:105-119`). Approval record: id `appr_<rand>`, runId, threadId, toolName, toolArgs, estimatedCostUsd, reason, status. Wait is a 250ms poll with deadline (`:190-196`). Timeout ⇒ auto-deny persisted. **Fail-safe (`:207`): on gate failure, unknown or side-effecting tools are denied, read-only tools pass.**

`lib/tools/manifest.ts:37`:
```ts
export interface ToolManifestEntry {
  name: string; risk: RiskLevel; sideEffect: SideEffectKind;
  allowInVoice: boolean; allowInMcp: boolean; requiresApproval: boolean;
  timeoutMs: number;
  redactForLog?: (args) => Record<string, unknown>;
  dynamicRisk?: (args) => RiskLevel;  // http_fetch GET vs POST; git status vs commit
}
```
`RiskLevel = read_only | low_write | medium_write | high_write | sensitive | dangerous`; `SideEffectKind = none | reversible | persistent | external | destructive | security_sensitive`. Unlisted ⇒ `medium_write` + approval.

**Mirror in fabric Grant/Capability:** `dynamicRisk`, two-axis risk/side-effect, `timeoutMs`, `redactForLog`, caller-modality flags. **Adopt the deck's model** over agentd's flat `ToolRisk`.

## E. Machine inventory

| Machine | OS / arch | GPU / RAM | Runs today (verified) | Reached by | Would advertise |
|---|---|---|---|---|---|
| **omen** (this Fedora box) | Fedora 43, Wayland, x86_64 | RTX 3090 24 GB, 30 GB RAM | `llama-swap :8080` (`qwen3.5-9b`/`q9`, `qwen3.6`/`q36`, `qwen3.5-35b`/`L`; evict costs 40/60s) → `llama-server :10004` (Qwen3.6-35B-A3B IQ4_XS, 262k ctx); **`agentd :4244`**; control-deck `:3333`; fleethub `:7475`; OTA `:8079`; asterisk; ComfyUI | local; tailscale `100.108.6.13` | `llm.generate` (cuda, 24GB, swap-evicting), `agent.run`, `tool.bash/fs`, `image.generate`, `fleet.*`, `cast.h264` |
| **depths-mac** (Mac Studio) | macOS 26.4, arm64 | M3 Ultra, 96 GB unified; ~70-75 GB for weights | `:8090` mlx-dspark (Qwen3.8-27B-4bit + spec decode, streams `reasoning_content`); `:9931` Llama.app GGUF (Qwen3.8-27B-Q8, gemma-4-26B-A4B MoE + vision); `:8080` vizvim web; LM Studio, Pi, Hermes, cua-driver-rs; colima | `ssh depths-mac` → `dog@100.106.156.40`; key auth | `llm.generate` (metal, 96GB, MoE 87 tok/s), `llm.vision`, `voice.*`, `bench.run`, `container.run` |
| **iPad fleet b/c/d/e** | iOS 8.4.1, armv7s, jailbroken | no GPU compute; display sinks | nodehald `tcp/7473`, noderender `:7474`, vizspring cast `:7476`; keepawake | LAN only: b `10.0.0.32`, c `10.0.0.85`, d `10.0.0.134`, e; key `~/.ssh/ipad_lab`; token in `host/nodectl/fleet.json` | `display.show`, `display.cast` (H.264 22.9ms p50), `sensor.camera`, `wall.macro` — **sinks, not workers** |
| **Fire TV Cube** | Fire OS 6.7 | — | ADB `10.0.0.172:5555`; `firetv-mcp/server.py` | adb | `display.launch`, `input.press`, `screen.capture` |
| **Hetzner** | Linux | CPU only | nginx, `/var/www/femiadeniran.com` | `ssh -i ~/.ssh/hetzner root@46.62.210.42` | `publish.static`, `http.ingress` — the only public-IP node |

Fleet controller notes: **fleethub already holds 60-second controller leases** and lapses them on stop. The `viznode-fleet-smoke.timer` was disabled because it stole leases from the hub every 30 min: **two controllers on one resource is a live, already-experienced failure mode.** "One owner of the level-10000 window" (`fleet-live-cast.md`) is exclusive Resource acquisition by another name.

## Verdict

**REUSE:** agentd's journal schema + dedupe index, lease/heartbeat/recovery loop, durable approval-via-journal, `Tool`/`Registry`, snapshot codec, `Tool.Idempotent`; control-deck's `ToolManifestEntry` risk model and fail-closed gate; `cluster/tls_config.go`.

**REPLACE:** agentd's LLM client (streaming, capability-shaped); worker identity → worker table + `lease_epoch` fencing; the model router's switch → resource-aware placement using residency and measured tok/s.

**IGNORE:** `agentd/dag.go`; all of `cluster/`'s bus, gateway, registries.

**Headline: agentd already is a single-node fabric worker with correct crash semantics.** The blueprint's job is to add worker identity, a bus, and typed tasks around it — not to rebuild the durable core.
