# Research 07 — Local Go/infra projects that already implement fabric pieces (2026-09-01)

Scanned 20 projects under `~/Documents/Project/`. Skipped agentd, Agent-GO, control-deck, fleet (research 05).

## Table

| Project | What it is | Fabric concept it already implements | Verdict |
|---|---|---|---|
| **DeepData** (Go, active, `develop` + 3 worktrees) | Vector store / agent-memory platform, agent-first redesign in flight | Lease + **epoch fencing**, quorum, failover; CRC journal + snapshot + **durability classes**; **schema registry** (`api/contract`); typed error taxonomy; **checks→promotions→ledger** gates | **REUSE** |
| **cogs/cowrie** (Go/Rust/Py/TS) | Deterministic content-addressable binary codec, `COWR` v1 | **ObjectRef** — content address = multihash SHA-256 of canonical bytes | **REUSE** |
| **cogs/shard** (5 langs) | Binary container, 64B header, CRC32C, O(1) name lookup, role/profile byte | Blob container / object-store on-disk format | **REUSE** |
| **cogs/glyph** (Go/Py/JS) | Canonicalization + fingerprint + patch-with-precondition + **GS1 stream framing** | **Streams** (framed, base-hash-checked), Cell state identity | **REUSE** |
| **intent** (Rust daemon + TS app) | Desktop time-block planner with an honest daemon | **SQLite journal** with prev_hash chain + `verify`; idempotent tick scheduler; binding commit state machine | **REUSE** |
| **poster-agent** (TS + Py worker, active) | Poster-design policy search | **Worker protocol** (JSON-line envelope over stdio, root-jailed); SQLite STRICT ledger w/ migrations; human-approval gate | **REUSE** |
| **AutomatonOne** (Go, 1.2k LoC) | plan→ReAct→reflect→consolidate agent | **Agent loop** as a capability; tool registry; sandboxed code-exec | LEARN-FROM |
| **hermes-agent** (Python) | Agent harness, 90+ tools | **Approvals** (dangerous-command regex table + smart auto-approve); ACP agent manifest | LEARN-FROM |
| **schema-core** (Py) | Certify-before-plan reasoning loop | Append-only Timeline; **single actuation channel** | LEARN-FROM |
| **evalharness** (Py) | Single-file eval spine + SQLite | Task/Case/Runner/Record; run cache keyed by input hash | LEARN-FROM |
| **deepseek-harness** (TS, vendored) | DeepSeek's agent harness | Reference package split `jobs/schedule/guard/acp/sandbox/subagent/spill/storage/identity` | LEARN-FROM |
| **forge** (Rust) | WASM creative engine | `forge-core` command/event bus + undo; `forge-state` event-sourced + CRDT | LEARN-FROM |
| **QUASAR-DC v2.0** (spec) | Memory-centric LLM inference silicon | **Evidence bands A/B/C**; work-class-aware scheduling | LEARN-FROM |
| Maestro, search-engine-research, kami-remix, Distro, llm-wiki, KOII, Inference, chronicle, tasks, ProToolz | — | none | IGNORE |

## REUSE detail

### DeepData
1. **Lease + epoch fencing, already written.** `internal/cluster/election.go:59`
   ```go
   type LeadershipState struct {
       ShardID int; CurrentLeader string
       LeaderEpoch uint64  // Monotonic epoch - higher epoch wins
       LeaseExpiry time.Time; IsLeader bool; LastHeartbeat time.Time
   ```
   `internal/cluster/quorum.go:589`
   ```go
   type FencingState struct {
       ShardID int; CurrentEpoch uint64; CurrentOwner string
       IssuedAt time.Time; ExpiresAt time.Time // 10s TTL
   ```
   `IssueFencingToken` gated on quorum vote (`quorum.go:606+`), plus `failover.go`, `replication.go`, `rebalance.go` — ~10.4k LoC with tests. **Caveat: dormant, zero importers, coupled to a `Store` interface over the dead legacy VectorStore (`internal/cluster/types.go:70-100`).** Lift the epoch/lease/quorum trio; leave replication.
2. **Schema registry.** `api/contract/contract.go:1-13` — `//go:embed v3/schemas/*.json`, served verbatim as MCP inputSchema/outputSchema; `contract_test.go` drift tests reflect Go json tags against schema `properties`. CI-enforced across HTTP/gRPC/SDK/MCP/docs.
3. **One error vocabulary.** `internal/apierror/apierror.go:49` — `Error{Code, Message, Hint, Field, RequestID, Retryable, RetryAfterMS, Docs}`. Take verbatim as the Task failure envelope; `Retryable` + `RetryAfterMS` is what a scheduler needs for requeue vs dead-letter.
4. **Checks → promotions → ledger.** `tasks/gates.json` (52 gates), `scripts/gates.py:1-10` (*"Status is derived from evidence or it is not status"*; `stale` derived from `git diff <evidence.commit> -- <scope>`), `scripts/hardening_check.sh` (receipt.json bound to commit + tree fingerprint), `tasks/PROTOCOL.md`. Evidence-bound state transitions, no hand-edited status.

Also: `internal/collection/durable_store.go` — **durability classes A/B/C** (`docs/ARCHITECTURE.md:14`): A journal+snapshot fail-closed, B sidecar "discarded loudly on corruption", C rebuildable. `internal/wal/cowrie_codec.go:12` writes WAL frames in Cowrie — journal↔ObjectRef bridge exists.

### cogs/cowrie + shard + glyph
- **cowrie**: *"equal value ⇒ equal canonical bytes ⇒ equal hash — byte-identical across Python, Go, Rust, TypeScript"*; address = multihash SHA-256. Go module `github.com/Neumenon/cowrie/go`, already a DeepData dep. SPEC.md, CONFORMANCE.md, 4-language CI.
- **shard**: 64-byte header, N×48-byte index (xxHash64 name → offset/size/compression/CRC32C), role byte; role `0x04` = Manifest profile. On-disk container for ObjectRef blobs and Task result bundles.
- **glyph** (`glyph/docs/GS1_SPEC.md`): fingerprint + patch-with-base-fingerprint precondition + GS1 stream framing whose cursor rejects a frame with wrong declared base. Streams **and** optimistic concurrency for Cells.

### intent — `intent/daemon` (Rust, rusqlite)
`audit.rs:19` GENESIS prev hash; `audit.rs:60` `hash(prev) = SHA-256(prevHex || 0x0A || canonical)`. `store.rs:191-225` appends under one tx with `seq = max+1` (not AUTOINCREMENT — *"a refused write must not burn a sequence number"*); `intentctl verify` walks from seq 1. `migrations/0001_init.sql` = `STRICT` tables + `CHECK` state enums. `scheduler.rs:1-12`: *"every decision is derived from SQLite on each tick and every write is idempotent, so a daemon that dies mid-tick simply ticks again"* — the lease-expiry sweeper, already correct.

### poster-agent
- `src/worker-client.ts:15` `interface WorkerEnvelope { id; ok; result?; error?: {code, message, details} }` over stdio JSON-lines, `inputRoots`/`outputRoots` mandatory, per-call timeout, `maxRequestBytes`. Jailed typed local Worker transport for non-Go capability workers.
- `src/ledger.ts` — `node:sqlite`, versioned migrations, STRICT `assets(sha256 UNIQUE)`/`runs`/`rollouts`, `record_json CHECK (json_valid(...))`.
- `tasks/state.json` `offline_queue` + `blocked` arrays — hand-rolled admission/deferral queue.

## LEARN-FROM detail
- **AutomatonOne** `engine/agent.go:46` `RunGoal` = PLAN → ReAct → REFLECT → CONSOLIDATE; `types/types.go:42` `ToolResult{Status, Output, Error, Duration}`; stuck detection `agent.go:18-22`; `tools/codeexec_namespace_linux.go` + `codeexec_limits_linux.go` sandbox primitives.
- **hermes-agent** `tools/approval.py`: `DANGEROUS_PATTERNS` regex table, per-session approval state, permanent allowlist, smart approval via auxiliary LLM. `acp_registry/agent.json` ACP manifest.
- **schema-core**: single actuation channel for effectful Tasks.
- **evalharness**: `Case · Suite · Grader · Runner · Record` over SQLite with run cache keyed by input hash.
- **deepseek-harness**: validated package decomposition to compare against.
- **forge**: command/event separation precedent.
- **QUASAR-DC** `hardware/QUASAR_DC_v2.0_spec.md` §1.1 evidence bands (A validated / B binding commitment / C extrapolation) — honesty device for the blueprint itself.

## Things that already exist — do not rebuild
1. Content addressing — Cowrie.
2. Blob container — Shard (role byte + manifest 0x04).
3. Stream framing with base-hash preconditions — Glyph GS1.
4. Epoch fencing + lease renewal + quorum — `DeepData/internal/cluster/{election,quorum,failover}.go`.
5. Hash-chained SQLite journal + `verify` — `intent/daemon/src/audit.rs` + `store.rs`.
6. Durability classes A/B/C — `DeepData/docs/ARCHITECTURE.md:14`.
7. Embedded JSON-Schema registry with CI drift tests — `DeepData/api/contract/`.
8. Typed error envelope with `retryable`/`retry_after_ms`/`hint` — `DeepData/internal/apierror`.
9. Evidence-bound gate ledger — `DeepData/scripts/gates.py` + `hardening_check.sh` + `tasks/PROTOCOL.md`.
10. Stdio worker envelope with root jail — `poster-agent/src/worker-client.ts`.
11. Dangerous-action detection + approval grants — `hermes-agent/tools/approval.py`.
12. Agent loop as bounded task handler — `AutomatonOne/engine/agent.go`.

**Genuinely absent locally — build these:** the Bus (zero real zenoh/nats/mqtt usage anywhere), Queues with admission control, the Worker/Capability/Resource registry and advertisement protocol, and Task typing.
