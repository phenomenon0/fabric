# Fabric + agentd — North Star (2026-09-02)

The star that §17 row 5 ("agentd on fabric") serves. Companion to `BLUEPRINT.md`
(the spec) and `agentd/ORIGIN.md` (the runtime's provenance). Evidence bands as
in the blueprint: **[A]** verified locally with `file:line`, **[C]** decision,
not yet tested here.

## One sentence

> **Every run you start anywhere on the fleet survives anything short of your
> explicit decision to end it — and every step executes exactly once, on the
> best machine that is genuinely free, with every human approval durable and
> honored no matter where the run continues.**

## What each piece owns (the split IS the star)

| Piece | Owns | Does not own |
|---|---|---|
| **agentd** (runtime) | what a run *means*: journal, dedupe, replay, `needs_review`, approvals, workspace jail, AG-UI surface | placement, leases, queues |
| **fabric** (substrate) | where a run *lives* and who may *touch* it: epoch leases, placement, queues, objects, streams, `blocked` — and, since 2026-09-04, **how it describes itself**: six verbs over the live adverts, rendered as a CLI, an MCP server and fabricd's HTTP (BLUEPRINT §22) | the agent loop |
| **control-deck** (window) | one place to watch and approve, wherever the run is | a second definition of what the fleet can do. It *renders* fabricd's answer; it does not keep its own list. `adapters/deck` is superseded by that. |
| **DSH** (sibling runtime) | a different trade (hosted models, plugin-composed, chat-first) | — the star does not merge them; it makes durable/approval-honoring/exactly-once the default for anything that runs more than one turn on these machines |

## The invariant (falsifiable — the gate)

§17 row 5's "resume/approval tests pass unchanged through the fabric" means
**semantics unchanged, with the network made real**. A run that can only resume
on the node that started it is not a milestone met; it is the same daemon with a
bus bolted on. The gate:

> Two agentd runs on omen and depths-mac behind one fabric. `kill -9` one node
> mid-run. The run continues on the other node — **model not re-called,
> completed tools not re-run, an interrupted non-idempotent tool parked in
> `needs_review`**. One human approval in the deck resolves it, and whichever
> node continues sees the same decision. The `/runs` AG-UI stream is preserved
> and ends with `event: done`.

Each assertion must fail when its guarantee is deleted (house rule, §21).

## The tape

The split above says who owns what. It says nothing about **how either half
gets better**, and until 2026-09-04 neither did: agentd's corpus held 3,018
runs across six harnesses and zero fabric rows, so every placement decision the
fabric ever made was unlearnable the moment it was made.

fabricd now forwards every finalized task to that corpus as `harness:
"fabric"` — metadata only, never a request or reply byte, because agentd's
`Append` redaction is the one choke point for anything payload-shaped and a
forwarder around it would be an egress path. What lands is what a query needs:
capability, node, worker, queue, attempt, duration, the §4.2 code, cost, and a
`task_id` that is `capability:sha256(request)`, which is what makes agentd's
`GROUP BY (task_id, harness)` grading query finally return rows for us.

This is observability and retrainability, not containment — nothing in the
fabric's correctness depends on the tape being up, and `-tape` is off by
default. The payoff is the next decision: observed latency and cost per node,
per capability, fed back into placement. That feedback is deliberately **not**
built yet; the rows have to exist before the scoring can learn from them.

Cross-run dedupe of tool results is permanently out of scope. The fingerprint
groups identical calls so they can be compared; skipping work because a hash
matched is a correctness change, not an optimization.

## Guard rails (cowrie discipline)

1. **Minimal core is the star.** agentd keeps the loop, journal, jail, AG-UI.
   fabric keeps placement, leases, approvals, queues. Neither re-builds the
   other's half; a feature that blurs them is refused, not embraced.
2. **Elite = the correctness bar, not the model tier.** Elite-tier routing is a
   *mode the star unlocks*, not the star: a run that always used the best model
   but re-ran a destructive tool after losing its lease is not a better agent.
   (The *other* elite — the elite-dev search rubric — is a different project's
   measure; the words must not merge.)
3. **The run, not the daemon, is the unit.** The star is about sessions that
   outlive their node. Treating the agentd process as the product is how you
   build a better daemon and still lose the run.

## Decisions phase 5 must make (first two dominate the first commits)

1. **Single source of durable truth for a run** — ~~runlog *is* the ledger, or a
   snapshot Object shipped behind it~~. **Decided: the runlog is the ledger; a
   snapshot is an advisory acceleration and may be lost.** House rule held: two
   durable truths about one run is a bug waiting to happen. Ratified in
   BLUEPRINT §21, 2026-09-03, against code that already implemented it — with
   the consequence that replay length is the RTO.
2. **Resume teeth** — "pass unchanged" means resume on another node; the gate
   above is the test of it.
3. **Streaming's home** — Command-with-stream vs `Stream` vs task-events. In
   every wire after phase 5; decided before the LLM lane is built, not after.

## Path

Phase 5, adapter-first: agentd registers on fabric as a worker
(`run = Task`, `tool call = Do`, `LLM = llm.generate`, `approval = blocked`);
in-process first, then omen ↔ depths-mac; the gate above green live; then the
streaming shape; then fleet agent runtime (phases 6–8, federation §13.2).

Adopted 2026-09-02. Status of each row is recorded in BLUEPRINT §21 as work lands.
