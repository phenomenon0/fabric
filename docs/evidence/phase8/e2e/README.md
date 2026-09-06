# Phase 8 — binary-level operations e2e (maintainability)

Date: 2026-09-06. Repo `/home/omen/Documents/Project/fabric` @ `7bf8cca`
(working tree; no commits by this packet). Scope: maintainability e2e at the
binary level — restart components independently while acknowledged work stays
intact with forward recovery, and truthful journal/status surfaces after every
restart.

## Proven (current binary surfaces)

`TestPhase8RestartComponentsKeepsAcknowledgedWorkIntact` drives the real
`fabricd serve()` binary path over a three-replica NATS cluster with a real
bus worker:

- **Coordinator restart** — an acknowledged durable call (`POST /call` with an
  idempotency key) survives: re-issuing the same key returns the same TaskID,
  the handler runs once, `Durability()` stays `journal` with an unchanged
  journal identity, and the applied sequence never regresses (the same
  projection keeps advancing — an obsolete SQLite file is never restored).
- **Worker restart** — the acknowledged task stays terminal; a *fresh* worker
  advert must rejoin before the capability is accepted again; the same
  idempotency key still resolves to the original task (no duplicate
  execution), new work then completes on the new worker incarnation; applied
  sequence keeps advancing.
- **Truthful status surfaces** — after both restarts the read-only store shows
  the task `succeeded`, exactly one `COMPLETED` event, journal mode
  `journal`, journal identity unchanged.

Restart ordering is deterministic (lease TTLs and liveness are real here, so
waits are bounded readiness polls on the control surface — the same pattern
as the recovery e2e suite).

## Deferred to the coordinator drain packet (precise expectations)

The coordinator drain API is not in the tree at run time (sched/ only drains
its own inbound queue). The following drain scenarios are recorded as
pending, with the expectations the drain packet must satisfy:

1. **Drain during active model work** — admission stops, running work
   completes within its bounded window, no new placement during drain.
2. **Drain during a child wait** — a parked parent's dependency wait is not
   cancelled by drain; the child either completes or is safely re-queued;
   reservations are released exactly once.
3. **Drain during an on-node session** — the session's store lease is
   released exactly once at drain (no double release, no revival of a stale
   epoch) and the worker rejoins only after fresh observation.
4. Rejoin after drain requires fresh adverts/observations (the registry/worker
   rejoin mechanism is proven here and in Phase-6 P6-6; the drain *trigger* is
   what is pending).

## Commands and exit codes

Run from `/home/omen/Documents/Project/fabric` with `GOTOOLCHAIN=auto`.

| Command | Result | Log |
|---|---|---|
| `GOTOOLCHAIN=auto go test -count=1 -timeout=600s ./cmd/fabricd/...` | exit 0 — 47/47 PASS (46 pre-existing + 1 Phase-8) | `fabricd-suite.log` |
| `GOTOOLCHAIN=auto go vet ./cmd/fabricd/` | exit 0, no findings | `fabricd-vet.log` |

`./...` was not run (sched/, adapters/halgw, store/ etc. owned concurrently).
