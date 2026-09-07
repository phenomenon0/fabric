# Phase 8 runbooks — detection, safe action, verify

Repo `github.com/phenomenon0/fabric` @ `7bf8cca` (wave-11). Each runbook names
the code that implements the safe action and what a safe action must NOT do.
The governing rule of every recovery here: **forward recovery**. A journal
advances by appends; acknowledged state lives in the journal and its
projection. Restoring an obsolete SQLite file is not rollback — it is
rewinding acknowledged state to a point the journal has already moved past,
and the coordinator would reject or corrupt the divergence. When this section
says "replay", it means open the current journal and let `store.OpenJournal`
reconstruct the projection (store/ is a different owner; the coordinator side
of recovery is what this packet owns).

## 1. Coordinator replacement

**Detect:** no coordinator answers (timeouts on Submit/Call; cell lease
`fabric.<cell>.cell.coordinator` held by a dead process; `fabric status`
cannot open the DB because the writer is gone). Writer/term/journal position
is visible on the store-truthful status row: `store.Durability().Mode ==
"journal"`, `AppliedSequence`, `WriterAttached`.

**Safe action:**
1. Do NOT copy an old SQLite file over the current journal (forward recovery).
2. Open the existing journaled store with `store.OpenJournal` on the surviving
   disk; the replay reconstructs tasks, queues, grants, leases, and the
   coordinator's durable admission state (workers with `draining=true` rows
   survive and keep their node out of placement — `sched.drainStep`/
   `reconcileDrains` re-derives the node drain from those rows).
3. Start the replacement coordinator over that store. Re-issue any operator
   node drains that were coordinator-memory only (`Coordinator.DrainNode` is
   idempotent); durable worker-side drains reconcile themselves.
4. Verify: new writer attached; `AppliedSequence` never decreased; every task
   that was `running`/`leased` before the restart is either still leased to
   its worker or reaped-and-requeued — never silently succeeded or lost; no
   drain fence was dropped (`NodeDrained` matches the pre-restart `fabric
   drain` state).

**Code:** `sched/coordinator.go` (cycle), `sched/drain.go` (`DrainNode`,
`reconcileDrains`, `drainStep`), `store/journal.go` (read-only owner).

## 2. Gateway ledger loss

**Detect:** the gateway's durable grant/lease authority rows are gone from the
journal (a deleted DB file), or `ResolveGrant`/`ResolveLease` returns not-found
for a grant an effect request still carries. Status: `Durability().WriteStopped`
is false but authority reads fail.

**Safe action:**
1. Never re-issue under the same grant id: IssueGrant/IssueLease refuse a
   conflict or a terminal lease, and an effect requester holding the old
   grant must not suddenly see a same-id grant with new meaning.
2. Restore from the journal: open the same log on the replacement disk and let
   replay reconstruct the grants/leases tables (they are journal tables).
3. If the journal itself is lost, every affected action is **unknown** — the
   effect request that held the grant must be treated as unresolved physical
   action, not re-sent blind (see runbook 4).
4. Verify: `ResolveGrant` returns the pre-loss epoch/revocation state; a
   revoked grant stays revoked after replay; `StateDigest` matches the
   checkpoint taken before the loss.

**Code:** `store/authority.go` (read-only), `effectgrant.go` +
`ops.go` (`fabric.RejoinNode`-family is not a grant authority; the grant
surface is `fabric.Issuer` from wave-9/FNDW9).

## 3. Artifact (CAS) loss

**Detect:** a task row references `result_ref`/`request_ref` whose bytes the
local CAS no longer has (`fabric.Status` or a handler Get returns missing
bytes). Status row: occupancy/`ReservedByNode` are unchanged — this is not a
resource problem, it is a content problem.

**Safe action:**
1. Do not re-run a succeeded task to regenerate its artifact: that creates a
   new result under the same task id and breaks the idempotency/acknowledged-
   state story.
2. Recover the referenced object from the content-addressed peer (the object
   store publishes/reads over the bus) or restore the CAS directory from
   backup. The task row itself is acknowledged state and stays untouched.
3. Verify: `Get` on the object address returns the exact bytes whose digest
   the row records; task state unchanged.

**Code:** root `objects.go`, `fabric.Put`/spill paths.

## 4. Expired credentials

**Detect:** a worker's bus credential expired or rotated; worker heartbeats
fail auth; the coordinator stops upserting that worker (`Draining` false but
no fresh heartbeats). Leases held by the worker expire and are reaped
(`store.Reap`); non-idempotent attempts go to `blocked` with
INTERRUPTED_NON_IDEMPOTENT rather than being re-run (worker.go Close path).

**Safe action:**
1. Enroll/renew the worker credential (`bus`/per-worker subjects), then let
   the worker heartbeat again — placement sees the fresh advert.
2. If the action the worker held was a physical/effect request whose
   resolution is unknown (the lease expired mid-send), treat it as
   unresolved: do not blind-resend. The unexported outcome stays visible as
   blocked/non-idempotent until an operator or observation resolves it.
3. Verify: worker row returns to `Alive`; reaped tasks are requeued or
   blocked exactly as §5.3 says; no duplicate effect was dispatched.

**Code:** `worker/worker.go` (advert + assign refusal), `sched/place.go`
(liveness), `store/tasks.go` Reap/Block (read-only).

## 5. Failed upgrade

**Detect:** coordinator/worker binary upgrade fails or rolls back mid-drain;
a node drain was requested but the node never rejoined with a fresh
observation, or `NodeDrained(node)` stays true.

**Safe action:**
1. Drain is a fence, not a kill: running work is never cancelled by
   `drainStep`. Re-issue the drain idempotently after a coordinator restart
   (`Coordinator.DrainNode`), or let the node's new process (fresh boot id,
   non-draining advert) rejoin — `drainStep` auto-rejoins on the fresh
   observation; `RejoinNode` is the operator's explicit re-admission gate and
   refuses until the fresh worker exists.
2. Never clear a drain by rewriting worker rows: a coordinator-restart during
   a worker-announced drain reconciles from the durable `draining=true` rows;
   an operator drain is coordinator memory and is re-issued (idempotent).
3. Verify: after the failed-upgrade node restarts, `NodeDrained` flips false
   only when a non-draining boot id not present at drain time is observed;
   work that was running before the upgrade completed or was reaped-and-
   requeued — no acknowledged state dropped.

**Code:** `sched/drain.go` (`DrainNode`, `drainStep`, `RejoinNode`,
`reconcileDrains`, `NodeDrained`), `sched/status.go` (`Ops`, fenced rows),
root `ops.go` (`fabric.DrainNode`/`RejoinNode`/`OpsStatus`).

---
Limits (this wave): device generations, action receipts, projection lag, and
stream/recording sessions are adapter-owned rows (halgw/registry live in other
owners) and are deliberately absent from the coordinator-truthful `Ops`
surface; a drain's coordinator-memory fence (not worker-announced) is re-issued
after coordinator replacement, exactly like the quarantine ledger.

## Operator drains of offline nodes (FNDW12-01b note)

The operator-drain fence survives coordinator restarts (node_drains markers).
Rejoin requires a worker boot id NOT present when the drain ran. Edge: a node
that was OFFLINE at drain time has an empty boot snapshot, so its original
worker returning with the SAME boot id (no process restart) satisfies the
fresh-observation rule and auto-rejoins. For maintenance drains of offline
nodes, the runbook is: re-issue the drain after the node returns, or rejoin
only after the node's replacement process (new boot id) is observed —
RejoinNode with a genuinely new boot always works; a same-boot return should
be treated by the operator as "drain still standing" and re-issued.
