# Research 03 — Scheduler prior art: Ray, Temporal, Kueue, vLLM, Nomad, K8s, Volcano (2026-09-01)

## Fact-check of the plan's claims

| Claim | Verdict | Detail |
|---|---|---|
| (a) Ray primitives / locality / logical resources / placement groups | **PARTIAL** | Tasks, actors, `ObjectRef`s, resource-aware scheduling, placement groups (gang) — all true. **Wrong: "durable".** Objects live in an in-memory object store and are lost on owner death ("Ray does not support recovery from owner failure"; `ray.put` objects are not reconstructable); by default "if [GCS] fails, the entire Ray cluster fails". **Narrower than stated:** locality-aware scheduling applies "only for tasks not actors". Resources are "logical", unenforced floats (precision 0.0001; GPU > 1 must be whole). PG strategies are node-level PACK/SPREAD only — no rack/topology awareness; that comes from labels + `bundle_label_selector`. |
| (b) Temporal Priority & Fairness GA May 2026 | **TRUE** | Changelog entry dated May 5, 2026; server v1.31.0 (released 29 Apr 2026): "Task queue priority and fairness features are now GA... the new matcher component is enabled by default." Caveats: guarantees hold per task-queue *partition*, not globally; Fairness is billed extra on Temporal Cloud. |
| (c) Kueue "2026 design converges on…" | **PARTIAL** | Every concept named exists today: ClusterQueue quotas (nominal/borrowing/lending), ResourceFlavors, cohorts, preemption, Fair Sharing (weighted DRS), Admission Fair Sharing (historical usage, beta since v0.15), TAS. Separation is real: `QuotaReserved` → AdmissionChecks `Ready` → `Admitted` → Kueue unsuspends the Job; pod placement stays with kube-scheduler. **Misattribution:** there is no "2026 design"; the README's 2026 priorities are MultiKueue UX, TAS enhancements, integration with Kubernetes' Workload-Aware Scheduler, concurrent admission, "hero workloads", DRA→Beta. |
| (d) vLLM DP/TP/EP; DP replicates | **TRUE** | "Model weights are replicated across separate instances/GPUs to process independent batches of requests." `--tensor-parallel-size`, `--data-parallel-size`, `--enable-expert-parallel` (`EP_SIZE = TP_SIZE × DP_SIZE`). Omits PP. Caveat: with MoE, "the data parallel ranks are not completely independent. Forward passes must be aligned". |

## Resource model (Go)

```go
// Ray: resources are a float map, 1e-4 precision; labels are a *separate* axis
// ("Use custom resources when you need to manage scheduling using numeric values.
//  If you need simple label-based scheduling, use labels instead.").
// Store milli-units as int64 to dodge float drift (K8s Quantity does the same).
type Resources map[string]int64 // "cpu"->millicores, "gpu"->milli-GPU, "mem"->bytes, custom ok

type Node struct {
    ID        string
    Labels    map[string]string // capability/version/zone; Ray ray.io/accelerator-type, Nomad attrs
    Capacity  Resources
    Topology  []string          // ordered domain values, e.g. ["zone-a","rack-3","host-9"] (Kueue TAS levels) — v1
    Healthy   bool
    Version   int64             // CAS for multi-scheduler (K8s resourceVersion / Nomad ModifyIndex)
}

type Request struct {
    Resources Resources
    Hard      map[string]string   // Ray label_selector grammar: "v", "!v", "in(a,b)", "!in(a,b)"
    Soft      []map[string]string // Ray fallback_strategy / Nomad affinity — v0: score only
    Inputs    []ObjectRef         // locality scoring
    Gang      *Gang               // v1
}

type Queue struct { // == Kueue LocalQueue+ClusterQueue collapsed, one flavor
    Name string; Weight float64; Quota Resources; MaxConcurrency int
}

type Lease struct { ID, JobID, NodeID string; Alloc Resources; GroupID string; ExpiresAt time.Time }
```

Minimum Kueue subset to mirror (so delegation later is a field mapping, not a rewrite): a Workload = `{queueName, priority, podSets[]{count, resources}}`; states `Pending → QuotaReserved → Admitted → Finished | Evicted → Requeued`; an AdmissionCheck is an external hook returning `Pending|Ready|Retry|Rejected` between reservation and execution. Skip flavors/cohorts/borrowing in v0 (one implicit flavor).

## v0 pipeline

The K8s framework (`Filter → Score → Reserve → Permit → Bind`, "scheduling cycles are run serially, while binding cycles may run concurrently") and Nomad (feasibility → rank → plan → leader applies with `AllocsFit`) agree on the shape. Refined v0:

```
loop:
  BEGIN IMMEDIATE                              -- SQLite write lock = the whole scheduling cycle is serial
  q   := fairPick()                            -- see below; skips queues over Quota/MaxConcurrency (ADMISSION)
  job := oldest queued job in q
  cands := nodes WHERE healthy AND heartbeat fresh AND labelsMatch(job.Hard)      -- FILTER: cheap predicates first
  cands := [n | fits(job.Resources, n.Capacity - SUM(active leases on n))]         -- FILTER: resources
  if empty: mark job unschedulable(reason); q.pass unchanged; CONTINUE
  score(n) = w1*localBytes(job.Inputs,n)/totalBytes + w2*(1-util(n)) + w3*softMatch(job.Soft,n)
  pick   := random of top-k by score                   -- Ray DEFAULT: top-k random avoids herd; Nomad averages normalized sub-scores
  INSERT lease(job, pick, alloc, expires=now+TTL)      -- RESERVE == LEASE in one txn
  UPDATE jobs SET state='leased', node=pick; UPDATE queues SET pass=pass+STRIDE/weight
  COMMIT
  dispatch(job) async; worker heartbeats extend lease; expiry → lease deleted, job requeued  -- Kueue PodsReady timeout / Nomad lost alloc
```

Race closure:
- **Single scheduler + SQLite:** none needed beyond the transaction. The capacity check (`SUM(leases)`) and the `INSERT lease` are in one `BEGIN IMMEDIATE` txn; SQLite serializes writers. Do not cache free capacity in memory — derive it from leases. Lease TTL + heartbeat handles crashed workers.
- **Multiple schedulers:** three proven options. (1) Nomad: schedulers plan against snapshots, a single leader "plan applier" re-validates per node (`AllocsFit`), partially rejects and returns `RefreshIndex`; scheduler retries (max 5). (2) K8s: optimistic — apiserver rejects a second bind ("pod X is already assigned to node Y", 409) and the kubelet rejects at admission (`OutOfcpu`). (3) Ray PGs: 2PC (`PrepareBundleResources`/`CommitBundleResources`, `PREPARING → COMMITTING`). Cheapest: `UPDATE nodes SET version=version+1 WHERE id=? AND version=?`; zero rows → refresh and retry. Do that only if you actually run >1 scheduler; otherwise leader-elect one.

## Fair queue (weighted, single process, SQLite)

All four systems reduce to "serve the queue with the lowest served/weight": Kueue orders by weighted DRS (`max_r(borrowed_r / lendable_r) / weight`), YARN picks "the smallest ratio between relevant resource usage and its fair share", Slurm fair-tree ranks by `LF = S/U`, and Temporal's new matcher is literally stride scheduling: each task gets `pass = max(key_pass, base) + strideFactor/weight`, sort key `(priority, pass, id)`. Use Temporal's form; it is O(1) per dispatch and persists as one column.

```
-- queues(name, weight, pass)   jobs(id, queue, seq, state)
func fairPick():
  q := SELECT q.* FROM queues q WHERE EXISTS(pending job in q) AND underQuota(q)
       ORDER BY q.pass ASC LIMIT 1
  return q
after dispatching job j from q:
  UPDATE queues SET pass = pass + STRIDE * cost(j) / weight WHERE name=q   -- STRIDE=1<<20; cost=1 or resource units
on enqueue into q that had no pending jobs:
  UPDATE queues SET pass = MAX(pass, (SELECT MIN(pass) FROM queues WHERE has pending))   -- idle queues bank no credit
priority (Temporal): strict tiers first — ORDER BY priority, pass, seq
```
Weight 10 vs 1 gives a 10:1 dispatch ratio; `cost` makes it resource-weighted (DRF-ish) instead of count-weighted. `# ponytail: single global pass counter; add Temporal-style dithering if new keys clump.`

## Gang allocation (v1)

Representation: `Gang{Count int, Per Resources, Strategy PACK|SPREAD|STRICT_PACK|STRICT_SPREAD, Hard map}` — Ray's bundle list where every bundle is identical; each slot must fit on one node. Simplest correct implementation is Volcano's Statement pattern, which here is just a transaction:

```
BEGIN IMMEDIATE
free := snapshot of (Capacity - leases) for feasible nodes
order nodes by strategy (PACK: most-used first / SPREAD: round-robin)
for i in 1..Count: n := first node with free>=Per (STRICT_SPREAD: unused nodes only; STRICT_PACK: n0 only)
                   if none: ROLLBACK; mark pending; return      -- all-or-nothing, nothing reserved
                   free[n] -= Per; INSERT lease(group=G, node=n)
COMMIT
```
Volcano: tentative `stmt.Allocate` per task, then `if ssn.JobReady(job) { stmt.Commit() } else { stmt.Discard() }`. Ray: same idea but 2PC across raylets because nodes own their state; Kueue: TAS assigns domains at quota-reservation time and injects node selectors; its `waitForPodsReady` is explicitly "a heuristic: it does not prevent partial scheduling" — don't mistake it for gang. Kueue TAS pattern worth copying: try the lowest topology level that fits the whole gang, climb levels for "preferred", refuse for "required".

## Traps

- **Ray:** logical resources are not enforced; fractional GPU > 1 must be integral; precision 1e-4 (hence int64 milli-units above). DEFAULT strategy scores utilization as 0 below `RAY_scheduler_spread_threshold=0.5` and picks randomly from top-k — deliberate anti-herding. PG rescheduling after node loss outranks new PGs; STRICT strategies "lead to lower resource utilization".
- **Temporal:** fairness weights apply at schedule time — an existing backlog drains in old order; accuracy "can degrade as you add more" keys; only the top-100 keys' pass state survives restart; per-partition, not global.
- **Kueue:** `weight: 0` while borrowing → infinite share; `LessThanOrEqualToFinalShare` "might favor preemption of smaller workloads regardless of priority"; TAS "results in larger memory requirements" and slower scheduling; `blockAdmission` serializes admission entirely.
- **Nomad:** plan rejection is per-node partial, retries capped at 5; preemption only with priority delta ≥ 10 and disabled by default for service/batch; `nomad plan` victims "are not guaranteed to be the same ones".
- **K8s:** the assumed-pod TTL was removed after issue #106361 (30 s bind timeout expired the assumption → node double-booked); current cache has no expiry — only bind failure (`ForgetPod`) or the informer event clears it. **Lease TTL must therefore be tied to worker liveness, not bind latency.** `Unreserve` "must be idempotent and may not fail".
- **Volcano:** preemption victims cannot take a job below `minAvailable` (`jobOccupiedMap[job.UID] > job.MinAvailable`).

## Sources
Ray docs (resources, scheduling, labels, placement groups, ray.remote API, object FT, GCS FT, Anyscale label selectors, `node_manager.proto`, `gcs_placement_group_scheduler.h`); Temporal GA changelog, v1.31.0 release, priority & fairness docs, blog, matcher internals (`pickPasses`, `fairLevel`, `tasks_v2`); Kueue docs (ClusterQueue, Admission, AdmissionCheck, Workload, v1beta2 API, Fair Sharing, KEP-1714, Admission Fair Sharing, Preemption, TAS, KEP-2724, All-or-nothing, README 2026 priorities); vLLM parallelism / data parallel / expert parallel; Nomad scheduling concepts, preemption, scheduler config API, `plan_apply.go`, `structs/funcs.go` (`ScoreFitBinPack`); Kubernetes scheduling framework, issue #106361, `pod/storage.go`, `scheduler/backend/cache/cache.go`; Slurm Fair Tree, YARN FairScheduler, DRF paper; Volcano gang plugin, `allocate.go`, `gang.go`.

Note: one search summary claimed Ray deprecates `accelerator_type` in favour of the label; Ray's docs and `worker.py` show no deprecation. Both mechanisms are current; labels are "beta" since 2.49.
