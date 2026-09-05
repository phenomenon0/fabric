# Node-job / session manifest — v1 draft

Draft for Phase-1 freeze review — 2026-09-05 wave; not frozen, not implemented,
not operator-approved.

Status: consolidation draft. Canonical field drafts live in
[contracts-v0.1.md](../contracts-v0.1.md) §6 (`NodeJobManifest`,
`IOBinding`, `LocalityConstraint`, `DisplaySession`, `StreamSession`,
`CaptureSelector`, `RouteHop`, `Region`). This document consolidates those
structures into the versioned node-job/session manifest the grand-plan §5
freeze gate requires and states the validation and lifecycle rules around
them. No node execution runtime exists or is claimed by this document;
unadvertised runtimes remain unadvertised, and untrusted jobs must not bypass
mediated I/O access (enforcement design OPEN F10).

## 1. Purpose

A node-job manifest is the durable, versioned request that places one job ON a
node with its bound I/O. It carries: job and session identity; the required
node locality; the execution artifact and runtime; the compute reservation;
the complete I/O binding graph (sources, consumers, destinations) with
per-resource lease tokens/epochs; the grants that authorize every binding;
validity/renewal bounds; and explicit start/stop/cancel/release semantics. It
exists so that execution, bound I/O, rendered output and observed results stay
separate facts (journey 7, grand-plan §1), and so that undeclared I/O,
wrong-node execution and partial bindings are refused before any effect.

## 2. Manifest versioning

- Envelope: `schema_version` (`"fabric.contracts/v0.1"`), `kind:
  node-job-manifest`, plus `job_id`/`session_id` as the manifest identity, and
  `revision`.
- `manifest_digest: Digest` is a `sha256:` digest over the canonical encoding
  of the manifest (fabric-json-v1 profile, contracts-v0.1.md §8; profile/envelope
  adoption OPEN F01/F09). The manifest digest is referenced by the compound
  lease (`CompoundLease.manifest_digest`) and by action/receipt records so
  that a changed manifest is a changed identity.
- State/revision rules: a job is stable across attempts; a changed manifest
  under the same `job_id` is a new durable revision, never a silent mutation.
  Renewal is a new durable revision (compound-lease-v1.md §6).

> **CONFLICT/NEW vs contracts-v0.1.md §1/§6:** v0.1 defines `manifest_digest`
> on `NodeJobManifest` but does not state which byte profile covers the
> manifest. This document binds it to the fabric-json-v1 canonical profile of
> §8, consistent with the `Action.request_digest` rule; confirmation is OPEN
> F01/F09.

## 3. Identity fields

Restated from contracts-v0.1.md §6 (names unchanged):

```text
NodeJobManifest {
  job_id, session_id, task_id, attempt_id, principal_id,
  artifact: {ref, digest}, runtime_id, runtime_version, model_digest?,
  locality, selected_execution_host_id, compute_binding_id,
  bindings: [IOBinding], compound_lease_id, manifest_digest,
  valid_until_ms, max_runtime_ms, cancellation_policy, output_artifact_policy_ref?,
  state: prepared | starting | running | stopping | completed | failed |
         cancelled | uncertain
}
```

Rules:

- `job_id` names the durable job; `session_id` names the I/O session that binds
  its resources; `task_id`/`attempt_id` link the job to the Fabric task and
  attempt that requested it. Attempt loss is not job cancellation; a resumed
  attempt reuses the job's semantic identity (contracts-v0.1.md §5).
- `principal_id` is the requesting principal; `grant_ids` appear per binding
  (`IOBinding.grant_ids`), never as one ambient grant for the whole job.
- `attempt_id` is receipt provenance and does not change the logical job
  across attempts.

> **CONFLICT/NEW vs contracts-v0.1.md §6:** v0.1's `NodeJobManifest` carries
> `task_id`/`attempt_id` and `cancellation_policy: string` without an enum
> value set. This draft proposes the enum
> `owned_descendants | detach` consistent with `Task.cancellation_policy`
> (v0.1 §5), and additionally proposes two timestamps, `created_at_ms` and
> `started_at_ms?`, and `release_record_ref?`, to make start/release
> observability symmetric with the lease lifecycle. All three are NEW and need
> integrator confirmation before adoption.

## 4. Locality and placement

```text
LocalityConstraint = {kind: any_compatible} |
  {kind: exact_host, execution_host_id: ID} |
  {kind: source_host, source_binding_id: ID, relationship_generation: Generation}
```

- `any_compatible` — any host that advertises a compatible execution profile
  (EX09 headless compute).
- `exact_host` — only the named `execution_host_id`.
- `source_host` — the job must execute on the host that owns the referenced
  source binding, resolved through the observed relationship generation
  (`hosted_by` of an integrated camera, or observed `attached_to` host of an
  attached camera). Journey 7A (EX08) uses `{kind: source_host,
  source_binding_id: camera, relationship_generation: mock-g1}`; the resolved
  host must be `node-x`, and placing the job on `omen` fails even with spare
  capacity (CT14).
- An ambiguous or unsupported locality mapping fails placement; a gateway is
  not automatically the sensor's local host (EX10: local inference on
  `gateway-host` is rejected when the mic's attachment host is `host-z`).
- Placement scope is a scheduling constraint; it cannot broaden grant rights.
- `selected_execution_host_id` records the host chosen; executing on any other
  host is wrong-node execution and is refused at admission and at the enforcer.

## 5. Execution artifact, runtime and compute reservation

- `artifact: {ref, digest}` — immutable execution artifact reference; digest
  verified before launch (CT15).
- `runtime_id` + `runtime_version` must match an advertised runtime of the
  selected host's `ComputeCapability`; `model_digest?` binds the model
  artifact where the job runs inference.
- `compute_binding_id` points at the `compute`-role `IOBinding` that carries
  the reservation: capacity unit/amount, scheduling mode
  (`reserved | time_sliced`), enforcement profile. A missing runtime/model/
  format/capacity rejects the job before launch (CT15). Time-slice admission
  is only valid for an advertised, enforcing runtime (CT16, EX11).
- Compute access grants no ambient sensor, persistence or output right; every
  I/O the job touches must be a declared binding (below).

## 6. I/O binding graph

```text
IOBinding {
  binding_id, capability_ref, role: source | consumer | sink | relay |
           compositor | compute | persistence,
  execution_host_id?, grant_ids, lease_id, required: bool,
  media_format?, upstream_binding_ids, data_class, allocation_ref
}
```

The complete binding graph includes execution, sensors, consumers, source
capture/export, every output and every resource-owning relay/compositor
(contracts-v0.1.md §6). For an edge-compute job, the manifest declares which
mic/camera/display/broadcast resources it uses as `source`/`consumer`/`sink`/
`persistence` bindings with `upstream_binding_ids` edges (e.g., EX08:
`camera → infer → local-render/tv-render/ipad-render`).

Validation rules (all refuse before launch, grand-plan §5 Test / CT15):

### 6.1 Undeclared I/O is refused

Any attempted mic/camera/display/broadcast access without a matching binding +
grant fails admission; executing an artifact grants no ambient I/O.

### 6.2 Wrong-node execution is refused

`selected_execution_host_id` and `locality` are validated against the manifest
at admission and rechecked at the enforcer before I/O enables.

### 6.3 Graph integrity

Missing graph nodes, graph cycles, wrong-generation edges and incompatible
formats are rejected during manifest validation.

### 6.4 Partial binding never activates

The job starts only when the compound lease holds the complete required
binding set (compound-lease-v1.md §4); failed partial acquisition activates
nothing.

### 6.5 Per-resource lease tokens and epochs

Every binding's `lease_id` resolves to a `ResourceLease` whose
`resource_epoch`/`authority_term` must be current at start; stale epochs
cannot access I/O (CT12).

### 6.6 Format and capture revalidation before start

Format compatibility and capture permissions are rechecked before start;
capture substitution or window-ID reuse requires a new validated manifest
(CT18). Whole-display capture is not a fallback for an unauthorized window/
region.

## 7. Grants binding

Every binding references the grants that authorize it (`IOBinding.grant_ids`).
At admission the node runtime validates, for each binding: grant audience
(enforcer), subject principal, object entity/capability/generation, operation,
session/action binding, delegation chain, time window and revocation epoch
(scoped-grants-v1.md §3–§4). A caller-supplied approval object is not such
verification. Broadcasting additionally requires bindings and grants for each
destination output, not just the source node (EX08 `required_rights`).

## 8. Validity and renewal

- `valid_until_ms` bounds admission/start of the manifest; `max_runtime_ms`
  bounds execution. Effective expiry of the job's authority is the minimum of
  the compound lease's `effective_expires_at_ms` and the manifest bounds.
- Renewal is a new durable manifest/lease revision retaining identity and
  increasing authority only where granted; a lost or partial renewal does not
  extend the old set, and local enforcers stop at the old bound
  (contracts-v0.1.md §4; compound-lease-v1.md §6). Renewal never revives
  expired or revoked authority.
- If the node cannot renew within `renew_before_ms` (partition, runtime loss),
  local enforcement stops the job's I/O within the declared stop bound and the
  session state becomes `uncertain`/quarantined until reconciliation — never a
  silent extension (CT11/CT22).

## 9. Lifecycle: start, stop, cancel, release

State machine (v0.1 §6 `NodeJobManifest.state`):
`prepared → starting → running → stopping → completed | failed | cancelled |
uncertain`.

- **Start:** admission validates the manifest digest, locality, bindings,
  grants and the compound lease's complete required set; the job activates
  only after every required lease is valid and each enforcer has rechecked the
  activation record (compound-lease-v1.md §4).
- **Stop:** initiated by expiry, revocation, `stop` operation, runtime loss or
  agent absence. Local enforcers stop capture/render/export/execution within
  the declared `max_stop_ms`; stop bounds and local watchdog behavior are OPEN
  F05/F08. Stopped authority is not proof the physical resource stopped;
  cleanup receipts establish safe reuse (scoped-grants-v1.md §6).
- **Cancel:** follows the manifest's `cancellation_policy`
  (`owned_descendants | detach`, proposed in §3). Cancelling the requesting
  task must not silently cancel a shared child while another live parent
  depends on it (contracts-v0.1.md §5). Cancellation unwinds the binding set
  like any stop path; uncertain cancellation quarantines until reconciliation.
- **Release:** on normal completion/cancel/stop the job releases every bound
  resource and records per-resource cleanup receipts; a release record is
  proposed (`release_record_ref`, §3). Replacement work cannot reuse uncertain
  resources until safe handoff is established (CT27).
- Crash during activation/renewal: old resources are reconciled before
  replacement; partially renewed sets do not extend effective expiry (CT11).

## 10. Sessions embedded in the manifest

The manifest's I/O session is described by one or more of:

- **`DisplaySession`** — source capture → selected hops → one or more sinks
  across entities; each sink may pick a distinct compatible route; sink
  bindings carry `required: bool` and per-sink receipt refs (EX02/EX03/EX06).
- **`StreamSession`** — dedicated data-plane connection for mic/camera
  streams: source binding/generation, capture lease, format, transport
  profile, consumers (`view | infer | broadcast | persist`), bounded
  buffering/backpressure policy, expiry, close/disconnect behavior and
  cleanup receipts. No subscription or media stream belongs on pooled command
  sockets; media stays out of the operational journal (contracts-v0.1.md §6).
- **Broadcast** — the same session with multiple destination bindings
  (compound-lease-v1.md §8), with required/optional membership and per-
  destination authority, allocation and receipts.

All session bindings are part of the manifest binding graph and of the
compound lease; there is no session state outside the graph.

## 11. Fixture mapping and negatives

| Fixture | Manifest aspect exercised |
|---|---|
| EX08 (journey 7A) | source-host locality; camera→infer→local-render + derived broadcast graph; per-binding grants; negatives: `execute-on-omen`, `absent-model`, `undeclared-mic-access`, `raw-feed-export`, `partial-camera-lease`, `inference-crash-resource-reuse-without-reconciliation` |
| EX09 | compute-only manifest, `any_compatible`, no display binding possible |
| EX10 | nonlocal authorized stream; source-local inference rejected on gateway host |
| EX11 | time-sliced compute reservation only under advertised runtime |
| EX01–EX06/EX12 | display-session binding graphs, route hops, per-sink required flags, bridge hops |

Freeze tests whose assertions live in this contract: CT10, CT11, CT12, CT14,
CT15, CT16, CT17, CT18, CT20–CT24, CT26, CT27, CT30 (matrix rows for detail).

## 12. CONFLICT/NEW summary for the integrator

- §2: manifest digest bound to fabric-json-v1 canonical profile (NEW reading;
  F01/F09).
- §3: `cancellation_policy` enum `owned_descendants | detach`; proposed
  `created_at_ms`, `started_at_ms?`, `release_record_ref?` (NEW fields).
- §9: explicit statement that manifest `cancelled` is a stop path through the
  same binding-set unwind as revocation (interpretation, no new field).
