# Versioned typed capability taxonomy — v1 draft

Draft for Phase-1 freeze review — 2026-09-05 wave; not frozen, not implemented,
not operator-approved.

Status: consolidation draft built from [contracts-v0.1.md](../contracts-v0.1.md)
§1–§3 field drafts and the grand-plan §5 typed node capability taxonomy table.
It names no new installed capability, advertises no hardware support and reports
no measurement. Mock fixtures prove expressibility only.

## 1. Scope and position in the freeze gate

This document is the versioned, typed capability taxonomy the Phase 1 freeze
gate requires. It fixes, for review: the set of capability types, what contract
content each type must carry, the versioning scheme, and the cross-type rules
that keep capability, authorization and ownership separate. Together with
[node-job-manifest-v1.md](node-job-manifest-v1.md),
[compound-lease-v1.md](compound-lease-v1.md) and
[scoped-grants-v1.md](scoped-grants-v1.md), it is the prerequisite the grand
plan states: *"Remote-action-only schemas do not satisfy this gate."*

The canonical field shapes live in contracts-v0.1.md §2 (envelope,
`CapabilityDescriptor`, `CapabilityRef`, `SharingDescriptor`, `QoSProfile`) and
§3 (typed payloads). Where this document restates those fields it keeps their
names and meanings. Where it proposes something new it says so explicitly
(`CONFLICT/NEW`).

## 2. Versioning scheme

### 2.1 Schema and type versions (kept from contracts-v0.1.md §1)

- Each top-level document carries `schema_version` (proposed value
  `"fabric.contracts/v0.1"`), `kind`, `id` and `revision`.
- Each typed capability payload carries `type` (a stable token from the
  `CapabilityType` set) and `type_version` (v0.1 uses the literal `"0.1"`).
- Each entity-level reference carries `type_version` and `observed_generation`.

The declared versioning rule, restated from v0.1 §1: unknown major versions,
unknown required discriminators and security-affecting unknown fields fail
admission. Optional extensions are explicitly negotiated and namespaced; a
receiver must not drop an extension and then validate a different action
digest.

### 2.2 Version semantics proposed for freeze review

For review we propose the following explicit scheme so integrators can test
admission (CT01) without ambiguity:

- `type_version` is `MAJOR.MINOR`. `type_version` `"0.1"` in v0.1 is read as
  MAJOR `0`, MINOR `1` (pre-1.0 draft semantics). A compatibility test must
  treat `"0.1"` per its literal bytes until a profile says otherwise.
- **MAJOR bump** = incompatible change (renamed/removed fields, changed
  meaning of an existing field, changed discriminator set). A receiver that
  does not implement the exact MAJOR rejects the descriptor; it never
  "upgrades" a descriptor silently.
- **MINOR bump** = additive, namespaced, optional extension only. MINOR
  differences are compatible; a receiver that understands an older MINOR may
  admit a newer one only if the new fields are optional and non-security-
  affecting, and the receiver does not drop them before digest validation.
- **Absence of a descriptor** is never a version error; capability absence
  means "unsupported", not "unknown version".
- A capability type's schema is versioned independently of the document-level
  `revision` and of `fabric.contracts` `schema_version`. A document revision
  bump may republish descriptors without changing any `type_version`.

> **CONFLICT/NEW vs contracts-v0.1.md §1:** v0.1 states major/unknown-field
> rejection policy but does not define MAJOR.MINOR semantics or state that a
> MINOR-only mismatch may admit. This subsection makes that rule explicit for
> CT01 and is marked NEW for integrator confirmation. Also NEW: a machine-
> readable catalog of type schemas (name, current `type_version`, deprecation
> state, required discriminators, security-affected fields) is proposed as a
> registry artifact under F01 so admission tests have one authoritative shape;
> v0.1 leaves the schema language itself OPEN (F01).

## 3. Envelope conventions

Restated from contracts-v0.1.md §2, unchanged field names:

```text
CapabilityDescriptor {
  capability_id, entity_id, type, type_version, observed_generation,
  availability: available | unavailable | unknown | quarantined,
  observed_at_ms, valid_until_ms, evidence_refs,
  execution: {enforcer_entity_id, execution_host_id?, runtime_ref?},
  qos_profiles: [QoSProfile], sharing: SharingDescriptor,
  payload: DisplayCapability | SensorCapability | ComputeCapability |
           BroadcastCapability | DisplayAllocationCapability
}
CapabilityType = display-output | display-lease | mic-stream | cam-stream |
                 edge-compute-on-node | broadcast-output
```

Conventions that govern every type in this taxonomy:

1. A `CapabilityDescriptor` describes *evidenced support*, never desired
   behavior and never an authorization (contracts-v0.1.md §2).
2. `availability` `unavailable | unknown | quarantined` removes the
   capability from admission offers; stale/withdrawn observations remove
   availability atomically.
3. `observed_generation` names the incarnation of the *entity* for which the
   descriptor was observed; per-resource fenced epochs used by leases are
   allocated separately (compound-lease-v1.md §5).
4. `QoSProfile.measured: false` (or a `mock-*` profile) labels unmeasured
   values; unmeasured profiles cannot be advertised as installed support.
5. Every resource that can be shared declares a `SharingDescriptor` (modes,
   conflict groups, capacity, enforcer, preemptibility) — see §11. There is
   no implicit "all reads exclusive" and no implicit "all displays shared".

## 4. Cross-type invariants (apply to every row below)

These are the enforced rules of the taxonomy, restated from grand-plan §2/§5
and contracts-v0.1.md §1 DECIDED invariants:

- **Capability != authorization != ownership.** A descriptor proves only that
  an operation *can* be performed by the entity; a grant authorizes a
  principal; a lease binds an owner against conflicts. Holding a `display-lease`
  does not authorize camera recording; an `edge-compute-on-node` capability
  does not authorize mic access.
- **Absence = unsupported.** A node advertises only the capability types and
  payload variants it can actually service. Missing compute or display is
  valid; no vendor or node type must implement every type.
- **Optional capabilities.** Every type below is optional per entity. There is
  no mandatory combination (e.g., "display implies compute", "sensor implies
  worker").
- **No vendor/device-class enums.** Protocol transport entries and roles are
  the only discriminators that matter (`airplay-sender` etc. are protocol
  roles). There is no `ipad-display`, `desktop-display`, `smart-device` or
  `peripheral` class. Vendor labels are non-semantic metadata
  (contracts-v0.1.md §9).
- **Node = placement target with addressable resources**, not one indivisible
  device. A node with a display and a mic is two addressable resources that
  may belong to different conflict groups and different lease holders.
- **Sharing is per operation/resource**, declared explicitly with conflict
  groups and capacity; see §11.
- **Both compute-only hosts and gateway-served I/O-only resources are
  expressible** (EX09, EX10), via `hosted_by` / `attached_to` / `served_via`
  relationships and the absence of mandatory companion capabilities.
- **Source-local execution is a job constraint**, not a global I/O rule
  (see §9 and node-job-manifest-v1.md §4).

## 5. Capability type: `display-lease`

Grand-plan contract content: *addressable display/output, supported rendering,
session binding, sharing/exclusivity and fencing; capability discovery does not
grant a lease.*

| Contract element | Draft shape (contracts-v0.1.md) | Meaning for freeze review |
|---|---|---|
| Addressable display/output | `entity_id` on the descriptor; `DisplayAllocationCapability.display_capability_id` | Names one display entity; an entity may host several (e.g., `node-x.panel` vs `tv.panel`). |
| Supported rendering/allocation | `DisplayAllocationCapability.allocation_modes: [whole_surface \| region \| layer]`; `coordinate_spaces` with `generation`, sizes | Declares *how* the display may be allocated; a sink that only accepts a whole surface advertises exclusive allocation only. |
| Session binding | `ResourceLease.binding_id` / `compound_lease_id`; `DisplaySession.bindings` | A lease exists only inside a session's binding graph; discovery never yields a lease. |
| Sharing/exclusivity and fencing | `SharingDescriptor.modes`, `conflict_groups`, `capacity`; `ResourceLease.allocation` mode + `conflict_group_ids` + `resource_epoch`/`authority_term` | Conflicting whole-surface vs region/layer allocations are expressed per allocation; `layout_authority_id`/`compositor_capability_ref` separate layout ownership from contribution rights. |
| Discovery does not grant a lease | Descriptor + `CapabilityDescriptor` envelope only | Admission: a request for a display-lease always requires a grant (scoped-grants-v1.md) and produces a lease; there is no ambient lease. |

Display lease acquisition, fencing, renewal and revocation are defined in
[compound-lease-v1.md](compound-lease-v1.md) and are not repeated here. The
`display-lease` capability type's payload is `DisplayAllocationCapability`.

Notes:

- `region` and `layer` allocation require an enforceable compositor layout
  allocation and contribution rights (`compositor_capability_ref`,
  `layout_authority_id`); whole-surface conflict between two owners is
  expressed by the same conflict group (CT19).
- Coordinate spaces are generation-bound: a `Region` (or window) with a stale
  `space_id`/`generation` fails validation (CT18; EX01 negative
  `stale-coordinate-generation`).

> **GAP note (fixtures):** no entity in fixtures/phase1-fleet.json advertises a
> `display-lease` descriptor or a `DisplayAllocationCapability` payload, and no
> fixture exercises whole-surface vs region/layer allocation modes. The
> taxonomy row is specified here, but the acceptance fixture set lacks a
> display-lease row; see freeze-compliance-matrix.md "not covered anywhere".

## 6. Capability type: `display-output`

Grand-plan contract content: *node-agnostic display session capability with
capture/source, render/sink or relay roles and explicit protocol/direction
entries; allocation uses the display lease contract.*

Payload: `DisplayCapability`.

```text
DisplayCapability {
  roles: [capture_source | render_sink | relay | compositor],
  capture_selectors: [full_display | window | region],
  transports: [DisplayTransport], compositor_profile_id: ID?
}
```

### 6.1 Roles

- `capture_source` — can capture its display surface (screen/window/region).
- `render_sink` — can render incoming media onto its display.
- `relay` — can forward media between hops; a relay entry is a resource-owning
  hop and must be part of the binding graph and compound lease. **Relay never
  implies protocol conversion**; conversion needs an advertised, authorized
  bridge profile (contracts-v0.1.md §3).
- `compositor` — can arbitrate multiple whole-surface/region/layer
  contributors; requires `DisplayAllocationCapability`-level layout authority
  and is exercised via compositor arbitration (OPEN F04).

### 6.2 Transport entries (protocol roles, not device classes)

Each `DisplayTransport` entry carries: `protocol`, `direction`, protocol
version(s)/profile, formats, QoS profile refs, sharing descriptor, capacity,
conflict groups, consent-requirement refs, revocation-enforcement profile and
evidence refs (contracts-v0.1.md §3). A transport entry is *one directed role*;
the taxonomy recognizes:

| Transport entry | `protocol` + `direction` | Contract meaning |
|---|---|---|
| `airplay-sender` | `airplay` + `send` | Capture-side export over AirPlay. Separate entry from receiver; version negotiation is explicit. |
| `airplay-receiver` | `airplay` + `receive` | Render-side sink. Advertised only when the endpoint can actually receive (EX02/EX03/EX04 rely on this, mock). |
| `miracast` source/sink | `miracast` + `send`/`receive` | Explicit source/sink direction; label implies neither receiver nor native support (EX05 variant). |
| `cast-sender` | `cast` + `send` | Capture-side export over Cast. |
| `cast-receiver` | `cast` + `receive` | Render-side sink. |
| `vnc-server` | `vnc` + `send` | VNC server = screen source (exports captured content). Input control is a separate right/capability, never implied by screen send. |
| `vnc-client` | `vnc` + `receive` | VNC client = receiving renderer. Render-only grant cannot inject input (EX12). |
| `wayland-capture-export` | `wayland_capture_export` + `send` | Exports captured content to another stage; proves no remote protocol support (EX01). |

Rules:

- AirPlay and Cast each require separate sender and receiver entries; a single
  "display protocol" entry is invalid.
- Protocol/profile versions and formats must match hop by hop; a mismatch must
  reject the route rather than silently substitute a source/output (EX03/EX05).
- Capture export alone never implies a compatible remote transport; a
  `relay`-role or `wayland-capture-export` entry does not make a node a
  broadcast source for another protocol.
- OS capture consent is a per-endpoint precondition: transport entries carry
  `consent_requirement_refs`; absence of capture consent denies start
  (EX01 `absent-capture-consent`; OPEN F02 measures the real consent APIs).
- Formats and QoS: `MediaFormat` (media kind, encoding, profile, geometry,
  frame rate, clock domain, max frame bytes) and `QoSProfile`
  (`measured`, start/latency/stop bounds, jitter, sustained bytes/s). Unmeasured
  QoS is not advertised as installed performance (CT17 mock-only).

### 6.3 Display session semantics

A `DisplaySession` binds source capture → selected `RouteHop`s → one or more
sinks across entities, with capture selector
(`full_display | window | region`), per-sink bindings and required/optional
membership. Allocation of the display itself uses the `display-lease` contract
(§5). Per-sink authority, observation and revocation semantics are defined in
compound-lease-v1.md §8 and scoped-grants-v1.md. Cross-node sessions with
desktop sources and iPad/desktop sinks are ordinary cases of this type
(grand-plan operator addition; EX02/EX03/EX04).

## 7. Capability type: `mic-stream`

Grand-plan contract content: *addressable microphone (including separate A/B/C
resources), source generation, audio format, authorized consumers and bounded
stream lifetime.*

Payload: `SensorCapability` with `modality: microphone`.

| Contract element | Draft shape | Meaning |
|---|---|---|
| Addressable mic incl. A/B/C | one `entity_id` per physical mic (`mic-A`, `mic-B`, `mic-C`); each independent | Mic B capture never aliases A or C (EX07); each mic is granted, leased and fenced separately. |
| Source generation | `SensorCapability.source_generation` + descriptor `observed_generation` | Stale source generation rejects capture/stream access (CT02). |
| Audio format | `SensorCapability.formats: [MediaFormat]` (`media: audio`, sample rate, channels, clock domain) | Format/timing compatibility is checked per consumer; no implicit transcoding. |
| Authorized consumers | `capture_control` and `stream_distribution` `SharingDescriptor`s; `supported_consumer_contracts` | Exclusive capture may fan out to many independently authorized consumers when the descriptor allows (`fanout`); each consumer is a graph node with its own grant/lease (EX07 `job-transcribe`, `job-meter`). |
| Bounded stream lifetime | `SensorCapability.max_stream_lifetime_ms`; `StreamSession.expires_at_ms`, buffering bounds | A mic session is a dedicated data-plane `StreamSession` with bounded buffers and cleanup receipts; no pooled command sockets (CT24). |

Rights that are *not* implied: consuming frames does not authorize recording,
raw export or additional outputs (`persist`/`raw_export` are separate grants;
EX07 `forbidden_implicit_rights`). A compute reservation provides no mic
permission. A `StreamSession` may list consumers with `purpose:
view | infer | broadcast | persist`; persistence consumers additionally need a
storage binding, limits and an independent stop watchdog (scoped-grants-v1.md
§3/§5).

Gateway-served mics (EX10) express the same type: `usb-mic` is `attached_to
host-z` and `served_via gateway-q`; the gateway serves the I/O resource without
making the mic compute-capable and without changing its identity. Source-local
execution on the gateway host is rejected when the attachment host differs
(EX10 `source-local-inference-on-gateway-host`).

## 8. Capability type: `cam-stream`

Grand-plan contract content: *addressable observation source, generation,
frame format and permitted consumers, including inference on the source node.*

Payload: `SensorCapability` with `modality: camera`.

| Contract element | Draft shape | Meaning |
|---|---|---|
| Addressable observation source | one `entity_id` per camera entity (`node-x.cam`); identity persists offline; route/connection continuity is not identity | EX08 binds the camera entity, not a route. |
| Generation | `source_generation`, descriptor `observed_generation`, relationship generations | Stale generation rejects capture and inference binding (CT02/CT12). |
| Frame format | `formats: [MediaFormat]` (`media: video`, frame rate, geometry, clock domain) | Consumers and on-node inference must match declared formats. |
| Permitted consumers | `capture_control`/`stream_distribution` sharing; `supported_consumer_contracts` | Consumers are explicit graph nodes with grants (`consume`); no ambient read follows from viewing or from owning the display/compute. |
| Inference on the source node | consumer with `purpose: infer` bound to a `ComputeCapability` whose execution host resolves to the camera's host | On-node inference is an *authorized consumer* whose locality is `{kind: source_host}`; the job executes where the sensor is only because the job's manifest says so (EX08, journey 7A), not as a global rule. |

Separation rules carried by this type: opening/viewing/inference never
records; `persist` is its own grant with its own limits/watchdog and
finalized-artifact evidence (CT25); raw-feed export and derived-result export
are separate graph edges/grants (CT05); camera grants cannot be obtained by
owning a display (grand-plan §5 Test). Observation of a camera feed and of a
screen have different provenance (scoped-grants-v1.md §6).

## 9. Capability type: `edge-compute-on-node`

Grand-plan contract content: *job/runtime/artifact identity, compute
requirements, required execution node and explicit bindings to every
input/output; source-local execution when the job requires it (journey 7A),
not a global I/O rule.*

Payload: `ComputeCapability`.

| Contract element | Draft shape | Meaning |
|---|---|---|
| Job/runtime/artifact identity | `runtime_id`/`version`, `artifact_formats`, `sandbox_profile`, `models[]` with `artifact_digest`; runtime contract refs | A job is admitted only against an advertised runtime/model/format/capacity (CT15). `model_digest` is part of the manifest (node-job-manifest-v1.md §5). |
| Compute requirements | `capacity: [{unit: cpu_millis \| memory_bytes \| accelerator_bytes \| concurrent_jobs, amount}]` | Capacity is observed and admitted, never invented; zero is never shorthand for unlimited. |
| Required execution node | descriptor `execution.execution_host_id`; manifest `locality` (`any_compatible`/`exact_host`/`source_host`) | Wrong-node execution is refused (EX08 `execute-on-omen`); remote capacity cannot satisfy a hard locality constraint (CT14). |
| Explicit bindings to every input/output | manifest `bindings: [IOBinding]` with roles/grants/leases | A compute capability grants *no* ambient mic/camera/display/broadcast access; each bound resource is a declared graph edge with a grant and lease. Undeclared I/O is refused before launch (CT15). |
| Source-local execution as job constraint | `LocalityConstraint {kind: source_host, source_binding_id, relationship_generation}` | 7A requires this; 7B and remote jobs use `any_compatible`/`exact_host`. Source locality resolves the observed attachment/hosting host; an ambiguous mapping fails placement (EX10). |

Scheduling: `scheduling.modes: [reserved | time_sliced]`, `preemptible`,
`quantum_ms`, enforcement/fairness profiles. Time-slicing is admitted only for
a runtime that advertises and can enforce its capacity/QoS/preemption contract;
non-preemptible allocations remain `reserved` (EX11, CT16). A generic CPU or
embedded firmware does not establish an accessible inference runtime; `models`
carry digests, memory and QoS profile refs, and absence rejects placement.

Compute-only hosts (EX09, `headless-host`) and mixed I/O+compute nodes
(EX08/EX11) are both expressible; no display/camera is mandatory. `compute`
is a possible `IOBinding.role`; the compute binding is one node in the binding
graph with its own reservation.

## 10. Capability type: `broadcast-output`

Grand-plan contract content: *node-agnostic source session, protocol-specific
transport routes, destination outputs, format/fan-out, per-destination
authorization and lease bindings, delivery/observation status and cleanup.*

Payload: `BroadcastCapability`.

| Contract element | Draft shape | Meaning |
|---|---|---|
| Node-agnostic source session | `BroadcastCapability` on the source entity + `DisplaySession`/derived-result source | Broadcast is the same session with multiple destination bindings (compound-lease-v1.md §8); the source node is not privileged by type. |
| Protocol-specific transport routes | `route_profile_ids`; `RouteHop` per hop; per-sink distinct routes | Fan-out does not imply a common transport; each sink selects a compatible route (EX06). |
| Destination outputs | `output_capability_refs`; `DisplaySession.sinks[]` with `destination_id`, `sink_binding_id`, `required` | Each destination is an addressable output entity with its own binding. |
| Format/fan-out | `source_media: [MediaFormat]`; `max_destinations` | `node-x.broadcast` mock advertises `max_destinations: 2` (EX08 TV+iPad); capacity respected. |
| Per-destination authorization | `destination_entity_ids` in grants; per-sink `grant_ids`/`lease_id` | Broadcasting requires bindings and authority for each destination output, not just the source node (EX08 `required_rights` per sink). |
| Delivery/observation status and cleanup | per-sink `receipt_refs`; `membership_policy`; `failure_policies` | Per-sink delivery, execution and observation are separate receipts (scoped-grants-v1.md §6); one failed destination neither leaks holds nor invents observations (CT23). |

Membership: `membership_policy: all_required | continue_authorized` and
required/optional sink flags. Source revocation stops every branch; a revoked
sink stops only that destination; whether remaining authorized branches
continue is the declared session policy (EX06). Defaults are OPEN F06.

## 11. Sharing modes and conflict groups (cross-type)

Restated from contracts-v0.1.md §2 (`SharingDescriptor`) and Q3 of the
grand-plan pre-freeze recommendation. Every shareable resource declares its
modes explicitly; admission and leases allocate concrete rights, quota and
fencing:

```text
SharingDescriptor {
  modes: [exclusive | shared_read | fanout | partitioned | time_sliced],
  conflict_groups: [ID], capacity: [{unit, amount}],
  enforcer_entity_id, enforcement_profile_id, preemptible, scheduler_profile_id?
}
```

- `exclusive` — one active allocation (e.g., whole-surface display, mic
  capture owner).
- `shared_read` — multiple read/query consumers (queries need not take
  exclusive leases).
- `fanout` — one capture owner distributing to independently authorized
  consumers (EX07 B; camera distribution).
- `partitioned` — region/layer splits requiring compositor allocation and
  layout authority (CT19).
- `time_sliced` — compute sharing only under an enforcing runtime profile
  (EX11).
- Conflict groups are shared physical-resource scopes; separate adapters must
  not allocate the same physical resource under unrelated epochs. Each
  conflict group has one serialization/fencing domain (NF-002).
- Sharing across nodes additionally requires transport, format, latency and
  export authority; discoverability alone never implies cross-node sharing.

## 12. QoS profiles and measured-support labeling

- `QoSProfile.measured: bool` with `evidence_ref` when true; mock/unmeasured
  profiles carry `measured: false` (fixtures use `mock-unmeasured`).
- QoS profiles may summarize measured support but never replace compatibility
  checks (Q2). Unknown measurements are absent, not zero-latency or unlimited-
  capacity claims.
- `max_stop_ms` and revocation-enforcement profiles are the fields the
  revocation bound will hang on; their *values* are OPEN F05/F08 and no value
  in this draft is advertised as enforced.
- No live probing occurred in this wave; any per-endpoint protocol/version/
  codec/QoS claim in fixtures is mock.

## 13. Acceptance-fixture mapping

The taxonomy is exercised by the 12 mock cases in
[fixtures/phase1-fleet.json](../fixtures/phase1-fleet.json) as follows
(reference only; that file is never edited by this packet):

| Capability type | Exercised by | Key negatives asserted |
|---|---|---|
| `display-lease` | none in fixtures (GAP) | allocation-mode conflicts (CT19) untested by a descriptor fixture |
| `display-output` (roles/transports) | EX01 capture/source + sink via bridge; EX02/03 sender+receiver; EX04 bridge chain; EX05 cast/miracast variants; EX06 multi-sink; EX12 vnc server/client | absent consent/bridge/receiver, protocol mismatch, assumed conversion, render-grant input injection, whole-screen fallback |
| `mic-stream` | EX07 (A/B/C), EX10 (gateway-served `usb-mic`) | A/C substitution, second capture, unauthorized third consumer, persist-with-consume |
| `cam-stream` | EX08 (`node-x.cam`) | raw-feed export, undeclared access, partial camera lease |
| `edge-compute-on-node` | EX08 (`node-x.compute`), EX09 (`headless.compute`), EX11 (`node-y.compute`), EX10 locality | execute-on-wrong-node, absent model/runtime, class-based rejection, nonpreemptible slice |
| `broadcast-output` | EX06 (multi-sink), EX08 (derived-result broadcast) | per-sink revocation, copied observations, partial required acquisition |

Display *transport fixture classes* required by the freeze gate (grand-plan §5
operator addition) are present: omen/Wayland region → TV (EX01), Mac → TV
(EX02), Mac → iPad (EX03), Mac as AirPlay target via bridge (EX04), Fedora as
Cast/Miracast sink (EX05), Mac → TV+iPad broadcast (EX06), VNC source→sink
(EX12). Journey 7A co-location is EX08; all of EX01–EX06/EX12 are journey 7B
variants.

Missing from fixtures (see matrix "not covered anywhere"): a `display-lease`
descriptor row; a `display-output` entity advertising `relay` or `compositor`
roles (bridging currently appears as entity-level `relay` operations, EX01/
EX04, not as a compositor display allocation); an `all_required`-membership
positive case (EX06 is `continue_authorized`; the all_required variant is
referenced as an expectation but not its own case); per-endpoint measured QoS.

## 14. Open dependencies

- F01 — machine-readable schema language, negotiation, unknown-field policy
  and the proposed type-schema catalog.
- F02 — measured endpoint protocol/version/OS-consent/codec/QoS support.
- F03 — real bridge availability for advertised conversion profiles.
- F04 — compositor arbitration rules (region/layer conflict, layout vs
  contribution ownership, occlusion/input) on real compositor profiles.
- F05/F08 — numerical stop/revocation bounds and workload/clock limits.
- F10 — runtime sandbox/mediated-I/O enforcement behind `sandbox_profile` and
  `enforcement_profile_id` refs.

See [decision-brief-F01-F10.md](decision-brief-F01-F10.md) and
[freeze-compliance-matrix.md](freeze-compliance-matrix.md).
