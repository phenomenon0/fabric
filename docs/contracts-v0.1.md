# Shared contracts v0.1 — Phase 1 review draft

Date: 2026-09-04. Status: **draft; contract freeze is OPEN**. Scope: grand-plan
v1.2 Phase 1, [NF-001](node-fleet-decision.md), its Q1–Q4 interpretation and
display-beam amendment. Ownership and compatibility transition are specified
in [NF-002](ownership-nf-002.md). No runtime capability is enabled by this text.

**Freeze status (2026-09-05):** operator decisions D1–D9/D12 recorded in
[phase1-freeze/operator-decisions-2026-09-05.md](phase1-freeze/operator-decisions-2026-09-05.md);
the decided schema/semantics rows and errata E1–E5 readings are operator-frozen.
Still OPEN: F02/F03 measured support and bridge availability (D10),
numeric-value validation (F05/F08), F07 mechanism whitelist, F10 enforcement
mechanics, and all CT acceptance obligations until executed with evidence.
§11 errata below is binding interpretation, not new content.

Evidence labels used here: **DECIDED** = operator-approved scope/invariant;
**DRAFT** = proposed contract; **SOURCE** = inspected implementation behavior;
**OPEN** = missing decision or proof. A mock fixture demonstrates expressibility
only. A test listed as a freeze test is an acceptance obligation, not a pass.

## 1. Decision boundary and versioning

**DECIDED:** One stable entity identity framework; capabilities are optional,
typed and versioned. Host, attached resource and gateway are relationships,
not mutually exclusive device classes. Capability, authorization and ownership
are independent. Source-local execution is a job constraint. Source revocation
stops every branch; sink revocation stops that destination. Sensor capture,
authorized consumption, export and recording/persistence are separate rights.
Delivery, execution and observed output remain distinct evidence.

**DRAFT:** The structures below are a typed schema proposal named
`fabric.contracts/v0.1`; they are not an adopted JSON Schema, protobuf or current
API. `ID` is a nonempty opaque string with authority namespace; it is never an
IP, friendly alias or array index. `Generation` is an opaque string minted by
the identity authority for a particular observed incarnation. `UInt` means
integer 0..9007199254740991; `Int` means its signed equivalent. `TimeMS` is a
nonnegative Unix millisecond integer. `DurationMS` is a positive integer.
`Digest` is `sha256:` followed by 64 lowercase hexadecimal characters.
`T?` means optional, with omitted distinct from explicit null; null is invalid
unless a field explicitly includes `null`. Arrays are ordered unless a field
specifies a unique set. Duplicate IDs in a set or graph are invalid.

Each top-level document carries `schema_version: "fabric.contracts/v0.1"`,
`kind: <structure name>`, `id: ID`, and `revision: UInt`. Nested typed capability
payloads carry `type` and `type_version`. Unknown major versions, unknown
required discriminators and security-affecting unknown fields fail admission.
Optional extensions must be explicitly negotiated and namespaced; a receiver
must not drop them and then validate a different action digest. Version
negotiation and exact wire schemas are OPEN F01.

## 2. Entity identity and observed capability contracts

```text
Entity {
  entity_id: ID, registry_authority_id: ID, aliases: [string],
  relationships: [Relationship], capability_ids: [ID]
}
Relationship {
  relationship_id: ID,
  relation: hosted_by | attached_to | served_via,
  subject_entity_id: ID, object_entity_id: ID,
  generation: Generation, evidence_ref: ID
}
EntityObservation {
  entity_id: ID, observed_generation: Generation, registry_revision: UInt,
  observed_at_ms: TimeMS, valid_until_ms: TimeMS,
  availability: available | unavailable | unknown | quarantined,
  boot_id: string?, source_fingerprint_ref: ID?, capability_ids: [ID],
  routes: [{route_id: ID, gateway_entity_id: ID?, endpoint: string,
            transport_profile_id: ID, generation: Generation}]
}
CapabilityRef {
  entity_id: ID, capability_id: ID, type_version: string,
  observed_generation: Generation, descriptor_revision: UInt
}
CapabilityDescriptor {
  capability_id: ID, entity_id: ID, type: CapabilityType,
  type_version: "0.1", observed_generation: Generation,
  availability: available | unavailable | unknown | quarantined,
  observed_at_ms: TimeMS, valid_until_ms: TimeMS, evidence_refs: [ID],
  execution: {enforcer_entity_id: ID, execution_host_id: ID?, runtime_ref: ID?},
  qos_profiles: [QoSProfile], sharing: SharingDescriptor,
  payload: DisplayCapability | SensorCapability | ComputeCapability |
           BroadcastCapability | DisplayAllocationCapability
}
CapabilityType = display-output | display-lease | mic-stream | cam-stream |
                 edge-compute-on-node | broadcast-output
QoSProfile {
  profile_id: ID, measured: bool, evidence_ref: ID?,
  max_start_ms: DurationMS?, max_latency_ms: DurationMS?,
  max_stop_ms: DurationMS?, jitter_us: UInt?,
  sustained_bytes_per_second: UInt?, validity_until_ms: TimeMS?
}
SharingDescriptor {
  modes: [exclusive | shared_read | fanout | partitioned | time_sliced],
  conflict_groups: [ID], capacity: [{unit: string, amount: UInt}],
  enforcer_entity_id: ID, enforcement_profile_id: ID,
  preemptible: bool, scheduler_profile_id: ID?
}
```

`hosted_by` identifies the execution host of a software service/resource.
`attached_to` records physical attachment, with evidence; it grants no code
execution or ownership. `served_via` records an access gateway, which may run
elsewhere. For an attached camera, source-local inference resolves the observed
attachment host; for an integrated camera, its observed hosting relationship.
An ambiguous or unsupported locality mapping fails placement; a gateway is not
automatically the sensor's local host. Relation updates are generation-bound.

The object registry is the identity authority (NF-002); network discovery is
evidence supplied to it. Offline entities keep identity. A stale/withdrawn
observation removes availability and route authority atomically, including an
empty capability set. Reuse of an alias, socket, IP or connection does not
establish physical continuity. A connection generation is weaker evidence than
a physical source generation and must be labeled accordingly. Capabilities
describe evidenced support, not desired future behavior. Descriptor presence
does not grant access; missing compute or display is valid.

## 3. Typed display, sensor, compute and broadcast payloads

```text
DisplayCapability {
  roles: [capture_source | render_sink | relay | compositor],
  capture_selectors: [full_display | window | region],
  transports: [DisplayTransport], compositor_profile_id: ID?
}
DisplayTransport {
  transport_id: ID,
  protocol: airplay | cast | miracast | vnc | wayland_capture_export,
  direction: send | receive,
  protocol_versions: [string], protocol_profile: string,
  formats: [MediaFormat], qos_profile_ids: [ID],
  sharing: SharingDescriptor, capacity: [{unit: string, amount: UInt}],
  conflict_groups: [ID], consent_requirement_refs: [ID],
  revocation_enforcement_profile_id: ID, evidence_refs: [ID]
}
DisplayAllocationCapability {
  display_capability_id: ID,
  allocation_modes: [whole_surface | region | layer],
  compositor_capability_ref: CapabilityRef?, layout_authority_id: ID?,
  coordinate_spaces: [{space_id: ID, generation: Generation,
                       width_px: UInt, height_px: UInt}]
}
MediaFormat {
  media: audio | video | image | inference_result,
  encoding: string, profile: string?, width_px: UInt?, height_px: UInt?,
  frame_rate: {numerator: UInt, denominator: UInt}?,
  sample_rate_hz: UInt?, channels: UInt?, channel_layout: string?,
  clock_domain_id: ID, max_frame_bytes: UInt
}
SensorCapability {
  modality: microphone | camera, source_generation: Generation,
  formats: [MediaFormat], capture_control: SharingDescriptor,
  stream_distribution: SharingDescriptor,
  supported_consumer_contracts: [string], export_profiles: [ID],
  max_stream_lifetime_ms: DurationMS,
  control_operations: [string], simultaneous_io_profile_refs: [ID]
}
ComputeCapability {
  execution_host_id: ID,
  runtimes: [{runtime_id: ID, version: string, artifact_formats: [string],
             sandbox_profile: ID, supported_io_contracts: [string]}],
  models: [{model_id: ID, artifact_digest: Digest, runtime_id: ID,
            input_formats: [MediaFormat], output_formats: [MediaFormat],
            memory_bytes: UInt, capacity_profile_id: ID,
            qos_profile_ids: [ID]}],
  capacity: [{unit: cpu_millis | memory_bytes | accelerator_bytes |
                    concurrent_jobs, amount: UInt}],
  scheduling: {modes: [reserved | time_sliced], preemptible: bool,
               quantum_ms: DurationMS?, fairness_profile_id: ID?,
               enforcement_profile_id: ID},
  simultaneous_io_profile_refs: [ID]
}
BroadcastCapability {
  source_media: [MediaFormat], route_profile_ids: [ID],
  max_destinations: UInt, output_capability_refs: [CapabilityRef],
  failure_policies: [all_required | continue_authorized],
  backpressure_profiles: [ID], observation_profiles: [ID]
}
```

AirPlay and Cast each require separate sender and receiver entries. Miracast
explicitly names source/send or sink/receive. VNC server is the screen source
(`send`), VNC client the receiving renderer (`receive`); input control is a
separate right/capability, never implied by screen reception. Wayland capture
export supplies captured content to another stage; it proves no remote
protocol support. Protocol entries are roles, not `ipad-display` or
`desktop-display` classes. A platform may expose any supported subset.

Protocol/profile versions and formats must match hop by hop. Conversion needs
an advertised bridge profile with explicit accepted input/output and grants.
No generic `relay` role proves conversion. Display region/layer sharing needs
an enforceable compositor layout allocation and contribution rights. A sink
that accepts only a whole surface advertises exclusive allocation.

Mic A/B/C are different entity IDs, independently granted and fenced. One
exclusive capture owner may fan out a stream to many independently authorized
consumers if the descriptor allows it. Frame consumption does not authorize
recording, raw export or additional outputs. A compute reservation provides
no sensor permission. Generic CPU capacity or embedded firmware does not
establish an accessible inference runtime. Time-slicing is admitted only for
an advertised runtime that enforces its capacity, QoS and preemption contract;
non-preemptible allocations remain reserved. Unknown measurements are absent,
not zero-latency or unlimited-capacity claims.

## 4. Principal, grants, allocations and the compound lease

```text
Principal {
  principal_id: ID, issuer_id: ID, authenticated_subject: string,
  credential_ref: ID, delegated_by_principal_id: ID?
}
ScopedGrant {
  grant_id: ID, issuer_id: ID, subject_principal_id: ID,
  audience_enforcer_ids: [ID], parent_grant_id: ID?,
  entity_id: ID, capability_id: ID, generation: Generation,
  operations: [query | capture | consume | raw_export | derived_export |
               render | relay | layout | contribute | execute | persist |
               control | stop],
  session_id: ID?, action_digest: Digest?,
  consumer_principal_ids: [ID], destination_entity_ids: [ID],
  data_classes: [raw_audio | raw_video | derived_result | display_content],
  constraints: {max_duration_ms: DurationMS?, max_bytes: UInt?,
                retention_ms: DurationMS?, storage_resource_id: ID?},
  not_before_ms: TimeMS, expires_at_ms: TimeMS,
  revocation_epoch: UInt, proof_ref: ID
}
ResourceLease {
  lease_id: ID, compound_lease_id: ID, binding_id: ID,
  entity_id: ID, capability_id: ID, observed_generation: Generation,
  holder_principal_id: ID, grant_ids: [ID],
  authority_term: UInt, resource_epoch: UInt, token_ref: ID,
  allocation: {mode: exclusive | shared_read | fanout | partitioned |
                     time_sliced,
               conflict_group_ids: [ID], quota: [{unit: string, amount: UInt}],
               region: Region?, layer_id: ID?, compositor_lease_id: ID?},
  prepared_at_ms: TimeMS, expires_at_ms: TimeMS,
  renew_before_ms: TimeMS, max_stop_ms: DurationMS,
  enforcement_profile_id: ID, state: LeaseState
}
LeaseState = prepared | active | stopping | released | expired | revoked |
             quarantined
CompoundLease {
  compound_lease_id: ID, session_id: ID, manifest_digest: Digest,
  coordinator_term: UInt, revision: UInt, required_binding_ids: [ID],
  optional_binding_ids: [ID], resource_leases: [ResourceLease],
  membership_policy: all_required | continue_authorized,
  activation_record_ref: ID?, effective_expires_at_ms: TimeMS,
  state: acquiring | prepared | activating | active | stopping | released |
         failed | quarantined,
  terminal_reason: string?, cleanup_receipt_refs: [ID]
}
```

Authenticated grant verification checks issuer, subject, audience, resource,
operation, session/action binding, generation, delegation narrowing, time and
revocation. A caller-supplied `approval` object is not such verification.
Placement scope is a scheduling constraint; it cannot broaden these rights.
Grant delegation may only narrow scope and lifetime. Every active consumer,
source, sink and resource-owning intermediary is explicitly authorized.

**DRAFT lifecycle:** Resolve a complete immutable binding graph; validate all
grants and descriptor generations; acquire in stable resource order; persist
prepared resource reservations. No prepared hold permits capture, execution,
render or export. If any required binding fails, activate nothing and unwind
the prepared set idempotently. Record durable activation only after all
required leases are valid; each enforcer rechecks the complete activation
record and its own fresh authority immediately before enabling I/O. An
optional failed binding is excluded and recorded, never activated implicitly.
An activation-time failure fences newly enabled branches and compensates;
this is not a claim of physically simultaneous distributed activation.

Renewal is a new durable revision retaining identity and increasing authority
where needed. Effective expiry is the minimum of all required grant/lease
expiries. A lost/partial renewal does not extend the old set; local enforcers
stop at the old bound. Renewal does not revive expired or revoked authority.
Enforcers validate monotonic authority term/resource epoch and incarnation
under the dispatch/access lock; old tokens cannot regain access after handoff.
Local monotonic deadlines conservatively implement the granted wall-clock
duration, with agreed clock uncertainty. Numerical skew and stop bounds are
OPEN F05/F08. Agent absence must not prevent stop.

Source capture/export revocation stops every dependent display/broadcast or
sensor branch. Revoking one sink or consumer stops that destination's ingress
and output allocation; it grants no right to continue that branch under a new
route. Other authorized branches follow explicit membership policy. Loss of a
relay stops its dependent subtree; a shared relay must not interrupt unrelated
sessions. Revoking persistence stops writes/finalizes according to its storage
contract; it does not imply a continued capture grant or erase old artifacts.

Released/expired/revoked are authority outcomes; they are not proof that the
physical resource stopped. Stop and cleanup receipts establish safe reuse.
Uncertain stop, runtime loss, stale generation or missing enforcement proof
quarantines the allocation until reconciliation; do not count it as free.
Reboot/restoration cannot renew old epochs. Media already delivered cannot be
recalled; stop bounds include queued data, receiver buffers and output policy.

## 5. Task, attempt, continuation and action identities

```text
Task {
  task_id: ID, principal_id: ID, contract_ref: string, input_digest: Digest,
  grant_ids: [ID], parent_bindings: [SemanticChildBinding],
  cancellation_policy: owned_descendants | detach,
  state: queued | running | waiting | completed | failed | cancelled
}
Attempt {
  attempt_id: ID, task_id: ID, ordinal: UInt, worker_entity_id: ID,
  worker_generation: Generation, execution_contract_ref: string,
  continuation_ref: ID?, state: admitted | running | unwinding | parked |
                                   completed | failed | lost
}
SemanticChildBinding {
  binding_id: ID, parent_task_id: ID, semantic_operation_key: string,
  request_digest: Digest, child_task_id: ID,
  ownership: owned | shared, cancellation_policy: cancel_when_unreferenced |
                                                 leave_running
}
Continuation {
  continuation_id: ID, task_id: ID, source_attempt_id: ID,
  contract_version: string, resumable_handler_id: ID,
  checkpoint: {artifact_ref: ID, digest: Digest},
  workspace: {manifest_ref: ID, digest: Digest},
  durable_tool_receipt_refs: [ID], semantic_cursor: string,
  dependency_binding_ids: [ID], resume_reason: dependency | approval | recovery,
  released_resource_receipt_refs: [ID]
}
Action {
  action_id: ID, task_id: ID, attempt_id: ID,
  semantic_operation_key: string, principal_id: ID,
  digest_profile: "fabric-json-v1", request_digest: Digest,
  body: {contract_version: string, entity_id: ID, capability_id: ID,
         observed_generation: Generation, endpoint: string, method: string,
         args: CanonicalValue, expires_at_ms: TimeMS,
         grant_ids: [ID], lease_bindings: [{lease_id: ID, authority_term: UInt,
                                         resource_epoch: UInt}],
         preconditions: CanonicalObject, timeout_ms: DurationMS},
  state: prepared | dispatching | delivered | rejected | expired | uncertain
}
```

A task remains stable across attempts. A semantic child key belongs to the
parent task, not the current worker attempt. Its request digest is immutable;
same key/different content is a conflict. Find an existing binding before
provider discovery and atomically create child+binding; shared child
cancellation removes only the requesting parent's dependency while another
live parent still depends on it. Attempt loss is not task cancellation.
Parking requires a declared continuation-capable handler, completed unwind,
published checkpoint and release evidence; dependency waiting consumes no
failure retry. Same-capacity blocking work without continuation is rejected
unless a separately provisioned execution path is explicit.

Actions use stable semantic identity across retries/continuation. Persist
intent before send; same action ID/digest returns recorded status, changed
digest conflicts. Scope this check by authenticated issuer/principal to avoid
cross-principal ID collisions. Expiry is checked at admission and dispatch;
it is a send deadline, not a sensor/recording stop watchdog. An uncertain send
is not automatically repeated. The digest covers the entire `body`, plus
`action_id`, `principal_id`, `task_id` and `semantic_operation_key` in a
versioned digest envelope; `attempt_id` is receipt provenance and does not
change the logical action across attempts. Exact envelope adoption is OPEN
F01/F09; the canonical-value fixtures below test bytes, not the live gateway.

## 6. Explicit I/O manifests, display sessions and streams

```text
IOBinding {
  binding_id: ID, capability_ref: CapabilityRef,
  role: source | consumer | sink | relay | compositor | compute | persistence,
  execution_host_id: ID?, grant_ids: [ID], lease_id: ID,
  required: bool, media_format: MediaFormat?,
  upstream_binding_ids: [ID], data_class: string,
  allocation_ref: ID
}
LocalityConstraint = {kind: any_compatible} |
  {kind: exact_host, execution_host_id: ID} |
  {kind: source_host, source_binding_id: ID, relationship_generation: Generation}
NodeJobManifest {
  job_id: ID, session_id: ID, task_id: ID, attempt_id: ID,
  principal_id: ID, artifact: {ref: ID, digest: Digest},
  runtime_id: ID, runtime_version: string, model_digest: Digest?,
  locality: LocalityConstraint, selected_execution_host_id: ID,
  compute_binding_id: ID, bindings: [IOBinding],
  compound_lease_id: ID, manifest_digest: Digest,
  valid_until_ms: TimeMS, max_runtime_ms: DurationMS,
  cancellation_policy: string, output_artifact_policy_ref: ID?,
  state: prepared | starting | running | stopping | completed | failed |
         cancelled | uncertain
}
Region {space_id: ID, generation: Generation, x_px: Int, y_px: Int,
        width_px: UInt, height_px: UInt}
CaptureSelector = {kind: full_display, display_entity_id: ID} |
  {kind: window, window_id: ID, window_generation: Generation} |
  {kind: region, region: Region}
RouteHop {
  hop_id: ID, binding_id: ID, input_transport_id: ID?,
  output_transport_id: ID?, input_format: MediaFormat,
  output_format: MediaFormat, bridge_profile_id: ID?,
  previous_hop_id: ID?, qos_profile_id: ID
}
DisplaySession {
  session_id: ID, principal_id: ID, task_id: ID,
  source_binding_id: ID, source_capability_ref: CapabilityRef,
  capture: CaptureSelector, bindings: [IOBinding], hops: [RouteHop],
  sinks: [{destination_id: ID, sink_binding_id: ID, last_hop_id: ID,
           required: bool, receipt_refs: [ID]}],
  latency_profile_id: ID, compound_lease_id: ID,
  membership_policy: all_required | continue_authorized,
  state: prepared | starting | active | stopping | stopped | failed | uncertain
}
StreamSession {
  session_id: ID, source_binding_id: ID, source_generation: Generation,
  capture_lease_id: ID, format: MediaFormat,
  transport: {profile_id: ID, endpoint_ref: ID, credential_ref: ID},
  consumers: [{consumer_id: ID, binding_id: ID, principal_id: ID,
               purpose: view | infer | broadcast | persist,
               grant_ids: [ID], lease_id: ID}],
  buffering: {max_frames: UInt, max_bytes: UInt, max_age_ms: DurationMS,
              overflow: drop_oldest | reject_consumer | stop_session},
  started_at_ms: TimeMS?, expires_at_ms: TimeMS,
  state: prepared | opening | active | closing | closed | disconnected | uncertain
}
```

The complete binding graph includes execution, sensors, consumers, source
capture/export, every output and every resource-owning relay/compositor.
Manifest validation rejects undeclared I/O, missing graph nodes, graph cycles,
wrong-generation edges, wrong locality and incompatible formats before launch.
No ambient mic/camera or network output access follows from executing an
artifact; runtime sandbox/mediated-I/O enforcement is OPEN F10.

A DisplaySession is source capture → selected hops → one or more sinks across
entities. Each sink may select a distinct compatible route; fan-out does not
imply a common transport. Capture permissions and stable window/coordinate
generation are rechecked before start. Capture substitution or window-ID reuse
requires a new validated manifest. Whole-display capture is not an acceptable
fallback for an unauthorized window or region. Regions must be positive-sized
and within the declared coordinate space; units and transforms are explicit.

A StreamSession owns a dedicated data-plane connection, bounded buffers,
consumer identities, close/disconnect receipts and cleanup. No subscription or
media stream belongs on pooled `/call`; media/artifacts stay out of the
operational journal. Reconnect creates a new session or explicit new validated
revision against the same proven source generation, never silent replacement.
Persistence consumers additionally need a storage binding, duration/byte and
retention limits, independent stop watchdog and finalized-artifact evidence.
Raw-feed export and derived-result export are separate graph edges and grants.
Slow-consumer policy is explicit and bounded per consumer; one stalled branch
cannot silently exhaust every other branch's memory allocation.

Field-specific positivity overrides the base UInt range: format dimensions,
frame-rate numerator/denominator, sample rate, channel count, maximum frame
bytes, admitted capacity/quota, fan-out counts and buffer bounds must be
positive when present. An explicitly unavailable resource may report observed
free capacity zero outside an admission offer; zero is never shorthand for
unlimited. Region origins can be signed, while region dimensions are positive.

## 7. Receipts and truthful state transitions

```text
Receipt {
  receipt_id: ID, task_id: ID, attempt_id: ID?, action_id: ID?,
  session_id: ID?, destination_id: ID?, binding_id: ID?,
  entity_id: ID, observed_generation: Generation,
  request_digest: Digest?, manifest_digest: Digest?,
  producer_entity_id: ID, observed_at_ms: TimeMS, received_at_ms: TimeMS,
  evidence_ref: ID?, kind: delivery | execution | observation | cleanup,
  payload: DeliveryReceipt | ExecutionReceipt | ObservationReceipt | CleanupReceipt
}
DeliveryReceipt {
  status: not_sent | sent | transport_ack | reply | rejected | uncertain,
  transport_profile_id: ID, backend_status: CanonicalValue?
}
ExecutionReceipt {
  status: admitted | started | running | completed | failed | stopped | unknown,
  execution_host_id: ID, runtime_id: ID, output_artifact_refs: [ID]
}
ObservationReceipt {
  status: observed | not_observed | unknown,
  claim: rendered_frame | displayed_content | capture_stopped | recording_active |
         recording_stopped | artifact_finalized,
  method: string, observer_principal_id: ID, provenance_ref: ID,
  content_digest: Digest?, frame_id: ID?, confidence_profile_id: ID?
}
CleanupReceipt {
  status: stop_requested | stopped | released | quarantined | unknown,
  authority_term: UInt, resource_epoch: UInt,
  stopped_at_ms: TimeMS?, residual_effect: cleared | frozen_frame | unknown
}
```

Receipts are append-only facts; a delivery ACK never upgrades itself to an
observation. `not_observed` requires an observation with negative evidence;
missing evidence is `unknown`. Renderer completion is execution evidence,
unless a named observation mechanism proves the intended claim. Independent
camera evidence and screen capture have different provenance and limits.
Per-sink outcomes cannot be copied from another sink or an aggregate reply.
Stop confirmation and finalized storage require their own observation claims.

## 8. Canonical action digest profile and shared fixtures

**DRAFT executable profile:** `fabric-json-v1` accepts null, boolean, Unicode
scalar strings, arrays, string-keyed objects and integers in
[-9007199254740991, 9007199254740991]. Fractional/exponent numeric lexemes,
negative zero, nonfinite numbers, duplicate object keys and invalid Unicode
(including lone surrogates) are rejected. Decimal measurements use schema
unit integers or separately specified canonical decimal strings; this profile
does not invent a floating-point equivalence rule.

Encode UTF-8, sort object keys by Unicode scalar value, retain array order,
and omit whitespace. Strings use JSON-required escaping, short escapes for
their standard controls and lowercase `\u00xx` for remaining control bytes.
Do not escape HTML characters or ASCII-escape other Unicode. No Unicode
normalization: composed and decomposed text remain different. Omitted members,
explicit null, false, zero, empty string, array and object remain different.
Object order does not affect a digest. Input is limited to 1 MiB and 64 nesting
levels below the root (root depth zero). SHA-256 covers the UTF-8 prefix
`fabric-json-v1` plus one LF byte followed by the canonical value bytes. The
enclosing schema chooses the signed value/envelope; profile and schema must be
validated before interpreting a digest.

Shared executable examples live in
[`contractdraft/testdata/digest-v1.json`](../contractdraft/testdata/digest-v1.json),
with Go checks in `contractdraft` and Python checker
[`contractdraft/check_digest.py`](../contractdraft/check_digest.py). Test results
belong in the Phase 0/1 execution report; this section makes no pass claim.

**SOURCE compatibility:** current halgw uses sorted compact JSON with ASCII
escaping and its existing envelope (`endpoint`, `method`, `args`,
`expected_boot_id`, `expires_at_ms`, `preconditions`, `approval`, `timeout_ms`).
The new profile intentionally has a distinct name and is not wired into that
gateway. Reinterpreting old digests under new bytes is forbidden; explicit
version negotiation, dual-read/dispatch policy, ledger migration and rollout
remain OPEN F09. Fixtures prove cross-language draft bytes, not authorization.

## 9. Operator fleet acceptance fixtures

All IDs below are symbolic fixtures, not registry enrollment or advertisements.
Vendor labels are non-semantic metadata. Profiles marked `mock` explicitly
assume support for testing; their absence in real discovery must reject the
requested binding. Each positive fixture also runs with one required grant,
capability or relationship generation missing and expects no activation.

| ID | Concrete symbolic graph and draft fields | Required acceptance outcome |
|---|---|---|
| EX01 | `omen` (Fedora metadata), `omen.screen` hosted_by omen; `living-room-tv.panel` served_via `tv.gateway`; region `{space_id:omen.desktop,generation:g1,x_px:40,y_px:20,width_px:640,height_px:480}` → `wayland_capture_export/send` → authorized `mock-wayland-to-cast` bridge → `cast/receive` TV | Capture/export, bridge and render grants/leases; absent capture consent, bridge or TV protocol denies start; local sender job, remote sink permitted |
| EX02 | `mac.screen` hosted_by mac → `airplay/send` → `tv.panel` `airplay/receive` | Full-display selector; separate sender/sink protocol versions; no implicit AirPlay support from Mac/TV labels |
| EX03 | `mac.screen` window `{window_id:w1,window_generation:wg1}` → `airplay/send` → `ipad.panel` `airplay/receive`, all `mock` | iPad receiver expresses the same DisplayCapability; absent compatible receiver rejects instead of choosing another source/output |
| EX04 | `omen.screen` → explicit `mock-cast-to-airplay` bridge → `mac.panel` `airplay/receive` | Mac is a target; bridge and receive grants required; no inference capability required by receiver |
| EX05 | `mac.screen` → advertised `cast/send` or separate `miracast/send` fixture → `fedora.panel` matching receive | Two protocol-specific test variants; Fedora label implies neither receiver; protocol mismatch fails |
| EX06 | `mac.screen` → TV plus iPad, distinct sink bindings; `membership_policy:continue_authorized` | Per-sink authority/receipt; revoke iPad stops iPad only, TV continues; source revocation stops both; `all_required` variant stops remaining branches after required sink failure |
| EX07 | Independent `mic-A`, `mic-B`, `mic-C` attached_to `audio-host`; B capture exclusive, consumers `job-transcribe` and `job-meter` fanout | Explicit B selection never aliases A/C; authorized consumers share capture; third consumer denied; persist request denied without separate grant; conflicting second B capture rejected |
| EX08 | `node-x.cam` and `node-x.panel` hosted_by `node-x`; local runtime/model `mock-infer-v1`; source → inference → local render and authorized derived-result broadcast to TV/iPad | Journey 7A: `locality:{kind:source_host,source_binding_id:camera,...}` resolves node-x; moving to omen fails despite capacity; raw export and recording remain denied; local output and each broadcast have separate observation |
| EX09 | `headless-host` advertises only edge-compute-on-node; no display descriptor | Compute-only job accepted when authorized; requested local display fails compatibility; no class-based exclusion |
| EX10 | `usb-mic` attached_to `host-z`, served_via `gateway-q`; no compute descriptor; gateway service hosted_by `gateway-host` | Stable mic identity survives route change; local inference on gateway-host rejected when source-local means host-z; remote authorized consumer allowed for nonlocal job |
| EX11 | Mixed I/O+compute `node-y`, different mock vendor from node-x, reserved and separately advertised time-sliced runtimes | Same schemas and grant logic; bounded slice admitted only for advertised runtime; non-preemptible job remains reserved; no mandatory display/camera |
| EX12 | `vnc.source` `vnc/send` (server) → `vnc.sink` `vnc/receive` (client), window capture if advertised | Render-only grant cannot inject input; missing window support rejects capture selector; whole-screen fallback prohibited |

These fixtures cover headless, gateway-served I/O and mixed entities without
introducing a device-class discriminator. EX01/02/03/04/05/06/12 are Journey
7B variants; EX08 retains Journey 7A's strict locality.

`python3 scripts/check-phase1-fixtures.py` checks the static fixture projection's
references, example coverage and key distinctions. It does not implement
admission, lease enforcement or the negative state-machine scenarios below.

The corresponding machine-readable acceptance projections are in
[`fixtures/phase1-fleet.json`](fixtures/phase1-fleet.json). They deliberately
contain symbolic, mock-supported descriptors and reduced binding graphs plus
expected assertions, rather than complete executable wire manifests. Checking
their JSON/reference integrity is not execution of CT10–CT30 or hardware proof.

## 10. Freeze tests and OPEN gates

Every test below is **REQUIRED / PENDING** until its execution result is linked
from the phase report. The executable digest tests may pass independently;
the entire contract cannot freeze while any applicable gate is unresolved.

| Freeze test | Expected assertion |
|---|---|
| CT01 | Reject wrong schema/capability version and unsupported required field before effects |
| CT02 | Same entity survives offline/rejoin; empty withdrawal removes availability atomically; stale route/source generation rejected |
| CT03 | EX09/EX10/EX11 pass optional-capability and relationship validation with two simulated vendors |
| CT04 | Grant audience, principal, object, operation, expiry, revocation and parent scope checked at dispatch; forged approval rejected |
| CT05 | Display/compute grants cannot authorize mic, camera, persistence or undeclared destination |
| CT06 | Same semantic child key reuses child across attempt/provider loss; changed request conflicts |
| CT07 | Park/unwind/checkpoint/release contract at capacity one; failed parking cannot falsely mark parent parked or resources released, and any already-created/running child's binding remains recoverable; cancellation preserves shared child's live dependency |
| CT08 | Changed action arguments/endpoint/method/generation/grants/expiry fail digest; duplicate same identity never blindly resends uncertain work |
| CT09 | Shared Go/Python valid/invalid digest vectors match: numbers, Unicode, omission/null, duplicate keys, key sorting, control escaping and range limits |
| CT10 | No I/O activation until every required binding is prepared; failed partial acquisition unwinds; uncertain unwind quarantines |
| CT11 | Crash during activation/renewal reconciles old resources before replacement; partially renewed set does not extend effective expiry |
| CT12 | Stale term/epoch/boot/source and replayed lease rejected under access lock |
| CT13 | EX07 exclusive capture permits only authorized fanout; A/B/C independent, persist separate, consumer quota enforced |
| CT14 | EX08 local inference succeeds only on resolved source host; remote capacity cannot satisfy its hard locality constraint |
| CT15 | Missing runtime/model/format/capacity or undeclared I/O rejects job before launch |
| CT16 | Time-slice admission/QoS enforced only by advertised runtime; reserved non-preemptible compute cannot be oversubscribed |
| CT17 | EX01–EX06/EX12 compatible routes accepted; absent bridge/protocol/profile/capture consent rejects with no fallback |
| CT18 | Window and coordinate generations revalidated; unauthorized whole-screen replacement rejected |
| CT19 | Whole-surface conflict blocks second owner; partitioned/layer contribution requires compositor/layout grant and bounded allocation |
| CT20 | Source revocation stops all branches within declared bound even if requesting agent is absent |
| CT21 | Sink/consumer revocation stops that destination; relay revocation stops dependent subtree; unrelated grants remain untouched |
| CT22 | Expiry/partition/runtime loss stops locally within agreed bound; buffered media and residual display behavior accounted for |
| CT23 | Required/optional failure policy explicit; failed/slow broadcast destination neither leaks holds nor invents observations |
| CT24 | Dedicated stream close, disconnect, generation replacement and bounded buffers produce truthful cleanup receipts |
| CT25 | Opening/viewing/inference never records; persistence requires own limits/watchdog and finalized artifact evidence |
| CT26 | Delivery ACK, runtime-start and rendered/on-glass observations remain separate; missing sink observation is unknown |
| CT27 | Compatibility renderer with no epoch/stop enforcement cannot advertise new fenced session; ownership transfer requires verified quiescence |
| CT28 | Gateway action-ledger loss/corruption quarantines unresolved effects; no empty-ledger replay or digest reinterpretation |
| CT29 | Revoked persistence stops writes while unrelated valid consumption may continue; old artifacts retain explicit retention policy |
| CT30 | Exact accepted manifest/descriptor/authority revisions and per-resource receipts recover durably and revalidate before resume |

| OPEN gate | Required resolution / reviewer |
|---|---|
| F01 Wire schemas and versions | Adopt machine-readable schemas, envelope limits, unknown-field policy, negotiation and evolution tests; Fabric/agentd/fleet integration review |
| F02 Endpoint protocol support | Exact AirPlay/Cast/Miracast/VNC/capture versions, codecs, OS consent interfaces, support evidence and measured QoS per endpoint; adapter owners/operator hardware window |
| F03 Bridge availability | Installed or implementable authorized conversion profiles, formats, latency and enforcement; no bridge inferred from discovery; adapter owners |
| F04 Compositor arbitration | Whole surface/region/layer conflict rules, layout versus contribution owner, occlusion/input and generation semantics; ownership/renderer review |
| F05 Revocation and stop bounds | Numerical end-to-end stop deadline, local watchdog behavior, partition expiry, queue drain/residual image policy and physical evidence method; operator acceptance plus enforcer owners |
| F06 Broadcast failure policy | Required/optional membership defaults, source-wide versus subtree failure behavior, slow-consumer limits and branch rejoin rules; operator workflow review |
| F07 Sink observation | Supported mechanisms, provenance/claim strength, correlation/freshness and unknown outcomes per sink; observation owner |
| F08 Workload limits | Recovery time, queue wait, stream lifetime, recording duration/storage/retention, clock uncertainty and drain time fixed before acceptance runs; operator/workload owners |
| F09 Digest compatibility rollout | Current halgw profile versus fabric-json-v1 envelope, negotiated profile, ledger compatibility/migration and cross-version rejection fixtures; gateway/Fabric owners |
| F10 Enforcement and ownership transition | Authenticated grant issuer/revocation distribution, durable lease authority/fence storage, registry bindings, runtime I/O sandbox, verified legacy quiescence; NF-002 integration review |

Frozen **scope decisions** are the DECIDED invariants in §1 and NF-001. Proposed
structure names, wire field shapes, numeric policy/profile, lease protocol and
fixture contracts remain reviewable drafts. No installed transport, bounded
hardware stop, authenticated grant integration, on-node runtime or observed
physical result is frozen or proven by this Phase 1 document.

## 11. Review errata — 2026-09-05 (integrator, pre-freeze)

Supersession by reference; the body text above is untouched. Sources:
[adversarial review](evidence/phase1-review/findings-2026-09-05.md) and
[adjudication record](phase1-freeze/adjudication-record.md). None of the
readings below freezes, implements or measures anything.

- **E1 (FND-04).** §9's sentence "Each positive fixture also runs with one
  required grant, capability or relationship generation missing and expects no
  activation" is an OBLIGATION for future execution, not a record of executed
  behavior. It reads: each positive fixture must be executed with one required
  grant/capability/relationship generation removed and must yield no
  activation; a reproducible `drop_variant` encoding is required before any
  execution claim.
- **E2 (FND-06).** §4 renewal language "increasing authority where needed"
  means: renewal extends validity and advances term/epoch numbers only, within
  the bounds of the underlying grants. Any scope/operation/quota widening
  requires a new or amended issuer grant and must fail when the current grant
  is narrower. The narrow-only delegation invariant is unchanged.
- **E3 (FND-08).** §9 EX-table row claims not statically representable in
  `fixtures/phase1-fleet.json` (EX02 separate sender/sink protocol versions;
  EX07 consumer quota; CT03 two-vendor exercise of EX09–11; CT14 "remote
  capacity cannot satisfy locality") are labels for future fixture work, not
  properties encoded in the v0.1 fixtures; see the review's fixture audit.
  `phase1-fleet.json` is preserved unedited; the new freeze fixture pack
  (`docs/fixtures/phase1-freeze/`) supersedes it for execution purposes once
  it lands.
- **E4 (FND-10, definitional readings).** `CanonicalValue`/`CanonicalObject`
  are the canonical value grammar of §8 (`fabric-json-v1`), nothing else;
  `data_class` is typed against the §4 `ScopedGrant.data_classes` enum (the
  §6 "string" wording is shorthand); `renew_before_ms` is a `DurationMS`
  (duration, not wall clock; the §4 "TimeMS" wording is a typo); the "?"
  optional convention of §1 applies to every "?" occurrence — omitted is
  distinct from explicit null and no field admits explicit null unless its
  text says "null"; `window_id` is minted by the identity authority for the
  owning source capability (never by the capturing client) and
  `window_generation` is its observed-incarnation evidence; `max_stop_ms`
  counts from the revocation/stop receipt timestamp accepted by the enforcing
  lease authority, not from stop-command arrival at the device;
  `membership_policy` (CompoundLease/DisplaySession level) is the single
  source of required/optional destination failure behavior, and
  `BroadcastCapability.failure_policies` must not contradict it.
- **E5 (FND-05/FND-07).** The §1 envelope applies to every top-level document,
  including receipts. Digest fields (`manifest_digest` and compound digest)
  hash the canonical body excluding the digest field itself. Receipt
  structures carry `lease_id`/`compound_lease_id` correlation. Transfer and
  quarantine lease states and observation-provenance links are specified in
  the freeze packet (`compound-lease-v1.md` §9; `scoped-grants-v1.md` §6) for
  alignment with §4/§7 before any freeze.
