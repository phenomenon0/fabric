#!/usr/bin/env python3
"""
Executable acceptance-style checker for the Phase-1 freeze fixture pack.

Purpose
-------
The Phase-1 contract freeze gate (grand-plan.md §5, contracts-v0.1.md CT01-CT30)
requires *executable* acceptance checks of draft semantics, not only static
consistency.  This checker loads every fixture document under
docs/fixtures/phase1-freeze/, runs a small deterministic state/rule validator
per document kind, and requires each fixture's declared
"expect": "valid" | "invalid" to match the mechanically derived outcome.
Every invalid fixture must name the violated invariant in "reason_code".

Scope and constraints
---------------------
- Pure Python 3 standard library only; deterministic; no network; no writes to
  the repository (run with `python3 scripts/phase1_freeze_fixture_check.py`).
- Bounded recursion (depth <= 64) for all JSON walks and digest canonicalization.
- Strict input validation (mirrors contractdraft/check_digest.py style):
  duplicate object keys, non-integer numbers, out-of-range integers, oversized
  or over-deep documents are rejected as a malformed pack.
- All fixtures are mock/design fixtures: nothing in this pack claims measured
  hardware support.  Every node profile / transport route document must carry
  "measured": false; any "measured": true anywhere in a freeze document (or in
  a structured QoS object) is an invalid fixture with reason_code
  "measured-claim".
- QoS semantics use the structured object form only: a transport `qos` field
  must be an object {profile_id?, measured: false, max_start_ms?,
  max_latency_ms?, max_stop_ms?} (taxonomy §12); a bare-string QoS value is an
  invalid fixture (invalid-field). Values are mock and never advertised as
  enforced (OPEN F05/F08).
- Relationship / registry evidence linkage (`evidence_ref` on relationships,
  byte-level observation evidence refs) is deliberately OUT OF SCOPE for this
  pack's vocabulary: registry observation of an incarnation is modeled as
  generation tokens (`observed_generation`, `recheck_generation`,
  `known_generations`, `resource_generations`) that the checker compares
  mechanically. Concrete evidence_ref schemas and registry-to-gateway
  route/generation binding belong to the wire-schema gate F01 and the
  enforcement/registry integration gate F10 (matrix §J J12/J17), so they are
  not invented here.
- Wave-2 (FND-03) stop-bound discipline: CT22 expiry-during-partition
  transcripts record `stop_elapsed_ms` metadata that must respect the operator
  D8 starting bound `max_stop_ms <= 5000` (deployment-limits.md); the automaton
  only allows stop->cleanup->released ordering and refuses any resume without a
  fresh grant (resume-after-partition-without-grant).
- The checker intentionally does NOT import semantics or field vocabulary from
  other repository files (phase1-fleet.json, contracts prose, etc.).  The draft
  vocabulary below is the single source of truth and is duplicated verbatim as
  the "vocabulary" block of each fixture file so humans can read it in place.

RULES DERIVED FROM THE DRAFTS (contracts-v0.1.md + grand-plan §5 + NF-001/002)
-----------------------------------------------------------------------------
DECIDED semantics exercised here:
  capability != authorization != ownership; capability discovery does not grant
  a lease; descriptor presence does not grant access; complete required binding
  set must be acquired before activation; partial acquisition activates nothing
  and unwinds partial holds; conflicting leases fence the session; source
  revocation stops every branch, sink revocation stops that destination; renewal
  failure / expiry stop at the old bound; a revoked destination may rejoin only
  after a new grant; delivery ACK is never observation; wrong version, changed
  digest, wrong endpoint/method, stale generation, insufficient grant,
  undeclared I/O, wrong-node execution, missing artifact, unknown resource
  generation and unsupported bindings fail before effects; no device-class
  discriminator; mock-only evidence; no measured hardware claim.

Scalar / field vocabulary (all fixture files):
  ID           nonempty opaque string, [A-Za-z0-9][A-Za-z0-9._-]{0,127}
  Generation   nonempty opaque string, same character set (e.g. "mock-g1")
  TimeMS       nonnegative integer <= 9007199254740991
  DurationMS   positive integer <= 9007199254740991
  Digest       "sha256:" + 64 lowercase hex (fabric-json-v1 canonical bytes:
               prefix "fabric-json-v1" + LF, then UTF-8 of sorted-key, compact,
               ensure_ascii=False JSON, no float, no duplicate keys)
  capability_type  one of display-lease | display-output | mic-stream |
                   cam-stream | edge-compute-on-node | broadcast-output
  op tokens    query capture consume raw_export derived_export render relay
               layout contribute execute persist control stop
  relation      hosted_by | attached_to | served_via
  role          source | consumer | sink | relay | compositor | compute |
                persistence
  display roles        capture_source | render_sink | relay | compositor
  transport protocol   airplay | cast | miracast | vnc | wayland_capture_export
  transport direction  send | receive
  sharing modes        exclusive | shared_read | fanout | partitioned |
                       time_sliced
  capability states    available | unavailable | unknown | quarantined
  membership policy    all_required | continue_authorized

Envelope of every fixture (each fixture JSON object):
  fixture_id  unique string across the pack
  kind        one of: capability | node-job-manifest | display-session |
              stream-session | action | grant | receipt | compound-lease |
              node-profile | transport-route
  expect      "valid" | "invalid"
  reason      short invariant phrase (required on every fixture)
  reason_code required iff expect == "invalid"; must equal the invariant code
              the checker detects for that fixture
  mock        must be true (pack is draft-mock-only)
  capability_type / scenario_type / profile_kind required on the matching kinds
  doc         the draft document under test (kind-specific fields below)

KIND-SPECIFIC DOC FIELDS AND RULES (doc keys not listed are "unknown-field")
---------------------------------------------------------------------------
capability (doc.type == envelope capability_type):
  common: schema_version("fabric.contracts/v0.1") capability_id entity_id type
          type_version("0.1") observed_generation availability observed_at_ms
          valid_until_ms recheck_generation sharing
  sharing {modes[], conflict_groups[]?, capacity[]?, preemptible}
  display-lease adds: display_capability_id allocation_modes[]
      coordinate_spaces[]  {space_id generation width_px height_px}
  display-output adds: roles[] capture_selectors[] transports[]
      transport {transport_id protocol direction protocol_versions[]?
                 protocol_profile? formats[]? conflict_groups[]?}
  mic-stream | cam-stream adds: source_generation formats[] distribution
      supported_consumer_contracts[]? max_stream_lifetime_ms
      distribution = {modes[] conflict_groups[]?}
      format {media encoding width_px? height_px?}
  edge-compute-on-node adds: execution_host_id runtimes[] models[]? capacity[]
      scheduling {}
      runtime {runtime_id version artifact_formats[] sandbox_profile?
               supported_io_contracts[]}
      capacity unit in cpu_millis|memory_bytes|accelerator_bytes|
      concurrent_jobs
      scheduling {modes[] preemptible quantum_ms? enforcement_profile_id
                  fairness_profile_id?}
  broadcast-output adds: max_destinations failure_policies[]
      output_capability_refs[] route_profile_ids[]? source_media[]
  rules: schema_version must equal fabric.contracts/v0.1
         (wrong-schema-version); type_version must equal "0.1"
         (wrong-type-version); availability token; time monotonic;
         no grant/lease/ownership/authorization/layout-authority field may be
         embedded (capability-claims-authorization / capability-claims-ownership /
         capability-claims-lease / layout-authority-without-grant); sharing mode
         tokens (unsupported-sharing-mode); if recheck_generation present it must
         equal observed_generation (stale-generation); roles relay and compositor
         are valid display-output roles; direction send needs capture_source|
         relay role, direction receive needs render_sink|relay
         (role-direction-inconsistent); wayland_capture_export must be send;
         time_sliced scheduling requires enforcement_profile_id
         (time-slice-without-enforcement); broadcast max_destinations >= 1 and
         failure_policies nonempty subset of membership policies.

node-job-manifest:
  schema_version job_id session_id task_id attempt_id principal_id
  compound_lease_id artifact locality selected_execution_host_id
  compute_binding_id bindings[] required_operations[] granted_operations[]
  lease_tokens[] known_authority? resource_generations{}? advertised_runtimes[]?
  sandbox_io_binding_ids[]? runtime_id runtime_version model_digest?
  valid_until_ms max_runtime_ms state
  artifact {ref digest content?}
  binding {binding_id entity_id role required capability_id? capability_type?
           entity_host_id? generation? lease_id? upstream_binding_ids[]?
           media_format?}
  operation {entity_id operation capability_type}
  lease token {lease_id binding_id authority_term resource_epoch}
  known_authority {authority_term resource_epoch}
  locality {kind: any_compatible|exact_host|source_host (+execution_host_id |
           source_binding_id + relationship_generation)}
  rules: digest over artifact.content must match artifact.digest
         (changed-digest); artifact.ref nonempty and digest well-formed
         (missing-execution-artifact); sandbox_io_binding_ids must reference
         declared bindings (undeclared-io-binding); locality resolved against
         binding entity_host_id and selected_execution_host_id
         (wrong-node-execution); presented lease tokens must equal
         known_authority (stale-epoch-lease-token); every required_operation
         must be granted with matching entity/operation/capability_type
         (insufficient-grant); binding.generation must equal
         resource_generations[capability_id] when mapped
         (unknown-resource-generation); runtime_id must be advertised
         (runtime-not-advertised); compute_binding_id must exist and be role
         compute; graph cycle check on upstream_binding_ids.

display-session:
  schema_version session_id principal_id task_id source_binding_id
  source_capability_ref capture bindings[] sinks[] known_generations{}?
  required_capture_kind? membership_policy state
  source_capability_ref {capability_id entity_id generation
                         capture_selectors[]?}
  capture {kind: full_display|window|region (+ display_entity_id | window
           {window_id window_generation} | region {space_id generation x_px
           y_px width_px height_px coordinate_space?})}
  binding {binding_id entity_id role required}
  sink {destination_id sink_binding_id required}
  known_generations {entities{} windows{} spaces{}}
  rules: source binding and every sink binding must be declared
         (missing-graph-node); capture selector must be supported by the
         source capability (unsupported-capture-selector); full_display
         capture while required_capture_kind == window is prohibited
         (whole-screen-fallback); full_display/region/window generations must
         match known_generations (stale-source-generation,
         stale-window-generation); region positive and inside declared
         coordinate space (region-invalid).

stream-session:
  schema_version session_id source_binding_id source_entity_id
  source_generation current_source_generation? source_host_id?
  capture_lease_id format transport consumers[] buffering granted_operations[]?
  requester_principal_id? recording_watchdog? command_expiry_ms?
  command_expiry_is_stop_timer? finalization? expires_at_ms state
  format {media encoding channels? sample_rate_hz?}
  transport {profile_id endpoint_ref credential_ref lane?} - lane defaults to
            dedicated; "pooled" is invalid (pooled-lane-stream, CT24)
  consumer {consumer_id binding_id principal_id purpose grant_ids[]?
            lease_id? storage_binding_id? persist_limits? execution_host_id?
            compute_reservation_ref? implied_rights[]? failure_policy?}
  purpose in view|infer|broadcast|persist; buffering {max_frames max_bytes
  max_age_ms overflow} overflow in drop_oldest|reject_consumer|stop_session
  recording_watchdog {watchdog_id owner_principal_id} independent of requester
  finalization {stop_observed artifact_ref? artifact_digest?
                deleted_after_finalize?}
  rules: persist consumer requires storage_binding_id, persist_limits and a
         declared 'persist' in granted_operations when that list is present
         (persist-without-storage-binding, persist-without-limits,
         persist-without-grant); media streams require a dedicated lane
         (pooled-lane-stream); infer consumers on a declared source_host_id
         must run on that host with a compute reservation and must not imply
         extra rights (wrong-node-execution, inference-implies-export);
         consumer failure_policy must release holds and invent no observation
         (consumer-failure-unsafe); recording_watchdog owner must differ from
         the requester (watchdog-not-independent); command expiry is never a
         stop timer (expiry-as-stop-timer); a stopped recording needs
         finalized-artifact evidence (missing-finalized-artifact-evidence);
         source generation replacement mid-session is refused
         (stale-source-generation); overflow token check.

action:
  schema_version action_id task_id attempt_id principal_id
  semantic_operation_key digest_profile request_digest prior_request_digest?
  body authorized_targets? now_ms?
  body {contract_version entity_id capability_id observed_generation endpoint
        method args expires_at_ms grant_ids[]? lease_bindings[]? preconditions?
        timeout_ms}
  rules: digest over canonical body must equal request_digest
         (digest-body-mismatch); same action_id with a different recorded
         digest is a conflict (changed-digest); body (endpoint, method) must be
         in authorized_targets when declared (wrong-endpoint-method); expiry at
         admission (action-expired).

grant (scenario_type: issuance | admission-check):
  schema_version grant_id issuer_id issuer_credential_kind subject_principal_id
  audience_enforcer_ids[] parent_grant_id? parent_scope? entity_id
  capability_id capability_type generation operations[] session_id?
  action_digest? destination_entity_ids[] data_classes[] constraints?
  not_before_ms expires_at_ms revocation_epoch revoked? proof_ref check?
  parent_scope {operations[] destination_entity_ids[] data_classes[]
                expires_at_ms}
  constraints {max_duration_ms? max_bytes? retention_ms? storage_resource_id?}
  check {now_ms operation audience_enforcer_id target? destination_entity_id?}
  data classes: raw_audio raw_video derived_result display_content
  rules: issuance by a worker-held credential is rejected
         (worker-minted-grant); child scope must narrow the parent
         (grant-exceeds-parent-scope); admission check verifies audience,
         operation, object, time, revocation, destination
         (audience-mismatch operation-not-granted grant-object-mismatch
          grant-expired grant-not-yet-valid grant-revoked
          destination-not-authorized).

receipt:
  schema_version receipt_id kind status entity_id observed_generation
  producer_entity_id observed_at_ms received_at_ms action_id? session_id?
  destination_id? binding_id? evidence_ref? manifest_digest? request_digest?
  transport_profile_id? backend_status? execution_host_id? runtime_id?
  output_artifact_refs? claim? method? observer_principal_id? provenance_ref?
  content_digest? frame_id? negative_evidence? stopped_at_ms? residual_effect?
  authority_term? resource_epoch?
  kinds: delivery | execution | observation | cleanup
  delivery statuses: not_sent sent transport_ack reply rejected uncertain
  execution statuses: admitted started running completed failed stopped unknown
  observation statuses: observed not_observed unknown
  cleanup statuses: stop_requested stopped released quarantined unknown
  observation claims: rendered_frame displayed_content capture_stopped
                      recording_active recording_stopped artifact_finalized
  rules: kind/status token validity; observation may not use a transport ACK as
         its method (transport-ack-claims-observation); claim fields belong
         only to observation receipts (claim-on-non-observation); observed
         status requires provenance (observation-without-provenance);
         not_observed requires negative evidence
         (not-observed-without-negative-evidence); received_at_ms >=
         observed_at_ms (receipt-time-inversion).

compound-lease (transcript, scenario_type from the list below):
  schema_version compound_lease_id session_id membership_policy
  destinations[] bindings[] initial_peer_holds[]? steps[] expected_terminal?
  destination {destination_id required}
  binding {binding_id kind source|compute|relay|sink required
           destination_id?}
  initial_peer_holds {binding_id holder_session_id mode: exclusive}? peer
           whole-surface-exclusive allocations active at t0 (operator decision
           D5); a hold of a peer-held binding is second-owner-during-active-lease
  step {n event binding_id? destination_id? state_after}
  state_after / expected_terminal {compound_state held_binding_ids[]
                                   active_destinations[]} plus optional
                                   metadata keys; stop_elapsed_ms when present
                                   must satisfy the D8 bound (<= 5000)
  compound states: acquiring prepared active stopping released failed
                   quarantined (initial: none)
  events: begin-acquire hold-binding acquire-conflict unwind activate renew-ok
          renew-fail renew-partial expire partition-expire crash peer-release
          revoke-source revoke-sink grant-destination rejoin-destination
          resume complete-session cleanup-ok cleanup-uncertain
  scenario_type: acquire-activate-release partial-acquisition-unwind
                 sink-failure-all-required sink-revocation-continue
                 source-revocation expiry-mid-session renewal-failure
                 expiry-during-partition resume-after-partition-without-grant
                 conflicting-sink-sequential second-owner-during-active-lease
                 activation-crash-reconcile renewal-partial-no-extension
                 activation-before-full-acquisition
                 activation-after-acquisition-failure
                 continuation-after-revocation
  rules: transitions follow the draft lifecycle (see automaton below):
         activation only from prepared with the full required set held
         (activation-before-full-acquisition / activation-after-acquisition-
         failure); a destination revoked by source/sink/expiry/partition/
         renewal-failure stop may not resume without a grant-destination first
         (continuation-after-revocation, resume-after-partition-without-grant);
         partition-expire/crash/renew-partial fence every destination and stop
         locally at the old bound (CT22/CT11); every step's declared state_after
         must equal the simulated state (state-assertion-mismatch); valid
         transcripts must end at their expected_terminal (terminal-mismatch).

node-profile (freeze fixture; profile_kind: compute-only | io-only |
              mixed-io-compute):
  schema_version node_profile_id entity_id profile_kind vendor_label
  vendor_id model measured relationships[]? capabilities[]
  absent_capability_types[]? gateway_entity_id? fleet_case_refs[]?
  capability {capability_id capability_type available}
  relationship {relation object_entity_id object_vendor_id?} - relationships may
                cross vendor labels (CT03 two-vendor story; no vendor-equality
                rule); the node-profile family must carry both vendor labels
  rule: measured must be false (measured-claim); capability types must match
        the profile kind - compute-only advertises edge-compute-on-node and no
        I/O types, io-only advertises I/O types and no edge-compute-on-node,
        mixed-io-compute advertises edge-compute-on-node plus at least one I/O
        type (profile-kind-capability-mismatch); vendor_id must be a declared
        vendor label and model a nonempty string (invalid-field).

transport-route (freeze fixture):
  schema_version route_id measured capture_consent? source hops[]? sinks[]
  membership_policy? revoked_destination_ids[]? fleet_case_refs[]?
  source {entity_id role transport}
  transport {protocol direction profile_id protocol_versions[] qos?}
  hop {hop_id bridge_profile_id input_protocol output_protocol
       enforcer_entity_id}
  sink {destination_id? entity_id role transport required}
  capture_consent {required declared}
  rule: measured must be false (measured-claim); role/direction consistency
        (role-direction-inconsistent); transport entries carry an explicit
        protocol_versions list and an optional structured qos object
        (invalid-field / measured-claim on violations); every protocol/direction
        hop must be covered by an advertised bridge or match end to end
        (protocol-mismatch, protocol-conversion-without-bridge); bridge-free
        segments must negotiate a common protocol version
        (protocol-version-mismatch, CT17); missing capture consent
        (absent-capture-consent); revoked destinations must exist
        (unknown-revoked-destination).

Exit status: 0 only when every fixture passes its declared expectation and the
pack is well formed; otherwise 1.
"""
import hashlib
import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
FIXTURE_DIR = ROOT / "docs" / "fixtures" / "phase1-freeze"

CONTRACT_SCHEMA = "fabric.contracts/v0.1"
FIXTURE_SCHEMA = "fabric.phase1-freeze/v0.1"
EVIDENCE = "draft-mock-only"
DIGEST_PROFILE = "fabric-json-v1"
MAX_DEPTH = 64
MAX_BYTES = 1 << 20
INT_MAX = 9007199254740991

ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/+-]{0,255}$")
DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
CODE_RE = re.compile(r"^[a-z0-9][a-z0-9-]*$")

# ---------------------------------------------------------------------------
# Canonical vocabulary tables (single source of truth; the fixture files repeat
# the subset they use in their own "vocabulary" block).
# ---------------------------------------------------------------------------

FILES = {
    "capabilities.json": ("capability", ("capability",)),
    "node-job-manifests.json": ("node-job-manifests", ("node-job-manifest",)),
    "display-sessions.json": ("display-sessions", ("display-session",)),
    "stream-sessions.json": ("stream-sessions", ("stream-session",)),
    "actions.json": ("actions", ("action",)),
    "grants.json": ("grants", ("grant",)),
    "receipts.json": ("receipts", ("receipt",)),
    "compound-leases.json": ("compound-leases", ("compound-lease",)),
    "freeze-node-profiles.json": ("freeze-node-profiles", ("node-profile",)),
    "freeze-transport-routes.json": ("freeze-transport-routes", ("transport-route",)),
}

CAPABILITY_TYPES = ("display-lease", "display-output", "mic-stream", "cam-stream",
                    "edge-compute-on-node", "broadcast-output")
KINDS = ("capability", "node-job-manifest", "display-session", "stream-session",
         "action", "grant", "receipt", "compound-lease", "node-profile",
         "transport-route")

OPERATIONS = ("query", "capture", "consume", "raw_export", "derived_export",
              "render", "relay", "layout", "contribute", "execute", "persist",
              "control", "stop")
RELATIONS = ("hosted_by", "attached_to", "served_via")
IO_ROLES = ("source", "consumer", "sink", "relay", "compositor", "compute",
            "persistence")
DISPLAY_ROLES = ("capture_source", "render_sink", "relay", "compositor")
PROTOCOLS = ("airplay", "cast", "miracast", "vnc", "wayland_capture_export")
DIRECTIONS = ("send", "receive")
SHARING_MODES = ("exclusive", "shared_read", "fanout", "partitioned",
                 "time_sliced")
AVAILABILITY = ("available", "unavailable", "unknown", "quarantined")
ALLOCATION_MODES = ("whole_surface", "region", "layer")
CAPTURE_SELECTORS = ("full_display", "window", "region")
MEDIA = ("audio", "video", "image", "inference_result")
CAPACITY_UNITS = ("cpu_millis", "memory_bytes", "accelerator_bytes",
                  "concurrent_jobs")
SCHEDULING_MODES = ("reserved", "time_sliced")
MEMBERSHIP = ("all_required", "continue_authorized")
RECEIPT_KINDS = ("delivery", "execution", "observation", "cleanup")
RECEIPT_STATUS = {
    "delivery": ("not_sent", "sent", "transport_ack", "reply", "rejected",
                 "uncertain"),
    "execution": ("admitted", "started", "running", "completed", "failed",
                  "stopped", "unknown"),
    "observation": ("observed", "not_observed", "unknown"),
    "cleanup": ("stop_requested", "stopped", "released", "quarantined",
                "unknown"),
}
OBSERVATION_CLAIMS = ("rendered_frame", "displayed_content", "capture_stopped",
                      "recording_active", "recording_stopped",
                      "artifact_finalized")
CONSUMER_PURPOSES = ("view", "infer", "broadcast", "persist")
OVERFLOW = ("drop_oldest", "reject_consumer", "stop_session")
DATA_CLASSES = ("raw_audio", "raw_video", "derived_result", "display_content")
GRANT_SCENARIOS = ("issuance", "admission-check")
COMPOUND_STATES = ("acquiring", "prepared", "active", "stopping", "released",
                   "failed", "quarantined")
COMPOUND_EVENTS = ("begin-acquire", "hold-binding", "acquire-conflict",
                   "unwind", "activate", "renew-ok", "renew-fail", "expire",
                   "partition-expire", "crash", "renew-partial", "peer-release",
                   "resume", "revoke-source", "revoke-sink", "grant-destination",
                   "rejoin-destination", "complete-session", "cleanup-ok",
                   "cleanup-uncertain")
BINDING_KINDS = ("source", "compute", "relay", "sink")
COMPOUND_SCENARIOS = ("acquire-activate-release", "partial-acquisition-unwind",
                      "sink-failure-all-required", "sink-revocation-continue",
                      "source-revocation", "expiry-mid-session",
                      "renewal-failure", "activation-before-full-acquisition",
                      "activation-after-acquisition-failure",
                      "continuation-after-revocation",
                      "expiry-during-partition",
                      "resume-after-partition-without-grant",
                      "conflicting-sink-sequential",
                      "second-owner-during-active-lease",
                      "activation-crash-reconcile",
                      "renewal-partial-no-extension")
PROFILE_KINDS = ("compute-only", "io-only", "mixed-io-compute")
VENDOR_LABELS = ("mock-vendor-A", "mock-vendor-B")
# Operator decision D8 starting bound (deployment-limits.md max_stop_ms <= 5000);
# used by CT22 expiry-during-partition transcripts and state_after metadata.
STOP_BOUND_MS = 5000

REASON_CODES = (
    # general
    "missing-field", "unknown-field", "invalid-field", "type-mismatch",
    "unknown-reason-code", "unexpected-reason-code",
    # capability
    "wrong-schema-version", "wrong-type-version",
    "capability-claims-authorization", "capability-claims-ownership",
    "capability-claims-lease", "layout-authority-without-grant",
    "unsupported-sharing-mode", "stale-generation",
    "role-direction-inconsistent", "time-slice-without-enforcement",
    "unsupported-capture-selector", "unknown-transport-protocol",
    "broadcast-invalid-policy",
    # node-job-manifest
    "undeclared-io-binding", "wrong-node-execution",
    "stale-epoch-lease-token", "insufficient-grant",
    "missing-execution-artifact", "changed-digest",
    "unknown-resource-generation", "runtime-not-advertised",
    "manifest-graph-cycle",
    # display-session
    "stale-source-generation", "stale-window-generation", "whole-screen-fallback",
    "region-invalid", "missing-graph-node",
    # stream-session
    "persist-without-storage-binding", "persist-without-limits",
    "persist-without-grant", "expiry-as-stop-timer", "pooled-lane-stream",
    "consumer-failure-unsafe", "inference-implies-export",
    "missing-finalized-artifact-evidence", "watchdog-not-independent",
    "invalid-overflow-token", "unknown-consumer-purpose",
    # action
    "digest-body-mismatch", "action-expired", "wrong-endpoint-method",
    # grant
    "worker-minted-grant", "grant-exceeds-parent-scope", "audience-mismatch",
    "operation-not-granted", "grant-expired", "grant-not-yet-valid",
    "grant-revoked", "grant-object-mismatch", "destination-not-authorized",
    # receipt
    "invalid-status-token", "transport-ack-claims-observation",
    "claim-on-non-observation", "observation-without-provenance",
    "not-observed-without-negative-evidence", "receipt-time-inversion",
    "invalid-claim-token",
    # compound-lease
    "illegal-transition", "activation-before-full-acquisition",
    "activation-after-acquisition-failure", "continuation-after-revocation",
    "resume-after-partition-without-grant", "second-owner-during-active-lease",
    "state-assertion-mismatch", "terminal-mismatch", "invalid-event",
    # node-profile / transport-route
    "profile-kind-capability-mismatch", "measured-claim", "protocol-mismatch",
    "protocol-version-mismatch", "protocol-conversion-without-bridge",
    "absent-capture-consent", "unknown-revoked-destination",
    "duplicate-sink-entity",
)

ENVELOPE_KEYS = ("fixture_id", "kind", "expect", "reason", "reason_code",
                 "mock", "doc")
ENVELOPE_KINDS_WITH = {
    "capability": ("capability_type",),
    "compound-lease": ("scenario_type",),
    "grant": ("scenario_type",),
    "node-profile": ("profile_kind",),
}

# Per-kind top-level doc key vocabulary (used for unknown-field detection).
COMMON_DOC = ("schema_version",)
CAP_COMMON = COMMON_DOC + ("capability_id", "entity_id", "type", "type_version",
                           "observed_generation", "availability",
                           "observed_at_ms", "valid_until_ms",
                           "recheck_generation", "sharing")
DOC_FIELDS = {
    "capability": {
        "display-lease": CAP_COMMON + ("display_capability_id", "allocation_modes",
                                       "coordinate_spaces"),
        "display-output": CAP_COMMON + ("roles", "capture_selectors", "transports"),
        "mic-stream": CAP_COMMON + ("source_generation", "formats", "distribution",
                                    "supported_consumer_contracts",
                                    "max_stream_lifetime_ms"),
        "cam-stream": CAP_COMMON + ("source_generation", "formats", "distribution",
                                    "supported_consumer_contracts",
                                    "max_stream_lifetime_ms"),
        "edge-compute-on-node": CAP_COMMON + ("execution_host_id", "runtimes",
                                              "models", "capacity", "scheduling"),
        "broadcast-output": CAP_COMMON + ("max_destinations", "failure_policies",
                                          "output_capability_refs",
                                          "route_profile_ids", "source_media"),
    },
    "node-job-manifest": COMMON_DOC + (
        "job_id", "session_id", "task_id", "attempt_id", "principal_id",
        "compound_lease_id", "artifact", "locality", "selected_execution_host_id",
        "compute_binding_id", "bindings", "required_operations",
        "granted_operations", "lease_tokens", "known_authority",
        "resource_generations", "advertised_runtimes",
        "sandbox_io_binding_ids", "runtime_id", "runtime_version", "model_digest",
        "valid_until_ms", "max_runtime_ms", "state"),
    "display-session": COMMON_DOC + (
        "session_id", "principal_id", "task_id", "source_binding_id",
        "source_capability_ref", "capture", "bindings", "sinks",
        "known_generations", "required_capture_kind", "membership_policy",
        "state"),
    "stream-session": COMMON_DOC + (
        "session_id", "source_binding_id", "source_entity_id", "source_generation",
        "current_source_generation", "source_host_id", "capture_lease_id",
        "format", "transport", "consumers", "buffering",
        "granted_operations", "requester_principal_id", "recording_watchdog",
        "command_expiry_ms", "command_expiry_is_stop_timer", "finalization",
        "expires_at_ms", "state"),
    "action": COMMON_DOC + (
        "action_id", "task_id", "attempt_id", "principal_id",
        "semantic_operation_key", "digest_profile", "request_digest",
        "prior_request_digest", "body", "authorized_targets", "now_ms"),
    "grant": COMMON_DOC + (
        "grant_id", "issuer_id", "issuer_credential_kind", "subject_principal_id",
        "audience_enforcer_ids", "parent_grant_id", "parent_scope", "entity_id",
        "capability_id", "capability_type", "generation", "operations",
        "session_id", "action_digest", "destination_entity_ids", "data_classes",
        "constraints", "not_before_ms", "expires_at_ms", "revocation_epoch",
        "revoked", "proof_ref", "check"),
    "receipt": COMMON_DOC + (
        "receipt_id", "kind", "status", "entity_id", "observed_generation",
        "producer_entity_id", "observed_at_ms", "received_at_ms", "action_id",
        "session_id", "destination_id", "binding_id", "evidence_ref",
        "manifest_digest", "request_digest", "transport_profile_id",
        "backend_status", "execution_host_id", "runtime_id",
        "output_artifact_refs", "claim", "method", "observer_principal_id",
        "provenance_ref", "content_digest", "frame_id", "negative_evidence",
        "stopped_at_ms", "residual_effect", "authority_term", "resource_epoch"),
    "compound-lease": COMMON_DOC + (
        "compound_lease_id", "session_id", "membership_policy", "destinations",
        "bindings", "initial_peer_holds", "steps", "expected_terminal"),
    "node-profile": COMMON_DOC + (
        "node_profile_id", "entity_id", "profile_kind", "vendor_label",
        "vendor_id", "model", "measured", "relationships", "capabilities",
        "absent_capability_types",
        "gateway_entity_id", "fleet_case_refs"),
    "transport-route": COMMON_DOC + (
        "route_id", "measured", "capture_consent", "source", "hops", "sinks",
        "membership_policy", "revoked_destination_ids", "fleet_case_refs"),
}

# ---------------------------------------------------------------------------
# Strict JSON loading helpers (mirror contractdraft/check_digest.py).
# ---------------------------------------------------------------------------


def strict_int(text):
    if text == "-0" or abs(int(text)) > INT_MAX:
        raise ValueError("integer outside profile range")
    return int(text)


def reject_number(text):
    raise ValueError("fractional/exponent number rejected")


def reject_constant(text):
    raise ValueError("non-finite constant rejected")


def unique_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate object key: " + key)
        result[key] = value
    return result


def _check_depth(value, depth):
    if depth > MAX_DEPTH:
        raise ValueError("document too deep")
    if isinstance(value, dict):
        for key, item in value.items():
            key.encode("utf-8", errors="strict")
            _check_depth(item, depth + 1)
    elif isinstance(value, list):
        for item in value:
            _check_depth(item, depth + 1)
    elif isinstance(value, str):
        value.encode("utf-8", errors="strict")


def load_document(raw):
    """Return parsed JSON or raise ValueError for any profile violation."""
    if len(raw) > MAX_BYTES:
        raise ValueError("oversized JSON")
    try:
        value = json.loads(raw.decode("utf-8", errors="strict"),
                           parse_int=strict_int, parse_float=reject_number,
                           parse_constant=reject_constant,
                           object_pairs_hook=unique_keys)
    except RecursionError as error:
        raise ValueError("JSON too deep") from error
    _check_depth(value, 0)
    return value


def canonical_bytes(value):
    """fabric-json-v1 canonical UTF-8 bytes for an already-parsed value."""
    _check_depth(value, 0)
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


def profile_digest(value):
    return "sha256:" + hashlib.sha256(
        (DIGEST_PROFILE + "\n").encode() + canonical_bytes(value)).hexdigest()


def is_id(value):
    return isinstance(value, str) and ID_RE.match(value) is not None


def is_digest(value):
    return isinstance(value, str) and DIGEST_RE.match(value) is not None


def is_time_ms(value):
    return isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= INT_MAX


def is_duration_ms(value):
    return is_time_ms(value) and value > 0


def is_bool(value):
    return isinstance(value, bool)


# ---------------------------------------------------------------------------
# Small shared validators.
# ---------------------------------------------------------------------------


def token_in(value, tokens):
    return isinstance(value, str) and value in tokens


def string_list(value, tokens=None):
    if not isinstance(value, list) or not value:
        return False
    for item in value:
        if not isinstance(item, str):
            return False
        if tokens is not None and item not in tokens:
            return False
    return True


def unique_strings(value):
    seen = set()
    for item in value:
        if not isinstance(item, str):
            return False
        if item in seen:
            return False
        seen.add(item)
    return True


class Violation(Exception):
    """Carries the single first detected invariant code."""

    def __init__(self, code, detail=""):
        super().__init__(code)
        self.code = code
        self.detail = detail


def guard(code, condition, detail=""):
    if not condition:
        raise Violation(code, detail)


def guard_id(value, field):
    guard("missing-field", value is not None and is_id(value) if value is not None else False,
          "field " + field)
    guard("invalid-field", value is None or is_id(value), "field " + field)


# ---------------------------------------------------------------------------
# Kind validators.  Each raises Violation(first code) or returns None.
# ---------------------------------------------------------------------------


def _check_common_capability(doc, cap_type):
    guard("wrong-schema-version", doc.get("schema_version") == CONTRACT_SCHEMA,
          "schema_version")
    for field in ("capability_id", "entity_id", "type", "type_version",
                  "observed_generation", "availability"):
        guard("missing-field", field in doc, field)
    guard("type-mismatch", doc.get("type") == cap_type, "doc.type")
    guard("wrong-type-version", doc.get("type_version") == "0.1",
          "type_version must be 0.1")
    guard("invalid-field", doc.get("type") in CAPABILITY_TYPES, "type")
    guard("invalid-field", is_id(doc.get("capability_id")), "capability_id")
    guard("invalid-field", is_id(doc.get("entity_id")), "entity_id")
    guard("invalid-field", is_id(doc.get("observed_generation")),
          "observed_generation")
    guard("invalid-field",
          doc.get("availability") in AVAILABILITY, "availability")
    # times monotonic when both present
    if "observed_at_ms" in doc or "valid_until_ms" in doc:
        guard("missing-field",
              "observed_at_ms" in doc and "valid_until_ms" in doc,
              "time fields")
        guard("invalid-field", is_time_ms(doc.get("observed_at_ms")),
              "observed_at_ms")
        guard("invalid-field", is_time_ms(doc.get("valid_until_ms")),
              "valid_until_ms")
        guard("invalid-field",
              doc["valid_until_ms"] > doc["observed_at_ms"], "time ordering")
    # capability != authorization != ownership: no grant/lease/owner keys
    if isinstance(doc.get("sharing"), dict):
        sharing = doc["sharing"]
        guard("missing-field", "modes" in sharing and "preemptible" in sharing,
              "sharing.modes/preemptible")
        guard("unsupported-sharing-mode",
              isinstance(sharing.get("modes"), list) and sharing["modes"]
              and all(m in SHARING_MODES for m in sharing["modes"])
              and unique_strings(sharing["modes"]), "sharing.modes")
        guard("invalid-field", is_bool(sharing.get("preemptible")),
              "sharing.preemptible")
        for entry in sharing.get("conflict_groups", []):
            guard("invalid-field", is_id(entry), "conflict group")
        if sharing.get("capacity") is not None:
            guard("invalid-field", isinstance(sharing["capacity"], list),
                  "sharing.capacity")
            for item in sharing["capacity"]:
                guard("invalid-field", isinstance(item, dict)
                      and is_id(item.get("unit")) and is_time_ms(item.get("amount")),
                      "sharing.capacity entry")
    if doc.get("recheck_generation") is not None:
        guard("stale-generation",
              doc["recheck_generation"] == doc.get("observed_generation"),
              "observed generation is stale")
    # forbidden semantic fields
    for key in ("authorizes", "authorized_consumers", "grant_ids"):
        if key in doc:
            raise Violation("capability-claims-authorization", key)
    for key in ("owner_principal_id", "owned_by"):
        if key in doc:
            raise Violation("capability-claims-ownership", key)
    for key in ("lease_id", "held_by_session_id", "granted_lease_id"):
        if key in doc:
            raise Violation("capability-claims-lease", key)


def _media_formats(formats):
    guard("missing-field", isinstance(formats, list) and formats, "formats")
    for fmt in formats:
        guard("invalid-field", isinstance(fmt, dict)
              and fmt.get("media") in MEDIA and isinstance(fmt.get("encoding"), str)
              and fmt["encoding"], "format entry")
        for dim in ("width_px", "height_px"):
            if fmt.get(dim) is not None:
                guard("invalid-field", is_duration_ms(fmt.get(dim)),
                      "format dimension " + dim)


def _check_transport_qos(entry):
    """Structured QoS object discipline (FND-08 / matrix J3/J4, taxonomy §12).

    QoS must be the object form {profile_id, measured, max_start_ms?,
    max_latency_ms?, max_stop_ms?}; a bare string is invalid (invalid-field).
    measured must be false in this draft-mock pack (measured-claim); values are
    never advertised as enforced (OPEN F05/F08).
    """
    qos = entry.get("qos")
    if qos is None:
        return
    guard("invalid-field", isinstance(qos, dict), "qos must be an object")
    guard("measured-claim", qos.get("measured") is False, "qos.measured")
    if qos.get("profile_id") is not None:
        guard("invalid-field", is_id(qos.get("profile_id")), "qos.profile_id")
    for field in ("max_start_ms", "max_latency_ms", "max_stop_ms"):
        if qos.get(field) is not None:
            guard("invalid-field", is_duration_ms(qos.get(field)), "qos." + field)


def _transports(transports):
    guard("missing-field", isinstance(transports, list), "transports")
    seen = set()
    for entry in transports:
        guard("invalid-field", isinstance(entry, dict) and is_id(entry.get("transport_id")),
              "transport entry")
        guard("invalid-field", entry.get("protocol") in PROTOCOLS,
              "transport protocol")
        if entry.get("protocol") not in PROTOCOLS:
            raise Violation("unknown-transport-protocol", entry.get("protocol"))
        guard("invalid-field", entry.get("direction") in DIRECTIONS,
              "transport direction")
        if entry.get("transport_id") in seen:
            raise Violation("invalid-field", "duplicate transport_id")
        seen.add(entry["transport_id"])
        if entry.get("protocol_versions") is not None:
            versions = entry["protocol_versions"]
            guard("invalid-field", isinstance(versions, list) and versions
                  and all(isinstance(v, str) and v for v in versions)
                  and len(set(versions)) == len(versions),
                  "protocol_versions")
        if entry.get("formats") is not None:
            _media_formats(entry["formats"])
        _check_transport_qos(entry)


def _capability_claim_violation(doc):
    """capability != authorization != ownership: reject embedded claims.

    Layout authority is included: a compositor-role descriptor may advertise the
    role, but claiming layout authority (a `layout_authority_id` /
    `layout_owner_id` field) without a layout grant is a capability!=authority
    violation (contracts-v0.1.md §3 DisplayAllocationCapability.layout_authority_id
    lives in the allocation/grant layer, not in the display-output descriptor).
    """
    claims = (
        ("authorizes", "capability-claims-authorization"),
        ("authorized_consumers", "capability-claims-authorization"),
        ("grant_ids", "capability-claims-authorization"),
        ("layout_authority_id", "layout-authority-without-grant"),
        ("layout_owner_id", "layout-authority-without-grant"),
        ("owner_principal_id", "capability-claims-ownership"),
        ("owned_by", "capability-claims-ownership"),
        ("lease_id", "capability-claims-lease"),
        ("held_by_session_id", "capability-claims-lease"),
        ("granted_lease_id", "capability-claims-lease"),
    )
    for key, code in claims:
        if key in doc:
            raise Violation(code, key)


def validate_capability(doc, cap_type):
    _capability_claim_violation(doc)
    allowed = set(DOC_FIELDS["capability"][cap_type])
    for key in doc:
        guard("unknown-field", key in allowed, key)
    _check_common_capability(doc, cap_type)
    sharing = doc.get("sharing") or {}
    roles = doc.get("roles")
    if cap_type == "display-output":
        guard("missing-field", "roles" in doc and "transports" in doc,
              "roles/transports")
        guard("invalid-field", isinstance(roles, list) and roles
              and all(r in DISPLAY_ROLES for r in roles)
              and unique_strings(roles), "roles")
        if doc.get("capture_selectors") is not None:
            guard("unsupported-capture-selector",
                  isinstance(doc["capture_selectors"], list)
                  and doc["capture_selectors"]
                  and all(s in CAPTURE_SELECTORS for s in doc["capture_selectors"])
                  and unique_strings(doc["capture_selectors"]),
                  "capture_selectors")
        _transports(doc.get("transports") or [])
        for entry in doc.get("transports") or []:
            direction = entry["direction"]
            if direction == "send":
                guard("role-direction-inconsistent",
                      "capture_source" in roles or "relay" in roles,
                      "send needs capture_source/relay")
            else:
                guard("role-direction-inconsistent",
                      "render_sink" in roles or "relay" in roles,
                      "receive needs render_sink/relay")
            if entry["protocol"] == "wayland_capture_export":
                guard("role-direction-inconsistent", direction == "send",
                      "wayland_capture_export is export only")
    elif cap_type == "display-lease":
        guard("missing-field", "display_capability_id" in doc, "display_capability_id")
        guard("invalid-field", is_id(doc.get("display_capability_id")),
              "display_capability_id")
        if doc.get("allocation_modes") is not None:
            guard("invalid-field",
                  isinstance(doc["allocation_modes"], list)
                  and doc["allocation_modes"]
                  and all(m in ALLOCATION_MODES for m in doc["allocation_modes"])
                  and unique_strings(doc["allocation_modes"]), "allocation_modes")
        for space in doc.get("coordinate_spaces", []):
            guard("invalid-field", isinstance(space, dict)
                  and is_id(space.get("space_id")) and is_id(space.get("generation"))
                  and is_duration_ms(space.get("width_px"))
                  and is_duration_ms(space.get("height_px")), "coordinate space")
    elif cap_type in ("mic-stream", "cam-stream"):
        guard("missing-field", "source_generation" in doc, "source_generation")
        guard("invalid-field", is_id(doc.get("source_generation")),
              "source_generation")
        _media_formats(doc.get("formats"))
        guard("invalid-field", is_duration_ms(doc.get("max_stream_lifetime_ms"))
              if doc.get("max_stream_lifetime_ms") is not None else True,
              "max_stream_lifetime_ms")
        if doc.get("distribution") is not None:
            distribution = doc["distribution"]
            guard("invalid-field", isinstance(distribution, dict)
                  and isinstance(distribution.get("modes"), list)
                  and distribution["modes"], "distribution")
            guard("unsupported-sharing-mode",
                  all(m in SHARING_MODES for m in distribution.get("modes", []))
                  and unique_strings(distribution["modes"]),
                  "distribution modes")
    elif cap_type == "edge-compute-on-node":
        guard("missing-field", "execution_host_id" in doc and "runtimes" in doc
              and "scheduling" in doc, "compute fields")
        guard("invalid-field", is_id(doc.get("execution_host_id")),
              "execution_host_id")
        runtimes = doc.get("runtimes") or []
        guard("invalid-field", isinstance(runtimes, list) and runtimes, "runtimes")
        for runtime in runtimes:
            guard("invalid-field", isinstance(runtime, dict)
                  and is_id(runtime.get("runtime_id"))
                  and isinstance(runtime.get("version"), str)
                  and isinstance(runtime.get("artifact_formats"), list)
                  and runtime["artifact_formats"], "runtime entry")
        for item in doc.get("capacity", []):
            guard("invalid-field", isinstance(item, dict)
                  and item.get("unit") in CAPACITY_UNITS
                  and is_time_ms(item.get("amount")), "capacity entry")
        scheduling = doc.get("scheduling") or {}
        guard("invalid-field", isinstance(scheduling, dict)
              and isinstance(scheduling.get("modes"), list)
              and scheduling["modes"]
              and all(m in SCHEDULING_MODES for m in scheduling["modes"])
              and unique_strings(scheduling["modes"]), "scheduling.modes")
        guard("invalid-field", is_bool(scheduling.get("preemptible")),
              "scheduling.preemptible")
        if "time_sliced" in (scheduling.get("modes") or []):
            guard("time-slice-without-enforcement",
                  isinstance(scheduling.get("enforcement_profile_id"), str)
                  and scheduling["enforcement_profile_id"],
                  "time_sliced requires enforcement profile")
            if scheduling.get("quantum_ms") is not None:
                guard("invalid-field", is_duration_ms(scheduling.get("quantum_ms")),
                      "quantum_ms")
    elif cap_type == "broadcast-output":
        guard("missing-field", "max_destinations" in doc
              and "failure_policies" in doc, "broadcast fields")
        guard("invalid-field", is_duration_ms(doc.get("max_destinations")),
              "max_destinations must be positive")
        policies = doc.get("failure_policies")
        guard("broadcast-invalid-policy", isinstance(policies, list) and policies
              and all(p in MEMBERSHIP for p in policies)
              and unique_strings(policies), "failure_policies")
        refs = doc.get("output_capability_refs")
        guard("invalid-field", isinstance(refs, list) and all(is_id(r) for r in refs),
              "output_capability_refs")
        _media_formats(doc.get("source_media"))


def _check_media_format(fmt):
    guard("invalid-field", isinstance(fmt, dict) and fmt.get("media") in MEDIA
          and isinstance(fmt.get("encoding"), str) and fmt["encoding"],
          "media_format")


def _check_operation_entry(entry, field):
    guard("invalid-field", isinstance(entry, dict)
          and is_id(entry.get("entity_id"))
          and isinstance(entry.get("operation"), str)
          and entry["operation"] in OPERATIONS
          and entry.get("capability_type") in CAPABILITY_TYPES, field)


def _check_artifact(artifact):
    guard("missing-field", isinstance(artifact, dict), "artifact")
    guard("missing-execution-artifact",
          isinstance(artifact.get("ref"), str) and artifact["ref"]
          and is_digest(artifact.get("digest")), "artifact ref/digest")
    if artifact.get("content") is not None:
        guard("changed-digest",
              profile_digest(artifact["content"]) == artifact.get("digest"),
              "artifact digest changed")


def validate_node_job_manifest(doc):
    for key in doc:
        guard("unknown-field", key in DOC_FIELDS["node-job-manifest"], key)
    for field in ("job_id", "session_id", "task_id", "attempt_id",
                  "principal_id", "compound_lease_id", "selected_execution_host_id",
                  "compute_binding_id", "runtime_id"):
        guard("missing-field", field in doc, field)
    for field in ("job_id", "session_id", "task_id", "attempt_id",
                  "principal_id", "compound_lease_id",
                  "selected_execution_host_id", "compute_binding_id", "runtime_id"):
        guard("invalid-field", is_id(doc.get(field)), field)
    guard("invalid-field", isinstance(doc.get("runtime_version"), str)
          and doc["runtime_version"], "runtime_version")
    guard("invalid-field", is_duration_ms(doc.get("max_runtime_ms"))
          if doc.get("max_runtime_ms") is not None else True, "max_runtime_ms")
    _check_artifact(doc.get("artifact"))
    locality = doc.get("locality")
    guard("missing-field", isinstance(locality, dict) and "kind" in locality,
          "locality")
    guard("invalid-field", locality.get("kind")
          in ("any_compatible", "exact_host", "source_host"), "locality.kind")
    bindings = doc.get("bindings")
    guard("missing-field", isinstance(bindings, list) and bindings, "bindings")
    binding_ids = []
    binding_by_id = {}
    for binding in bindings:
        guard("invalid-field", isinstance(binding, dict) and is_id(binding.get("binding_id"))
              and is_id(binding.get("entity_id")) and binding.get("role") in IO_ROLES,
              "binding entry")
        guard("invalid-field", binding["binding_id"] not in binding_by_id,
              "duplicate binding")
        binding_by_id[binding["binding_id"]] = binding
        binding_ids.append(binding["binding_id"])
    # graph cycle check (bounded, deterministic)
    def visit(bid, path):
        if bid in path:
            raise Violation("manifest-graph-cycle", bid)
        if len(path) >= MAX_DEPTH:
            raise Violation("manifest-graph-cycle", "depth bound")
        path.append(bid)
        for up in binding_by_id[bid].get("upstream_binding_ids") or []:
            guard("invalid-field", up in binding_by_id,
                  "unknown upstream binding " + str(up))
            visit(up, path)
        path.pop()

    for binding in bindings:
        visit(binding["binding_id"], [])
    guard("invalid-field", doc.get("compute_binding_id") in binding_by_id,
          "compute_binding_id")
    guard("invalid-field",
          binding_by_id.get(doc.get("compute_binding_id"), {}).get("role")
          == "compute",
          "compute binding role must be compute")
    # locality rules
    if locality.get("kind") == "exact_host":
        guard("wrong-node-execution",
              locality.get("execution_host_id") == doc.get("selected_execution_host_id"),
              "exact host mismatch")
    elif locality.get("kind") == "source_host":
        source_id = locality.get("source_binding_id")
        guard("wrong-node-execution", source_id in binding_by_id,
              "source binding missing")
        source = binding_by_id.get(source_id, {})
        guard("wrong-node-execution", source.get("role") == "source",
              "source binding role")
        guard("wrong-node-execution",
              source.get("entity_host_id") == doc.get("selected_execution_host_id"),
              "job must run on the sensor node")
        guard("invalid-field", is_id(locality.get("relationship_generation"))
              if locality.get("relationship_generation") is not None else True,
              "relationship_generation")
    # lease tokens vs known authority
    known = doc.get("known_authority")
    if known is not None or doc.get("lease_tokens"):
        guard("missing-field", isinstance(known, dict)
              and "authority_term" in known and "resource_epoch" in known,
              "known_authority")
        for token in doc.get("lease_tokens", []):
            guard("invalid-field", isinstance(token, dict)
                  and is_id(token.get("lease_id"))
                  and token.get("binding_id") in binding_by_id
                  and is_time_ms(token.get("authority_term"))
                  and is_time_ms(token.get("resource_epoch")), "lease token")
            guard("stale-epoch-lease-token",
                  token.get("authority_term") == known.get("authority_term")
                  and token.get("resource_epoch") == known.get("resource_epoch"),
                  "stale lease token")
    # sandbox I/O declarations must be declared bindings
    for ref in doc.get("sandbox_io_binding_ids", []):
        guard("undeclared-io-binding", ref in binding_by_id,
              "undeclared I/O binding " + str(ref))
    # grants
    required = doc.get("required_operations") or []
    granted = doc.get("granted_operations") or []
    guard("invalid-field", isinstance(required, list) and isinstance(granted, list),
          "operations")
    for entry in required:
        _check_operation_entry(entry, "required_operations")
    for entry in granted:
        _check_operation_entry(entry, "granted_operations")
    granted_set = {(e["entity_id"], e["operation"], e["capability_type"])
                   for e in granted}
    for entry in required:
        guard("insufficient-grant",
              (entry["entity_id"], entry["operation"], entry["capability_type"])
              in granted_set, "grant insufficient for " + entry["operation"])
    # runtime advertised
    if doc.get("advertised_runtimes") is not None:
        advertised = doc["advertised_runtimes"]
        guard("invalid-field", isinstance(advertised, list), "advertised_runtimes")
        guard("runtime-not-advertised",
              doc.get("runtime_id") in advertised, "runtime not advertised")
    # binding generations vs resource_generations
    generations = doc.get("resource_generations") or {}
    for binding in bindings:
        if binding.get("capability_id") is not None and \
                binding["capability_id"] in generations:
            guard("unknown-resource-generation",
                  binding.get("generation") == generations[binding["capability_id"]],
                  "binding references unknown generation")


def validate_display_session(doc):
    for key in doc:
        guard("unknown-field", key in DOC_FIELDS["display-session"], key)
    for field in ("session_id", "principal_id", "task_id", "source_binding_id",
                  "membership_policy", "state"):
        guard("missing-field", field in doc, field)
    for field in ("session_id", "principal_id", "task_id", "source_binding_id"):
        guard("invalid-field", is_id(doc.get(field)), field)
    guard("invalid-field", doc.get("membership_policy") in MEMBERSHIP,
          "membership_policy")
    bindings = doc.get("bindings") or []
    binding_ids = []
    for binding in bindings:
        guard("invalid-field", isinstance(binding, dict)
              and is_id(binding.get("binding_id")) and is_id(binding.get("entity_id"))
              and binding.get("role") in IO_ROLES, "binding")
        binding_ids.append(binding["binding_id"])
    guard("invalid-field", len(set(binding_ids)) == len(binding_ids),
          "duplicate binding id")
    sinks = doc.get("sinks") or []
    sink_ids = []
    for sink in sinks:
        guard("invalid-field", isinstance(sink, dict)
              and is_id(sink.get("destination_id"))
              and is_id(sink.get("sink_binding_id")), "sink")
        sink_ids.append(sink["sink_binding_id"])
    guard("missing-graph-node", doc.get("source_binding_id") in binding_ids,
          "source binding not declared")
    for sink in sinks:
        guard("missing-graph-node", sink["sink_binding_id"] in binding_ids,
              "sink binding not declared")
    binding_by_id = {b["binding_id"]: b for b in bindings}
    source_binding = binding_by_id.get(doc.get("source_binding_id"))
    guard("missing-graph-node", source_binding is not None
          and source_binding.get("role") == "source",
          "source binding role must be source")
    for sink in sinks:
        sink_binding = binding_by_id.get(sink["sink_binding_id"])
        guard("missing-graph-node", sink_binding is not None
              and sink_binding.get("role") == "sink",
              "sink binding role must be sink")
    ref = doc.get("source_capability_ref")
    guard("missing-field", isinstance(ref, dict), "source_capability_ref")
    capture = doc.get("capture")
    guard("missing-field", isinstance(capture, dict) and "kind" in capture,
          "capture")
    known = doc.get("known_generations") or {}
    entities = known.get("entities") or {}
    windows = known.get("windows") or {}
    spaces = known.get("spaces") or {}
    if capture["kind"] == "full_display":
        guard("missing-field", is_id(capture.get("display_entity_id")),
              "full_display entity")
        guard("missing-field", is_id(ref.get("entity_id")), "ref entity")
        guard("invalid-field",
              capture.get("display_entity_id") == ref.get("entity_id"),
              "capture entity mismatch")
        if capture["display_entity_id"] in entities:
            guard("stale-source-generation",
                  entities[capture["display_entity_id"]] == ref.get("generation"),
                  "stale source generation")
        guard("whole-screen-fallback",
              doc.get("required_capture_kind") != "window",
              "whole-screen fallback prohibited")
    elif capture["kind"] == "window":
        window = capture.get("window") or {}
        guard("missing-field", is_id(window.get("window_id"))
              and is_id(window.get("window_generation")), "window fields")
        if window.get("window_id") in windows:
            guard("stale-window-generation",
                  windows[window["window_id"]] == window.get("window_generation"),
                  "reused/stale window generation")
        guard("unsupported-capture-selector",
              (ref.get("capture_selectors") is None
               or "window" in ref["capture_selectors"]),
              "window capture not supported")
    elif capture["kind"] == "region":
        region = capture.get("region") or {}
        guard("missing-field", is_id(region.get("space_id"))
              and is_id(region.get("generation")), "region fields")
        guard("region-invalid", isinstance(region.get("x_px"), int)
              and isinstance(region.get("y_px"), int)
              and is_duration_ms(region.get("width_px"))
              and is_duration_ms(region.get("height_px")),
              "region must be positive-sized")
        if region.get("space_id") in spaces:
            space = spaces[region["space_id"]]
            guard("stale-source-generation",
                  region.get("generation") == space.get("generation"),
                  "stale space generation")
            if space.get("width_px") is not None:
                guard("region-invalid",
                      region.get("x_px", 0) >= 0 and region.get("y_px", 0) >= 0
                      and region["x_px"] + region["width_px"] <= space["width_px"]
                      and region["y_px"] + region["height_px"] <= space["height_px"],
                      "region outside coordinate space")
    else:
        raise Violation("invalid-field", "capture kind")
    # capture selector support
    guard("unsupported-capture-selector",
          ref.get("capture_selectors") is None
          or capture["kind"] in ref["capture_selectors"],
          "capture kind unsupported by source capability")
    # known_generations structures
    for group in (entities, windows):
        for value in group.values():
            guard("invalid-field", is_id(value), "generation value")


def validate_stream_session(doc):
    for key in doc:
        guard("unknown-field", key in DOC_FIELDS["stream-session"], key)
    for field in ("session_id", "source_binding_id", "source_entity_id",
                  "source_generation", "capture_lease_id", "state"):
        guard("missing-field", field in doc, field)
    for field in ("session_id", "source_binding_id", "source_entity_id",
                  "source_generation", "capture_lease_id"):
        guard("invalid-field", is_id(doc.get(field)), field)
    _check_media_format(doc.get("format"))
    # Phase-6: a media stream never rides a pooled request/reply lane
    # (contracts-v0.1 §6; CT24). lane defaults to "dedicated" when absent.
    transport = doc.get("transport") or {}
    guard("invalid-field", isinstance(transport, dict), "transport")
    if "lane" in transport:
        guard("invalid-field", transport["lane"] in ("dedicated", "pooled"),
              "transport.lane")
        guard("pooled-lane-stream", transport["lane"] != "pooled",
              "streams require a dedicated data-plane lane")
    # Session-scoped granted operations (consume/persist/... declared for this
    # session) used to check recording/permission separation (CT25).
    granted_operations = doc.get("granted_operations")
    if granted_operations is not None:
        guard("invalid-field", isinstance(granted_operations, list)
              and granted_operations
              and all(o in OPERATIONS for o in granted_operations)
              and unique_strings(granted_operations), "granted_operations")
    buffering = doc.get("buffering") or {}
    guard("missing-field", "max_frames" in buffering and "max_bytes" in buffering
          and "max_age_ms" in buffering and "overflow" in buffering, "buffering")
    for field in ("max_frames", "max_bytes", "max_age_ms"):
        guard("invalid-field", is_duration_ms(buffering.get(field)), field)
    guard("invalid-overflow-token", buffering.get("overflow") in OVERFLOW,
          "overflow policy")
    consumers = doc.get("consumers") or []
    guard("invalid-field", isinstance(consumers, list) and consumers, "consumers")
    for consumer in consumers:
        guard("invalid-field", isinstance(consumer, dict)
              and is_id(consumer.get("consumer_id")) and is_id(consumer.get("binding_id"))
              and is_id(consumer.get("principal_id")), "consumer")
        purpose = consumer.get("purpose")
        guard("unknown-consumer-purpose", purpose in CONSUMER_PURPOSES, "purpose")
        if purpose == "persist":
            guard("persist-without-storage-binding",
                  is_id(consumer.get("storage_binding_id")),
                  "persist needs a storage binding")
            guard("persist-without-limits",
                  isinstance(consumer.get("persist_limits"), dict)
                  and is_duration_ms(consumer["persist_limits"].get("max_duration_ms"))
                  and is_duration_ms(consumer["persist_limits"].get("retention_ms"))
                  and is_id(consumer["persist_limits"].get("storage_resource_id")),
                  "persist needs limits and storage resource")
            if granted_operations is not None:
                guard("persist-without-grant", "persist" in granted_operations,
                      "recording requires a persist grant (CT25)")
        elif purpose == "infer":
            # Journey-7A seed: an on-node inference consumer (declared by the
            # presence of source_host_id) binds to the source node and
            # generation with its compute reservation. Fan-out inference
            # consumers without a source_host_id (mic fan-out, remote jobs) are
            # not bound by node locality here.
            if doc.get("source_host_id") is not None:
                guard("invalid-field", is_id(doc.get("source_host_id")),
                      "source_host_id")
                guard("invalid-field",
                      is_id(consumer.get("execution_host_id"))
                      and is_id(consumer.get("compute_reservation_ref")),
                      "infer consumer needs execution host + compute reservation")
                guard("wrong-node-execution",
                      consumer.get("execution_host_id") == doc.get("source_host_id"),
                      "inference must run on the source node (journey 7A)")
            implied = consumer.get("implied_rights") or []
            guard("inference-implies-export", not implied,
                  "inference alone implies no raw export/broadcast/persist")
            guard("invalid-field",
                  isinstance(implied, list)
                  and all(o in OPERATIONS for o in implied), "implied_rights")
        # Bounded slow-consumer behavior with truthful failure cleanup
        # (contracts-v0.1 §6; CT24/CT23/F07).
        failure_policy = consumer.get("failure_policy")
        if failure_policy is not None:
            guard("invalid-field", isinstance(failure_policy, dict)
                  and isinstance(failure_policy.get("release_holds"), bool)
                  and isinstance(failure_policy.get("claim_observation"), bool),
                  "consumer failure_policy")
            guard("consumer-failure-unsafe",
                  failure_policy.get("release_holds") is True
                  and failure_policy.get("claim_observation") is not True,
                  "consumer failure must release holds and invent no observation")
    # Recording watchdog independence (CT25/F05): the stop watchdog is owned by
    # an enforcer, never by the requesting agent.
    if doc.get("recording_watchdog") is not None:
        watchdog = doc["recording_watchdog"]
        guard("invalid-field", isinstance(watchdog, dict)
              and is_id(watchdog.get("watchdog_id"))
              and is_id(watchdog.get("owner_principal_id")),
              "recording_watchdog")
        guard("missing-field", is_id(doc.get("requester_principal_id")),
              "requester_principal_id needed with a watchdog")
        guard("watchdog-not-independent",
              watchdog.get("owner_principal_id") != doc.get("requester_principal_id"),
              "stop watchdog must not be owned by the requesting agent")
    # Command expiry limits when recording may START; it is never a stop timer.
    if doc.get("command_expiry_ms") is not None:
        guard("invalid-field", is_time_ms(doc.get("command_expiry_ms")),
              "command_expiry_ms")
    guard("expiry-as-stop-timer",
          doc.get("command_expiry_is_stop_timer") is not True,
          "command expiry is not a stop timer (CT25)")
    if doc.get("command_expiry_is_stop_timer") is not None:
        guard("invalid-field", is_bool(doc.get("command_expiry_is_stop_timer")),
              "command_expiry_is_stop_timer")
    # Recording finalization: a stopped recording needs finalized-artifact
    # evidence and deletion-after-finalize policy (CT25/F07).
    finalization = doc.get("finalization")
    if finalization is not None:
        guard("invalid-field", isinstance(finalization, dict)
              and isinstance(finalization.get("stop_observed"), bool),
              "finalization")
        if finalization.get("stop_observed") is True:
            guard("missing-finalized-artifact-evidence",
                  is_id(finalization.get("artifact_ref"))
                  and is_digest(finalization.get("artifact_digest"))
                  and isinstance(finalization.get("deleted_after_finalize"), bool),
                  "stopped recording needs finalized artifact evidence")
    # Generation replacement mid-stream invalidates the session (CT24/CT02).
    if doc.get("current_source_generation") is not None:
        guard("invalid-field", is_id(doc.get("current_source_generation")),
              "current_source_generation")
        guard("stale-source-generation",
              doc.get("current_source_generation") == doc.get("source_generation"),
              "source generation replaced mid-stream")


def validate_action(doc):
    for key in doc:
        guard("unknown-field", key in DOC_FIELDS["action"], key)
    for field in ("action_id", "task_id", "attempt_id", "principal_id",
                  "semantic_operation_key", "digest_profile", "request_digest"):
        guard("missing-field", field in doc, field)
    for field in ("action_id", "task_id", "attempt_id", "principal_id",
                  "semantic_operation_key"):
        guard("invalid-field", is_id(doc.get(field)), field)
    guard("invalid-field", doc.get("digest_profile") == DIGEST_PROFILE,
          "digest_profile")
    guard("invalid-field", is_digest(doc.get("request_digest")), "request_digest")
    body = doc.get("body")
    guard("missing-field", isinstance(body, dict), "body")
    for field in ("contract_version", "entity_id", "capability_id",
                  "observed_generation", "endpoint", "method", "expires_at_ms"):
        guard("missing-field", field in body, "body." + field)
    guard("invalid-field", body.get("contract_version") == CONTRACT_SCHEMA,
          "body.contract_version")
    guard("invalid-field", is_id(body.get("entity_id"))
          and is_id(body.get("capability_id"))
          and is_id(body.get("observed_generation"))
          and isinstance(body.get("endpoint"), str) and body["endpoint"]
          and isinstance(body.get("method"), str) and body["method"],
          "body target fields")
    guard("invalid-field", is_time_ms(body.get("expires_at_ms")),
          "body.expires_at_ms")
    guard("digest-body-mismatch",
          profile_digest(body) == doc.get("request_digest"),
          "digest does not cover body")
    if doc.get("prior_request_digest") is not None:
        guard("changed-digest",
              doc.get("prior_request_digest") == doc.get("request_digest"),
              "same action id, changed digest")
    targets = doc.get("authorized_targets")
    if targets is not None:
        guard("invalid-field", isinstance(targets, list) and targets, "targets")
        for target in targets:
            guard("invalid-field", isinstance(target, dict)
                  and isinstance(target.get("endpoint"), str)
                  and isinstance(target.get("method"), str), "target")
        guard("wrong-endpoint-method",
              any(t.get("endpoint") == body.get("endpoint")
                  and t.get("method") == body.get("method") for t in targets),
              "endpoint/method not authorized")
    if doc.get("now_ms") is not None:
        guard("invalid-field", is_time_ms(doc.get("now_ms")), "now_ms")
        guard("action-expired", doc["now_ms"] < body["expires_at_ms"],
              "action expired at admission")


def validate_grant(doc, scenario):
    for key in doc:
        guard("unknown-field", key in DOC_FIELDS["grant"], key)
    for field in ("grant_id", "issuer_id", "subject_principal_id", "entity_id",
                  "capability_id", "capability_type", "generation", "proof_ref"):
        guard("missing-field", field in doc, field)
    for field in ("grant_id", "issuer_id", "subject_principal_id", "entity_id",
                  "capability_id", "generation", "proof_ref"):
        guard("invalid-field", is_id(doc.get(field)), field)
    guard("invalid-field", doc.get("capability_type") in CAPABILITY_TYPES,
          "capability_type")
    audience = doc.get("audience_enforcer_ids")
    guard("missing-field", isinstance(audience, list) and audience, "audience")
    guard("invalid-field", all(is_id(a) for a in audience), "audience ids")
    ops = doc.get("operations")
    guard("missing-field", isinstance(ops, list) and ops, "operations")
    guard("invalid-field", all(o in OPERATIONS for o in ops)
          and unique_strings(ops), "operations")
    guard("invalid-field", is_time_ms(doc.get("not_before_ms"))
          and is_time_ms(doc.get("expires_at_ms"))
          and doc["expires_at_ms"] > doc["not_before_ms"], "grant timing")
    guard("invalid-field", is_time_ms(doc.get("revocation_epoch")),
          "revocation_epoch")
    if scenario == "issuance":
        guard("worker-minted-grant",
              doc.get("issuer_credential_kind") != "worker-key",
              "worker-held credential cannot mint grants")
        guard("invalid-field",
              doc.get("issuer_credential_kind") in ("coordinator-key", "worker-key"),
              "issuer_credential_kind")
        parent = doc.get("parent_scope")
        if doc.get("parent_grant_id") is not None:
            guard("missing-field", isinstance(parent, dict), "parent_scope")
            guard("invalid-field", all(o in OPERATIONS for o in parent.get("operations", []))
                  and isinstance(parent.get("destination_entity_ids"), list)
                  and isinstance(parent.get("data_classes"), list)
                  and is_time_ms(parent.get("expires_at_ms")), "parent_scope")
            guard("grant-exceeds-parent-scope",
                  set(ops) <= set(parent["operations"])
                  and set(doc.get("destination_entity_ids", []))
                  <= set(parent["destination_entity_ids"])
                  and set(doc.get("data_classes", [])) <= set(parent["data_classes"])
                  and doc["expires_at_ms"] <= parent["expires_at_ms"],
                  "child grant exceeds parent scope")
    elif scenario == "admission-check":
        check = doc.get("check")
        guard("missing-field", isinstance(check, dict), "check")
        guard("invalid-field", is_time_ms(check.get("now_ms"))
              and check.get("operation") in OPERATIONS
              and is_id(check.get("audience_enforcer_id")), "check fields")
        target = check.get("target") or {}
        if target:
            guard("grant-object-mismatch",
                  target.get("entity_id") == doc.get("entity_id")
                  and target.get("capability_id") == doc.get("capability_id"),
                  "grant object mismatch")
        guard("audience-mismatch",
              check.get("audience_enforcer_id") in audience, "audience")
        guard("operation-not-granted", check.get("operation") in ops, "operation")
        guard("grant-not-yet-valid", check["now_ms"] >= doc["not_before_ms"],
              "not yet valid")
        guard("grant-expired", check["now_ms"] < doc["expires_at_ms"], "expired")
        guard("grant-revoked", doc.get("revoked") is not True, "revoked")
        destination = check.get("destination_entity_id")
        if destination is not None:
            guard("destination-not-authorized",
                  destination in doc.get("destination_entity_ids", []),
                  "destination not in grant")
    else:
        raise Violation("invalid-field", "scenario_type")


def validate_receipt(doc):
    for key in doc:
        guard("unknown-field", key in DOC_FIELDS["receipt"], key)
    for field in ("receipt_id", "kind", "status", "entity_id",
                  "observed_generation", "producer_entity_id", "observed_at_ms",
                  "received_at_ms"):
        guard("missing-field", field in doc, field)
    for field in ("receipt_id", "entity_id", "observed_generation",
                  "producer_entity_id"):
        guard("invalid-field", is_id(doc.get(field)), field)
    kind = doc.get("kind")
    guard("invalid-field", kind in RECEIPT_KINDS, "kind")
    guard("invalid-status-token", doc.get("status") in RECEIPT_STATUS.get(kind, ()),
          "status token")
    guard("invalid-field", is_time_ms(doc.get("observed_at_ms"))
          and is_time_ms(doc.get("received_at_ms")), "times")
    guard("receipt-time-inversion",
          doc["received_at_ms"] >= doc["observed_at_ms"], "time inversion")
    if kind == "observation":
        if doc.get("claim") is not None and doc["claim"] not in OBSERVATION_CLAIMS:
            raise Violation("invalid-claim-token", doc["claim"])
        method = doc.get("method")
        guard("missing-field", isinstance(method, str) and method, "method")
        guard("transport-ack-claims-observation",
              method not in ("transport_ack", "delivery_ack", "reply"),
              "transport ACK is not observation")
        if doc.get("status") == "observed":
            guard("observation-without-provenance",
                  is_id(doc.get("provenance_ref")), "observed needs provenance")
        elif doc.get("status") == "not_observed":
            guard("not-observed-without-negative-evidence",
                  doc.get("negative_evidence") is True,
                  "not_observed needs negative evidence")
    else:
        guard("claim-on-non-observation", "claim" not in doc,
              "claim belongs only to observation receipts")
    if kind == "delivery":
        guard("invalid-field", is_id(doc.get("transport_profile_id"))
              if doc.get("transport_profile_id") is not None else True,
              "transport_profile_id")
    if kind == "execution":
        guard("invalid-field", is_id(doc.get("runtime_id"))
              if doc.get("runtime_id") is not None else True, "runtime_id")
    if kind == "cleanup":
        guard("invalid-field", is_time_ms(doc.get("authority_term"))
              and is_time_ms(doc.get("resource_epoch")), "term/epoch")
        if doc.get("residual_effect") is not None:
            guard("invalid-field", doc["residual_effect"]
                  in ("cleared", "frozen_frame", "unknown"), "residual_effect")


def _compound_setup(doc):
    guard("missing-field", doc.get("membership_policy") in MEMBERSHIP,
          "membership_policy")
    destinations = {}
    for dest in doc.get("destinations") or []:
        guard("invalid-field", isinstance(dest, dict) and is_id(dest.get("destination_id"))
              and isinstance(dest.get("required"), bool), "destination")
        guard("invalid-field", dest["destination_id"] not in destinations,
              "duplicate destination")
        destinations[dest["destination_id"]] = dest
    bindings = {}
    required_binding_ids = set()
    dest_by_binding = {}
    for binding in doc.get("bindings") or []:
        guard("invalid-field", isinstance(binding, dict)
              and is_id(binding.get("binding_id")) and binding.get("kind") in BINDING_KINDS
              and isinstance(binding.get("required"), bool), "binding")
        guard("invalid-field", binding["binding_id"] not in bindings,
              "duplicate binding")
        bindings[binding["binding_id"]] = binding
        if binding["required"]:
            required_binding_ids.add(binding["binding_id"])
        destination_id = binding.get("destination_id")
        if binding["kind"] == "sink":
            guard("invalid-field", is_id(destination_id)
                  and destination_id in destinations, "sink destination")
            dest_by_binding[binding["binding_id"]] = destination_id
        else:
            guard("invalid-field", destination_id is None, "non-sink destination")
    sources = [b for b in doc.get("bindings") or [] if b["kind"] == "source"]
    guard("invalid-field", len(sources) == 1, "exactly one source binding")
    guard("missing-field", isinstance(doc.get("steps"), list) and doc["steps"],
          "steps")
    # initial_peer_holds: whole-surface-exclusive allocations owned by another
    # active session at t0 (operator decision D5). The peer binding id refers to
    # the same physical surface as one of this session's bindings.
    peers = {}
    for entry in doc.get("initial_peer_holds") or []:
        guard("invalid-field", isinstance(entry, dict)
              and is_id(entry.get("binding_id")) and is_id(entry.get("holder_session_id"))
              and entry.get("mode") == "exclusive", "peer hold entry")
        guard("invalid-field", entry["binding_id"] in bindings,
              "peer hold must name a declared binding")
        guard("invalid-field", entry["holder_session_id"] != doc.get("session_id"),
              "peer holder cannot be this session")
        guard("invalid-field", entry["binding_id"] not in peers,
              "duplicate peer hold")
        peers[entry["binding_id"]] = entry["holder_session_id"]
    return destinations, bindings, required_binding_ids, dest_by_binding, peers


def _compound_run(doc, bindings, destinations, required_ids, dest_by_binding,
                  peers):
    """Simulate the transcript.  Returns (compound_state, holds, active).

    Wave-2 events (CT11/CT19/CT22):
      peer-release       remove an initial peer (exclusive) hold on a binding
      partition-expire   expiry elapses while the coordinator is partitioned;
                         local enforcers fence every destination (CT22)
      crash              coordinator/runtime loss mid-acquisition or active
                         (CT11): prepared/partial holds are fenced, never
                         leaked or duplicated
      renew-partial      partial renewal crash: no extension of the old set
                         (CT11); stops at the old bound
      resume             post-release resume; illegal without a fresh grant for
                         every destination (resume-after-partition-without-grant)
    state_after may carry optional metadata keys beyond the three compared
    fields; "stop_elapsed_ms" (when present) must respect the operator D8 bound
    STOP_BOUND_MS.
    """
    state = "none"
    holds = set()
    failures = set()          # required bindings that failed acquisition
    excluded = set()          # optional bindings that failed acquisition
    revoked = {}              # destination_id -> bool (revoked until grant)
    active = set()
    for idx, step in enumerate(doc.get("steps") or [], start=1):
        guard("invalid-event", step.get("n") == idx,
              "step numbering at step " + str(idx))
        event = step.get("event")
        guard("invalid-event", event in COMPOUND_EVENTS, event)
        binding_id = step.get("binding_id")
        destination_id = step.get("destination_id")
        if event == "begin-acquire":
            guard("illegal-transition", state == "none", "begin from " + state)
            state = "acquiring"
        elif event == "hold-binding":
            guard("illegal-transition", state in ("acquiring", "prepared"),
                  "hold from " + state)
            guard("invalid-field", binding_id in bindings, "binding")
            guard("second-owner-during-active-lease",
                  binding_id not in peers,
                  "whole-surface-exclusive (D5): peer lease still active")
            guard("illegal-transition", binding_id not in holds, "double hold")
            holds.add(binding_id)
            if required_ids <= holds and not failures:
                state = "prepared"
        elif event == "peer-release":
            guard("illegal-transition", state in ("acquiring", "prepared",
                                                  "active", "stopping",
                                                  "released"),
                  "peer-release from " + state)
            guard("invalid-field", binding_id in peers and binding_id in bindings,
                  "peer release")
            peers.pop(binding_id, None)
        elif event == "acquire-conflict":
            guard("illegal-transition", state in ("acquiring", "prepared"),
                  "conflict from " + state)
            guard("invalid-field", binding_id in bindings, "binding")
            if binding_id in required_ids:
                failures.add(binding_id)
            else:
                excluded.add(binding_id)
            if required_ids <= holds and not failures:
                state = "prepared"
        elif event == "unwind":
            guard("illegal-transition", state in ("acquiring", "prepared"),
                  "unwind from " + state)
            state = "failed"
            holds = set()
        elif event == "activate":
            if state == "prepared":
                if failures:
                    raise Violation("activation-after-acquisition-failure",
                                    "required acquisition failed")
                if not (required_ids <= holds):
                    raise Violation("activation-before-full-acquisition",
                                    "required set not fully held")
                state = "active"
                active = set()
                for binding in bindings.values():
                    if binding["kind"] != "sink":
                        continue
                    destination_id = dest_by_binding[binding["binding_id"]]
                    if destinations[destination_id]["required"]:
                        active.add(destination_id)
                    elif binding["binding_id"] in holds and binding["binding_id"] not in excluded:
                        active.add(destination_id)
            else:
                raise Violation("activation-before-full-acquisition"
                                if state in ("none", "acquiring")
                                else "illegal-transition", "activate from " + state)
        elif event in ("renew-ok", "renew-fail", "renew-partial"):
            guard("illegal-transition", state == "active", event + " from " + state)
            if event != "renew-ok":
                state = "stopping"
                active = set()
                for destination_id in destinations:
                    revoked[destination_id] = True
        elif event in ("expire", "partition-expire", "crash"):
            if event == "expire":
                guard("illegal-transition", state == "active",
                      "expire from " + state)
            else:
                guard("illegal-transition", state in ("acquiring", "prepared",
                                                      "active"),
                      event + " from " + state)
            state = "stopping"
            active = set()
            for destination_id in destinations:
                revoked[destination_id] = True
        elif event == "complete-session":
            guard("illegal-transition", state == "active",
                  "complete from " + state)
            state = "stopping"
            active = set()
        elif event == "revoke-source":
            guard("illegal-transition", state == "active", "revoke-source from " + state)
            state = "stopping"
            active = set()
            for destination_id in destinations:
                revoked[destination_id] = True
        elif event == "revoke-sink":
            guard("illegal-transition", state == "active", "revoke-sink from " + state)
            guard("invalid-field", destination_id in active,
                  "destination not active")
            revoked[destination_id] = True
            active.discard(destination_id)
            dest = destinations[destination_id]
            if doc["membership_policy"] == "all_required" and dest["required"]:
                state = "stopping"
                active = set()
        elif event == "grant-destination":
            guard("illegal-transition", state in ("active", "stopping",
                                                  "released"),
                  "grant from " + state)
            guard("invalid-field", destination_id in destinations,
                  "destination")
            revoked[destination_id] = False
        elif event == "rejoin-destination":
            guard("illegal-transition", state == "active", "rejoin from " + state)
            guard("invalid-field", destination_id in destinations,
                  "destination")
            guard("continuation-after-revocation",
                  revoked.get(destination_id) is not True,
                  "destination revoked without new grant")
            active.add(destination_id)
        elif event == "resume":
            guard("illegal-transition", state == "released",
                  "resume from " + state)
            for destination_id in destinations:
                guard("resume-after-partition-without-grant",
                      revoked.get(destination_id) is not True,
                      "output must not resume without a new grant")
            state = "acquiring"
            holds = set()
            active = set()
        elif event in ("cleanup-ok", "cleanup-uncertain"):
            guard("illegal-transition", state == "stopping",
                  "cleanup from " + state)
            state = "released" if event == "cleanup-ok" else "quarantined"
            holds = set()
        else:  # pragma: no cover - guarded above
            raise Violation("invalid-event", event)
        after = step.get("state_after") or {}
        if "stop_elapsed_ms" in after:
            elapsed = after["stop_elapsed_ms"]
            guard("invalid-field", isinstance(elapsed, int)
                  and not isinstance(elapsed, bool) and 0 <= elapsed <= STOP_BOUND_MS,
                  "stop_elapsed_ms exceeds the D8 bound " + str(STOP_BOUND_MS))
        guard("state-assertion-mismatch",
              after.get("compound_state") == state
              and set(after.get("held_binding_ids") or []) == holds
              and sorted(after.get("active_destinations") or []) == sorted(active),
              "declared state_after mismatch at step " + str(step.get("n")))
    return state, holds, active


def validate_compound_lease(doc, scenario):
    for key in doc:
        guard("unknown-field", key in DOC_FIELDS["compound-lease"], key)
    for field in ("compound_lease_id", "session_id", "membership_policy"):
        guard("missing-field", field in doc, field)
    for field in ("compound_lease_id", "session_id"):
        guard("invalid-field", is_id(doc.get(field)), field)
    destinations, bindings, required_ids, dest_by_binding, peers = \
        _compound_setup(doc)
    invalid_scenarios = ("activation-before-full-acquisition",
                         "activation-after-acquisition-failure",
                         "continuation-after-revocation",
                         "resume-after-partition-without-grant",
                         "second-owner-during-active-lease")
    if scenario in invalid_scenarios:
        # invalid transcripts: the automaton must raise exactly the named code
        try:
            _compound_run(doc, bindings, destinations, required_ids,
                          dest_by_binding, peers)
        except Violation as error:
            guard("invalid-field", error.code == scenario,
                  "expected violation " + scenario + " got " + error.code)
            raise Violation(scenario,
                            "confirmed invalid transcript (" + error.code + ")")
        raise Violation("invalid-field", "no violation detected in invalid transcript")
    state, holds, active = _compound_run(doc, bindings, destinations,
                                         required_ids, dest_by_binding, peers)
    terminal = doc.get("expected_terminal")
    guard("missing-field", isinstance(terminal, dict), "expected_terminal")
    guard("terminal-mismatch",
          terminal.get("compound_state") == state
          and set(terminal.get("held_binding_ids") or []) == holds
          and (terminal.get("active_destinations") or []) == sorted(active),
          "terminal state mismatch")


def validate_node_profile(doc, profile_kind):
    for key in doc:
        guard("unknown-field", key in DOC_FIELDS["node-profile"], key)
    for field in ("node_profile_id", "entity_id", "profile_kind", "measured"):
        guard("missing-field", field in doc, field)
    guard("invalid-field", is_id(doc.get("node_profile_id"))
          and is_id(doc.get("entity_id")), "ids")
    guard("profile-kind-capability-mismatch",
          doc.get("profile_kind") == profile_kind, "profile_kind")
    guard("measured-claim", doc.get("measured") is False,
          "no measured hardware claim in a mock pack")
    capabilities = doc.get("capabilities")
    guard("missing-field", isinstance(capabilities, list) and capabilities,
          "capabilities")
    present_types = set()
    seen = set()
    for entry in capabilities:
        guard("invalid-field", isinstance(entry, dict)
              and is_id(entry.get("capability_id"))
              and entry.get("capability_type") in CAPABILITY_TYPES
              and isinstance(entry.get("available"), bool), "capability entry")
        guard("invalid-field", entry["capability_id"] not in seen,
              "duplicate capability")
        seen.add(entry["capability_id"])
        if entry["available"]:
            present_types.add(entry["capability_type"])
    absent = set(doc.get("absent_capability_types") or [])
    guard("invalid-field", absent <= set(CAPABILITY_TYPES), "absent types")
    guard("invalid-field", not (present_types & absent), "available vs absent")
    io_types = {"display-output", "display-lease", "mic-stream", "cam-stream",
                "broadcast-output"}
    if profile_kind == "compute-only":
        guard("profile-kind-capability-mismatch",
              "edge-compute-on-node" in present_types
              and not (present_types & io_types), "compute-only profile")
    elif profile_kind == "io-only":
        guard("profile-kind-capability-mismatch",
              "edge-compute-on-node" not in present_types
              and bool(present_types & io_types), "io-only profile")
        guard("missing-field", is_id(doc.get("gateway_entity_id")),
              "gateway_entity_id")
    else:  # mixed-io-compute
        guard("profile-kind-capability-mismatch",
              "edge-compute-on-node" in present_types
              and bool(present_types & io_types), "mixed profile")
    for rel in doc.get("relationships") or []:
        guard("invalid-field", isinstance(rel, dict)
              and rel.get("relation") in RELATIONS
              and is_id(rel.get("object_entity_id")), "relationship")
        if rel.get("object_vendor_id") is not None:
            guard("invalid-field", rel["object_vendor_id"] in VENDOR_LABELS,
                  "relationship object_vendor_id")
    # Two-vendor story (CT03): vendor metadata is well-formed and any vendor may
    # reference any other vendor's entities; no vendor-equality rule exists.
    if doc.get("vendor_id") is not None:
        guard("invalid-field", doc["vendor_id"] in VENDOR_LABELS, "vendor_id")
    if doc.get("model") is not None:
        guard("invalid-field", isinstance(doc["model"], str) and doc["model"],
              "model")
    for ref in doc.get("fleet_case_refs") or []:
        guard("invalid-field", isinstance(ref, str)
              and re.match(r"^EX\d{2}$", ref) is not None, "fleet_case_refs")


def _check_route_transport(transport):
    """Route transport entry: protocol/direction/profile plus version list + QoS.

    protocol_versions is required on route transport entries so that version
    negotiation is explicit per hop (FND-08). Exact-string match only; version
    range/semver semantics stay OPEN F02/F09.
    """
    guard("invalid-field", isinstance(transport, dict)
          and transport.get("protocol") in PROTOCOLS
          and transport.get("direction") in DIRECTIONS
          and isinstance(transport.get("profile_id"), str), "transport entry")
    versions = transport.get("protocol_versions")
    guard("invalid-field", isinstance(versions, list) and versions
          and all(isinstance(v, str) and v for v in versions)
          and len(set(versions)) == len(versions),
          "protocol_versions required on route transports")
    _check_transport_qos(transport)


def validate_transport_route(doc):
    for key in doc:
        guard("unknown-field", key in DOC_FIELDS["transport-route"], key)
    for field in ("route_id", "measured", "source", "sinks"):
        guard("missing-field", field in doc, field)
    guard("invalid-field", is_id(doc.get("route_id")), "route_id")
    guard("measured-claim", doc.get("measured") is False,
          "no measured hardware claim in a mock pack")
    source = doc.get("source") or {}
    guard("invalid-field", isinstance(source, dict)
          and is_id(source.get("entity_id"))
          and source.get("role") in DISPLAY_ROLES, "source")
    source_transport = source.get("transport") or {}
    guard("invalid-field", isinstance(source_transport, dict), "source transport")
    _check_route_transport(source_transport)
    if source_transport.get("direction") == "send":
        guard("role-direction-inconsistent",
              source.get("role") in ("capture_source", "relay"),
              "source send role")
    else:
        guard("role-direction-inconsistent", source.get("role") == "render_sink",
              "source receive role")
    sinks = doc.get("sinks") or []
    guard("invalid-field", isinstance(sinks, list) and sinks, "sinks")
    sink_entities_id = []
    for sink in sinks:
        guard("invalid-field", isinstance(sink, dict)
              and is_id(sink.get("entity_id")) and sink.get("role") in DISPLAY_ROLES
              and isinstance(sink.get("required"), bool), "sink")
        sink_entities_id.append(sink["entity_id"])
        transport = sink.get("transport") or {}
        guard("invalid-field", isinstance(transport, dict), "sink transport")
        _check_route_transport(transport)
        if transport.get("direction") == "receive":
            guard("role-direction-inconsistent",
                  sink.get("role") in ("render_sink", "relay"),
                  "sink receive role")
        else:
            guard("role-direction-inconsistent",
                  sink.get("role") in ("capture_source", "relay"),
                  "sink send role")
    guard("duplicate-sink-entity",
          len(set(sink_entities_id)) == len(sink_entities_id), "duplicate sink")
    # end-to-end chain: source protocol -> hops -> each sink protocol
    hops = doc.get("hops") or []
    for hop in hops:
        guard("invalid-field", isinstance(hop, dict)
              and is_id(hop.get("hop_id"))
              and isinstance(hop.get("bridge_profile_id"), str)
              and hop["bridge_profile_id"]
              and hop.get("input_protocol") in PROTOCOLS
              and hop.get("output_protocol") in PROTOCOLS
              and is_id(hop.get("enforcer_entity_id")), "hop")
    chain = [source_transport["protocol"]]
    for hop in hops:
        if chain[-1] != hop["input_protocol"]:
            raise Violation("protocol-conversion-without-bridge",
                            "unbridged protocol conversion")
        chain.append(hop["output_protocol"])
    for sink in sinks:
        sink_transport = sink["transport"]
        protocol = sink_transport["protocol"]
        if chain[-1] != protocol:
            raise Violation("protocol-mismatch",
                            "no matching bridge from " + chain[-1] + " to " + protocol)
        # Direct (bridge-free) segments must negotiate a common protocol
        # version (CT17). Version negotiation across an advertised bridge hop
        # is the bridge's contract (OPEN F02/F03), so it is not enforced here.
        if not hops and protocol == source_transport["protocol"]:
            source_versions = set(source_transport.get("protocol_versions") or [])
            sink_versions = set(sink_transport["protocol_versions"])
            guard("protocol-version-mismatch",
                  bool(source_versions & sink_versions),
                  "no common protocol version: "
                  + protocol + " source=%s sink=%s"
                  % (sorted(source_versions), sorted(sink_versions)))
    consent = doc.get("capture_consent")
    if consent is not None:
        guard("invalid-field", isinstance(consent, dict)
              and isinstance(consent.get("required"), bool)
              and isinstance(consent.get("declared"), bool), "capture_consent")
        guard("absent-capture-consent",
              not consent.get("required") or consent.get("declared"),
              "capture consent required but not declared")
    if doc.get("membership_policy") is not None:
        guard("invalid-field", doc["membership_policy"] in MEMBERSHIP,
              "membership_policy")
    for rev in doc.get("revoked_destination_ids") or []:
        guard("unknown-revoked-destination",
              any(s.get("destination_id") == rev for s in sinks),
              "revoked destination not declared")
    for ref in doc.get("fleet_case_refs") or []:
        guard("invalid-field", isinstance(ref, str)
              and re.match(r"^EX\d{2}$", ref) is not None, "fleet_case_refs")


VALIDATORS = {
    "capability": lambda doc, fixture: validate_capability(doc, fixture["capability_type"]),
    "node-job-manifest": lambda doc, fixture: validate_node_job_manifest(doc),
    "display-session": lambda doc, fixture: validate_display_session(doc),
    "stream-session": lambda doc, fixture: validate_stream_session(doc),
    "action": lambda doc, fixture: validate_action(doc),
    "grant": lambda doc, fixture: validate_grant(doc, fixture["scenario_type"]),
    "receipt": lambda doc, fixture: validate_receipt(doc),
    "compound-lease": lambda doc, fixture: validate_compound_lease(doc, fixture["scenario_type"]),
    "node-profile": lambda doc, fixture: validate_node_profile(doc, fixture["profile_kind"]),
    "transport-route": lambda doc, fixture: validate_transport_route(doc),
}

ENVELOPE_DISCRIMINATORS = {
    "capability": ("capability_type", CAPABILITY_TYPES),
    "compound-lease": ("scenario_type", COMPOUND_SCENARIOS),
    "grant": ("scenario_type", GRANT_SCENARIOS),
    "node-profile": ("profile_kind", PROFILE_KINDS),
}


# ---------------------------------------------------------------------------
# Pack orchestration.
# ---------------------------------------------------------------------------


def envelope_violation(fixture):
    """Return a (code, message) for envelope problems, else None."""
    disc_keys = ENVELOPE_KINDS_WITH.get(fixture.get("kind"), ())
    allowed = ENVELOPE_KEYS + disc_keys
    for key in fixture:
        if key not in allowed:
            return ("unknown-envelope-field", key)
    if not isinstance(fixture.get("fixture_id"), str) or not fixture["fixture_id"]:
        return ("missing-field", "fixture_id")
    if fixture.get("kind") not in KINDS:
        return ("invalid-field", "kind")
    if fixture.get("expect") not in ("valid", "invalid"):
        return ("invalid-field", "expect")
    if not isinstance(fixture.get("reason"), str) or not fixture["reason"]:
        return ("missing-field", "reason")
    if fixture.get("mock") is not True:
        return ("invalid-field", "mock must be true")
    if fixture.get("expect") == "invalid":
        code = fixture.get("reason_code")
        if not isinstance(code, str) or code not in REASON_CODES:
            return ("unknown-reason-code", str(code))
    elif "reason_code" in fixture:
        return ("unexpected-reason-code", fixture["reason_code"])
    kind = fixture["kind"]
    if kind in ENVELOPE_DISCRIMINATORS:
        key, tokens = ENVELOPE_DISCRIMINATORS[kind]
        value = fixture.get(key)
        if value not in tokens:
            return ("invalid-field", key)
    return None


def check_fixture(fixture):
    """Return list of human-readable problems (empty means pass)."""
    problems = []
    envelope = envelope_violation(fixture)
    if envelope:
        code, detail = envelope
        problems.append("envelope %s: %s (expect=%s)"
                        % (code, detail, fixture.get("expect")))
        return problems
    kind = fixture["kind"]
    doc = fixture.get("doc")
    if not isinstance(doc, dict):
        problems.append("missing-field: doc is not an object (expect=%s)"
                        % fixture["expect"])
        return problems
    try:
        VALIDATORS[kind](doc, fixture)
        derived = None
    except Violation as error:
        derived = error.code
    except RecursionError:
        derived = "recursion-error"
    expected = fixture["expect"]
    if expected == "invalid":
        if derived != fixture.get("reason_code"):
            problems.append(
                "expected invalid with reason_code=%r but validator found=%r"
                % (fixture.get("reason_code"), derived))
        if derived is None:
            problems.append("expected invalid but no invariant violated")
    else:
        if derived is not None:
            problems.append("expected valid but violated %r" % derived)
        if "reason_code" in fixture:
            problems.append("valid fixture must not declare reason_code")
    return problems


def canonical_doc_fields(kind):
    """Field union the fixture-file vocabulary must declare for a kind."""
    fields = DOC_FIELDS[kind]
    if isinstance(fields, dict):
        union = set()
        for values in fields.values():
            union.update(values)
        return union
    return set(fields)


def main(argv):
    if not FIXTURE_DIR.is_dir():
        print("error: fixture directory missing: %s" % FIXTURE_DIR)
        return 1
    files = sorted(FIXTURE_DIR.glob("*.json"))
    if not files:
        print("error: no *.json fixture files in %s" % FIXTURE_DIR)
        return 1
    malformed = []
    loaded = []  # (filename, family, fixtures)
    ids = {}
    for path in files:
        name = path.name
        if name not in FILES:
            malformed.append("%s: unexpected fixture file (not in pack manifest)"
                             % name)
            continue
        family, kinds = FILES[name]
        try:
            data = load_document(path.read_bytes())
        except (ValueError, OSError, UnicodeError) as error:
            malformed.append("%s: unparseable JSON: %s" % (name, error))
            continue
        if not isinstance(data, dict):
            malformed.append("%s: top level must be an object" % name)
            continue
        if data.get("fixture_schema") != FIXTURE_SCHEMA:
            malformed.append("%s: fixture_schema mismatch" % name)
        if data.get("contract_schema") != CONTRACT_SCHEMA:
            malformed.append("%s: contract_schema mismatch" % name)
        if data.get("evidence") != EVIDENCE:
            malformed.append("%s: evidence must be draft-mock-only" % name)
        if data.get("family") != family:
            malformed.append("%s: family mismatch" % name)
        vocabulary = data.get("vocabulary")
        if not isinstance(vocabulary, dict):
            malformed.append("%s: vocabulary block missing" % name)
        else:
            for kind in vocabulary:
                if kind not in kinds:
                    malformed.append("%s: vocabulary lists unknown kind %r"
                                     % (name, kind))
            for kind in kinds:
                entry = vocabulary.get(kind)
                if not isinstance(entry, dict) or not isinstance(
                        entry.get("doc_fields"), dict):
                    malformed.append("%s: vocabulary missing kind %r doc_fields"
                                     % (name, kind))
                    continue
                declared = set(entry["doc_fields"])
                if declared != canonical_doc_fields(kind):
                    missing = sorted(canonical_doc_fields(kind) - declared)
                    extra = sorted(declared - canonical_doc_fields(kind))
                    malformed.append(
                        "%s: vocabulary kind %r doc_fields mismatch "
                        "(missing=%s extra=%s)" % (name, kind, missing, extra))
        fixtures = data.get("fixtures")
        if not isinstance(fixtures, list) or not fixtures:
            malformed.append("%s: fixtures array missing/empty" % name)
            continue
        for fixture in fixtures:
            if not isinstance(fixture, dict):
                malformed.append("%s: fixture not an object" % name)
                continue
            fid = fixture.get("fixture_id")
            if not isinstance(fid, str):
                malformed.append("%s: fixture without fixture_id" % name)
                continue
            if fid in ids:
                malformed.append("%s: duplicate fixture_id %r (first in %s)"
                                 % (name, fid, ids[fid]))
            ids[fid] = name
            kind = fixture.get("kind")
            if kind not in kinds:
                malformed.append("%s: fixture %r kind %r not allowed in family %s"
                                 % (name, fid, kind, family))
        if family == "freeze-node-profiles":
            # CT03 two-vendor story: the node-profile family must carry both
            # vendor labels so optional-capability/relationship validation is
            # exercised across two simulated vendors (matrix A/E, EX09/10/11).
            vendors = set()
            for fixture in fixtures:
                doc = fixture.get("doc")
                if isinstance(doc, dict) and doc.get("vendor_id"):
                    vendors.add(doc["vendor_id"])
            if vendors != set(VENDOR_LABELS):
                malformed.append(
                    "%s: node profiles must cover both vendor labels "
                    "(got %s)" % (name, sorted(vendors)))
        loaded.append((name, family, fixtures))
    if malformed:
        for message in malformed:
            print("MALFORMED: " + message)
        print("summary: pack malformed; %d problem(s)" % len(malformed))
        return 1
    total = valid_count = invalid_count = pass_count = fail_count = 0
    for filename, family, fixtures in loaded:
        for fixture in fixtures:
            total += 1
            fid = fixture.get("fixture_id", "<missing>")
            kind = fixture.get("kind", "?")
            expect = fixture.get("expect", "?")
            reason = fixture.get("reason", "")
            problems = check_fixture(fixture)
            if problems:
                fail_count += 1
                print("FAIL %-24s %-36s kind=%-16s expect=%s reason=%r"
                      % (filename, fid, kind, expect, reason))
                for problem in problems:
                    print("      - " + problem)
            else:
                pass_count += 1
                if expect == "valid":
                    valid_count += 1
                else:
                    invalid_count += 1
                print("PASS %-24s %-36s kind=%-16s expect=%s reason=%r"
                      % (filename, fid, kind, expect, reason))
    print("summary: %d fixtures checked; %d PASS, %d FAIL "
          "(valid=%d invalid=%d); files=%d"
          % (total, pass_count, fail_count, valid_count, invalid_count,
             len(loaded)))
    if fail_count or malformed:
        return 1
    if valid_count == 0 or invalid_count == 0:
        print("error: pack must contain both valid and invalid fixtures")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
