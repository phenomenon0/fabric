# Phase-1 freeze pack — reason_code → CT/F-gate mapping

Date: 2026-09-05 (wave-3/Phase-6 camera+stream session scenarios added). Scope:
executable acceptance fixture pack under
`docs/fixtures/phase1-freeze/` and its checker
`scripts/phase1_freeze_fixture_check.py`. This file maps **every `reason_code`
used by an `expect: invalid` fixture in the pack** (50 codes as of wave-3) to
the freeze-test obligations (CT01–CT30, contracts-v0.1.md §10) and open gates
(F01–F10, contracts-v0.1.md §10; matrix [freeze-compliance-matrix.md]
(../../phase1-freeze/freeze-compliance-matrix.md) §I) it exercises.

Reference: CT obligation summaries are taken from contracts-v0.1.md §10 and
freeze-compliance-matrix.md §I; gap context from matrix §J and the FND
adjudication record (adjudication-record.md).

Reading rules:
- **direct** = the fixture's failing invariant *is* the invariant named by the
  CT row (the reason code is an executable slice of that acceptance test).
- **supports** = the fixture exercises an input/precondition or a DECIDED
  invariant that feeds the CT row without executing its full obligation.
- Every CT remains a **PENDING acceptance obligation** until execution results
  are linked from the phase report. Passing this pack's checker is *not* a
  freeze pass (contracts-v0.1.md §10; matrix "How to read this matrix").
- Only codes actually used by the pack are tabulated; codes the checker
  validates but no fixture currently raises are listed in the appendix.

## F-gate quick reference (contracts-v0.1.md §10)

| Gate | Subject |
|---|---|
| F01 | Wire schemas, version negotiation, unknown-field policy, envelope limits |
| F02 | Measured per-endpoint protocol/version/codec/QoS/OS-consent support |
| F03 | Installed/implementable authorized bridge availability |
| F04 | Compositor arbitration (region/layer conflict, layout vs contribution) |
| F05 | Revocation/stop bounds, watchdog, partition expiry, residual policy |
| F06 | Broadcast required/optional membership defaults and failure policy |
| F07 | Sink-observation mechanism, claim strength, provenance, unknown outcomes |
| F08 | Workload/clock/retention limits fixed before acceptance runs |
| F09 | Digest compatibility rollout (fabric-json-v1 vs legacy envelope) |
| F10 | Enforcement: issuer/revocation distribution, durable fences, I/O sandbox, legacy quiescence |

## Mapping

| reason_code (fixtures exercising it) | CT obligation | Linkage |
|---|---|---|
| `wrong-schema-version` (cap-invalid-wrong-schema-version) | CT01 | direct: wrong schema version rejected before effects; supports F01 (version negotiation OPEN) |
| `wrong-type-version` (cap-invalid-wrong-type-version) | CT01 | direct: unsupported capability payload version rejected |
| `unknown-field` (cap-invalid-unsupported-required-field) | CT01 | direct: unsupported required field / unknown discriminator rejected; supports F01 (unknown-field policy OPEN) |
| `invalid-field` (cap-invalid-bare-string-qos) | CT17 | supports: structured-field typing (QoS object form, taxonomy §12) feeds compatible-route acceptance; supports F02/F05 (measured QoS and stop-bound fields remain OPEN) |
| `capability-claims-authorization` (cap-invalid-claims-authorization) | CT05 | direct: descriptor presence grants no access; a camera descriptor may not list consumers; DECIDED capability != authorization != ownership |
| `capability-claims-ownership` (cap-invalid-claims-ownership) | CT05 | supports CT05: descriptor presence is not an ownership claim (NF-002); direct DECIDED invariant |
| `layout-authority-without-grant` (cap-invalid-compositor-claims-layout-authority) | CT19 | direct-ish: compositor role without a layout grant (partitioned/layer contribution requires compositor + layout grant); supports F04 (matrix §J J15); resolves matrix §J J3 relay/compositor fixture gap |
| `unsupported-sharing-mode` (cap-invalid-unsupported-sharing-mode) | CT01 | supports: sharing-mode vocabulary admission (TX §11); supports CT13/CT16/CT19 sharing-mode discipline |
| `stale-generation` (cap-invalid-stale-generation) | CT02, CT12 | direct: observed generation behind the authority-reported incarnation is rejected |
| `role-direction-inconsistent` (cap-invalid-role-direction-vnc-server-as-sink, cap-invalid-role-direction-airplay-sender-as-receiver, cap-invalid-role-direction-vnc-server-as-receiver) | CT17 | direct: transport entries are one directed role; vnc-server/sink and airplay sender/receiver direction mismatches rejected; supports CT01 vocabulary |
| `time-slice-without-enforcement` (cap-invalid-time-slice-without-enforcement) | CT16 | direct: time-sliced admission only for an advertised enforcing runtime |
| `undeclared-io-binding` (job-invalid-undeclared-io) | CT15 | direct: undeclared I/O rejected before launch |
| `wrong-node-execution` (job-invalid-wrong-node-execution) | CT14 | direct: hard source-host locality cannot be moved to remote capacity |
| `stale-epoch-lease-token` (job-invalid-stale-epoch-lease-token) | CT12 | direct: stale authority term/epoch rejected under the fence |
| `insufficient-grant` (job-invalid-insufficient-grant) | CT04, CT05 | direct: required operation not covered by any grant at the send boundary |
| `missing-execution-artifact` (job-invalid-missing-execution-artifact) | CT15 | direct: no launchable artifact rejects before launch |
| `changed-digest` (job-invalid-changed-artifact-digest, act-invalid-changed-digest-conflict) | CT08 | direct: changed content under a stable identity fails digest/conflicts; manifest artifact slice additionally supports CT30 (revalidate before resume) |
| `unknown-resource-generation` (job-invalid-binding-unknown-generation) | CT02, CT12 | direct: binding references a generation the registry no longer reports |
| `stale-source-generation` (ds-invalid-stale-source-generation) | CT02, CT18 | direct: full-display capture entity generation revalidated before start |
| `stale-window-generation` (ds-invalid-reused-window-generation) | CT18 | direct: window-ID reuse with an old window generation rejected |
| `whole-screen-fallback` (ds-invalid-whole-screen-fallback) | CT18 | direct: unauthorized whole-screen replacement of a window capture rejected |
| `region-invalid` (ds-invalid-region-out-of-bounds) | CT18 | direct: region must be positive-sized and inside the declared coordinate space |
| `persist-without-storage-binding` (ss-invalid-persist-without-storage-binding) | CT25 | direct: persistence requires its own storage binding (limits/watchdog slice) |
| `wrong-endpoint-method` (act-invalid-wrong-endpoint-method) | CT08, CT04 | direct: dispatch to an endpoint/method outside the authorized set rejected |
| `worker-minted-grant` (grant-invalid-worker-minted) | CT04 | supports: workers cannot mint grants (matrix §D invariant; mechanics OPEN F10, matrix §J J14) |
| `grant-exceeds-parent-scope` (grant-invalid-exceeds-parent-scope) | CT04 | direct: delegation may only narrow scope and lifetime |
| `audience-mismatch` (grant-invalid-audience-mismatch) | CT04 | direct: grant audience checked at dispatch |
| `operation-not-granted` (grant-invalid-operation-not-granted) | CT04, CT05 | direct: operation outside the granted operation set |
| `grant-expired` (grant-invalid-expired) | CT04 | direct: expired grant fails admission |
| `grant-revoked` (grant-invalid-revoked) | CT04 | direct: revoked grant fails admission while timestamps are still valid; supports CT20/CT21 (revocation outcome enforced at access) |
| `grant-object-mismatch` (grant-invalid-object-mismatch) | CT05 | direct: a mic grant cannot authorize a camera object |
| `destination-not-authorized` (grant-invalid-destination-not-authorized) | CT05, CT23 | direct: per-destination authority required for broadcast; no undeclared destination |
| `transport-ack-claims-observation` (rc-invalid-transport-ack-as-observation) | CT26 | direct: a transport ACK is never an observation method |
| `observation-without-provenance` (rc-invalid-observation-without-provenance) | CT26 | direct: an observed claim requires named observation provenance; supports F07 (mechanism catalog OPEN) |
| `activation-before-full-acquisition` (cl-invalid-activation-before-acquisition) | CT10 | direct: no activation until the full required binding set is prepared |
| `continuation-after-revocation` (cl-invalid-continuation-after-revocation) | CT21 | direct: a revoked destination cannot resume without a new grant; supports CT23 (membership policy) |
| `profile-kind-capability-mismatch` (fp-invalid-compute-only-with-display, fp-invalid-io-only-with-compute) | CT03 | direct: optional-capability validation for compute-only/io-only/mixed profiles; supports CT14/CT15 (unsupported bindings fail without vendor rules) |
| `measured-claim` (fp-invalid-measured-claim) | CT17 | supports: mock-only evidence discipline (measured:false); supports F02 (only measured profiles may claim support) |
| `protocol-mismatch` (rt-invalid-ex05-protocol-mismatch) | CT17 | direct: protocol mismatch rejected with no assumed conversion |
| `protocol-version-mismatch` (rt-invalid-airplay-version-mismatch) | CT17 | direct: bridge-free segments must negotiate a common protocol version (FND-08 protocol_versions audit); supports F02/F09 (version negotiation semantics OPEN) |
| `protocol-conversion-without-bridge` (rt-invalid-conversion-without-bridge) | CT17 | direct: conversion requires an advertised, authorized bridge; supports F03 |
| `absent-capture-consent` (rt-invalid-ex01-absent-capture-consent) | CT17 | direct: missing OS capture consent denies start with no fallback; supports F02 (consent APIs OPEN) |
| `wrong-node-execution` — locality-vs-remote-capacity variant (job-invalid-ct14-remote-capacity-locality) | CT14 | direct: the remote candidate ADVERTISES runtime + capacity (accelerator_bytes/concurrent_jobs), so the rejection is purely the hard source_host locality, not missing capacity (FND-03 previously unencodable case) |

## Wave-2 additions (FND-03 scenario wave, 2026-09-05)

| reason_code (fixtures exercising it) | CT obligation | Linkage |
|---|---|---|
| `resume-after-partition-without-grant` (cl-invalid-ct22-resume-without-regrant) | CT22 | direct: after expiry-during-partition local stop, no output resumes on reconnect without a new grant; supports F05 (stop bound `max_stop_ms <= 5000`, operator decision D8 / deployment-limits.md) and CT20/CT21 fencing |
| `second-owner-during-active-lease` (cl-invalid-ct19-second-owner-during-lease) | CT19 | direct: whole-surface-exclusive default (operator decision D5) refuses a second owner while the first owner's lease is active; supports F04 (compositor arbitration outside scope of this default) |

Wave-2 valid scenario fixtures (no reason code) add positive coverage:

| Valid fixture | CT obligations exercised |
|---|---|
| cl-valid-ct22-expiry-during-partition | CT22: expiry during partition stops locally within the declared D8 bound (state_after metadata `stop_elapsed_ms: 4800 <= 5000`, `buffered_media: accounted-cleared`); agent-absent local enforcement |
| cl-valid-ct19-sequential-owner | CT19: second owner acquired only after the peer owner's exclusive lease is released (D5 sequential path) |
| cl-valid-ct11-activation-crash-reconcile, cl-valid-ct11-renewal-crash-partial | CT11: crash before activation completes fences prepared holds and reconciles to released (no duplicate activation, no leak); partial renewal stops at the old bound, never extends effective expiry |
| fp-valid-cross-vendor-relations | CT03: relationship graph passes across vendor labels (vendor-A entity hosted/attached to vendor-B objects); family-level check requires both `mock-vendor-A` and `mock-vendor-B` labels |
| job-invalid-ct14-remote-capacity-locality (invalid) | CT14 negative as mapped above |

## Wave-3 additions (Phase-6 camera/stream session scenarios, 2026-09-05)

| reason_code (fixtures exercising it) | CT obligation | Linkage |
|---|---|---|
| `persist-without-grant` (ss-invalid-record-without-persist-grant) | CT25 | direct: recording requested without a persist grant; opening/viewing/inference never records (grand-plan Phase 6; contracts-v0.1 §6) |
| `expiry-as-stop-timer` (ss-invalid-command-expiry-as-stop-timer) | CT25 | direct: command expiry limits when recording may START and is never a stop timer |
| `pooled-lane-stream` (ss-invalid-stream-on-pooled-lane) | CT24 | direct: media streams require a dedicated session/data-plane transport, never pooled request/reply lanes (contracts-v0.1 §6) |
| `consumer-failure-unsafe` (ss-invalid-consumer-failure-unsafe) | CT24, CT23 | direct: consumer failure must release holds and invent no observation; supports F07 (observation claims) |
| `stale-source-generation` stream variant (ss-invalid-source-generation-replaced) | CT24, CT02 | direct: source generation replaced mid-stream invalidates the session (see display-session row for the shared code) |
| `inference-implies-export` (ss-invalid-inference-implies-export) | CT05, CT25 | direct: a local inference grant alone implies no raw-feed export/broadcast/storage; those are separate graph edges and grants |
| `missing-finalized-artifact-evidence` (ss-invalid-recording-no-finalized-evidence) | CT25 | direct: a stopped recording without finalized-artifact evidence stays unproven; supports F07 (finalization evidence) |

Wave-3 valid session fixtures (no reason code):

| Valid fixture | CT obligations exercised |
|---|---|
| ss-valid-camera-view-no-record | CT25: open/view without recording |
| ss-valid-camera-bounded-recording | CT25/F05: bounded recording with duration+storage limits, enforcer-owned stop watchdog independent of the requester, start-only command expiry, finalized artifact + delete-after-finalize |
| ss-valid-camera-dedicated-backpressure, ss-valid-camera-slow-consumer-bounded | CT24/CT23/F07: dedicated lane, bounded buffers/backpressure, bounded slow consumer with truthful failure cleanup |
| ss-valid-inference-on-source-node | CT25/journey 7A seed: camera feed consumed by an on-node inference job bound to the source node/generation with its compute reservation |
| rc-valid-cleanup-unknown-camera-unplug, rc-valid-cleanup-stopped-camera-close | CT24/CT26: unplug mid-view preserves unknown cleanup outcome; session close yields a truthful cleanup receipt |

## Valid-fixture coverage (no reason code; scenario classes exercised)

Valid transcripts/objects exercise CT obligations the invalid codes alone do
not demonstrate:

| Valid fixture family | CT obligations exercised |
|---|---|
| cl-valid-* compound transcripts (acquire→activate→release, partial-acquisition-unwind, sink-failure-all-required, sink-revocation-continue, source-revocation, expiry-mid-session, renewal-failure, ct22-expiry-during-partition, ct19-sequential-owner, ct11-activation-crash-reconcile, ct11-renewal-crash-partial) | CT10/CT11/CT19/CT20/CT21/CT22/CT23 (with required/optional membership, all-required positive case — matrix §J J2, whole-surface-exclusive D5 path, partition local-stop and crash-reconcile paths) |
| rt-valid-* EX01–EX06/EX12 routes incl. multi-sink broadcast with one revoked destination and version-pair negotiation | CT17/CT20/CT21/CT23/CT26 |
| cap-valid-* relay and compositor role descriptors | CT19 input (compositor role expressible; layout grant still separate — matrix §J J3) |
| rc-valid-* delivery/execution/observation(observed+unknown)/cleanup receipts | CT26/CT24 (unknown outcomes preserved; cleanup receipts) |
| job-valid-* manifests (headless compute; source-local inference) | CT14/CT15/CT09 (digest-bound artifact) |
| fp-valid-* node profiles (compute-only A, io-only B, mixed A, cross-vendor relations) | CT03 (optional-capability + relationship validation across two simulated vendors) |

## Notes and deliberate scope statements

- **Relationship / registry evidence linkage**: generation evidence semantics in
  this pack are modeled as generation tokens
  (`observed_generation`/`recheck_generation`/`known_generations`/
  `resource_generations`) and compared mechanically by the checker (CT02/CT12/
  CT18 slices). Concrete `evidence_ref` schemas on relationships and
  registry-to-gateway route/generation binding are deliberately **out of this
  pack's vocabulary scope** — they belong to the wire-schema gate F01 and the
  enforcement/registry gate F10 (matrix §J J12/J17). See the checker header
  comment, which states the same.
- **Mock-only discipline**: every fixture is `mock: true`; node profiles and
  transport routes carry `measured: false`; QoS objects carry `measured: false`.
  `measured-claim` proves the checker rejects measured claims. Nothing here
  claims installed protocol, bridge, compositor or bounded-stop support (F02/
  F03/F04/F05 remain OPEN-NEEDS-MEASUREMENT / NEEDS-OPERATOR).

## Appendix — codes validated by the checker but not currently raised by a fixture

`activation-after-acquisition-failure`, `action-expired`, `broadcast-invalid-policy`,
`capability-claims-lease`, `claim-on-non-observation`, `digest-body-mismatch`,
`duplicate-sink-entity`, `grant-not-yet-valid`, `illegal-transition`,
`invalid-claim-token`, `invalid-overflow-token`, `invalid-status-token`,
`manifest-graph-cycle`, `missing-field`, `missing-graph-node`,
`not-observed-without-negative-evidence`, `persist-without-limits`,
`receipt-time-inversion`, `runtime-not-advertised`, `state-assertion-mismatch`,
`terminal-mismatch`, `type-mismatch`, `unknown-consumer-purpose`,
`unknown-revoked-destination`, `unexpected-reason-code`, `unknown-reason-code`,
`watchdog-not-independent` (wave-3: the independence rule is exercised by the
valid `ss-valid-camera-bounded-recording` fixture; no invalid fixture raises
this code yet).

These keep the validator total even when no pack fixture needs them; each maps
to the same CT rows as its sibling above (e.g., `manifest-graph-cycle` →
CT15, `persist-without-limits` → CT25, `invalid-overflow-token`/`invalid-status-token`
→ CT24/CT26).

Honesty notes after the wave-2 additions:
- The two codes added for this wave (`resume-after-partition-without-grant`,
  `second-owner-during-active-lease`) are raised by fixtures and appear in the
  mapping table above; they are not part of this appendix.
- `activation-after-acquisition-failure` remains appendix-listed but is
  **unreachable by construction** in the compound automaton: a required
  `acquire-conflict` keeps the compound in `acquiring`, so no
  prepared-with-failure state exists for `activate` to observe. The code and
  its scenario token are kept as defensive guards for future transcript
  variants (e.g., a multi-enforcer partial-activation model).
- `cl-invalid-activation-before-acquisition` (CT10) and
  `cl-invalid-continuation-after-revocation` (CT21) remain the exercised
  invalid-transcript paths; `illegal-transition`/`terminal-mismatch`/
  `state-assertion-mismatch` stay available for authoring errors and future
  negative transcripts.
