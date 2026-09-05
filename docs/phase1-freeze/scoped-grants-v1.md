# Scoped grants and receipts — v1 draft

Draft for Phase-1 freeze review — 2026-09-05 wave; not frozen, not implemented,
not operator-approved.

Status: consolidation draft. Canonical field drafts live in
[contracts-v0.1.md](../contracts-v0.1.md) §4 (`Principal`, `ScopedGrant`,
`ResourceLease`) and §7 (receipts). This document consolidates the principal/
grant contract and the receipts contract required by the grand-plan §5 freeze
gate, including the rules that worker credentials cannot mint grants and that
transport ACKs are never observed output.

## 1. Purpose

Scoped grants make "who may request what, on which object, until when, under
which revocation epoch" a verifiable, signed statement; receipts make
"delivered / executed / observed / cleaned up" separate, append-only facts.
Together they implement the freeze-gate rule that capability != authorization
!= ownership and the evidence rule that delivery and observation stay distinct.

## 2. Principals and issuers

```text
Principal {
  principal_id, issuer_id, authenticated_subject, credential_ref,
  delegated_by_principal_id?
}
ScopedGrant {
  grant_id, issuer_id, subject_principal_id, audience_enforcer_ids,
  parent_grant_id?, entity_id, capability_id, generation,
  operations: [query | capture | consume | raw_export | derived_export |
               render | relay | layout | contribute | execute | persist |
               control | stop],
  session_id?, action_digest?, consumer_principal_ids, destination_entity_ids,
  data_classes: [raw_audio | raw_video | derived_result | display_content],
  constraints: {max_duration_ms?, max_bytes?, retention_ms?,
                storage_resource_id?},
  not_before_ms, expires_at_ms, revocation_epoch, proof_ref
}
```

Rules:

- The issuer is the deployment-selected authenticated identity authority
  (NF-002 authority table); credentials and approval objects are not lease
  ownership. Issuer selection and revocation distribution are OPEN F10.
- `delegated_by_principal_id` / `parent_grant_id` express delegation; a child
  grant may only narrow scope and lifetime — never widen it.
- **Worker credentials cannot mint grants** and cannot append arbitrary
  journal records (grand-plan §5 Phase 5). A worker may present grants issued
  to its principal; it cannot create one for a wider scope. The concrete
  credential/issuer mechanics are OPEN F10 — this document states the
  invariant, not the key ceremony.
- A caller-supplied `approval` object is not grant verification.

## 3. What a grant does and does not cover

- Audience: `audience_enforcer_ids` list the enforcers that accept the grant
  (the send boundary, the node runtime, each data-plane enforcer).
- Object: `entity_id` + `capability_id` + `generation` pin the grant to one
  concrete resource incarnation.
- Operation: the `operations` list is the only authority the grant confers.
  Holding a display grant authorizes none of mic/camera/persistence/undeclared
  destination (CT05). `consume` does not imply `persist` or `raw_export`;
  `render` does not imply `control` (VNC input injection, EX12); `execute`
  does not imply sensor/output access; `derived_export` is distinct from
  `raw_export`; `layout` and `contribute` are separate from each other and
  from `render` (compositor arbitration, F04).
- Scope: `session_id?`/`action_digest?` optionally bind the grant to one
  session or action; `consumer_principal_ids`/`destination_entity_ids` list
  fan-out consumers and broadcast destinations; `data_classes` bound the data
  the grant touches.
- Constraints: `max_duration_ms`, `max_bytes`, `retention_ms`,
  `storage_resource_id` bound persistence/streaming work. Recording needs its
  own grant with limits and an independent stop watchdog (CT25/CT29).
- Placement scope (manifest locality) is a scheduling constraint; it cannot
  broaden grant rights.

Grant verification at the send/dispatch boundary checks: issuer, subject,
audience, resource object, operation, session/action binding, generation,
delegation narrowing, time (`not_before_ms`/`expires_at_ms`) and revocation
epoch; fail closed if the required authority cannot be verified (CT04).
Duplicate same-ID grant requests return recorded status; a changed grant
conflicts.

## 4. Revocation, expiry and lease generation

- Expiry is checked at admission and dispatch (`expires_at_ms`). A grant's
  expiry bounds when authority may be *used*; for persistence it is not a stop
  watchdog (recording stop is enforced independently).
- Revocation is epoch-based (`revocation_epoch`): the issuer increments the
  subject/object epoch; enforcers holding a lower epoch reject the grant under
  the access lock. Revocation applies locally even when the coordinating agent
  is absent (CT20).

> **CONFLICT/NEW vs contracts-v0.1.md §4:** v0.1 carries `revocation_epoch` on
> `ScopedGrant` but defines no revocation *record* or distribution mechanism.
> This draft proposes a NEW `GrantRevocation { grant_id, revocation_epoch,
> effective_at_ms, distribution: {pending | delivered | acked}, issuer_id }`
> record so enforcers can prove which epoch they enforce and receivers can
> bound revocation propagation (relevant to CT20/CT21 and F10). Integrator
> confirmation required; the distribution latency bound itself is OPEN F10.

- Grant vs lease: a valid grant authorizes a lease request; the lease adds the
  fenced hold (`authority_term`, `resource_epoch`, `token_ref`) against
  conflicts. Revoking the grant does not by itself prove the lease's physical
  stop — lease revocation and local stop enforcement follow
  compound-lease-v1.md §7. A lease is never a grant; a grant is never a lease.
- Stale generations: a grant pinned to a withdrawn/stale `generation` is
  refused; route reuse does not establish physical continuity (CT02/CT12).

## 5. Operation-to-right summary

| Operation | Authorizes | Never implies |
|---|---|---|
| `query` | read/observe non-exclusive state | capture, control, persist |
| `capture` | open a capture hold (source) | consuming/exporting elsewhere |
| `consume` | receive frames/stream | `persist`, `raw_export`, `derived_export`, broadcast |
| `raw_export` | send raw feed to a named stage | destination grants for receivers |
| `derived_export` | export derived (e.g., inference) results | raw feed export, persist |
| `render` | render to the named sink | input `control` (VNC), recording |
| `relay` | resource-owning forwarding hop | protocol conversion (bridge needed) |
| `layout` / `contribute` | compositor layout authority / region-layer contribution | each other's scope |
| `execute` | run the artifact on the named host | ambient I/O access |
| `persist` | write/finalize with limits + watchdog | continued capture, erasure |
| `control` / `stop` | device control / stop paths | observation claims |

## 6. Receipts contract

```text
Receipt { receipt_id, task_id, attempt_id?, action_id?, session_id?,
  destination_id?, binding_id?, entity_id, observed_generation,
  request_digest?, manifest_digest?, producer_entity_id, observed_at_ms,
  received_at_ms, evidence_ref?, kind: delivery | execution | observation |
  cleanup, payload: DeliveryReceipt | ExecutionReceipt | ObservationReceipt |
  CleanupReceipt }
```

Receipts are append-only facts produced by named entities. The four kinds are
never interchangeable:

1. **Delivery** (`DeliveryReceipt`: `not_sent | sent | transport_ack | reply |
   rejected | uncertain`) — proves a request left or reached a boundary. A
   `transport_ack` is never observed output (CT26).
2. **Execution** (`ExecutionReceipt`: `admitted | started | running |
   completed | failed | stopped | unknown`) — renderer/runtime completion is
   execution evidence, with output artifact refs; not on-glass proof unless a
   named observation mechanism proves the claim.
3. **Observation** (`ObservationReceipt`: `observed | not_observed | unknown`;
   claim e.g. `rendered_frame | displayed_content | capture_stopped |
   recording_active | recording_stopped | artifact_finalized`; `method`,
   `observer_principal_id`, `provenance_ref`, `content_digest?`, `frame_id?`,
   `confidence_profile_id?`) — the only kind that can certify an observed
   physical outcome. `not_observed` requires an observation with negative
   evidence; missing evidence is `unknown`. Independent camera evidence and
   screen capture have different provenance and limits. Which mechanisms may
   produce an accepted observation is OPEN F07.
4. **Cleanup** (`CleanupReceipt`: `stop_requested | stopped | released |
   quarantined | unknown`; term/epoch; `stopped_at_ms?`; `residual_effect:
   cleared | frozen_frame | unknown`) — establishes safe reuse of a released
   resource. Authority outcomes (`released/expired/revoked`) are not cleanup
   proof.

Truthful-state rules: a delivery ACK never upgrades itself to an observation;
per-sink outcomes cannot be copied from another sink or an aggregate reply;
unknown physical effect remains unknown and must be preserved — it is never
translated into success or failure. Duplicate same-ID requests return recorded
status; changed content conflicts (CT08). An action ledger loss/corruption
quarantines unresolved effects; an empty ledger cannot authorize blind replay
(CT28). Stop confirmation and finalized storage each require their own
observation claims (CT25/CT26).

> **CONFLICT/NEW vs contracts-v0.1.md §7:** no new receipt fields are proposed
> here. The consolidation adds the explicit mapping table (§6) and the rule
> that `cleanup` receipts are the only evidence that licenses resource reuse —
> consistent with v0.1 §4 text, marked as interpretation for confirmation.

## 7. Capability / authorization / ownership worked examples

- EX07: `mic-B` capture grant is held by one exclusive owner; `job-transcribe`
  and `job-meter` hold separate `consume` grants through fanout; a third
  consumer is denied; a `persist` request with only a `consume` grant is
  denied; a second B capture conflicts at the lease layer.
- EX08: `node-x` compute grant (`execute`) does not grant camera access; the
  camera `capture`+`consume` grant is separate; `raw_export` and `persist` are
  forbidden even though derived broadcast is authorized.
- EX12: a `render` grant cannot inject input (`control` forbidden).

## 8. Fixture mapping and freeze tests

Freeze tests whose assertions live in this contract: CT04, CT05, CT08, CT13,
CT20, CT21, CT23, CT25, CT26, CT28, CT29, CT30. Grant-related negatives across
EX01–EX12 (e.g., `missing-sink-grant`, `absent-bridge-grant`,
`record-with-consume-grant`, `render-grant-input-injection`) are asserted in
the fixture expectations.

## 9. CONFLICT/NEW summary for the integrator

- §4: proposed `GrantRevocation` record (NEW vs v0.1 §4, which has only
  `revocation_epoch`).
- §6: cleanup-receipt-only-licenses-reuse reading (interpretation of v0.1 §4).
- §2: worker-credential invariant restated from grand-plan §5 Phase 5 with no
  new field; mechanics remain OPEN F10.
