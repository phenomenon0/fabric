# Compound lease — v1 draft

Draft for Phase-1 freeze review — 2026-09-05 wave; not frozen, not implemented,
not operator-approved.

Status: consolidation draft. Canonical field drafts live in
[contracts-v0.1.md](../contracts-v0.1.md) §4 (`CompoundLease`, `ResourceLease`,
`LeaseState`); the ownership protocol is proposed in
[ownership-nf-002.md](../ownership-nf-002.md) §"Concrete ownership protocol
proposal". This document consolidates the compound-lease lifecycle the
grand-plan §5 freeze gate requires: acquisition before activation, unwind of
partial acquisition, fenced generations, expiry/renewal enforcement, revocation
semantics, and broadcast as one session with multiple destination bindings and
an explicit required/optional policy.

## 1. Purpose and position

A compound lease is the single binding set that lets one job hold every
resource its manifest declares — sources, consumers, sinks, relays,
compositors, compute reservation, persistence — under scoped grants, fenced
tokens, expiry and revocation. It exists so that a node-hosted job activates
only with its complete I/O set (journey 7), partial acquisition never starts a
job, and revocation stops bound resources locally even when the coordinating
agent is absent.

The invariant recap (contracts-v0.1.md §1/§4): capability discovery grants no
lease; a grant authorizes a request; a lease allocates an owned, fenced,
time-bounded hold on one concrete resource for one session. Delivery,
execution and observed output remain separate facts.

## 2. Structures (names kept from contracts-v0.1.md §4)

```text
CompoundLease {
  compound_lease_id, session_id, manifest_digest, coordinator_term, revision,
  required_binding_ids, optional_binding_ids, resource_leases: [ResourceLease],
  membership_policy: all_required | continue_authorized,
  activation_record_ref?, effective_expires_at_ms,
  state: acquiring | prepared | activating | active | stopping | released |
         failed | quarantined,
  terminal_reason?, cleanup_receipt_refs
}
ResourceLease {
  lease_id, compound_lease_id, binding_id, entity_id, capability_id,
  observed_generation, holder_principal_id, grant_ids,
  authority_term, resource_epoch, token_ref,
  allocation: {mode, conflict_group_ids, quota, region?, layer_id?,
               compositor_lease_id?},
  prepared_at_ms, expires_at_ms, renew_before_ms, max_stop_ms,
  enforcement_profile_id, state: LeaseState
}
LeaseState = prepared | active | stopping | released | expired | revoked |
             quarantined
```

`membership_policy` governs the optional set: `all_required` = all required
bindings must be valid for activation, and (once active) failure of a required
binding terminates the remaining set; `continue_authorized` = authorized
branches continue after an optional binding fails or is revoked. Required
bindings are always all-or-nothing for activation regardless of policy; the
policy decides what happens *after* activation when a binding stops.

## 3. Acquisition-before-activation lifecycle

From contracts-v0.1.md §4 "DRAFT lifecycle" and NF-002 protocol steps 1–5:

1. **Resolve** stable identities, current observations, compatibility and the
   complete immutable binding graph (manifest `bindings`), expanding shared
   physical conflict groups before acquiring anything.
2. **Validate** authenticated, narrowed grants for every binding and
   destination; match entity/capability/generation/operation/audience/expiry/
   revocation. Verify runtime locality independently of authority.
3. **Prepare** bounded resource leases in a stable resource order and persist
   them (`state: prepared`, `LeaseState.prepared`). Prepared holds allocate
   capacity but permit no capture, rendering, export or execution
   (contracts-v0.1.md §4).
4. **Acquire the complete required set before activation.** If any required
   binding fails, activate nothing and unwind the prepared set idempotently
   (`state: failed`; compound lease `failed`). Optional failed bindings are
   excluded and recorded, never activated implicitly.
5. **Activate** only when all required leases are valid: record a durable
   activation record naming the complete set; each enforcer rechecks the
   activation record plus its own fresh authority under the access lock
   immediately before enabling I/O. Activation-time failure fences newly
   enabled branches and compensates; this is not a claim of physically
   simultaneous distributed activation.

Deterministic resource order: `prepared_at_ms` plus
`(entity_id, capability_id, binding_id)` ordering per compound lease, so two
coordinator attempts acquire in the same order and cannot interleave
partially. A single logical resource authority serializes each conflict group
(NF-002); separate adapters must not allocate the same physical resource under
unrelated epochs.

> **CONFLICT/NEW vs contracts-v0.1.md §4:** v0.1 requires "stable resource
> order" but leaves the order undefined. This draft fixes it as above and is
> marked NEW for integrator confirmation.

## 4. Unwind of partial acquisition

- Failure during acquisition releases every confirmed prepared hold; release
  is idempotent (repeating the unwind is safe).
- If the outcome of a release is uncertain (crash, runtime loss, missing
  enforcement proof), the affected leases and the compound lease move to
  `quarantined`; quarantined capacity is not counted as free and no
  replacement admission uses it until reconciliation proves it released
  (CT10/CT11).
- Unwind order is the reverse of acquisition order; per-resource cleanup
  receipts (`cleanup_receipt_refs`) record each release.
- Partial binding never activates: there is no "mostly active" compound
  state — the state machine has no transition from `acquiring`/`prepared` to
  `active` unless the complete required set is valid.

## 5. Fenced generations

- Each `ResourceLease` carries `authority_term` (coordinator authority
  incarnation, monotonic) and `resource_epoch` (per-resource incarnation,
  monotonic, minted by the resource authority), plus a `token_ref` the
  enforcer can validate locally.
- Enforcers validate monotonic authority term / resource epoch / incarnation
  under the dispatch/access lock: a stale term/epoch/boot/source or a replayed
  lease is rejected (CT12). Old tokens cannot regain access after handoff.
- Reboot/restoration cannot renew old epochs; empty withdrawal of a roster
  removes availability atomically and a replacement generation rejects the old
  fence (CT02).
- The lease `allocation` mode must agree with the resource's declared
  `SharingDescriptor`: an exclusive-mode allocation conflicts with any other
  allocation in the same conflict group (whole-surface vs whole-surface,
  CT19); `partitioned`/`layer` allocations require a compositor/layout grant
  and bounded allocation.

## 6. Expiry and renewal enforcement

- Effective expiry is the minimum of all required grant/lease expiries
  (`effective_expires_at_ms`), checked against the manifest's `valid_until_ms`
  and `max_runtime_ms` (node-job-manifest-v1.md §8).
- Renewal is a new durable revision retaining identity and increasing
  authority only where needed (contracts-v0.1.md §4). A lost or partial
  renewal does not extend the old set; local enforcers stop at the old bound.
  Renewal never revives expired or revoked authority.
- Local enforcers implement monotonic deadlines conservatively for the granted
  wall-clock duration, with agreed clock uncertainty (value OPEN F08). If
  renewal cannot be confirmed before `renew_before_ms`, I/O stops within the
  declared bound and state becomes `stopping` → `released` or `quarantined`;
  agent/connection loss never prevents local stop (CT20/CT22).
- Numerical stop/revocation bounds (`max_stop_ms`, watchdog cadence, queue
  drain and residual-image policy) are OPEN F05/F08; no draft value is
  advertised as enforced.

## 7. Revocation semantics

Revocation acts at enforcers, bound to the grant's `revocation_epoch` and the
lease's term/epoch:

- **Source revocation stops every branch.** Revoking the source capture/export
  stops all dependent display/broadcast/sensor branches within the declared
  bound, including when the requesting/coordinating agent is absent (CT20;
  EX06 `source_revocation: stop-all-branches`).
- **Sink/consumer revocation stops that destination.** Revoking one sink stops
  that destination's ingress and output allocation; it grants no right to
  continue that branch under a new route (CT21; EX06 `ipad_revocation:
  stop-ipad-continue-tv`).
- **Relay revocation stops its dependent subtree.** Loss of a shared relay
  must not interrupt unrelated sessions; only the dependent subtree stops.
- **Membership policy decides the rest.** After a sink/consumer stops, whether
  remaining authorized branches continue is the session's declared policy:
  `continue_authorized` keeps them (EX06); `all_required` terminates the
  remaining set when a required binding fails (EX06 variant; F06 defaults).
- **Persistence revocation** stops writes/finalization according to the
  storage contract; it does not imply a continued capture grant and does not
  erase old artifacts, which retain their explicit retention policy (CT29).
- Revoking an optional binding excludes it and records it; it never activates
  implicitly and never becomes a required branch.
- `released | expired | revoked` are authority outcomes only — they are not
  proof the physical resource stopped. Stop and cleanup receipts establish
  safe reuse; uncertain stop, runtime loss, stale generation or missing
  enforcement proof quarantines the allocation until reconciliation (do not
  count it as free) (CT22/CT27).

## 8. Broadcast as one session with multiple destination bindings

Broadcast is the same `DisplaySession`/derived-result session carrying several
destination bindings, each with its own authority, allocation, lease and
receipts (contracts-v0.1.md §6 `DisplaySession.sinks[]`; grand-plan operator
addition). Rules:

- Each destination (`sink_binding_id`, `required: bool`, per-sink receipt
  refs) is bound and granted independently; the source's broadcast capability
  (`BroadcastCapability.max_destinations`) bounds fan-out (EX08 max 2).
- Required/optional membership is declared per session:
  `membership_policy: all_required | continue_authorized` plus per-sink
  `required` flags. All-or-nothing vs best-effort membership is explicit —
  never inferred.
- A revoked sink must stop receiving; whether other authorized branches
  continue is the declared policy (EX06).
- Per-sink failure is contained: one failed or slow broadcast destination
  neither leaks its holds nor invents observations for other sinks (CT23).
  Slow-consumer policy is explicit and bounded per consumer; one stalled
  branch cannot silently exhaust other branches' memory allocation.
- Transport acknowledgment and observed sink output remain distinct, with
  observation provenance and unknown outcomes preserved (scoped-grants-v1.md
  §6). Per-sink outcomes cannot be copied from another sink or an aggregate
  reply (CT26).
- Destination rejoin after revocation requires an explicitly new validated
  session/binding — never silent rejoin under the old route (EX06 negative
  `revoked-ipad-route-rejoin`).

## 9. State machines

CompoundLease: `acquiring → prepared → activating → active → stopping →
released`; failure paths to `failed`; uncertainty to `quarantined`;
`terminal_reason` records why. ResourceLease: `prepared → active → stopping →
released | expired | revoked`, with `quarantined` from uncertain stop/release.

- `stopping` requires every bound enforcer to have confirmed stop or recorded
  uncertainty; the compound lease leaves `stopping` only when all resource
  leases are `released` (with receipts) or the remainder is quarantined with
  cleanup receipts recorded.
- Activation races may require compensation (fencing newly enabled branches);
  physically simultaneous distributed activation is not claimed
  (contracts-v0.1.md §4).
- A compatibility renderer with no epoch/stop enforcement cannot advertise a
  new fenced session; ownership transfer requires verified quiescence (CT27,
  NF-002 transition).

## 10. Fixture mapping

| Fixture | Compound-lease aspect |
|---|---|
| EX06 | continue_authorized multi-sink broadcast; source revocation stops both; iPad revocation stops iPad only; all_required variant stops remaining branches after required sink failure; partial required acquisition negative |
| EX08 | source-host job: camera + compute + local render + two broadcast sinks in one lease; partial-camera-lease and inference-crash-reuse negatives |
| EX01/EX04 | bridge/relay hops are resource-owning members of the lease |
| EX10 | gateway-served mic lease survives route change; local enforcement on wrong host rejected |

Freeze tests whose assertions live in this contract: CT10, CT11, CT12, CT19,
CT20, CT21, CT22, CT23, CT26, CT27, CT29.

## 11. CONFLICT/NEW summary for the integrator

- §3: deterministic acquisition order definition (NEW vs v0.1 §4 "stable
  resource order").
- §3/§9: explicit statement that no transition to `active` exists without the
  complete required set (interpretation of the v0.1 state list; no new state
  values proposed).
- §8: per-sink `required` flag is a `DisplaySession.sinks[]` field already
  present in v0.1 §6; its use with `membership_policy` is consolidated here
  without new fields.
