# Decision briefs — OPEN gates F01–F10

> **Post-approval (2026-09-05):** operator decisions D1–D9/D12 are recorded in
> [operator-decisions-2026-09-05.md](operator-decisions-2026-09-05.md). The
> verdicts below are the pre-decision analysis; approved rows are frozen as
> stated in the decision record, and the residuals listed there remain OPEN
> (F02/F03 measurement, F05/F08 value validation, F07 whitelist, F10
> mechanics).

Draft for Phase-1 freeze review — 2026-09-05 wave; not frozen, not implemented,
not operator-approved.

Status: for each OPEN gate F01–F10 (contracts-v0.1.md §10) this brief gives
the definition, what must be true before freeze, concrete options, a
recommendation and a verdict. Verdict vocabulary:

- **CAN-FREEZE-NOW (schema-only decision):** the contract text/fields/fixtures
  can be finalized and agreed in this wave; no new measurement or operator
  policy choice is required. Integration review may still be needed.
- **NEEDS-OPERATOR-DECISION:** a policy value, default or scope choice only the
  operator can make (workload-derived numbers, membership defaults, rollout
  sequencing, issuer selection). The schema subset may be freezable; the gate
  itself is not closed by schema alone.
- **NEEDS-MEASUREMENT:** requires physical/OS/hardware evidence that this wave
  is not authorized to gather (no live probing). The measurement is named and
  the reason it gates freeze is stated. A measured-support question is never
  resolved with an assumption.

Each verdict notes which part, if any, can freeze now so the integrator can
maximize what the freeze gate actually covers.

---

## F01 — Wire schemas and versions

**Definition.** Adopt machine-readable schemas for the draft structures,
envelope limits (size/depth), unknown-field policy, version negotiation and
evolution tests across Fabric/agentd/fleet. contracts-v0.1.md §1 states the
semantic policy (unknown major and security-affecting unknown fields fail
admission; extensions negotiated and namespaced) but no schema language or
negotiation protocol is adopted; capability-taxonomy-v1.md §2.2 proposes
MAJOR.MINOR semantics and a type-schema catalog.

**What must be true before freeze.** One schema language (or an explicit
conversion plan); a negotiation rule (who offers/accepts versions); the
unknown-field and envelope policies encoded in fixtures; cross-language
admission vectors for wrong-version/unknown-field cases (CT01).

**Options.**
1. Adopt typed JSON Schemas over the v0.1 field drafts as `fabric.contracts/v0.1`
   machine-readable schemas, with a version-negotiation header and the §2.2
   MAJOR.MINOR rule. Lowest-friction path from the current drafts.
2. Adopt protobuf wire schemas and translate drafts; stronger wire discipline,
   higher translation cost, and no current proto draft exists beyond v0.1 text.
3. Freeze only a version-negotiation contract now (namespaced extensions,
   unknown-field rejection, digest envelope) and defer the schema *language*
   choice to implementation.

**Recommendation.** Option 1: schema-only, no measurement involved; it reuses
the draft fields, feeds CT01 directly and keeps a single source of truth in
contracts-v0.1.md until the schema becomes the record.

**Verdict: CAN-FREEZE-NOW (schema-only decision).** Requires Fabric/agentd/
fleet integration review sign-off but no operator policy choice and no
measurement.

---

## F02 — Endpoint protocol support and OS consent

**Definition.** Exact AirPlay/Cast/Miracast/VNC/capture protocol versions,
codecs, OS capture-consent interfaces, support evidence and measured QoS per
endpoint (adapter owners + operator hardware window). The taxonomy models
these as protocol-role transport entries with consent-requirement refs and QoS
profiles, but no installed support exists in the draft.

**What must be true before freeze.** *For contract purposes:* the schema can
represent "supported with evidence" and reject anything else — that part is
already drafted. *For the freeze gate to close:* per-endpoint evidence of
installed protocol/version/codec support and OS consent APIs, plus measured
QoS (start/latency/stop bounds, jitter, sustained rate), for each endpoint the
release intends to advertise (EX02–EX06/EX12 endpoints).

**Options.**
1. Freeze the taxonomy/evidence rules now; keep all real endpoints
   unadvertised until per-endpoint measurement in the operator hardware window.
2. Pre-approve a probe list (which hosts, protocols, consent dialogs, capture
   permissions) so measurement is ready the moment the window opens.
3. Attempt to infer support from device/vendor labels — rejected; v0.1 §9 and
   NF-002 classify label-inferred protocol support as an unverified
   assumption.

**Recommendation.** Option 1 + Option 2: schema and refusal rules freeze now;
the measured-support claims freeze only after the named measurements exist.

**Verdict: NEEDS-MEASUREMENT.** Measurement gating freeze: whether each
endpoint can actually send/receive the advertised protocol with the declared
consent interface and QoS cannot be established from mocks or labels. This
wave performs no live probing; the fixture labels `mock` must keep their
`mock` scope. Do not resolve this with an assumption.

---

## F03 — Bridge availability

**Definition.** Installed or implementable authorized conversion profiles
(input/output protocols, formats, latency, enforcement) for routes that need
conversion (EX01 `mock-wayland-to-cast`, EX04 `mock-cast-to-airplay`, EX08
derived-result route). The contract rule — conversion requires an advertised,
authorized bridge profile; no bridge is inferred from discovery; a `relay`
role never converts — is already drafted.

**What must be true before freeze.** The refusal rule (absent bridge → no
start) is testable with mocks now (CT17). Freeze additionally needs: which
conversion profiles the release will actually ship or implement (a scoping
choice), and evidence each shipped profile converts the declared formats
within declared latency with enforcement intact (a measurement).

**Options.**
1. Freeze the no-implicit-conversion rule now; list bridge profiles as
   implementation backlog with mock expressibility fixtures only.
2. Operator selects a minimal real bridge set for the release (e.g.,
   wayland-capture-export → one sink protocol) and schedules its measurement.
3. Advertise generic "relay = conversion" — rejected.

**Recommendation.** Option 1 now, Option 2 as the operator-scoped follow-on.

**Verdict: NEEDS-MEASUREMENT (with an operator scoping choice).** Whether a
real authorized conversion exists, converts the formats and enforces the
stop/revocation bound is a measured-support question this wave cannot answer.
The schema subset is freezable; the availability gate is not.

---

## F04 — Compositor arbitration

**Definition.** Rules for whole-surface vs region vs layer allocation on one
display: conflict handling, separation of layout ownership from layer/region
contribution, occlusion and input routing on shared surfaces, and generation
semantics (CT19). Drafted so far: `DisplayAllocationCapability` modes,
`layout_authority_id`, `compositor_capability_ref`, `partitioned` sharing mode
and the requirement that region/layer sharing needs an enforceable compositor
allocation.

**What must be true before freeze.** Agreed arbitration semantics for the
allocation modes the release supports (at minimum: whole-surface is exclusive
within its conflict group; region/layer require compositor + layout grant and
bounded allocation) and a default policy when no compositor profile is
advertised.

**Options.**
1. Freeze the conservative default: without an advertised, authorized
   compositor profile, a display is whole-surface exclusive only; region/layer
   and partitioned modes require a compositor allocation contract. Safe and
   schema-only.
2. Define full region/layer arbitration semantics now (z-order/occlusion,
   input routing on shared surfaces, layout vs contribution authority
   boundaries) before any compositor profile exists — risk of speculative
   policy.
3. Leave arbitration entirely to per-profile negotiation — under-specified for
   a freeze.

**Recommendation.** Option 1 for the freeze, with Option 2 deferred until the
first real compositor-capable endpoint is scoped (operator renderer review).

**Verdict: NEEDS-OPERATOR-DECISION.** The schema and the conservative default
can freeze now, but the scope of region/layer sharing in this release and the
layout-vs-contribution/occlusion defaults are workflow choices for the operator
(renderer/ownership review), not schema derivable. No measurement until a real
compositor profile exists.

---

## F05 — Revocation and stop bounds

**Definition.** Numerical end-to-end revocation/stop deadline, local watchdog
behavior, partition expiry, queue-drain and residual-image (cleared vs frozen
frame) policy, and the physical-evidence method that proves a stop (CT20/CT22/
CT27). Schema fields exist (`max_stop_ms`, `renew_before_ms`,
`CleanupReceipt.residual_effect`); no values are chosen.

**What must be true before freeze.** An operator-accepted deadline model
(which bound applies at which enforcer, watchdog cadence, drain semantics,
residual policy) and a chosen value set, derived from intended workloads and
available hardware — not chosen after seeing a failure (grand-plan §5 Exit).
After values are chosen, enforcement of those values on real endpoints must be
measured before they are advertised.

**Options.**
1. Choose conservative default bounds now from workload documents (e.g., a
   stop bound per resource class) and record them as deployment limits (ties
   into F08); measure enforcement later.
2. Freeze the schema + "local stop required; uncertain stop quarantines"
   invariant now and leave every numeric value OPEN until the operator sets
   workload-derived limits.
3. Advertise legacy TTLs (e.g., the 60 s fleethub TTL) as stop guarantees —
   rejected; NF-002 classifies that as a compatibility policy, not a stop
   bound.

**Recommendation.** Option 2 for the contract freeze (schema + invariant), with
Option 1 as the operator's immediate workload-limits decision (F08).

**Verdict: NEEDS-OPERATOR-DECISION.** The numeric bounds are operator/
workload-derived policy. Enforcement of any chosen bound on hardware is
NEEDS-MEASUREMENT before advertisement; neither is resolvable by schema in
this wave.

---

## F06 — Broadcast failure policy

**Definition.** Defaults for required/optional destination membership:
`all_required` vs `continue_authorized` as session policy, source-wide vs
subtree failure behavior, slow-consumer limits and branch rejoin rules
(EX06, CT23). The schema makes membership explicit per session and per sink;
the default and the operational semantics are open.

**What must be true before freeze.** An operator-chosen default per session
class (broadcast vs point-to-point; live result vs best-effort fan-out), the
containment rule for slow/failed destinations, and the rejoin rule (new
validated binding only — already drafted).

**Options.**
1. Default to `continue_authorized` for broadcast sessions with required sinks
   only where the workflow demands all-or-nothing; make per-session override
   explicit.
2. Default to `all_required` for every session (fail-stop on any sink loss).
3. No default; every session must declare policy and unset is rejected — safest
   but operationally heavier.

**Recommendation.** Option 3 for the freeze (explicit declaration required,
which matches v0.1's "declared session policy") plus operator-chosen defaults
for the release's session classes (Option 1 semantics).

**Verdict: NEEDS-OPERATOR-DECISION.** The rule "membership must be explicit
and per-session" can freeze now; the release's default policies for real
broadcast workflows are an operator workflow decision (F06 reviewer:
operator workflow).

---

## F07 — Sink observation

**Definition.** Supported mechanisms by which a sink's displayed/rendered
output can be observed, their provenance/claim strength, correlation/freshness
requirements, and preservation of unknown outcomes per sink (CT26). Schema:
`ObservationReceipt` (claims, `method`, `provenance_ref`, confidence profile)
already models the result; which mechanisms may certify `observed` is open.

**What must be true before freeze.** Agreement on which mechanism classes are
acceptable evidence for which claims (e.g., named screen-capture observer with
provenance vs renderer self-report as execution evidence only vs independent
camera observation) and that missing evidence stays `unknown`. Reliability
numbers (correlation, freshness, per-version limits) for the accepted
mechanism come later from measurement; the *evidence policy* can be agreed
now.

**Options.**
1. Freeze the evidence policy now: renderer/runtime completion = execution
   evidence; `observed` requires a named observation mechanism with
   provenance; absent mechanism = `unknown`. Choose the release's acceptance
   mechanism later with the observation owner.
2. Choose the release's concrete on-glass observation mechanism now (e.g.,
   sink-side capture) and require its measurement before any `observed` claim.
3. Treat transport ACK or renderer completion as observation — rejected;
   NF-002/contracts-v0.1 §7 are explicit.

**Recommendation.** Option 1 for freeze; Option 2 as the operator/observation
owner's acceptance decision before the live window.

**Verdict: NEEDS-OPERATOR-DECISION.** Which mechanism the release will accept
as proof of on-glass output is an operator acceptance choice (it sets what the
live window must demonstrate). The reliability of the accepted mechanism is
NEEDS-MEASUREMENT per sink; no assumption substitutes.

---

## F08 — Workload, clock and retention limits

**Definition.** Deployment-specific numeric limits the grand-plan §5 Exit says
must be recorded before acceptance and derived from intended workloads:
maximum recovery time, queue wait, stream lifetime, recording duration/
storage/retention, drain time, plus agreed clock uncertainty (v0.1 §4).

**What must be true before freeze.** A recorded, workload-derived value set
(before acceptance runs, not after failures) for each listed limit; an agreed
clock-uncertainty model for monotonic local enforcement.

**Options.**
1. Operator records a first value set from intended workloads now; each value
   is labeled as the acceptance target and re-derived if workloads change.
2. Freeze schema/fields now and defer every value to the acceptance window.
3. Leave limits unstated and infer them from later failures — rejected by the
   grand plan explicitly.

**Recommendation.** Option 1 for the deployment-limit table (this decision
brief and the matrix mark it NEEDS-OPERATOR), Option 2 only for values that
genuinely await hardware knowledge (e.g., drain time tied to real transfer
rates).

**Verdict: NEEDS-OPERATOR-DECISION.** The values are operator workload policy,
not schema. Clock uncertainty affects local enforcement correctness (CT22) and
must be agreed before stop bounds are advertised; measurement of actual
recovery/drain on real hardware follows in the acceptance window.

---

## F09 — Digest compatibility rollout

**Definition.** Migration from the current halgw sorted-compact-JSON digest and
envelope to the `fabric-json-v1` profile (contracts-v0.1.md §8; contractdraft/
README.md): negotiated profile, ledger compatibility/migration, dual-read/
dual-dispatch policy and cross-version rejection fixtures. The executable
profile and shared Go/Python vectors exist and pass (CT09); nothing is wired
into the live gateway.

**What must be true before freeze.** Adoption of the profile for new contracts
(including the manifest digest binding proposed in node-job-manifest-v1.md §2);
a stated rule that old digests are never reinterpreted under new bytes; a
migration sequence (dual-read window, ledger handling, rejection fixtures)
approved for rollout.

**Options.**
1. Freeze fabric-json-v1 as the profile for new contract digests now; leave
   halgw on its existing encoding until a separately approved migration; add
   cross-version rejection fixtures (CT01/CT08).
2. Approve a full dual-read/dispatch migration with ledger compatibility now,
   before the profile is used anywhere.
3. Reinterpret legacy digests under the new bytes — rejected explicitly by
   v0.1 §8.

**Recommendation.** Option 1: schema/profile adoption is an engineering
decision with passing executable vectors; the rollout sequence (Option 2) is a
separate operator-gated deployment step.

**Verdict: NEEDS-OPERATOR-DECISION** for the migration (rollout sequencing and
ledger handling are deployment/operator decisions and F09 remains OPEN until
they are approved), with the subset "adopt fabric-json-v1 for new contract
digests" **CAN-FREEZE-NOW**. No measurement is involved.

---

## F10 — Enforcement and ownership transition

**Definition.** Authenticated grant issuer and revocation distribution, durable
lease authority/fence storage, binding registry routes to registry identities,
the runtime I/O sandbox / mediated-I/O enforcement behind `sandbox_profile` /
`enforcement_profile_id`, verified legacy quiescence (renderer, ensemble
steal/reclaim) and the ownership transition sequence (NF-002 "Compatibility
transition"). Worker credentials must be unable to mint grants or append
journal records (grand-plan §5 Phase 5).

**What must be true before freeze.** Selection of the issuer/deployment
authority and revocation-distribution mechanism; a storage design for
term/epoch fences that survives restart without reviving old epochs; a
mediation design for runtime I/O that refuses undeclared access; and an
operator-approved transition sequence with verified legacy quiescence before
new fenced ownership is advertised (CT27/CT28/CT30).

**Options.**
1. Freeze the invariants now (issuer-verified grants, no worker minting,
  epoch fencing, no legacy advertise-until-quiesced) and open a separate
  enforcement-design workstream with the NF-002 integration review.
2. Select the concrete issuer product/CA and revocation distribution protocol
  in this review.
3. Proceed to advertise new fenced sessions while legacy renderer/ensemble
  paths can still steal/reclaim — rejected; NF-002 classifies that as
  incompatible with autonomous fenced multi-owner admission.

**Recommendation.** Option 1 for the freeze gate (the invariants are already
DECIDED/DRAFT in v0.1 and this packet); Option 2 as the operator decision
feeding the transition.

**Verdict: NEEDS-OPERATOR-DECISION.** Issuer selection, transition approval
and revocation-distribution mechanism are operator/deployment choices;
legacy quiescence and runtime sandbox enforcement additionally require
NEEDS-MEASUREMENT of real renderer/hardware behavior before any new fenced
session is advertised. No assumption resolves those.

---

## Verdict summary

| Gate | Verdict | Freezable-now subset |
|---|---|---|
| F01 Wire schemas/versions | CAN-FREEZE-NOW (schema-only) | full gate, with integration review |
| F02 Endpoint protocol support | NEEDS-MEASUREMENT | evidence/refusal rules; no installed-support claim |
| F03 Bridge availability | NEEDS-MEASUREMENT | no-implicit-conversion rule; mock expressibility |
| F04 Compositor arbitration | NEEDS-OPERATOR-DECISION | conservative whole-surface-exclusive default |
| F05 Revocation/stop bounds | NEEDS-OPERATOR-DECISION | schema + local-stop invariant; values later |
| F06 Broadcast failure policy | NEEDS-OPERATOR-DECISION | explicit per-session membership rule |
| F07 Sink observation | NEEDS-OPERATOR-DECISION | evidence policy (execution vs observed vs unknown) |
| F08 Workload/clock/retention limits | NEEDS-OPERATOR-DECISION | schema/fields; values from workloads |
| F09 Digest compatibility rollout | NEEDS-OPERATOR-DECISION | adopt fabric-json-v1 for new digests |
| F10 Enforcement/ownership transition | NEEDS-OPERATOR-DECISION | invariants; issuer/sandbox/quiescence later |

Only F01 is fully resolvable by schema in this wave. F02/F03 are the two pure
measurement gates; F04–F10 each carry an operator decision, and F05/F07/F10
also carry measurement obligations before any value or mechanism is advertised.
None of the gates is closed by this packet.
