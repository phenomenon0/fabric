# Phase-1 freeze compliance matrix

Draft for Phase-1 freeze review — 2026-09-05 wave; not frozen, not implemented,
not operator-approved.

Status of the freeze gate: **OPEN** (contracts-v0.1.md §10; grand-plan §5
freeze gate). This matrix maps every Phase 1 freeze-gate requirement to an
artifact + section and a status. It closes nothing; the operator decision
closes or re-opens the gate.

## How to read this matrix

- **Status vocabulary:** **COVERED** = the requirement is spelled out in a
  draft document (artifact reference given); **GAP** = not specified anywhere
  in the reviewed drafts, or specified inconsistently; **NEEDS-OPERATOR** = a
  policy value, default, scope choice or measurement the operator must supply
  before the item can be considered for freeze.
- **COVERED never means implemented or passing.** Every CT row is a PENDING
  acceptance obligation (contracts-v0.1.md §10) until execution results are
  linked from the phase report. Draft coverage does not satisfy the freeze
  gate by itself.
- Artifact shorthands: **TX** = capability-taxonomy-v1.md; **MJ** =
  node-job-manifest-v1.md; **CL** = compound-lease-v1.md; **SG** =
  scoped-grants-v1.md; **DB** = decision-brief-F01-F10.md; **CV** =
  contracts-v0.1.md; **GP** = grand-plan.md §5; **NF2** = ownership-nf-002.md;
  **FX** = fixtures/phase1-fleet.json (reference, never edited); **CR** =
  contractdraft/README.md.

---

## A. Typed node capability taxonomy (grand-plan §5 table rows)

| Requirement (grand-plan §5) | Status | Artifact | Note |
|---|---|---|---|
| `display-lease` type: addressable display/output, supported rendering, session binding, sharing/exclusivity, fencing; discovery does not grant a lease | COVERED | TX §5 | Payload `DisplayAllocationCapability`; lease lifecycle in CL. Fixture gap: no `display-lease` descriptor in FX (see J1). |
| `display-output` type: capture/source, render/sink, relay roles; explicit protocol/direction transport entries (airplay-sender/receiver, miracast, cast-sender/receiver, vnc-server/client, wayland-capture-export) | COVERED | TX §6; CV §3 | Relay ≠ conversion; consent refs; format/QoS per transport. Fixture gap: no relay/compositor *role* entity (see J3). |
| `mic-stream` type: addressable mic incl. independent A/B/C, source generation, audio format, authorized consumers, bounded stream lifetime | COVERED | TX §7; CV §3 | EX07 exercises A/B/C; EX10 gateway-served mic. |
| `cam-stream` type: addressable source, generation, frame format, permitted consumers incl. on-node inference | COVERED | TX §8; CV §3 | EX08; inference consumer = purpose `infer` + source_host locality. |
| `edge-compute-on-node` type: job/runtime/artifact identity, compute requirements, required node, explicit I/O bindings; source-local when required, not global | COVERED | TX §9; MJ §4–§6 | EX08/EX09/EX10/EX11. |
| `broadcast-output` type: source session, transport routes, destination outputs, format/fan-out, per-destination authorization/lease, delivery/observation/cleanup | COVERED | TX §10; CL §8 | EX06/EX08; per-destination authority. |
| Each descriptor carries type/schema version, stable node/resource IDs, observed generation, availability | COVERED | TX §2–§3; CV §1–§2 | Version scheme NEW proposal TX §2.2. |
| Nodes advertise only supported capabilities; no vendor/node type must implement every type | COVERED | TX §4; CV §1–§2 | DECIDED invariant; EX09/EX10/EX11. |
| No vendor/device-class enums; protocol roles only | COVERED | TX §4, §6.2; CV §3, §9 | `mock-vendor-*` metadata is non-semantic. |
| Model a node as placement target with addressable resources, not one indivisible device | COVERED | TX §4; CV §1 | EX10 mic vs gateway. |
| Capability != authorization != ownership | COVERED | TX §4; SG §3; CV §1 | DECIDED. |
| Absence = unsupported; optional capabilities | COVERED | TX §4; CV §2 | EX09 absent display is valid. |
| Explicit sharing-mode descriptors with conflict groups and capacity | COVERED | TX §11; CV §2 | Modes exclusive/shared_read/fanout/partitioned/time_sliced. |
| Both compute-only host and gateway-served I/O-only resource expressible | COVERED | TX §4, §7, §9; FX EX09/EX10 | |
| Descriptor presence never grants access | COVERED | TX §5; SG §3 | |
| Deployment/OS-specific limits not projected across node types | COVERED | NF2 rows; TX §12 | Classification table NF2; measured values GAP (J4/J7). |

## B. Node-job/session manifest (grand-plan §5 manifest paragraph)

| Requirement | Status | Artifact | Note |
|---|---|---|---|
| Versioned manifest with job and session IDs | COVERED | MJ §2–§3; CV §6 | digest-bound manifest (NEW reading MJ §2). |
| Required node locality | COVERED | MJ §4; CV §6 | `any_compatible`/`exact_host`/`source_host`. |
| Execution artifact/runtime | COVERED | MJ §5; CV §6 | artifact digest; runtime/model advertised. |
| Compute reservation | COVERED | MJ §5; CV §3/§6 | capacity units incl. cpu_millis/memory/accelerator/concurrent_jobs. |
| I/O binding graph: sources/consumers/destinations | COVERED | MJ §6; CV §6 | roles incl. relay/compositor/persistence; edges `upstream_binding_ids`. |
| Per-resource lease tokens/epochs in manifest | COVERED | MJ §6.5; CL §5 | lease_id → ResourceLease term/epoch. |
| Grants bound to bindings | COVERED | MJ §7; SG §3 | |
| Validity/renewal | COVERED | MJ §8; CL §6 | |
| Start/stop/cancel/release behavior | COVERED | MJ §9 | cancellation_policy enum is NEW proposal (MJ §3). |
| Undeclared I/O refused | COVERED | MJ §6.1; GP Test | CT15. |
| Wrong-node execution refused | COVERED | MJ §4/§6.2; GP Test | CT14. |
| Partial binding never activates | COVERED | MJ §6.4; CL §3/§4 | CT10. |
| Display/session + broadcast as sessions on the graph | COVERED | MJ §10; CL §8; CV §6 | DisplaySession/StreamSession/broadcast. |
| Stream consumer/output contracts and delivery-vs-observation receipts | COVERED | MJ §10; SG §6 | |
| Manifest admission requires every grant checked at send boundary | COVERED | MJ §7; SG §3–§4 | |

## C. Compound lease lifecycle (grand-plan §5 lease paragraph + NF-002)

| Requirement | Status | Artifact | Note |
|---|---|---|---|
| Acquisition of complete binding set before activation | COVERED | CL §3 | state `acquiring→prepared→activating→active`. |
| Partial acquisition must not activate and must unwind safely | COVERED | CL §4; CV §4 | idempotent unwind; uncertain → quarantine. |
| Conflicting leases fence the session | COVERED | CL §5; CV §4 | authority_term/resource_epoch/token; access-lock checks. |
| Renewal failure, node loss, release stop/fence locally | COVERED | CL §6; CV §4 | local watchdogs; effective expiry = min. |
| Replacement work cannot reuse uncertain resources until safe handoff | COVERED | CL §4/§6; SG §6 | cleanup-receipt-licenses-reuse reading. |
| Per-resource sharing modes recorded, not assumed exclusive | COVERED | TX §11; CL §5; CV §2/§4 | |
| Source revocation stops every branch incl. agent absence | COVERED | CL §7; CV §4 | CT20; EX06. |
| Sink revocation stops that destination | COVERED | CL §7 | CT21; EX06. |
| Relay revocation stops dependent subtree only | COVERED | CL §7 | CT21. |
| Permission withdrawal stops the affected beam when coordinator absent | COVERED | CL §7; SG §4 | local enforcement; F05 bounds OPEN. |
| Broadcast = same session, multiple destination bindings | COVERED | CL §8; TX §10 | |
| Required/optional membership explicit (all-or-nothing vs best-effort) | COVERED (rule) / NEEDS-OPERATOR (defaults) | CL §8; DB F06 | Defaults per session class OPEN F06. |
| Numerical stop bounds/expiry enforcement values | NEEDS-OPERATOR | DB F05/F08; CL §6 | values not chosen; enforcement measurement pending. |

## D. Scoped grants and receipts

| Requirement | Status | Artifact | Note |
|---|---|---|---|
| Principal/grant: audience, operation, object, expiry, revocation, delegation narrowing | COVERED | SG §2–§4; CV §4 | |
| Grant verified at dispatch; forged approval rejected | COVERED | SG §3; CV §4 | CT04. |
| Lease generation binding | COVERED | SG §4; CL §5 | grant→lease; revocation→lease stop. |
| Worker credentials cannot mint grants / append journal | COVERED (invariant) / GAP (mechanics) | SG §2; GP Phase 5 | mechanism OPEN F10 (J13). |
| Receipts: delivery/execution/observation/cleanup distinct | COVERED | SG §6; CV §7 | |
| Transport ACK is never observed output | COVERED | SG §6; CV §7 | CT26. |
| Unknown outcomes preserved | COVERED | SG §6; CV §7 | `unknown` statuses. |
| Recording/persistence separate grant with limits + watchdog | COVERED | SG §3/§5; CV §6 | CT25/CT29. |
| Per-sink observation not copied | COVERED | SG §6; CL §8 | CT23/CT26. |
| Revocation distribution mechanism | GAP | SG §4 NEW; DB F10 | GrantRevocation record proposed, unconfirmed. |

## E. Freeze acceptance fixtures (grand-plan §5 freeze fixtures)

| Fixture class | Status | Artifact | Note |
|---|---|---|---|
| Compute-only host (EX09) | COVERED | FX EX09; TX §9; MJ §11 | two vendors covered (EX09 vendor A, EX11 vendor B). |
| Gateway-served I/O-only (EX10) | COVERED | FX EX10; TX §7 | |
| Mixed I/O+compute node (EX08/EX11) | COVERED | FX EX08/EX11 | |
| Display transport fixture classes EX01–EX06/EX12 (7B) | COVERED | FX; TX §13 | omen→TV, Mac→TV/iPad, Mac target via bridge, Fedora sink variants, VNC. |
| Journey 7A strict source-local (EX08) | COVERED | FX EX08; MJ §4 | |
| Journey 7B cross-node (EX01–EX06/EX12) | COVERED | FX; TX §13 | |
| Mic A/B/C independent (EX07) | COVERED | FX EX07 | |
| Negative fixture discipline: each positive also runs with a missing required grant/capability/generation | COVERED | CV §9; FX `expect.negatives` | static check only; execution PENDING. |
| `display-lease` descriptor / allocation-mode fixture | GAP | TX §5, §13 | see J1. |
| `all_required` membership positive case | GAP | FX EX06 (variant only); TX §13 | see J2. |
| relay/compositor display-output role fixture | GAP | TX §13 | see J3. |

## F. Ownership classification and transition (NF-002)

| NF-002 requirement | Status | Artifact | Note |
|---|---|---|---|
| Object registry = stable identity authority; no new registry product | COVERED | NF2 "Decision"; CV §2 | DECIDED. |
| Route/generation binding to registry (registry→gateway integration) | GAP | NF2 "Decision"; CV §2 `routes` | NF2 states integration remains incomplete (J12). |
| Inherited constraints classified hardware/safety/policy/assumption | COVERED | NF2 table | all rows classified; no hardware probed. |
| Legacy renderer/ensemble behavior labeled compatibility, not enforcement | COVERED | NF2 rows; CV §8 | no epoch/stop proof. |
| Concrete lease protocol proposed (acquisition→cleanup) | COVERED | NF2 protocol 1–8; CL §3–§7 | |
| Verified legacy quiescence before new fenced ownership | NEEDS-OPERATOR | NF2 transition; DB F10 | quiescence verification needs measurement + operator approval (J14). |
| Reversal of failed transition (drain, reconcile, rollback) | COVERED | NF2 transition | |
| Issuer selection & revocation distribution | GAP | DB F10; SG §4 | OPEN F10 (J10). |

## G. Canonical digest (contracts-v0.1.md §8; contractdraft)

| Requirement | Status | Artifact | Note |
|---|---|---|---|
| fabric-json-v1 profile defined (types, canonical bytes, envelope) | COVERED | CV §8; CR | |
| Shared Go/Python executable vectors | COVERED (draft evidence) | CR; phase01-execution-report | CT09 has passing draft evidence; not a freeze pass. |
| Digest covers whole action body + envelope fields | COVERED | CV §5/§8 | envelope adoption OPEN F01/F09. |
| Old digests never reinterpreted under new bytes | COVERED | CV §8; DB F09 | |
| Manifest digest bound to profile | COVERED (NEW) | MJ §2 | integrator confirmation. |
| Migration/dual-read/ledger rollout plan | GAP | DB F09 | OPEN F09 (J9). |

## H. Deployment-specific limits and loss budget (grand-plan §5 Exit)

| Limit | Status | Artifact | Note |
|---|---|---|---|
| Maximum recovery time | GAP | DB F08 | value unrecorded (J5). |
| Queue wait bound | GAP | DB F08 | unrecorded. |
| Stream lifetime | GAP | DB F08 | schema field exists (`max_stream_lifetime_ms`); value unrecorded. |
| Recording duration/storage/retention | GAP | DB F08; SG §3 | values unrecorded. |
| Drain time | GAP | DB F08 | unrecorded. |
| Clock uncertainty agreement | GAP | DB F08; CL §6 | CV §4 requires "agreed clock uncertainty"; none agreed (J6). |
| Loss budget zero for one supported coordinator host/disk failure | COVERED | GP §5 Exit; CV (CT28/CT30) | durability proof is Phase 2 work. |

## I. Freeze-test obligations CT01–CT30 (contracts-v0.1.md §10)

All rows: obligation specified; execution **PENDING** (not a pass). Status
marks whether the obligation's inputs are fully specified.

| ID | Obligation summary | Status | Artifact | Note |
|---|---|---|---|---|
| CT01 | Wrong schema/capability version + unsupported required field rejected before effects | COVERED | TX §2; CV §1 | version semantics NEW TX §2.2. |
| CT02 | Offline/rejoin identity; empty withdrawal atomic; stale route/source generation rejected | COVERED | CV §2; MJ §4; CL §5 | |
| CT03 | EX09/10/11 pass optional-capability/relationship validation, two vendors | COVERED | FX; TX §4 | |
| CT04 | Grant audience/object/op/expiry/revocation/parent scope at dispatch; forged approval rejected | COVERED | SG §3–§4; CV §4 | |
| CT05 | Display/compute grants cannot authorize mic/cam/persist/undeclared destination | COVERED | SG §3/§5; TX §4 | |
| CT06 | Semantic child key reuse; changed request conflicts | COVERED | CV §5 | task contracts, not this packet's scope. |
| CT07 | Park/unwind/checkpoint/release at capacity one; shared child dependency preserved | COVERED | CV §5 | |
| CT08 | Changed action fields fail digest; no blind resend of uncertain work | COVERED | CV §5/§7; SG §6 | |
| CT09 | Shared Go/Python digest vectors match | COVERED | CR; CV §8 | draft evidence passes; not freeze. |
| CT10 | No activation until all required bindings prepared; failed acquisition unwinds; uncertain unwind quarantines | COVERED | CL §3–§4; MJ §6 | |
| CT11 | Crash during activation/renewal reconciles before replacement; partial renewal no extension | COVERED | CL §6; MJ §9 | |
| CT12 | Stale term/epoch/boot/source and replayed lease rejected under access lock | COVERED | CL §5; CV §4 | |
| CT13 | EX07 exclusive capture + authorized fanout; A/B/C independent; persist separate; quota enforced | COVERED | SG §7; TX §7 | |
| CT14 | EX08 local inference only on resolved source host; remote capacity no substitute | COVERED | MJ §4; TX §9 | |
| CT15 | Missing runtime/model/format/capacity or undeclared I/O rejects before launch | COVERED | MJ §5–§6 | |
| CT16 | Time-slice admission/QoS only by advertised runtime; reserved not oversubscribed | COVERED | TX §9/§11; CV §3 | |
| CT17 | Compatible routes accepted; absent bridge/protocol/profile/consent rejects, no fallback | COVERED | TX §6; MJ §6 | mock profiles only. |
| CT18 | Window/coordinate generations revalidated; unauthorized whole-screen replacement rejected | COVERED | TX §5/§6; MJ §6 | |
| CT19 | Whole-surface conflict blocks second owner; partitioned/layer needs compositor + layout grant | COVERED (spec) | TX §5/§11; CV §3 | arbitration semantics OPEN F04; no fixture (J1). |
| CT20 | Source revocation stops all branches within declared bound, agent absent | COVERED (rule) / NEEDS-OPERATOR (bound) | CL §7; DB F05 | bound value OPEN. |
| CT21 | Sink/consumer revocation stops that destination; relay subtree; unrelated untouched | COVERED | CL §7 | |
| CT22 | Expiry/partition/runtime loss stops locally within agreed bound; buffered media + residual accounted | COVERED (rule) / NEEDS-OPERATOR (bound) | CL §6/§7; DB F05/F08 | clock uncertainty OPEN. |
| CT23 | Required/optional policy explicit; failed/slow destination leaks nothing, invents no observation | COVERED (rule) / NEEDS-OPERATOR (defaults) | CL §8; DB F06 | |
| CT24 | Dedicated stream close/disconnect/generation replacement/bounded buffers → truthful cleanup receipts | COVERED | MJ §10; CV §6 | |
| CT25 | Open/view/infer never records; persist has own limits/watchdog + finalized-artifact evidence | COVERED | SG §5/§6; CV §6 | |
| CT26 | Delivery ACK, runtime-start and on-glass observation separate; missing sink observation unknown | COVERED | SG §6; CV §7 | mechanism OPEN F07. |
| CT27 | No-epoch renderer cannot advertise fenced session; transfer requires verified quiescence | COVERED (rule) / NEEDS-OPERATOR (quiescence) | NF2 transition; DB F10 | |
| CT28 | Gateway ledger loss quarantines unresolved effects; no empty-ledger replay or digest reinterpretation | COVERED | SG §6; CV §7/§8 | rollout OPEN F09. |
| CT29 | Revoked persistence stops writes; unrelated consumption may continue; old artifacts retain retention policy | COVERED (rule) / NEEDS-OPERATOR (retention) | SG §4/§6; DB F08 | numeric retention OPEN. |
| CT30 | Accepted manifest/descriptor/authority revisions + per-resource receipts recover durably, revalidate before resume | COVERED (rule) / NEEDS-OPERATOR (design) | MJ §8; CL §6; DB F10 | durable fence storage design OPEN F10. |

---

## Summary counts (exact)

116 requirement rows total: A taxonomy 16, B manifest 15, C compound lease 13,
D grants/receipts 10, E fixtures 11, F ownership 8, G digest 6, H limits 7,
I CT01–CT30 30.

- **94 rows COVERED** as a draft rule/spec: 90 plain COVERED plus CT19
  `COVERED (spec)`, the manifest-digest row `COVERED (NEW)`, CT09
  `COVERED (draft evidence)`, and the worker-credential row
  `COVERED (invariant) / GAP (mechanics)`. Coverage is draft coverage; no row
  is implemented or passing.
- **7 rows COVERED as a rule whose required input is not yet supplied**
  (marked NEEDS-OPERATOR inside the status): stop/revocation bound values
  (CT20, CT22), membership defaults (C, CT23), retention values (CT29),
  verified quiescence (CT27), durable fence-storage design (CT30).
- **2 rows NEEDS-OPERATOR outright:** numerical stop/revocation bounds values
  (C), verified legacy quiescence before new fenced ownership (F).
- **13 rows GAP** (see J-list items they map to): revocation-distribution
  mechanism (J10/J11), display-lease fixture (J1), all_required fixture (J2),
  relay/compositor fixture (J3), registry route binding (J12), issuer
  selection (J11), digest migration plan (J9), and six deployment-limit rows —
  recovery time, queue wait, stream lifetime, recording limits, drain time,
  clock uncertainty (J5/J6).
- The narrative J-list below names 17 distinct gaps/decisions; several fold
  multiple matrix GAP rows or NEEDS-OPERATOR inputs into one item.

## J. NOT COVERED ANYWHERE — explicit gap list

These are items the reviewed drafts do not specify (or specify only as an
invariant with no mechanism), in roughly decreasing urgency for the freeze
gate. Ruthless by design:

1. **No `display-lease` descriptor/`DisplayAllocationCapability` fixture.**
   FX contains no entity advertising `display-lease` and no whole-surface/
   region/layer allocation-mode case. CT19 and the taxonomy row are spec-only.
   TX §5/§13, matrix A/E.
2. **No `all_required` positive fixture case.** EX06 is the
   `continue_authorized` variant; all_required appears only inside EX06
   expectations as a behavior of that variant, not as its own case with a
   required-sink failure.
3. **No display-output entity advertising `relay` or `compositor` roles.**
   Bridging is fixture-exercised as entity-level `relay` *operations*
   (EX01/EX04 required_rights on `omen`), not as a `DisplayCapability.roles`
   entry or a compositor display allocation with layout authority.
4. **Measured per-endpoint protocol/version/codec/QoS/OS-consent support.**
   All fixture transports are `mock`; no measured profile exists; F02 is
   NEEDS-MEASUREMENT. No OS capture-consent API interface is named anywhere.
5. **Deployment-specific numeric limits unrecorded.** Recovery time, queue
   wait, stream lifetime, recording duration/storage/retention and drain time
   appear nowhere as chosen values (grand-plan §5 Exit explicitly requires
   them before acceptance). Matrix H; DB F08.
6. **Clock uncertainty unagreed.** v0.1 §4 requires monotonic local deadlines
   "with agreed clock uncertainty"; no uncertainty model/value is defined
   anywhere.
7. **Numerical stop/revocation bounds unset.** `max_stop_ms`, watchdog
   cadence, queue-drain and residual-image (cleared/frozen) values are not
   chosen; enforcement of any bound on real endpoints is unmeasured (F05).
8. **Broadcast membership defaults per session class unset.** The rule
   "explicit per session" is drafted; release defaults (continue_authorized vs
   all_required for live-result vs best-effort classes) are not (F06).
9. **Sink-observation mechanism catalog/acceptance unset.** Which mechanism
   may certify `observed`, its claim-strength bounds and correlation/freshness
   requirements are not specified (F07).
10. **Digest migration plan absent.** No dual-read/dispatch, ledger
    compatibility or rollout sequence beyond "old digests never reinterpreted"
    (F09; CV §8 only labels the incompatibility).
11. **Authenticated issuer selection and revocation-distribution protocol
    absent.** No CA/product choice, no propagation bound; the proposed
    `GrantRevocation` record (SG §4) is unconfirmed (F10).
12. **Registry-to-gateway route/generation binding incomplete.** NF-002 states
    the object registry is the identity authority and that
    registry-to-gateway route/generation integration "remains incomplete";
    no concrete binding schema beyond the `routes` draft exists.
13. **Runtime I/O sandbox / mediated-I/O mechanism absent.** `sandbox_profile`
    and `enforcement_profile_id` are refs only; how untrusted jobs are
    prevented from bypassing mediated I/O is unsolved (F10; v0.1 §6 says OPEN).
14. **Worker-credential mechanics absent.** The invariant "workers cannot mint
    grants or append journal records" is stated (SG §2; grand-plan Phase 5) but
    no credential/issuer mechanism or test is specified.
15. **Compositor arbitration semantics beyond the conservative default.**
    Occlusion/z-order, input routing on shared region/layer surfaces and
    layout-vs-contribution boundaries under contention are unspecified (F04).
16. **Legacy quiescence evidence.** Renderer/ensemble stop/reclaim behavior
    is source-classified in NF-002 but no measured quiescence evidence exists
    and no transition execution is approved (F10).
17. **Durable term/epoch fence storage design.** How the resource authority
    persists leases/fences so restart cannot revive old epochs is not
    specified beyond state fields (CT30 input; F10).

Items 4–11 and 15 are precisely the F02–F09 gates; 11–17 are the F10
enforcement/transition surface; 1–3 are fixture-set gaps fixable with new
acceptance cases, not schema changes. None of these items blocks *drafting*
the freeze packet; every one of them blocks *closing* the freeze gate, and
none is resolved by an assumption in this packet.
