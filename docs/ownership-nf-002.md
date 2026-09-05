# NF-002: resource-scoped ownership and compatibility transition

Date: 2026-09-04. Status: Phase 1 **draft decision record**, extending accepted
[NF-001](node-fleet-decision.md). Normative scope decisions are inherited from
the operator; the concrete protocol below awaits contract freeze review.
Companion schema: [Shared contracts v0.1](contracts-v0.1.md).

## Decision and authority boundaries

Use the existing object registry as the stable entity identity authority.
Fleet routing seeds, gateway maps and Fabric's discovery projection must bind
to registry identities and observations; they cannot mint a second physical
identity from an address. Select no new registry product in this phase.
The current registry-to-gateway route/generation integration remains incomplete.

Treat an entity as a stable identity with optional capabilities. A physical
attachment, runtime host and access gateway are separate relationships. Every
conflicting operation allocates the specific resource and operation; a display
owner does not own its camera, mic, compute host or remote receivers. Queries
can be non-exclusive where their resource/permission contract permits them.

| Authority | Owner / responsibility | Boundary |
|---|---|---|
| Stable entity and generation | Existing object registry; observers submit evidence | Offline identity persists; route or connection continuity is not proof of hardware identity |
| Task and session intent | Fabric durable task/journal authority | agentd executes attempts and contributes continuation/receipt evidence; it cannot invent another task identity |
| Principal/grant | Authenticated issuer selected by deployment; coordinator records scoped grants | Credentials and approval objects are not themselves lease ownership; issuer integration remains OPEN |
| Resource lease | Proposed Fabric resource authority with fenced term/epoch; resource enforcer validates locally | Durable allocation is separate from grant scope; a gateway does not silently acquire or steal |
| Runtime execution | Named compatible runtime on selected execution host | Compute access grants no ambient sensor, persistence or output rights |
| Data-plane access | Named capture/consumer/transport/sink enforcers | Every branch is scoped; local expiry and revocation stop apply without the requesting agent |
| Display layout | Explicit compositor allocation/authority when supported | Layout control is separate from each layer/region contribution |
| Observation | Named observer and provenance | Transport delivery and runtime reports cannot manufacture physical observation |

The proposed single logical resource authority may use distributed durable
enforcement, but every conflict group has one serialization/fencing domain.
Separate adapters must not allocate the same physical resource under unrelated
epochs. The authority's replication and grant-issuer selection are OPEN F10.

## Concrete ownership protocol proposal

1. Resolve stable identities, current observations, compatibility and the full
   source/compute/consumer/intermediary/sink/persistence binding graph. Expand
   shared physical conflict groups before acquiring anything.
2. Validate authenticated, narrowed grants for every binding and destination.
   Match entity/capability/generation/operation/audience/expiry/revocation. Verify
   runtime locality independently of authority.
3. Prepare bounded resource leases in deterministic order. Persist manifest
   digest, authority term and per-resource epoch. Prepared holds allocate
   capacity but permit no capture, rendering, export or execution.
4. Acquire the complete required set before activation. Failure releases
   confirmed prepared holds; failed or uncertain cleanup is quarantined. Never
   activate a partial required graph. Optional exclusions are explicit.
5. Commit an activation record naming the complete set. Each enforcer validates
   it plus fresh local authority under the access lock. Activation races can
   require compensation; distributed physical activation is not claimed atomic.
6. Renew against the complete required set. Effective expiry never exceeds the
   shortest grant/lease; incomplete renewal cannot revive old authority. Local
   monotonic watchdogs enforce conservative duration despite agent/connection
   loss. Stop bounds and clock uncertainty await operator acceptance values.
7. Revoke/expire at enforcers. A source stops every dependent branch; a sink or
   consumer stops that destination; a relay stops its dependent subtree. An
   explicit all-required policy may subsequently terminate the remaining set.
   A persistence revocation stops storage writes independently of still-valid
   consumption grants. Already delivered media cannot be recalled.
8. Record stop, release and observed cleanup separately. Term/epoch fencing
   prevents stale holders from acting; it does not prove old physical I/O has
   ceased. Reconcile uncertain allocations before any replacement admission.

This protocol applies to supported sensor fanout, display allocations and
compute time-slicing without a global shared/exclusive device classification.
Exclusive capture can feed multiple independently authorized consumers.
Time-slicing is an enforced runtime contract, not a scheduler assumption.

## Inherited constraints: classification and disposition

Classification vocabulary is deliberately narrow: **hardware behavior** =
platform/runtime behavior with its actual evidence scope; **safety** = required
invariant; **chosen policy** = a revisable implementation/deployment choice;
**unverified assumption** = no sufficient evidence for the claimed guarantee.
Rows distinguish source-inspected behavior from physical measurement. This
phase inspected source and existing documents only; no hardware was probed.

| Inherited rule / source evidence | Classification | Phase 1 treatment |
|---|---|---|
| iPads/Apple or wall presentation define the fleet (historical README/entry point) | Chosen policy; rejected as universal scope by NF-001 | Uniform entities with optional capabilities; retain presentation as a compatibility client |
| Every node has I/O plus compute; putting work on a mic means that mic executes it | Unverified assumption, rejected by Q1/Q4 | Explicit hosted_by/attached_to/served_via; headless and I/O-only resources valid |
| Generic CPU/firmware proves inference support | Unverified assumption | Advertise runtime/model/format/capacity/QoS only with evidence; absence rejects placement |
| All processing must occur agent-side | Chosen policy; rejected universal architecture | Permit explicit node-hosted execution and preserve source-local Journey 7A |
| One node owner owns every attached resource | Chosen policy; rejected authority shortcut | Per-resource grants/leases, complete I/O graph, no ambient access |
| One exclusive lease for every read or every device | Chosen policy | Descriptor sharing modes plus concrete quotas/conflict groups; capture and consumer rights separate |
| LAN/island-only routing and never rejoin `ominous` (`ipad-lab/AGENTS.md`, skill AXI 1) | Chosen deployment policy | Preserve for the current fleet; no universal address/protocol requirement in Fabric |
| One foreground runtime / foreground app socket reachability on iOS 8.4.1 (skill AXI 2, runtime map) | Hardware behavior, documented historical platform evidence; not remeasured | Adapter/version constraint and simultaneous-I/O conflict profile; do not generalize to desktop/headless entities |
| Renderer resting on :7474; apphost session on :7475; reactivate renderer after apphost (skill AXI 2) | Chosen runtime handoff policy built around documented hardware behavior | Preserve compatibility until a measured replacement handoff; port numbers do not define identity |
| Device builds drift; check installed versions (skill AXI 3) | Safety/correctness | Descriptor support bound to observed build/generation and evidence freshness |
| md5-verify every pad transfer (skill AXI 4) | Chosen legacy transfer-integrity policy | Preserve operational recipe; contract artifacts use specified cryptographic digest; no transfers in this phase |
| SpringBoard `nodectl capture` reliable, app-side capture black (skill AXI 5; gateway camera doc) | Hardware behavior, documented per-build evidence; not remeasured | Record observation provenance/claim strength and per-version support; do not assert screenshots universally prove on-glass output |
| Exactly one active legacy coordinator (skill AXI 6, AGENTS leadership) | Safety: prevent competing actuation; current leader/host selection is chosen policy | Serialize legacy ownership; distributed Fabric authority needs equivalent fencing, not a universal single-process topology |
| Never `pkill -f` your own script name (skill AXI 7) | Safety for operations | Preserve shell-process targeting rule; not a node capability constraint |
| `host/registry` is identity truth; fleet.json seed only (`docs/vizos-abstractions.md` §§2–3) | Chosen architecture accepted for this contract | Bind consumers to existing registry; physical proof and route schema remain gates |
| `hal://cam/0` maps to fixed local vizvim socket (`host/halgw/halgw.py:build_registry`) | Chosen route plus unverified physical identity assumption | Alias alone cannot satisfy stable sensor/source-generation contract |
| HAL connection generation used when boot ID absent (`HalEndpoint.identity`) | Chosen compatibility mechanism, weaker evidence | Cannot claim physical identity fencing; strict sessions remain unavailable without adequate enforcer/source evidence |
| Fleethub owns all presentation leases, renews ~30s, ttl 60s (`host/hub/fleethub.py`, `ensemble.py`) | Chosen compatibility policy; source inspected | Preserve current owner; do not generalize 60s as a revocation/stop guarantee |
| halgw controller ID `halgw`, no automatic lease acquisition (`halgw.py` module policy) | Chosen compatibility policy protecting current ownership | Gateway validates and reports busy; ownership transfer is explicit |
| `ensemble.py` acquire/reclaim falls back to `lease.steal` | Chosen legacy senior-owner policy; source inspected | Must be disabled/quiesced for a separately approved ownership transfer; not compatible with autonomous fenced multi-owner admission |
| Renderer `leaseBlocks` permits writes when no holder/expired; controller string identifies owner (`device/noderender/SceneServer.m:245–324`) | Chosen backward-compatibility behavior; source inspected | Not a term/epoch fence or fail-closed new session; cannot advertise draft enforcement guarantees |
| Renderer expiry removes holder but does not prove content/capture stop | Unverified assumption if interpreted as bounded stop | Require local stop enforcement and observation; retained frame clearing/freeze policy OPEN F05 |
| Casting pads skipped by /show,/blank,/identify until explicit cast stop (fleethub module policy) | Chosen conflict policy | Model cast as resource session; preserve existing avoidance until supported allocation arbitration exists |
| Static 2048×1536 scene, 2.5MB host asset cap, warm-radio tick (fleethub constants/module notes) | Chosen implementation limits based on this fleet's documented behavior | Advertise adapter format/capacity/QoS with measured scope; not generic display limits |
| Method query/command/admin tables and unknown verbs default admin (`halgw.py:method_contract`) | Chosen admission policy implementing safety review | Retain fail-closed unsupported behavior; query classification does not remove sensor read authority |
| Camera record start/stop only, reject toggle/snapshot; explicit proofs (`gateway-camera-contract.md`) | Safety for effect identity/uncertainty plus current API policy | Keep camera record separate from viewing/screenshot; no automatic replays |
| A display/presentation grant authorizes camera stream or recording | Unverified authority assumption, rejected | Separate capture, consumer, raw/derived export and persistence grants |
| Camera streams and input.subscribe cannot use pooled command sockets (gateway contract) | Safety/protocol ownership constraint | Dedicated bounded session/data-plane contract; no implemented stream inferred |
| Durable action ledger prepares before send and retains uncertainty (gateway contract) | Safety/correctness | Retain across gateway restart; host/ledger loss quarantines rather than silently resets |
| Expired action cannot newly send; command expiry stops recording | First is safety; second is unverified assumption and false equivalence | Independent bounded session/watchdog; stop/finalization evidence required |
| Reply/ACK proves displayed image, recording or durable saved file | Unverified assumption, rejected | Separate delivery, execution, observation and artifact integrity receipts |
| Sensor/compute/thermal limits, supported codecs, simultaneous I/O | Hardware behavior, values unverified in this phase | Require per-endpoint/runtime measurements; optional descriptors cannot invent support |
| AirPlay/Cast/Miracast/VNC receive/send or conversion follows device name | Unverified assumption, rejected | Protocol-role entries and explicit proven bridges; EX fixtures remain mock support |

Sources named in this table are relative to the inspected `ipad-lab` repository
unless linked in Fabric. Exact source revisions and dirty-file attribution are
recorded by the Phase 0 revision manifest, not inferred from this prose.

## Compatibility transition before runtime implementation

**SOURCE:** The current gateway camera contract explicitly leaves authenticated
authorizer integration, registry bindings, camera identity and dedicated stream
implementation pending. Existing renderer leases are controller-name based;
lease expiry clears ownership and opens backward-compatible access. Ensemble
may automatically steal/reclaim presentation leases. None establishes the
proposed scoped grants, epoch fencing, bounded media stop or compound admission.

The current fleethub behavior therefore remains a labeled compatibility client
on its current resource set. A new lease service must not independently grant
those resources while legacy control/reclaim can still operate. Do not map a
legacy 60-second TTL directly to an advertised revocation-stop profile.

The proposed transition is a separately implemented and reviewed sequence:

1. Inventory stable registry resource IDs and all legacy actuation paths.
   Resolve boot/source/enforcer generations and conflict groups. Missing
   physical identity keeps the resource unavailable for strict sessions.
2. Introduce the new grant/lease validator in isolated tests, then shadow
   discovery with strict capabilities unavailable. Compatibility calls retain
   their existing digest, authorization and receipt semantics.
3. Quiesce legacy sessions on the exact reviewed resource set; stop automatic
   reclaim/steal and all unmediated actuation paths. Observe stopped/released
   state, or quarantine. Restart/crash must not restore an old owner.
4. Establish the durable term/epoch authority and local enforcer/watchdog.
   Verify stale-owner rejection and supported stop bounds before admitting a
   new owner. Legacy clients can then request scoped leases through the same
   authority; no implicit lease transfer or new camera permission follows.
5. Advertise only the exact verified protocol/sharing/enforcement profiles.
   First admission requires operator-reviewed deployment/hardware evidence;
   none is authorized by this Phase 1 draft.

If the legacy renderer cannot enforce an epoch or stop bound, a gateway may
provide an enforcement boundary only when every access path is mediated and
hardware behavior is measured. Merely placing a proxy in front of an open
renderer is not such proof. Reversal of a failed transition drains new sessions
and reconciles resources before restoring the previous client; rollback cannot
re-enable a stale owner or old grant against a newer epoch.

## Review and freeze disposition

DECIDED from NF-001/operator: uniform entities and optional typed capabilities;
explicit local/remote I/O bindings; independently scoped ownership/authority;
source-wide and destination-specific revocation; separate recording permission;
honest delivery/observation evidence. These are invariants to preserve.

DRAFT: authority placement, exact grant/lease structures, acquisition/activation
protocol, term/epoch persistence, compatibility handoff and policy selection.
OPEN: all F01–F10 gates and CT01–CT30 freeze tests in the companion contract.
In particular, inherited source behavior is not a physical enforcement pass.
No renderer, fleet routing, ownership, recording or live service is changed by
this decision record.
