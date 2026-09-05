# Grand plan: a reliable agent-and-device fabric

Date: 2026-09-04. Status: execution plan, not a release-completion claim.
Version: 1.2 (Phase 0/1 execution and uniform-entity contract draft).

Changelog — 1.2, 2026-09-04: Execute the operator-approved local Phase 0/1
packet; retain NF-001 and the Q1–Q4/display-beam amendments. Specify one stable
entity identity with optional protocol-aware capabilities and explicit
host/resource/gateway relationships, not smart/peripheral or device-class
taxonomies. Add [versioned contract drafts](contracts-v0.1.md), the
[ownership transition decision](ownership-nf-002.md), operator fleet fixtures,
and an executable Go/Python canonical digest proposal under `contractdraft/`.
Separate accepted semantic invariants from OPEN wire, support, bridge,
compositor, revocation, broadcast and sink-observation freeze gates. Phase 0
evidence and publication constraints are reported separately; this version
does not claim deployment, hardware support, a frozen wire API or completion
of later implementation phases.

Changelog — 1.1, 2026-09-04: Accepted the binding operator amendment before
Phase 1 contract freeze: iPad Lab is a typed I/O + compute node fleet, not a
presentation layer. Added the node capability taxonomy, node-hosted job/I/O
session contracts, journey 7, expanded Phase 5/6 and acceptance scope, and
[decision record NF-001](node-fleet-decision.md). Documentation scope only;
no hardware action is authorized and no new implementation is claimed.

## 1. The outcome

Build a system in which an agent can carry out a long-running job, ask other
agents for help, share scarce compute, operate authorized devices, observe the
result, and continue safely after a disconnect or machine failure.

The operator accesses devices as a fleet of placeable I/O + compute nodes.
Microphones A/B/C are independently addressable input resources; displays are
outputs for live job results or broadcasts; cameras are observation resources
whose feeds can be consumed by inference running on the same node. An agent
can place a mechanism on a node, hold its declared I/O for a bounded session,
render and stream results, then release the resources.

The iPad fleet is the first instance, not the definition of a node or a
presentation-only layer. Other node types and vendors are first-class. Change
the prototype's design when that helps the goal; preserve measured hardware
limits and safety requirements without making them universal policy.

The release must prove seven complete journeys:

1. An agent run survives restart and resumes its delegated work.
2. Multiple agents share scarce compute without deadlock or unsafe eviction.
3. An agent requests a physical action and distinguishes delivery from observation.
4. A device disappears and rejoins without stale authority or false availability.
5. Historical evidence improves placement among compatible providers only.
6. Maintenance occurs during active work without losing acknowledged state.
7. An agent places a job ON a node: inference runs on that node's camera feed,
   renders results live to its display, and broadcasts to other displays.
   Leases cover every bound input/output resource and fence conflicting use;
   delivery, execution and observed output remain separate facts. This proves
   co-located input + output + observation + compute, not merely remote control.

## 2. The intended architecture

| Component | Responsibility | Must not become |
|---|---|---|
| Fabric | Durable jobs, delegation, scheduling, scoped authority and recovery | A collection of device-specific ownership rules |
| agentd | Agent execution, tool calls, continuation and workspace checkpoints | A second competing task authority |
| Fleet/discovery | Stable object identity, observed generations, endpoints and current capabilities | A stale configuration file presented as live truth |
| Resource broker | Observed occupancy, reservations, safe replacement and reconciliation | An optimistic count of memory that might be free |
| halgw/adapters | Validate and translate device operations; report transport and observed results | An implicit owner that steals resources or manufactures success |
| iPad Lab/fleethub | Typed I/O + compute node fleet: display, audio input, camera/observation, on-node compute, broadcast. iPad fleet = first instance, not the type definition. | The universal policy for every device and application |
| Operational journal | Authoritative ordered record of committed operational transitions | An asynchronous best-effort audit feed |
| SQLite | Indexed operational projection rebuilt from the journal | A separate source of truth in protected mode |
| Tape | Asynchronous metadata archive for inspection and historical analysis | The recovery or authorization path |
| Artifact storage | Durable, integrity-checked inputs, outputs and checkpoints | Large media copied into the transition journal |

Separate three questions everywhere: **what can it do, who may request it, and
who currently controls the conflicting resource?** Capability, authorization and
ownership are distinct. A display lease does not authorize camera recording.
An edge-compute lease must explicitly declare each I/O resource it binds;
permission to execute code does not implicitly grant sensor or output access.

Preferred ownership model: resource-scoped, time-bounded leases with fenced
generations for conflicting operations. Queries need not take exclusive leases.
Fleethub may initially hold a presentation lease as a compatibility client; it
must not be hard-coded as the only possible owner. The gateway validates
authority and preconditions rather than silently acquiring or stealing leases.
Validate this model against the existing renderer before changing live ownership.

## 3. What exists and what remains

The current working tree contains substantial local implementation. The
[stage report](six-journey-stage-report.md) records its checks and limitations;
it is evidence to reproduce, not a substitute for testing the final revision.

| Area | Current position | Remaining release work |
|---|---|---|
| Journal and recovery | Local implementation and isolated cluster tests | Checkpoint/compaction, large import, migrations, credentials and independent-host proof |
| Delegation | Durable bindings and a tested checkpoint-capable agent.run path | General continuation contract, cancellation cascade and scoped device tools |
| Compute | Conservative reconciliation and idle replacement tests | Multi-backend occupancy policy, installed-backend compatibility and full contention journey |
| Gateway | Method contracts, durable local action guard, expiry and uncertainty receipts | Authenticated authority integration, identity binding, atomic withdrawal and host-loss reconciliation |
| Camera | Recording contract and fake checks | Verified physical identity, bounded sessions, durable output and dedicated streams |
| Node-hosted I/O + compute | Required by operator amendment; not established by existing remote-action tests | Typed node capabilities, local execution, compound I/O leases, inference consumers, live output and broadcast proof |
| Packaging | Workspace integration available | Standalone Fabric build blocked by the pinned agentd version |
| Placement/maintenance | Goals established | Evidence projection, shadow evaluation, drain procedures and acceptance matrix |

Source changes remain uncommitted in the recorded stage. Existing user edits in
iPad Lab must be preserved. Do not mistake passing workspace tests for a
reproducible release: the recorded standalone build fails because Fabric's
pinned agentd lacks APIs present in the local workspace.

## 4. Execution rules

- Work in numbered phases below. Each phase produces code or contracts, tests,
  evidence, and a reviewed checkpoint. Dependent phases cannot pass a failed gate.
- Keep implementation, integration, isolated proof and live proof separately
  marked. A missing test is not a pass; a skipped hardware check is pending.
- Use Astra for cross-system decisions and integration review. Use cheaper
  agents for bounded implementation, test writing and independent review, with
  one writer per file area and at most three child agents concurrently.
- Preserve unrelated changes. Record exact revisions, commands, exit codes and
  logs. Create cohesive commits only after their relevant checks pass.
- Retry transient infrastructure failures within a deadline. Do not retry a
  deterministic bug away, or repeat a physical effect to make a test look green.
- This document authorizes no publication, deployment, hardware action or
  recording. Those remain separate operator-reviewed steps.

## 5. Phases: fixes, tests and exit gates

### Phase 0 — Establish a reproducible starting point

**Fix/work:** Inventory Fabric, agentd, canonical fleet code and iPad Lab;
record commits and dirty files. Attribute changes before staging anything.
Reproduce the stage checks. Review agentd API/suspension changes, prepare a
publishable revision, and update Fabric to that revision through the approved
release workflow. Do not hide the dependency problem with a local replace.

**Test:** Run workspace unit tests and the clean-module build independently.
Verify the release from a clean checkout with no parent go.work and no module
replacements. Confirm the canonical fleet source rather than accidentally
releasing a different worktree.

**Exit:** A revision manifest, preserved user changes, baseline test report and
standalone build that another machine can reproduce. Publication approval can
block packaging without blocking independent local engineering below.

### Phase 1 — Agree on the shared contracts

Phase 1 execution artifacts: [contract field/state drafts](contracts-v0.1.md),
[NF-002 ownership and inherited-constraint classification](ownership-nf-002.md),
and [canonical encoding proposal](../contractdraft/README.md). The Q1–Q4 and
display additions below are retained as the decision provenance. “Frozen”
semantic requirements must not be confused with draft wire schemas or measured
installed capability support; use the explicit freeze gates in the draft.

#### Pre-freeze taxonomy recommendation — NF-001 / v1.1

Status: design recommendation in response to the operator's taxonomy question;
not a frozen schema or a change to NF-001's accepted scope.

**Q1 — Recommend C: uniform identity, capability-graded contracts.** Use one
registry identity/authority framework for hosts and I/O resources, but retain
explicit relationships: hosted-by, attached-to and served-via are not the same
thing. An addressable mic or printer need not run a Fabric worker; a gateway
can represent it without making it compute-capable or changing its physical
identity. A headless workstation needs no display capability. Putting a
mechanism on a screen/mic means binding those resources to a job's execution
host; it means local execution only when that locality is explicitly required.
Two smart/peripheral classes encode an unstable distinction; an unstructured
uniform entity alone does not specify scheduling or sharing behavior.

**Q2 — Inference is both a typed capability and a placement requirement.**
Advertise supported inference contracts (model/artifact, runtime, formats,
memory/capacity and measured QoS), not a universal none/weak/full node enum.
Absence means unsupported; QoS profiles may summarize measured support but
must not replace compatibility checks. Placement matches job requirements and
hard locality/authority constraints to those descriptors. Neither generic CPU
availability nor embedded firmware proves an accessible inference runtime.

**Q3 — Sharing is per operation/resource, not per device class.** Descriptors
declare supported sharing modes, capacity and conflict groups; admission and
leases allocate concrete rights, quota, lifetime and fencing; adapters enforce
them against hardware. Shared display regions/layers require a compositor and
explicit ownership of layout versus contributions. Sensor capture/control can
be exclusive while an authorized stream broker fans out frames to multiple
consumers. Recording adds separate persistence authority. Compute time-slicing
is supported only when its runtime can enforce the promised capacity/QoS;
non-preemptible work remains reserved. Never assume all mics are exclusive or
all displays shareable. Sharing across nodes also requires transport, format,
latency and export authority; it is not implied by discoverability.

**Q4 — NF-001's scope and journey 7 remain intact.** Journey 7 deliberately
tests source-local inference, local display and authorized remote broadcasts
on a capable node; it is not the definition of every node. Before freeze,
qualify the v1.1 phrases “I/O + compute nodes”, “a node as a placement target”
and “the job executes where the sensor is”: capabilities are optional,
resources can be gateway-served, and source-local execution is a job constraint,
not a global default. Preserve that requirement for journey 7A; journey 7B
separately proves cross-node desktop capture and remote display beaming.

**Schema implication:** One stable Entity identity with explicit host/resource/
gateway relationships, versioned capability descriptors for execution, QoS and
sharing, and JobBinding/Lease records for placement, scoped rights, allocation
and fences—no mandatory smart/peripheral node-class enum.

Freeze fixtures must include a compute-only host, a gateway-served I/O-only
resource and a mixed I/O/compute node; test supported sharing and contention,
unsupported local inference, and journey 7's strict source-local binding.

#### Operator addition: node-agnostic display transports and cross-node sessions

Operator-provided fleet fact: display sharing/broadcast is not exclusive to
iPad Lab. Desktop nodes also supply sources and sinks. These use the same
uniform Entity model and capability taxonomy; no iPad/desktop display classes.
Specific installed protocol support and QoS still require per-endpoint proof.

**Draft schema additions (required before freeze):**

- `DisplayCapability`: version, entity/resource ID, observed generation,
  `roles` (capture/source, sink/render, relay/compositor), and `transports[]`.
  Each transport entry identifies protocol, direction, supported formats,
  latency/QoS profile, capacity, conflict groups and supported sharing modes.
  Entries include `airplay-sender`, `airplay-receiver`, `miracast` with explicit
  source/sink role, `cast-sender`, `cast-receiver`, `vnc-server`, `vnc-client`,
  and `wayland-capture-export`. These are protocol roles, not device classes;
  capture export alone does not imply a compatible remote transport.
- `DisplaySession`: source capability/generation; capture selector
  (region/window/full display, with coordinate space or stable window identity);
  selected transport route/protocol and latency class; optional explicit
  gateway/compositor hops; and sink capability/generation bindings. Source and
  sink may be on different nodes. Every hop requiring resources/export rights
  belongs to the binding graph; incompatible endpoints require an advertised,
  authorized bridge, never an assumed protocol conversion.
- `CompoundLease`: bind source capture/export and every sink render allocation,
  plus required relay/compositor allocations, to scoped grants, fenced tokens,
  expiry and revocation. Acquire the required set before activation and unwind
  partial acquisition. Permission withdrawal stops the affected beam, including
  when the coordinating agent is absent; source revocation stops every branch.
  Bound local expiry/renewal enforcement covers inability to receive revocation.
- Broadcast is the same session with multiple destination bindings, each with
  authority, allocation and receipts. Declare required/optional destinations
  and all-or-nothing versus best-effort membership explicitly. A revoked sink
  must stop receiving; whether the remaining authorized branches continue is
  declared session policy. Transport acknowledgment and observed sink output
  remain distinct, with observation provenance and unknown outcomes preserved.

**Journey 7 refinement:** 7A retains co-located camera → inference → display.
7B is its cross-node sibling: desktop region/window/full capture → transport
(optionally via a gateway/compositor) → remote sink, including multi-sink
broadcast. Neither requires an iPad-specific capability or universal co-location.

**Freeze fixtures:** omen/Fedora/Wayland region → living-room TV; Mac → TV;
Mac → iPad; Mac as an AirPlay target; Fedora as a Cast or Miracast sink. Use
advertised transport profiles and explicit bridges where needed. Test protocol
mismatch, absent OS capture permission, source/sink revocation mid-session,
expiry during partition, stale generations, failed partial acquisition,
conflicting sink allocation and one failed/revoked broadcast destination.
Mock support proves expressibility, not installed native protocol support.

**Open before freeze/implementation:** exact wire schemas and protocol/version
negotiation; measured support/QoS and OS consent APIs per endpoint; bridge
availability; compositor region/layer arbitration; revocation-stop deadline
and local enforcement; required/optional sink policy defaults; and reliable
sink-observation mechanisms. A transport unable to enforce the required
revocation bound cannot advertise that session contract. No conflict with
uniform entities; this explicitly removes a node-local-only display assumption.

**Fix/work:** Define versioned structures for task/attempt identity, semantic
child identity, continuation, principal and scoped grant, resource lease,
device identity/generation, action identity/digest/expiry and result receipts.
Keep placement scope distinct from security authority. Define canonical digest
encoding with shared Go/Python fixtures, including numbers, Unicode and omitted
versus explicit values.

**Required typed node capability taxonomy (versioned contracts):**

| Capability type | Contract must describe |
|---|---|
| `display-lease` | Addressable display/output, supported rendering, session binding, sharing/exclusivity and fencing; capability discovery does not grant a lease |
| `display-output` | Node-agnostic display session capability with capture/source, render/sink or relay roles and explicit protocol/direction entries; allocation uses the display lease contract |
| `mic-stream` | Addressable microphone (including separate A/B/C resources), source generation, audio format, authorized consumers and bounded stream lifetime |
| `cam-stream` | Addressable observation source, generation, frame format and permitted consumers, including inference on the source node |
| `edge-compute-on-node` | Job/runtime/artifact identity, compute requirements, required execution node and explicit bindings to every input/output; source-local execution when the job requires it (journey 7A), not a global I/O rule |
| `broadcast-output` | Node-agnostic source session, protocol-specific transport routes, destination outputs, format/fan-out, per-destination authorization and lease bindings, delivery/observation status and cleanup |

Each descriptor carries a type/schema version, stable node/resource IDs,
observed generation and current availability. Nodes advertise only supported
capabilities; no vendor or node type must implement every type. Model a node as a
placement target with addressable resources, not as one indivisible device.

Define a versioned node-job/session manifest with job and session IDs, required
node locality, execution artifact/runtime, compute reservation, I/O binding
graph (sources, consumers and destinations), grants, per-resource lease
tokens/epochs, validity/renewal, start/stop, cancellation and release behavior.
The edge-compute binding declares which mic/camera/display/broadcast resources
it uses. Capability != authorization != ownership: holding a display lease
does not authorize recording; compute access does not authorize microphone use.

Specify acquisition of the complete binding set before activation: conflicting
leases fence the session; partial acquisition must not activate the mechanism
and must unwind reservations safely. Record per-resource sharing modes rather
than assuming every read is exclusive. Renewal failure, node loss and release
must stop or fence access locally; replacement work cannot reuse uncertain
resources until safe handoff is established. Broadcasting additionally requires
bindings and authority for each destination output, not just the source node.

**Freeze gate:** Phase 1 cannot freeze until this taxonomy, node-job/session
manifest, compound-lease lifecycle, scoped grants, on-node placement semantics,
stream-consumer/output contracts and delivery-vs-observation receipts have
versioned schemas and acceptance fixtures. Remote-action-only schemas do not
satisfy this gate. Apply [NF-001](node-fleet-decision.md) as the accepted scope
decision; this is not approval of unimplemented hardware capabilities.

Use NF-001's accepted scope and constraint classification; extend the ownership
decision with the concrete lease protocol before freeze. Classify every
additional inherited constraint as measured hardware behavior, safety
requirement, chosen policy, or unverified assumption. Choose one authoritative
device-identity source; bind existing routing seeds to it instead of introducing
a competing registry. Offline objects retain identity but lose availability.

**Test:** Cross-language contract fixtures; wrong version, changed digest,
wrong endpoint/method, stale generation and insufficient grant all fail before
effects. A camera grant cannot be obtained by owning a display.
Use at least two simulated node types/vendors and independently addressable
mic resources. Reject undeclared I/O, wrong-node execution, stale source
generations and conflicting compound leases. Verify that failure to acquire
one required resource activates nothing and safely releases partial holds.

**Exit:** Agreed contracts and ownership transition strategy before further
cross-component API changes. Compatibility behavior is explicitly labeled.
Record deployment-specific limits here too: maximum recovery time, queue wait,
stream lifetime, recording duration/storage and drain time. Derive them from
the intended workloads and available hardware before acceptance testing; do
not choose easier limits after seeing a failure. The loss budget for
acknowledged operational state is already fixed at zero for one supported
coordinator host/disk failure.

### Phase 2 — Finish operational durability

**Fix/work:** Complete the journal-before-acknowledgment path, writer fencing,
replay, artifact verification and protected startup. Protect every operational
table, including dependencies, grants/receipts added later and export cursors.
Audit mutation paths for bypasses. Resolve uncertain appends by stable command
identity; stop writes when outcome cannot safely be established.
Include node-job manifests, bound-resource leases and session receipts in
durable recovery; replay must reconcile actual node execution before resuming
I/O or starting a replacement job.

Add verified checkpoints tied to journal identity, schema, term and sequence.
Upload all checkpoint parts and artifact references before committing the
checkpoint manifest. Recover from a verified checkpoint plus journal suffix.
Delete old log segments only after fresh recovery succeeds and all required
retention/export consumers permit it. A corrupt latest checkpoint must have a
valid retained fallback or fail closed; never silently skip committed work.

Use the same staged-manifest approach for oversized genesis imports: partial
uploads are not committed imports. Add explicit protected-schema migration
tooling and artifact retention/garbage-collection rules covering live jobs,
checkpoints, retained history and in-flight uploads. Tape remains asynchronous;
an unavailable exporter cannot cause required unexported events to be pruned.

**Test:** Crash before append, after append/before acknowledgment, and before
local SQLite commit. Lose acknowledgments, kill the leader, lose quorum,
restart a stale writer, and recover onto a fresh database. Test wrong journal,
schema mismatch, missing/corrupt artifacts, partial checkpoint/import, disk
full and interrupted compaction. Compare recovered rows, dependencies and
artifact hashes, not just task counts.

**Exit:** Every acknowledged operational transition and its required artifacts
is recoverable under the supported one-host-loss model. Isolated tests prove
protocol behavior; independent-host durability remains Phase 10.

### Phase 3 — Make agent continuation and cancellation complete

**Fix/work:** Preserve immutable parent/semantic-operation/child bindings and
look up existing children before provider discovery. Make child creation and
binding atomic, or prove the existing crash-gap recovery cannot duplicate work.
Park only handlers with an explicit continuation contract, after unwind and
resource release. Wake durably when the child completes without spending a
failure retry. Do not generalize suspension to arbitrary non-resumable code.
Advertise continuation support explicitly. Reject an unsupported same-capacity
blocking dependency, or require a separately provisioned child queue; leaving
generic handlers able to deadlock is not an acceptable fallback.

Implement cancellation policy for owned descendants; distinguish user cancel,
temporary attempt loss, approval wait and dependency wait. Handle cycles,
orphaned children and late results. Add integrity-checked agent/workspace
checkpoints linked to durable tool receipts. A resumed tool reuses its semantic
identity; it does not silently repeat a device effect. Snapshots accelerate
recovery and never override newer authoritative history.
For shared children, cancel only the requesting parent's wait while another
live parent still depends on the child. Explicit ownership policy determines
when the final dependent's cancellation also cancels the child.

**Test:** Parent and child share MaxRunning=1 and worker MaxConcurrency=1.
Crash after child creation, after child completion/before wake, and during
checkpoint publication. Remove the provider after a completed child. Change
the request under the same key. Cancel a parked parent. Lose an attempt without
canceling the workflow. Confirm one logical child, correct workspace contents,
no stuck reservations and no incorrectly consumed retry budget.
Test a shared child with one parent canceled; failure during deferred parking;
and migration to a second worker after a workspace write, including deletions
and isolation between concurrent runs. Keep agent.run advertised only on
platforms with verified workspace safety; Darwin support requires an equivalent
safe implementation and tests, not just a successful build.

**Exit:** The durable-agent journey passes from a fresh process and fresh
projection, with explicit limits for unsupported handler types/platforms.

### Phase 4 — Make compute allocation truthful and safe

**Fix/work:** Integrate observe → reserve/evict → re-observe → grant as one
serialized host-resource lifecycle. Evict only observed idle, unpinned,
unleased models. Keep uncertain memory charged until reconciliation proves it
free. Reconcile before advertising readiness after restart/disconnect.

For multiple backends on one device, either implement a complete merged
occupancy view or explicitly reject unsupported sharing. Do not let one
backend's observation erase another's reservations. Add queue fairness and
bounded waiting diagnostics; verify per-model unload compatibility before
enabling real replacement.
Account for node-local inference alongside other compute consumers and bound
I/O sessions. A job requiring execution on the sensor's node cannot be moved
to a remote provider merely because that provider has spare capacity.

**Test:** Concurrent cold loads, pinned model, active generation, idle
replacement, failed unload/load, unknown model, missing size, backend timeout,
restart and conflicting backend authorities. Assert no oversubscription, no
active eviction, no false ready advertisement and eventual progress when
capacity is genuinely available. Run race tests.

**Exit:** The shared-compute journey passes with contention and failure
injection. Real GPU/backend proof follows in the live window.

### Phase 5 — Connect authority, discovery and safe device actions

**Amended scope:** Device operations include jobs hosted ON a node with its
I/O, not only agent-side calls to a remote device. Integrate a node execution
adapter/runtime that accepts the Phase 1 manifest, validates all grants and
fences, reserves compute plus bound I/O, and starts the job only when the full
binding set is valid. Track accepted intent, actual job execution, bound I/O,
rendered output and observed results separately. Support stop, bounded renewal,
disconnect and resource release with durable session identity; do not assume
arbitrary code can execute on every device. Unsupported runtimes remain
unadvertised, and untrusted jobs must not bypass mediated I/O access.

**Fix/work:** Connect authenticated principals and scoped grants end to end:
agent tool → durable child task → coordinator → adapter → gateway. The gateway
must not trust a caller-supplied approval object as authority. Validate grant
audience, operation, object, expiry, revocation and lease generation at the send
boundary; fail closed if the required authority cannot be verified. Keep worker
credentials unable to append arbitrary journal records or mint grants.
Expose typed query/command/admin tools through agentd's per-attempt tool
factory. Use stable step/tool-call semantic keys and durable child-task
receipts; propagate trace identity and narrow child authority. Effectful
children do not receive automatic execution retries; approval-required work
starts blocked until a valid coordinator-controlled grant is recorded. Test
both approval and durable rejection. Model-provider credentials remain on
their workers; do not introduce a generic secret-distribution bus.

Bind stable object IDs to current routes and observed boot/source generations.
Add atomic capability replacement, including empty withdrawal, and recheck
generation at dispatch to close discovery races. A returned address does not
prove the same physical object returned.

Persist action identity, digest and dispatch uncertainty before sending. Carry
receipts through coordinator retries. Duplicate same-ID requests return the
recorded status; changed content conflicts. Expired work is never newly sent.
On gateway host/state loss, quarantine unresolved actions and reconcile before
enabling effects; an empty new ledger cannot authorize blind replay.

**Test:** Forged/expired/revoked grants, changed arguments, wrong device,
stale lease/boot, concurrent conflicting owners, missing/corrupt ledger and
authority timeout. Crash at each prepare/send/receipt boundary. Withdraw an
entire roster and rejoin a replacement generation. Assert no unauthorized
dispatch, no automatic uncertain-action resend and no stale availability.
Also place a fake inference job on its sensor node, bind mic/camera/display
resources, and contend with a second job for those same resources. Assert
wrong-node execution and undeclared I/O are refused, partial binding never
starts the job, stale epochs cannot access I/O, and normal completion releases
every hold. Kill the node runtime or renewal path and verify safe fencing and
reconciliation before reuse, without treating a launch ACK as proof of output.

**Exit:** An authorized action can be traced from intent through delivery to
observation. Unknown physical effect remains unknown. Local duplicate-send
protection is not advertised as universal exactly-once physical execution.
The same authority and evidence chain must cover node-hosted execution and
its complete I/O session, not only individual remote commands.

### Phase 6 — Finish sensor, on-node inference and output sessions

**Fix/work:** Distinguish camera discovery, viewing, still capture, PTZ,
recording and display screenshot. Advertise only implemented and validated
operations. Add a dedicated session/data transport for streams; never put
connection-owning subscriptions on pooled command sockets or media in the
operational journal.

**Amended scope:** Camera and microphone feeds support explicitly authorized
on-node inference consumers, not only recording or streaming back to the agent.
Bind the consumer job to the source node/generation and its compute reservation;
connect inference results to a leased local display and optional broadcast
outputs on other nodes. Treat raw feeds, derived results, display output and
recorded artifacts as distinct data flows with explicit permissions. A local
inference grant does not silently permit raw-feed export, broadcast or storage.
Define format/timing compatibility, bounded buffering/backpressure, consumer
failure and per-destination disconnect behavior. One failed broadcast consumer
must not leak resources or falsely count as observed output elsewhere.

A session specifies physical source identity/generation, authenticated scope,
format, lifetime, close behavior, disconnect reporting and cleanup. Reconnect
creates or revalidates a session explicitly. Recording is a separate grant,
with duration/storage bounds, a stop watchdog independent of the requesting
agent, and observation of stopped state and finalized output. Command expiry
only limits when recording may start; it is not a stop timer. Design sensitive
media access, retention and deletion separately from metadata tape export.

**Test:** Open/view without recording; deny recording without a grant; unplug
while viewing or recording; replace the camera; kill the requesting agent;
exhaust output space; expire the session. Verify cleanup and bounded stop,
verify output content/hash when available, and report uncertainty when physical
stop or finalization cannot be established. First use fakes, then an explicitly
authorized camera window with non-sensitive test material.
Use fake mic A/B/C and camera sources to prove correct resource selection,
node-local inference, live result rendering and multi-display broadcast.
Inject a slow consumer, source-generation change, inference crash and lost
destination lease. Verify bounded buffers, per-sink delivery/observation,
fenced access and cleanup of all bound I/O. Include a node with no display and
one with no compute to prove unsupported bindings fail without vendor rules.

**Exit:** Camera sessions have bounded lifetimes and honest outcomes. No
physical camera identity or recording guarantee is claimed from mock tests.
The co-located job journey must additionally prove actual local execution and
observed output; a stream delivered to the agent is not equivalent evidence.

### Phase 7 — Add evidence-informed placement conservatively

**Fix/work:** Persist the actual selected provider and compatible contract,
including model/version and relevant runtime configuration. Capture queue,
startup and execution latency, success/failure and resource pressure. Exclude
user cancellation, approval waits and dependency waits from provider-failure
statistics. Aggregate metadata without leaking prompts, secrets or media.
Record the source cursor and scorer version so every recommendation can be
reconstructed; missing provenance or contradictory evidence is neutral.

Start in shadow mode: calculate but do not apply a proposed ranking. Initial
policy is at least 20 valid samples per comparable bucket, observations no
older than 24 hours, exponentially weighted statistics and a capped ±10 score
adjustment. These are starting guardrails to validate, not measured optima.
Missing or stale evidence falls back to the existing baseline. Record why a
candidate passed compatibility and how evidence changed its score.

**Test:** Sparse/stale history, provider version changes, biased workloads,
timeouts and outliers. In deterministic replay, require zero changes to model,
authority, locality or other hard constraints. Show the shadow ranking and
baseline side by side. Activate only after a reviewed evaluation demonstrates
benefit without increasing failures; preserve an immediate disable switch.
Required sensor-node co-location and the complete I/O binding set are hard
placement constraints; a scorer cannot substitute remote inference or silently
redirect output to a different device.

**Exit:** Same-contract placement is explainable, bounded and reversible.
Activation is optional until evidence supports it; unproven benefit is not
described as an optimization win.

### Phase 8 — Make operation and maintenance understandable

**Fix/work:** Extend existing control surfaces before building another console.
Show writer/term/journal position, stopped writes, projection lag, parent/child
waits, occupancy uncertainty, device generations, action receipts, stream and
recording sessions, and placement explanations. Separate offline inspection
from live health. Alert on lost quorum, unexported retention growth, stuck
work, disk pressure and unresolved physical actions.
Show each node-hosted job's compute placement, bound mic/camera/display
resources, lease generations and per-destination broadcast state. Drain must
quiesce its consumers and outputs before releasing the binding set.

Implement drain: stop admitting new work to the target, allow bounded safe
completion, checkpoint eligible runs, close bounded sessions, release only
confirmed resources, then upgrade/rejoin with fresh observations. Write
runbooks for coordinator replacement, gateway ledger loss, artifact loss,
expired credentials and failed upgrades. Use forward recovery after new
journal writes; restoring an obsolete SQLite file is not rollback.

**Test:** Drain during model generation, child wait, device command and camera
session. Restart each component independently. An operator must be able to
explain why work is waiting and which recovery action is safe without reading
raw database rows. Check that logs/tape do not expose secrets or raw media.

**Exit:** The maintenance journey passes and each failure mode has a tested
procedure, visible status and named recovery owner.

### Phase 9 — Run the full isolated acceptance suite

**Fix/work:** Build one reproducible runner using temporary databases, separate
temporary NATS storage, fake devices/backends, deterministic clocks where
possible and bounded failure injection. It must clean up only its own resources
and never target live fleet endpoints. Add tests alongside each earlier phase,
then execute them together on the intended release revisions.

**Test:** Run every journey below normally and with a failure at the vulnerable
boundary. Compare expected state/receipts/artifacts, record latency and recovery
time, and investigate races rather than accepting intermittent green runs.

| Journey | Failure injection | Required evidence |
|---|---|---|
| Durable agent | Coordinator/worker restart around child completion | Same logical child/result, resumed workspace, no lost acknowledged transitions |
| Shared compute | Concurrent load plus failed unload/probe | No active eviction or oversubscription; conservative uncertainty; eventual progress |
| Physical intent | Gateway dies after send/before receipt | Stable action ID, unknown outcome, no blind resend, subsequent observation |
| Disconnect/rejoin | Empty roster, stale address, replacement generation | Atomic withdrawal, old fence rejected, fresh validated capability set |
| Placement | Stale/sparse/changed-provider evidence | Hard constraints unchanged, explained fallback and bounded adjustments |
| Maintenance | Drain and leader replacement during active work | Preserved results, explicit waits/uncertainty and safe restart |
| Node-hosted I/O + compute | Partial lease acquisition, conflicting job, inference/runtime crash, source replacement or broadcast sink loss | Execution remains on the sensor node; all bound I/O is fenced; live display and per-sink observations are distinct from delivery; complete release or explicit quarantine |

**Exit:** All required local tests, race checks, static checks and clean builds
pass on recorded revisions. No live proof is inferred from isolated processes.

### Phase 10 — Stage deployment and prove real failures

**Before the window:** Obtain approval for exact hosts, devices, effects,
camera material, expected interruption, success checks, abort conditions and
recovery steps. Inspect three independent persistent NATS hosts/disks,
synchronous persistence configuration, artifact replicas, network access,
credential boundaries and disk headroom. Freeze the tested revision manifest.

**Execute in order:**

1. Back up and verify ledger/artifacts; quiesce the old writer; explicitly
   import protected state; start with queries only. Abort on divergence.
2. Use one canary device and one compute backend. Verify identity and installed
   API compatibility before any command or model replacement.
3. Approve a reversible physical action, observe it independently, and test
   unplug/rejoin and ownership conflict without recording.
4. In a separate explicit camera step, prove bounded recording/view/stop,
   disconnect handling and finalized output using non-sensitive material.
   Separately authorize journey 7's sensor use, node-local inference, live
   rendering and broadcast destinations. Verify execution on the source node,
   every bound I/O lease, observed outputs and session teardown; permission to
   run inference or broadcast does not imply permission to record.
5. Prove coordinator host-and-disk loss using a pre-agreed reversible isolation
   method that leaves the replacement unable to access the old disk. Recover
   on a different host from replicated state. Preserve the old disk for
   investigation; do not delete it merely to simulate failure.
6. Exercise drain/upgrade/rejoin during active work. Expand beyond the canary
   only after evidence review.

**Abort immediately:** Unauthorized effect, duplicate uncertain dispatch,
identity confusion, loss of acknowledged state, active-resource eviction,
unbounded recording, corruption or inability to verify the supported quorum.
Stop new effects/admission, preserve evidence, and follow the matching runbook.
Do not fix a broken safety gate by disabling it.

**Exit:** All seven journeys have actual deployment evidence. Missing hardware
or approval leaves its gate pending, not waived.

### Phase 11 — Release and handoff

Deliver reviewed commits and dependency pins; reproducible build/test scripts;
schema/contract versions; migration and recovery procedures; compatibility
matrix; operational dashboards/status; seven-journey results; and an explicit
limitations list. Name the recovery owner and record measured recovery time.

Release only when the implemented guarantees match the documentation, no
required gate is unresolved, and the operator accepts the staged evidence.
Future expansion should add adapters and workflows without weakening these
contracts or reintroducing iPad-specific policies into the core.

## 6. Work ordering and delegation

Phase 0 and shared contracts start first. After Phase 1, run bounded work in
parallel: durability; agent/compute; gateway/identity. Each shares versioned
contracts and test fixtures, not concurrent edits to shared files. Camera work
depends on device identity and authority. Adaptive placement depends on correct
historical outcomes. Operational status/runbooks grow with each phase rather
than being left entirely to the end. Full acceptance, live proof and release
follow integration in that order.
Node-hosted execution crosses agent/compute and gateway/identity ownership;
assign a shared-contract integrator before splitting implementation. Journey 7
depends on Phases 2–6 together, not on camera streaming alone. Earlier
six-journey stage reports remain historical evidence, not proof of this added
scope.

For each work packet, record: owner, allowed paths, dependency, expected
behavior, exact tests, evidence path and remaining limits. Have a different
agent review failure cases where possible; the lead integrates and decides
whether a gate actually passed. Maintain tasks/state.json as a resumable index,
not as proof of correctness.

## 7. Commands and evidence

Existing local checks below are a starting point. They do not yet cover every
planned gate. Run from the Fabric repository; retain stdout/stderr and exit
codes with the revision manifest. Commands must not use live-test tags.

```bash
GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -p 2 -count=1 -timeout=120s ./...
GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go test -race -p 2 -count=1 -timeout=120s ./store ./cmd/fabricd ./transitionlog ./bus/nats ./resourcebroker ./adapters/llamaswap ./adapters/halgw ./worker ./sched ./adapters/agentd
GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache go vet ./cmd/fabricd ./store ./transitionlog ./bus/nats ./resourcebroker ./adapters/llamaswap ./adapters/halgw ./worker ./sched ./adapters/agentd
GOTOOLCHAIN=auto GOCACHE=/tmp/fabric-review-gocache GOFLAGS=-p=2 sh scripts/check-clean-build.sh
git diff --check
```

From iPad Lab:

```bash
python3 host/halgw/test_halgw.py
python3 -m py_compile host/halgw/halgw.py host/halgw/test_halgw.py
git diff --check
```

Also run agentd's scoped continuation/recovery tests and standalone build on its
release revision. Add deterministic acceptance tests for all new behavior;
the final acceptance runner must include them, not only the existing commands.

Each phase report states what changed, what was actually tested, what failed,
what remains, and the next safe action. Do not overwrite older evidence or
translate a timeout, skip or missing device into success.

## 8. Definition of done

The system is done for this release when all seven journeys work end to end;
acknowledged state survives the specified single-host loss; authority and
physical uncertainty remain correct under failure; agent/compute/device
resources recover without unsafe reuse; standalone builds are reproducible;
node-hosted jobs execute where required with fenced leases for every bound I/O
resource, observed live outputs and explicit broadcast destination authority;
and an operator can deploy, diagnose, drain and recover it using the delivered
instructions. More layers, more tests in isolation, or more supported device
names are not substitutes for that outcome.
