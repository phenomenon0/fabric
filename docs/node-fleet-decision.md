# NF-001: iPad Lab is a node fleet — presentation was an early-instance accident

Date: 2026-09-04. Status: accepted operator scope decision; required before
Phase 1 contract freeze. Implementation and physical validation remain pending.
Applies to [grand-plan.md v1.1](grand-plan.md).

**Amendment (2026-09-05, operator decision D4):** the enumerated capability
set is amended to six types by adding `display-output` (the operator's
display-beam addition, grand-plan v1.2 taxonomy table; role/transport content
in contracts-v0.1.md §3 and the phase1-freeze packet). The set now matches
the schema to be frozen: `display-lease`, `display-output`, `mic-stream`,
`cam-stream`, `edge-compute-on-node`, `broadcast-output`.

## Context and decision

The earlier plan incorrectly reduced iPad Lab/fleethub to presentation and room
workflows. The operator's model is access to a fleet of placeable I/O + compute
nodes. A microphone is an addressable hardware input; a display is a live result
or broadcast output; a camera is an observation source usable by local ML.
A job can execute on a node, hold declared I/O for its session, render or
broadcast results, then release those resources.

Adopt vendor-neutral, typed and versioned capabilities: `display-lease`,
`mic-stream`, `cam-stream`, `edge-compute-on-node`, `broadcast-output`.
The iPad fleet is the first application of this pattern, not the type
definition or universal policy. Other node types/vendors are first-class and
may advertise different subsets. Fleethub's existing presentation functions
remain compatibility clients, not the limit of the fleet abstraction.

Keep capability, authorization and ownership separate. A compute lease declares
every I/O binding; no implicit mic/camera access follows from compute access.
Each bound resource has a scoped grant, sharing/exclusivity policy, lease and
fence. Complete bindings must be valid before activating a session. Remote
broadcast destinations also require their own authority and output bindings.
Delivery, job execution and observed output remain separately reported.

## Classification of inherited constraints

| Inherited constraint or assumption | Classification | Treatment before contract freeze |
|---|---|---|
| The fleet means iPads or Apple devices | Early implementation choice, not a type constraint | Use vendor-neutral node/resource IDs and capability schemas; test different simulated node types |
| iPad Lab means presentation or one room | Rejected scope assumption | Model independent inputs, outputs, observation and compute; include node-hosted jobs |
| Fleethub owns presentation leases; halgw does not acquire them | Current compatibility policy | Preserve existing behavior until a safe transition; express scoped ownership without a universal fleethub requirement |
| All processing happens agent-side; devices receive remote commands | Rejected architecture assumption | Require explicit on-node execution placement and sensor/consumer bindings |
| One node implies ownership of every attached device | Rejected policy assumption | Enumerate each mic, camera and output; lease/grant only declared bindings |
| Camera viewing, inference, broadcast and recording are equivalent permissions | Rejected authority assumption | Separate permitted consumers, export, output and persistence |
| LAN routing, fixed camera alias or fleet routing seed identifies hardware | Deployment choice; physical identity unverified | Bind routes to stable identity and observed generation; an address is not proof of the same device |
| Foreground/private-framework behavior, capture limitations, supported codecs and sensor APIs | Device/OS-specific behavior requiring per-version evidence | Measure and record on each supported platform; do not project one adapter's limitation onto other node types |
| Sensor availability, compute/memory budget, thermal limits and simultaneous I/O support | Hardware/runtime constraints, values pending measurement | Advertise only verified support and capacity; reject unsupported compound jobs |
| Every I/O use must be exclusive | Policy choice dependent on resource capability | Declare sharing mode; fence conflicting use and authorize each consumer |
| Recording needs bounded lifetime; stale leases cannot control I/O; lost replies do not prove effects | Safety/correctness requirements | Preserve across node types; test expiry, conflict, uncertainty and safe release |

This table is not new physical evidence. Entries requiring measurement remain
unverified until the relevant isolated or approved hardware tests pass.

## Consequences and acceptance

Phase 1 now freezes node capability descriptors, node-local job manifests,
input/consumer/output binding graphs, scoped grants, compound lease acquisition
and renewal/release, stream and broadcast contracts, and execution/observation
receipts together. A remote-command-only contract is insufficient.

Phases 5/6 must implement node execution with bound I/O and on-node inference
consumers. Journey 7 proves camera inference on its source node, local result
rendering, authorized broadcasts, lease conflict handling and full teardown.
Mic A/B/C fixtures prove independently selectable hardware inputs. Include
partial acquisition, runtime loss, stale source generations, slow consumers
and destination failure. Use at least two simulated node types/vendors before
separately approved physical proof.

## Operator addition: cross-node display and broadcast

Desktop nodes and iPad Lab use the same node-agnostic display/broadcast
taxonomy, with protocol-specific sender/receiver entries and their own QoS,
sharing and conflict semantics. Display sessions bind source capture, transport
and sink rendering across nodes, including explicitly authorized intermediate
gateways/compositors and multiple destinations. Every bound resource uses the
same scoped grants, fenced leases, expiry and revocation path. Transport ACK
does not prove displayed output.

Journey 7A retains source-local camera inference and rendering. Journey 7B
adds desktop-to-remote-display beaming and multi-destination broadcast; the
co-location requirement of 7A must not constrain 7B. The Phase 1 section in
[the grand plan](grand-plan.md) records draft schema fields, operator-provided
fleet examples, freeze tests and open transport/enforcement questions.

The amendment changes documentation scope only. It neither freezes unfinished
schemas nor authorizes deployment, sensor activation, recording, inference on
live feeds, broadcast or any other hardware action.
