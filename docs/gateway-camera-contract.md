# Gateway and camera contract — local stage

This document describes the current boundary and names missing deployment
pieces. It does not authorize recording, provide a live stream, or claim a
physical camera has been identified.

## Identity and ownership

The object registry is the intended device identity authority. `hal://cam/0`
is currently a fixed routing alias to vizvim's control socket, not a USB serial
number or an attested sensor identity. halgw's `RegistryManager` still loads
fleet routing seeds; completing its binding to authoritative registry objects
is a deployment gate. A socket coming back does not alone prove the same
physical camera returned.

Fleethub retains presentation ownership. The gateway does not acquire or steal
its leases. Camera recording and camera streams must have their own scoped
authority, not inherit a wall presentation lease. No ownership transfer is
implemented by this stage.

## Request/reply operations

| Operation | Route and request | Current contract |
|---|---|---|
| Camera status | `hal://cam/0`, `status` | Query; device-reported state, not proof of a saved recording. |
| Start recording | `hal://cam/0`, `record`, `args.action="start"` | Privacy-sensitive admin effect; explicit action proofs and approval required. Reply alone does not prove recording is active; native countdown can delay it. |
| Stop recording | Same route/method, `args.action="stop"` | Admin effect with action proofs. Reply alone does not verify a finalized, durable output file. |
| Camera stream | Separate data plane | Not implemented as a Fabric stream capability in this stage; never sent through pooled `/call`. |
| Screen capture | Pad SpringBoard `viz.screenshot` / reviewed renderer capture route | Distinct from camera media. Renderer capture can be black on the documented iOS build; verify what the route actually observes. |

Recording toggle, snapshot and unknown record actions are rejected. New action
IDs mean new control requests, not idempotent declarative state changes. The
native recorder's countdown/start/stop behavior still needs physical validation.

## Effect request envelope

Every command/admin effect requires caller-supplied `action_id`,
`request_digest` and `expires_at_ms` (Unix milliseconds). Reusing an action ID
with different content is rejected. The digest is `sha256:<lowercase hex>` over
the gateway's canonical JSON object containing:

```
endpoint, method, args, expected_boot_id, expires_at_ms,
preconditions, approval, timeout_ms
```

Use Python `halgw.request_digest(...)` for the current canonical encoding:
canonical endpoint, sorted keys, compact separators and ASCII escaping.
Cross-language callers must reproduce that encoding, including numeric forms;
the Go adapter forwards a supplied digest and does not mint authorization.
Unsupported nonempty preconditions are rejected. The explicit boot fence, when
provided and supported by the endpoint identity, is checked under the same
connection lock as dispatch.

Expiry is an admission and send-time deadline. It is **not a recording stop
time**. Bounded unattended recording needs a separate duration/session watchdog
and verified stop/output semantics before deployment. A replay that has expired
must not cause a new send.

An `approval` object is not an authenticated grant by itself. The composition
layer must install `set_authorizer` with scoped authentication and any required
coordinator/quorum checks. That integration is not completed here.

## Local action ledger and receipts

The gateway's action ledger is separate from Fabric's operational journal. It
guards local sends across gateway restarts using a persistent state path,
cross-process serialization and atomic/fsynced replacement. Corrupt/unreadable
state or a missing initialized ledger refuses effects. Losing the entire state
directory/host cannot be distinguished from a new installation: restoring or
migrating it requires an operator reconciliation procedure, never silent reset.

A prepared intent is persisted before attempting an effect. An uncertain
attempt is never resent automatically under the same ID. Transport replies,
delivery uncertainty and physical observation are separate facts. A successful
backend reply does not prove what appeared on a screen, that camera recording
started, or that a file became durable. Follow-up observation is required.

## Stream implementation gate

A future camera stream must define all of the following before advertising
availability: registry source identity and generation, authenticated stream
scope, session ID, format/codec, transport address, bounded lifetime, explicit
close, disconnect indication and resource cleanup. Reconnect must validate the
source generation and create a new session rather than silently binding an old
consumer to a replacement camera. Recording a stream is a separate authorized
effect; opening a view must not silently enable recording.

`input.subscribe` is likewise connection-owning and rejected on pooled RPC.
This separation fixes a protocol mismatch; it does not claim that a dedicated
stream implementation has been shipped.
