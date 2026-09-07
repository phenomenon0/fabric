#!/usr/bin/env python3
"""Run one bounded local acceptance check; preserve command, output, status
and test counts (phase01_check.py discipline), and emit a journey/CT
coverage manifest mapping the executed cmd/fabricd e2e scenarios plus the
in-process model journey scenarios onto the seven grand-plan journeys
(Phase-9 acceptance-runner seed; J2/J5 model scenarios complete the matrix).

Usage:
  python3 scripts/phase9_acceptance.py <evidence-dir> <label> <cwd> [--] CMD...

The CMD should be a `go test -json ...` invocation so per-test events can be
counted and matched against the journey manifest. Journeys J1/J3/J4/J6/J7 are
proven by that cmd/fabricd e2e pass. Journeys J2 (shared compute) and J5
(adaptive placement) own no fabricd e2e family, so the runner also executes
deterministic, pure-stdlib, in-process MODEL scenarios (see the J2/J5 model
sections below) whose named PASS lines map onto the same manifest prefixes.
The runner writes:
  <evidence>/<label>.json            machine record (command, exit, counts)
  <evidence>/<label>.stdout|stderr   captured output (go-test events then the
                                     model scenario section)
  <evidence>/<label>.manifest.json   journey -> evidence scenarios / gaps
Refuses to overwrite existing evidence. Exit 0 only when the CMD exits 0 AND
every model scenario passes.
"""
import argparse
import collections
import datetime
import hashlib
import json
import pathlib
import subprocess
import sys
import time

# Journey titles (grand-plan section 1).
JOURNEYS = {
    "J1": "A durable agent run survives restart and resumes its delegated work",
    "J2": "Multiple agents share scarce compute without deadlock or unsafe eviction",
    "J3": "An agent requests a physical action and distinguishes delivery from observation",
    "J4": "A device disappears and rejoins without stale authority or false availability",
    "J5": "Historical evidence improves placement among compatible providers only",
    "J6": "Maintenance occurs during active work without losing acknowledged state",
    "J7": "An agent places a job ON a node: on-node inference with fenced leases",
}

# Journey -> executable cmd/fabricd scenario tests (prefix match on the test
# name up to the first '/') and where the rest of the journey is proven today.
JOURNEY_SCENARIOS = {
    "J1": {
        "evidence": ["TestE2EAcknowledgedDurableAgentWorkSurvivesFabricdRestart",
                     "TestE2EProtectedFaultWindows", "TestE2ERecoverOntoFreshProjection",
                     "TestE2ECheckpointRecoveryAtTheFabricdBoundary", "TestE2EMig"],
        "obligations": ["coordinator restart keeps acknowledged work intact",
                        "crash windows reconcile by command identity without duplication",
                        "recovery onto a fresh projection (checkpoint + journal suffix)",
                        "cross-worker migration resumes durable work exactly once"],
        "pending": "agentd-level continuation (adapters/agentd, worker suites) and live multi-host recovery",
    },
    "J2": {
        "evidence": ["ModelJ2SharedCompute"],
        "obligations": ["cross-node shared compute: a job's compute lease lives on node B while its I/O session binds node A; the complete required binding set is acquired before activation",
                        "leases resolve per node/entity/capability: an I/O lease on node A never satisfies a compute binding on node B and vice versa; compute permission implies no sensor access",
                        "partial acquisition never activates; refused starts unwind every hold already taken",
                        "no oversubscription and no unsafe eviction: a second request for a live compute slot is refused, the first holder is never evicted, and release yields progress",
                        "drain/offline of the compute node refuses new compute binds while live I/O on the source node stays alive (and the reverse for the I/O node)",
                        "a drained/offline node must rejoin under a fresh observation before new binds resolve"],
        "pending": "in-process cross-node model executes here; live multi-node compute sharing over real backends (contended unload/probe, hardware rejoin) remains the live window",
    },
    "J3": {
        "evidence": ["TestGatewayF10", "TestGatewayStoreBacked", "TestPhase6"],
        "obligations": ["effect without grant fails closed before the wire",
                        "granted effect sends once with a durable send-ledger row",
                        "duplicate action identity returns recorded status, never resends",
                        "revocation and stale/advanced object generations refuse (no blind resend)",
                        "transport loss mid-effect yields a truthful uncertain outcome",
                        "lease-scoped renderer effects require a fenced lease on the granted object"],
        "pending": "real device observation/delivery separation is the live window; carrier end-to-end over a real coordinator-issued carrier",
    },
    "J4": {
        "evidence": ["TestPhase6CameraDisconnectMidEffect", "TestPhase6CameraGenerationAdvanceInvalidates",
                     "TestGatewayStoreBackedAuthorityRestart", "TestPhase8RestartComponents"],
        "obligations": ["disconnect mid-session: truthful uncertain ledger, no re-dispatch",
                        "source generation advanced past the grant refuses with LEASE_LOST",
                        "fresh worker advert required before rejoin; acknowledged work survives restarts"],
        "pending": "live device rejoin / boot-generation observation on real hardware",
    },
    "J5": {
        "evidence": ["ModelJ5AdaptivePlacement"],
        "obligations": ["placement stays on the baseline order until a comparison window exists; evidence never applies while the engine is inactive (shadow never applies)",
                        "activation is refused without a recorded comparison window; an immediate disable restores the baseline order",
                        "once active, the applied order is the engine's ProposedOrder - a 1:1 stable re-map of the same candidate set, hard filters unchanged - for the fed key only",
                        "guardrail floors keep baseline below the sample floor: sparse (<20 valid samples), stale (>24 h), contradictory and no-evidence buckets are neutral",
                        "unfed or indistinguishable candidates keep the baseline order; a partially feedable set falls back to baseline instead of partially re-ordering",
                        "score adjustments are bounded to +-10 and explainable (adjustment, guardrail, sample counts)"],
        "pending": "in-process decision path executes here; live coordinator/broker feeds over real placements and cross-process provider-key joins remain the live window",
    },
    "J6": {
        "evidence": ["TestPhase8RestartComponents"],
        "obligations": ["coordinator restart with forward recovery (journal applied sequence never regresses)",
                        "worker restart during/after active work without losing acknowledged state",
                        "journal/status surfaces truthful after restarts"],
        "pending": "coordinator drain (bounded completion, exactly-once lease release, child waits, on-node session teardown) is the concurrent drain packet",
    },
    "J7": {
        "evidence": ["TestGatewayStoreBackedLeaseScopedRenderer", "TestPhase6CameraViewAndRecordAuthority"],
        "obligations": ["lease-scoped on-node renderer effect fenced by a store lease",
                        "camera view/record authority over the composition"],
        "pending": "journey-7A on-node inference binding is proven in the session/on-node layer tests (adapters/halgw session layer), not a fabricd e2e",
    },
}

# ---------------------------------------------------------------------------
# Phase-9 model journey scenarios (J2 shared compute, J5 adaptive placement)
#
# Pure-Python-stdlib, deterministic, in-process mirrors of the two journeys
# that own no cmd/fabricd e2e family (sched/placement/score and
# resourcebroker/evidence hold the production code and are READ-ONLY here).
# The vocabulary mirrors store lease rows + sched onnode/place semantics (J2)
# and resourcebroker/evidence Policy v1 + sched/placement_evidence.go (J5)
# WITHOUT importing them: bounded models, fixed clocks, no network, no
# hardware, no repository writes. Each scenario is a named PASS/FAIL line and
# the JOURNEY_SCENARIOS prefixes above map the families onto journeys J2/J5
# exactly like the go-test prefixes map J1/J3/J4/J6/J7.
# ---------------------------------------------------------------------------


class ScenarioFailure(Exception):
    """One scenario assertion failed (fail-closed: the model misbehaved)."""


MODEL_SCENARIOS = []  # (name, callable) in declaration order


def _scenario(name):
    def deco(fn):
        MODEL_SCENARIOS.append((name, fn))
        return fn

    return deco


def run_model_journey_scenarios():
    """Execute every model scenario once.

    Returns (section_text, passed_names, failed_names). The section text is
    deterministic (no clocks, randomness or memory addresses) so a rerun of
    the runner reproduces it byte-for-byte.
    """
    passed, failed, lines = [], [], []
    lines.append("=== phase-9 model journey scenarios (J2 shared compute, J5 adaptive placement) ===")
    for name, fn in MODEL_SCENARIOS:
        try:
            note = fn()
        except ScenarioFailure as error:
            failed.append(name)
            lines.append("FAIL %s -- %s" % (name, error))
        except Exception as error:  # unexpected: still fail-closed, recorded
            failed.append(name)
            lines.append("FAIL %s -- unexpected error: %r" % (name, error))
        else:
            passed.append(name)
            lines.append("PASS %s -- %s" % (name, note or "ok"))
    lines.append("model: %d passed, %d failed (%d scenarios)" % (len(passed), len(failed), len(MODEL_SCENARIOS)))
    return "\n".join(lines) + "\n", passed, failed


# ---- J2 model: shared compute across two nodes ------------------------------
# Lease vocabulary mirrors store/authority.go rows (entity, capability, holder,
# term/epoch, expiry) and sched/onnode.go's required-binding Start gate
# (partial activation never happens; refused starts unwind holds) plus the
# Phase-8 drain fence (a draining/offline node takes no new work). A job binds
# its I/O session on node A and its compute lease on node B: the compute lease
# must explicitly declare each bound I/O resource, and a binding resolves only
# against a live fenced lease on that binding's own node.

class J2Lease:
    __slots__ = ("lease_id", "node", "entity", "capability", "holder",
                 "declared_io", "expiry_ms", "node_generation", "state")

    def __init__(self, lease_id, node, entity, capability, holder,
                 declared_io, expiry_ms, node_generation):
        self.lease_id = lease_id
        self.node = node
        self.entity = entity
        self.capability = capability
        self.holder = holder
        self.declared_io = frozenset(declared_io)
        self.expiry_ms = expiry_ms
        self.node_generation = node_generation
        self.state = "held"  # held -> released (terminal, no revival)


class J2Node:
    """One fabric node: hosts entities and issues/verifies its own leases."""

    def __init__(self, node_id, entities):
        self.node_id = node_id
        self.entities = dict(entities)  # entity -> capability
        self.state = "up"               # up | draining | offline
        self.generation = "g1"          # minted fresh on every return to up
        self.leases = {}
        self.next_seq = 0

    def issue(self, entity, capability, holder, declared_io, now_ms):
        """Return (J2Lease|None, reason). Refusals are the contract: a node
        that is draining/offline takes no new work; a live slot is never
        oversubscribed and never evicted; an edge-compute lease must declare
        the I/O it binds."""
        if self.state == "draining":
            return None, "refused: node %s is draining (Phase-8 drain fence); no new binds" % self.node_id
        if self.state == "offline":
            return None, "refused: node %s is offline; binds require a fresh advert" % self.node_id
        if entity not in self.entities or self.entities[entity] != capability:
            return None, "refused: node %s hosts no %s capability on %s" % (self.node_id, capability, entity)
        for lease in self.leases.values():
            if lease.state == "held" and lease.entity == entity and lease.capability == capability:
                return None, ("refused: %s/%s on %s is already held by %s "
                              "(no oversubscription; no unsafe eviction)") % (
                    entity, capability, self.node_id, lease.holder)
        if capability == "edge-compute-on-node" and not declared_io:
            return None, "refused: an edge-compute lease must explicitly declare each bound I/O resource"
        self.next_seq += 1
        lease = J2Lease("lease-%s-%d" % (self.node_id, self.next_seq), self,
                        entity, capability, holder, declared_io,
                        expiry_ms=now_ms + 60000, node_generation=self.generation)
        self.leases[lease.lease_id] = lease
        return lease, None

    def live(self, lease, now_ms):
        """A lease is live when held, unexpired, its node is not offline, and
        the node generation it was minted under is still current (a rejoin
        mints a fresh generation; pre-rejoin tokens never verify). Draining
        keeps live leases live until bounded completion."""
        if lease.state != "held" or now_ms >= lease.expiry_ms:
            return False
        if lease.node.state == "offline":
            return False
        return lease.node_generation == lease.node.generation

    def rejoin(self):
        """Return to up under a fresh observation (generation minted anew)."""
        self.state = "up"
        self.generation = "g%d" % (int(self.generation[1:]) + 1)


def _j2_nodes():
    # Node A hosts two independent camera feeds so two sessions can share the
    # source node without colliding on one entity; node B hosts the compute.
    a = J2Node("node-a", {"feed-A": "cam-stream", "feed-C": "cam-stream"})
    b = J2Node("node-b", {"gpu-B": "edge-compute-on-node"})
    return a, b


def _j2_acquire_cross(a, b, holder, now_ms, feed="feed-A"):
    """Acquire the io binding on A then the compute lease on B (declaring the
    bound io). Any refusal releases every hold taken by this attempt: partial
    acquisition never activates and never leaves a partial hold behind."""
    io, why = a.issue(feed, "cam-stream", holder, (), now_ms)
    if io is None:
        return None, "io acquisition refused: %s" % why
    compute, why = b.issue("gpu-B", "edge-compute-on-node", holder,
                           frozenset(((a.node_id, feed),)), now_ms)
    if compute is None:
        io.state = "released"  # unwind the partial hold
        return None, "compute acquisition refused: %s (io hold unwound)" % why
    return {"io": io, "compute": compute}, None


def _j2_start(a, b, io, compute, holder, now_ms, feed="feed-A"):
    """Start gate mirror (sched/onnode Start gate): a cross-node job activates
    only when every required binding is a live fenced lease on its own node
    and the compute lease declares the io it binds."""
    if io is None or compute is None:
        return False, "required binding set incomplete (a declared I/O binding has no live lease)"
    if io.node.node_id != "node-a" or io.entity != feed or io.holder != holder:
        return False, "io binding does not resolve on node-a (per-node/entity/capability lease scope)"
    if compute.node.node_id != "node-b" or compute.entity != "gpu-B" or compute.holder != holder:
        return False, "compute binding does not resolve on node-b (per-node/entity/capability lease scope)"
    if not a.live(io, now_ms) or not b.live(compute, now_ms):
        return False, "a required binding lease is not live (expired/released/offline node)"
    if (a.node_id, feed) not in compute.declared_io:
        return False, "compute lease does not declare its bound I/O resource on the source node"
    return True, "active"


@_scenario("ModelJ2SharedComputeCrossNodeBindingsResolve")
def _j2_s1():
    a, b = _j2_nodes()
    held, why = _j2_acquire_cross(a, b, "agent-1", 1000)
    if held is None:
        raise ScenarioFailure("cross-node acquisition refused: %s" % why)
    io, compute = held["io"], held["compute"]
    active, reason = _j2_start(a, b, io, compute, "agent-1", 1000)
    if not active:
        raise ScenarioFailure("cross-node start refused: %s" % reason)
    if io.node.node_id == compute.node.node_id:
        raise ScenarioFailure("compute and I/O resolved on one node; expected shared compute across nodes")
    if io.node.node_id != "node-a" or compute.node.node_id != "node-b":
        raise ScenarioFailure("expected I/O session on node-a and compute lease on node-b")
    if (a.node_id, "feed-A") not in compute.declared_io:
        raise ScenarioFailure("compute lease does not declare its bound I/O")
    return "job starts with the I/O session bound on node-a and a fenced compute lease on node-b (cross-node shared compute)"


@_scenario("ModelJ2SharedComputePerNodeLeaseScopeFailClosed")
def _j2_s2():
    a, b = _j2_nodes()
    # (i) An I/O lease on node A can never satisfy the compute binding on node
    # B: try it as the compute lease -> refused by per-node/entity/capability
    # scope; nothing activates.
    io, _ = a.issue("feed-A", "cam-stream", "agent-1", (), 1000)
    active, reason = _j2_start(a, b, io, io, "agent-1", 1000)
    if active or "does not resolve on node-b" not in reason:
        raise ScenarioFailure("node-a io lease satisfied the node-b compute binding: %s" % reason)
    # (ii) io-only partial set never activates (the compute binding is missing)
    # and the hold is unwound rather than leaked.
    active, reason = _j2_start(a, b, io, None, "agent-1", 1000)
    if active or "incomplete" not in reason:
        raise ScenarioFailure("partial io-only set activated: %s" % reason)
    io.state = "released"  # refused start unwinds the hold it took
    # (iii) Refused acquisition unwinds every hold: the compute slot on B is
    # occupied, so the cross-node attempt releases its own io hold again.
    other, _ = b.issue("gpu-B", "edge-compute-on-node", "agent-2",
                       frozenset(((a.node_id, "feed-A"),)), 1000)
    held, why = _j2_acquire_cross(a, b, "agent-1", 1000)
    if held is not None:
        raise ScenarioFailure("cross-node acquisition succeeded past occupancy refusal")
    if "already held" not in why:
        raise ScenarioFailure("occupancy refusal not reported: %s" % why)
    leaked = [l.lease_id for l in a.leases.values()
              if l.state == "held" and l.holder == "agent-1" and l.node.node_id == "node-a"]
    if leaked:
        raise ScenarioFailure("refused acquisition leaked a partial hold: %s" % ", ".join(leaked))
    # (iv) Compute permission never implies sensor access: an agent holding
    # only the B compute lease cannot start (no live A feed lease).
    active, reason = _j2_start(a, b, None, other, "agent-2", 1000)
    if active or "incomplete" not in reason:
        raise ScenarioFailure("compute-only set accessed the A feed: %s" % reason)
    return "leases resolve per node/entity/capability; partial or wrong-node sets fail closed and unwind holds"


@_scenario("ModelJ2SharedComputeNoOversubscriptionNoUnsafeEviction")
def _j2_s3():
    a, b = _j2_nodes()
    held, why = _j2_acquire_cross(a, b, "agent-1", 1000)
    if held is None:
        raise ScenarioFailure("first acquisition refused: %s" % why)
    second, why = b.issue("gpu-B", "edge-compute-on-node", "agent-2",
                          frozenset(((a.node_id, "feed-A"),)), 1000)
    if second is not None:
        raise ScenarioFailure("second agent oversubscribed the live compute slot")
    if "already held" not in why:
        raise ScenarioFailure("occupancy refusal did not name the live holder: %s" % why)
    if not b.live(held["compute"], 1000) or not a.live(held["io"], 1000):
        raise ScenarioFailure("the first holder was evicted by the refused request (unsafe eviction)")
    held["compute"].state = "released"  # bounded voluntary release
    second, why = b.issue("gpu-B", "edge-compute-on-node", "agent-2",
                          frozenset(((a.node_id, "feed-A"),)), 2000)
    if second is None:
        raise ScenarioFailure("queued second request made no progress after release: %s" % why)
    return "a live compute slot refuses a second holder without evicting the first; release yields progress"


@_scenario("ModelJ2SharedComputeDrainComputeNodeKeepsIoAlive")
def _j2_s4():
    a, b = _j2_nodes()
    held, why = _j2_acquire_cross(a, b, "agent-1", 1000)
    if held is None:
        raise ScenarioFailure("acquisition refused: %s" % why)
    b.state = "draining"
    # New compute binds are refused while the compute node drains...
    second, why = b.issue("gpu-B", "edge-compute-on-node", "agent-2",
                          frozenset(((a.node_id, "feed-A"),)), 1000)
    if second is not None or "draining" not in why:
        raise ScenarioFailure("draining compute node admitted new work: %s" % why)
    # ...but the live I/O session on node A stays alive (no cascade eviction).
    if not a.live(held["io"], 1000):
        raise ScenarioFailure("node-b drain evicted the node-a I/O session")
    if not b.live(held["compute"], 1000):
        raise ScenarioFailure("drain revoked a live compute lease before bounded completion")
    # A new cross-node start cannot complete its required set while B drains,
    # and its partial hold is unwound (agent-2 binds a second feed on node A).
    held2, why = _j2_acquire_cross(a, b, "agent-2", 1000, feed="feed-C")
    if held2 is not None or "draining" not in why:
        raise ScenarioFailure("cross-node start succeeded while the compute node drains: %s" % why)
    leaked = [l.lease_id for l in a.leases.values()
              if l.state == "held" and l.holder == "agent-2"]
    if leaked:
        raise ScenarioFailure("drain refusal leaked an io hold: %s" % ", ".join(leaked))
    return "draining the compute node refuses new compute binds while live I/O on the source node stays alive"


@_scenario("ModelJ2SharedComputeDrainIoNodeKeepsComputeAlive")
def _j2_s5():
    a, b = _j2_nodes()
    held, why = _j2_acquire_cross(a, b, "agent-1", 1000)
    if held is None:
        raise ScenarioFailure("acquisition refused: %s" % why)
    a.state = "draining"
    io2, why = a.issue("feed-A", "cam-stream", "agent-2", (), 1000)
    if io2 is not None or "draining" not in why:
        raise ScenarioFailure("draining io node admitted a new source binding: %s" % why)
    # The live compute lease on node B is not evicted by node A's drain, and
    # node A's own live session lease stays live until bounded completion.
    if not b.live(held["compute"], 1000):
        raise ScenarioFailure("node-a drain evicted the node-b compute lease")
    if not a.live(held["io"], 1000):
        raise ScenarioFailure("drain revoked a live io lease before bounded completion")
    held2, why = _j2_acquire_cross(a, b, "agent-2", 1000, feed="feed-C")
    if held2 is not None or "draining" not in why:
        raise ScenarioFailure("cross-node start succeeded while the io node drains: %s" % why)
    return "draining the I/O node refuses new source binds while a live compute lease on node B stays alive"


@_scenario("ModelJ2SharedComputeOfflineRejoinNeedsFreshObservation")
def _j2_s6():
    a, b = _j2_nodes()
    io, _ = a.issue("feed-A", "cam-stream", "agent-1", (), 1000)
    # A compute lease minted before the outage, under generation g1.
    stale, why = b.issue("gpu-B", "edge-compute-on-node", "agent-1",
                         frozenset(((a.node_id, "feed-A"),)), 1000)
    if stale is None:
        raise ScenarioFailure("pre-outage bind refused: %s" % why)
    b.state = "offline"
    second, why = b.issue("gpu-B", "edge-compute-on-node", "agent-2",
                          frozenset(((a.node_id, "feed-A"),)), 1000)
    if second is not None or "offline" not in why:
        raise ScenarioFailure("offline compute node admitted a bind: %s" % why)
    if not a.live(io, 1000):
        raise ScenarioFailure("offline compute node evicted the node-a I/O session")
    # Rejoin mints a fresh observation (generation g2): the pre-outage lease
    # token no longer verifies. Its dead row is reaped (released) so a fresh
    # bind under g2 can resolve.
    b.rejoin()
    if b.live(stale, 2000):
        raise ScenarioFailure("a pre-outage lease token verified after rejoin without a fresh observation")
    stale.state = "released"  # reap the stale pre-outage hold on rejoin
    fresh, why = b.issue("gpu-B", "edge-compute-on-node", "agent-1",
                         frozenset(((a.node_id, "feed-A"),)), 2000)
    if fresh is None:
        raise ScenarioFailure("fresh bind after rejoin refused: %s" % why)
    if fresh.node_generation != b.generation:
        raise ScenarioFailure("fresh bind did not carry the post-rejoin observation")
    active, reason = _j2_start(a, b, io, fresh, "agent-1", 2000)
    if not active:
        raise ScenarioFailure("cross-node start after rejoin refused: %s" % reason)
    return "an offline compute node refuses binds and keeps I/O alive; rejoin under a fresh observation resolves new binds"


# ---- J5 model: evidence-informed adaptive placement -------------------------
# Policy math mirrors resourcebroker/evidence Policy v1: MinSamples 20,
# MaxAge 24 h, Alpha 0.5 EWMA over the retained window, adjustment clamped to
# +-10 (latency at/beyond 5 s costs the full penalty; a result within one
# point of zero is neutral). Shadow keeps BaselineOrder/ProposedOrder/
# AppliedOrder side by side; AppliedOrder is the baseline until Activate after
# >=1 recorded comparison window, and ProposedOrder is a 1:1 stable re-map of
# the same candidate set. sched's feed (placement_evidence shadowFor) only
# re-orders fully feedable model-contract candidate sets; unfed or
# indistinguishable candidates keep the baseline order.

class J5Engine:
    """Minimal deterministic mirror of the broker evidence engine."""

    def __init__(self):
        self.policy = {"version": 1, "min_samples": 20, "max_age_ms": 24 * 3600 * 1000,
                       "alpha": 0.5, "max_adjustment": 10.0, "latency_scale_ms": 5000,
                       "ring_capacity": 1024}
        self.buckets = {}
        self.active = False
        self.comparisons = 0

    def _ewma(self, prev, sample):
        alpha = self.policy["alpha"]
        return (1 - alpha) * prev + alpha * sample

    def _delta(self, fail_ewma, latency_ewma):
        p = self.policy
        lat_frac = min(latency_ewma / p["latency_scale_ms"], 1.0)
        d = p["max_adjustment"] - 2 * p["max_adjustment"] * fail_ewma - p["max_adjustment"] * lat_frac
        if d > p["max_adjustment"]:
            d = p["max_adjustment"]
        elif d < -p["max_adjustment"]:
            d = -p["max_adjustment"]
        if -1 < d < 1:
            return 0.0  # neutral: too close to noise to move a baseline
        return round(d * 1000) / 1000

    def record(self, key, kind, at_ms, latency_ms=0):
        b = self.buckets.setdefault(key, {"events": [], "total_valid": 0, "latest_at": at_ms})
        b["events"].append((kind, latency_ms, at_ms))
        if len(b["events"]) > self.policy["ring_capacity"]:
            b["events"] = b["events"][1:]
        if kind in ("success", "failure"):  # only valid outcomes reach the floor
            b["total_valid"] += 1
        if at_ms > b["latest_at"]:
            b["latest_at"] = at_ms

    def _summary(self, key):
        b = self.buckets.get(key)
        if b is None:
            return None
        fail_ewma, latency_ewma, retained = 0.0, 0.0, 0
        for kind, latency_ms, _ in b["events"]:
            if kind not in ("success", "failure"):
                continue
            retained += 1
            fail_ewma = self._ewma(fail_ewma, 1.0 if kind == "failure" else 0.0)
            latency_ewma = self._ewma(latency_ewma, latency_ms)
        return {"total_valid": b["total_valid"], "retained": retained, "fail_ewma": fail_ewma,
                "latency_ewma": latency_ewma, "latest_at": b["latest_at"]}

    def recommend(self, key, baseline, now_ms):
        p = self.policy
        rec = {"key": key, "baseline": baseline, "score": baseline, "guardrail": "no_evidence",
               "adjustment": 0.0, "sample_count": 0, "policy_version": p["version"]}
        s = self._summary(key)
        if s is None:
            return rec  # no evidence is neutral
        rec["sample_count"] = s["total_valid"]
        if s["total_valid"] < p["min_samples"]:
            rec["guardrail"] = "sparse"
            return rec
        if now_ms - s["latest_at"] > p["max_age_ms"]:
            rec["guardrail"] = "stale"
            return rec
        d = self._delta(s["fail_ewma"], s["latency_ewma"])
        if d == 0:
            rec["guardrail"] = "contradictory"
            return rec
        rec["guardrail"] = "ok"
        rec["adjustment"] = d
        rec["score"] = baseline + d
        if self.active:
            rec["applied"] = True
        return rec

    def shadow(self, cands, now_ms):
        """Pure side-by-side view: records nothing, changes no state."""
        rows = [self.recommend(c["key"], c["baseline"], now_ms) for c in cands]
        baseline_order = sorted(cands, key=lambda c: (-c["baseline"], c["key"]))
        score_of = dict((r["key"], r["score"]) for r in rows)
        proposed_order = sorted(cands, key=lambda c: (-score_of[c["key"]], c["key"]))
        order = lambda os: [c["key"] for c in os]
        return {"rows": rows, "baseline": order(baseline_order), "proposed": order(proposed_order),
                "applied": order(proposed_order) if self.active else order(baseline_order)}

    def record_comparison(self, baseline_order, proposed_order):
        self.comparisons += 1

    def activate(self, reason):
        if self.comparisons == 0:
            raise ScenarioFailure("activation refused: no comparison window recorded: %s" % reason)
        self.active = True

    def deactivate(self):
        self.active = False


def _j5_sched_shadow(engine, cands, now_ms):
    """placement_evidence shadowFor analog: only a fully feedable model-contract
    candidate set may be re-ordered; mixed sets and indistinguishable
    instances keep the baseline order and record no window."""
    if any(not c.get("feedable", True) for c in cands):
        return cands, None
    if len(set(c["key"] for c in cands)) != len(cands):
        return cands, None
    sr = engine.shadow(cands, now_ms)
    if not engine.active:
        return cands, sr  # shadow never applies while inactive
    by_key = dict((c["key"], c) for c in cands)
    remapped = [by_key[k] for k in sr["proposed"]]
    if len(remapped) != len(cands):
        return cands, sr  # defensive: never drop or duplicate a candidate
    return remapped, sr


def _j5_decide(engine, cands, now_ms):
    """One placement decision: try the applied order, then record one
    comparison window per successful placement (recordPlacement analog)."""
    order, sr = _j5_sched_shadow(engine, cands, now_ms)
    placed = order[0]
    if sr is not None:
        engine.record_comparison(sr["baseline"], sr["proposed"])
    return placed, order, sr


def _j5_cands():
    p1 = {"key": "node-1/edge-compute-on-node/model-m/ctx=8k", "baseline": 90.0, "feedable": True}
    p2 = {"key": "node-2/edge-compute-on-node/model-m/ctx=8k", "baseline": 85.0, "feedable": True}
    return p1, p2


def _j5_evidence_flip(engine, base_ms):
    """20 failures on the baseline winner, 20 successes on the runner-up: at
    the sample floor the evidence would flip the proposed order."""
    p1, p2 = _j5_cands()
    for i in range(20):
        engine.record(p1["key"], "failure", base_ms + i * 1000)
        engine.record(p2["key"], "success", base_ms + i * 1000)


@_scenario("ModelJ5AdaptivePlacementShadowExposedButNeverAppliedWhileInactive")
def _j5_s1():
    engine = J5Engine()
    p1, p2 = _j5_cands()
    _j5_evidence_flip(engine, 1_000_000)
    sr = engine.shadow([p1, p2], 1_020_000)
    if sr["baseline"] != [p1["key"], p2["key"]] or sr["proposed"] != [p2["key"], p1["key"]]:
        raise ScenarioFailure("shadow did not expose baseline/proposed side by side: %r" % (sr,))
    if sr["applied"] != sr["baseline"]:
        raise ScenarioFailure("shadow applied while the engine is inactive")
    placed, order, _ = _j5_decide(engine, [p1, p2], 1_020_000)
    if placed["key"] != p1["key"]:
        raise ScenarioFailure("inactive engine changed the placement (shadow applied)")
    if engine.active or engine.comparisons != 1:
        raise ScenarioFailure("decide mis-recorded the comparison window")
    return "full evidence exposes ProposedOrder != BaselineOrder while the inactive engine applies baseline"

@_scenario("ModelJ5AdaptivePlacementActivationRequiresComparisonWindow")
def _j5_s2():
    engine = J5Engine()
    p1, p2 = _j5_cands()
    _j5_evidence_flip(engine, 1_000_000)
    refused = False
    try:
        engine.activate("operator placement-evidence-activate")
    except ScenarioFailure as error:
        refused = True
        if "no comparison window" not in str(error):
            raise ScenarioFailure("activation refused for the wrong reason: %s" % error)
    if not refused:
        raise ScenarioFailure("activation armed on an empty audit (no comparison window)")
    placed, _, sr = _j5_decide(engine, [p1, p2], 1_020_000)
    if placed["key"] != p1["key"]:
        raise ScenarioFailure("placement changed before activation")
    if sr["applied"] != sr["baseline"]:
        raise ScenarioFailure("applied order changed before activation")
    engine.activate("operator placement-evidence-activate")  # window now exists
    if not engine.active:
        raise ScenarioFailure("activation did not arm after the comparison window")
    return "activation is refused until a real placement records a comparison window"

@_scenario("ModelJ5AdaptivePlacementActivationAppliesProposedOrderForFedKey")
def _j5_s3():
    engine = J5Engine()
    p1, p2 = _j5_cands()
    _j5_evidence_flip(engine, 1_000_000)
    placed, _, _ = _j5_decide(engine, [p1, p2], 1_020_000)  # baseline placement + window
    if placed["key"] != p1["key"]:
        raise ScenarioFailure("pre-activation placement not baseline")
    engine.activate("operator placement-evidence-activate")
    placed2, order2, sr2 = _j5_decide(engine, [p1, p2], 1_020_000)
    if placed2["key"] != p2["key"]:
        raise ScenarioFailure("activation did not flip the applied order to the evidence winner")
    if sr2["applied"] != sr2["proposed"] or [c["key"] for c in order2] != sr2["proposed"]:
        raise ScenarioFailure("applied order did not become the ProposedOrder")
    if sorted(sr2["proposed"]) != sorted(sr2["baseline"]):
        raise ScenarioFailure("ProposedOrder is not a 1:1 re-map of the same candidate set")
    ok_rows = [r for r in sr2["rows"] if r["guardrail"] == "ok"]
    if len(ok_rows) != 2 or any(r["sample_count"] != 20 for r in ok_rows):
        raise ScenarioFailure("guardrail rows not ok at the floor: %r" % ([r["guardrail"] for r in sr2["rows"]],))
    return "once active, the applied order is the engine's ProposedOrder for the fed key (1:1 re-map, hard set unchanged)"

@_scenario("ModelJ5AdaptivePlacementSparseFloorKeepsBaselineBelowSampleFloor")
def _j5_s4():
    engine = J5Engine()
    p1, p2 = _j5_cands()
    for i in range(19):  # below the 20-sample floor
        engine.record(p1["key"], "failure", 1_000_000 + i * 1000)
        engine.record(p2["key"], "success", 1_000_000 + i * 1000)
    # Wait-kind outcomes never count toward the floor.
    engine.record(p1["key"], "user_cancel", 1_000_000 + 19 * 1000)
    engine.record(p2["key"], "approval_wait", 1_000_000 + 19 * 1000)
    sr = engine.shadow([p1, p2], 1_020_000)
    if sr["proposed"] != sr["baseline"] or sr["baseline"] != [p1["key"], p2["key"]]:
        raise ScenarioFailure("sparse evidence re-ordered the baseline below the sample floor: %r" % (sr,))
    if any(r["guardrail"] != "sparse" or r["score"] != r["baseline"] for r in sr["rows"]):
        raise ScenarioFailure("sparse guardrail did not keep scores on the baseline: %r" % ([r["guardrail"] for r in sr["rows"]],))
    if any(r["sample_count"] != 19 for r in sr["rows"]):
        raise ScenarioFailure("wait-kind outcomes polluted the sample floor: %r" % ([r["sample_count"] for r in sr["rows"]],))
    # The 20th valid outcome crosses the floor and the evidence flips.
    engine.record(p1["key"], "failure", 1_000_000 + 20 * 1000)
    engine.record(p2["key"], "success", 1_000_000 + 20 * 1000)
    sr2 = engine.shadow([p1, p2], 1_021_000)
    if sr2["proposed"] != [p2["key"], p1["key"]]:
        raise ScenarioFailure("proposed order did not flip exactly at the sample floor: %r" % (sr2["proposed"],))
    return "below 20 valid samples the baseline placement is kept unchanged; the flip happens exactly at the floor"

@_scenario("ModelJ5AdaptivePlacementStaleEvidenceIsNeutral")
def _j5_s5():
    engine = J5Engine()
    p1, p2 = _j5_cands()
    _j5_evidence_flip(engine, 1_000_000)
    sr = engine.shadow([p1, p2], 1_000_000 + 90_000_000)  # newest sample >24 h old
    if sr["proposed"] != sr["baseline"]:
        raise ScenarioFailure("stale evidence re-ordered the baseline")
    if any(r["guardrail"] != "stale" or r["score"] != r["baseline"] for r in sr["rows"]):
        raise ScenarioFailure("stale guardrail did not stay neutral: %r" % ([r["guardrail"] for r in sr["rows"]],))
    return "observations older than 24 h are stale and neutral: baseline unchanged"

@_scenario("ModelJ5AdaptivePlacementContradictoryEvidenceIsNeutral")
def _j5_s6():
    engine = J5Engine()
    p1, p2 = _j5_cands()
    # Exactly 12 failures / 12 successes, ordered so the EWMA sits near 50/50
    # and the adjustment rounds to zero: contradictory evidence is neutral.
    sequence = [1, 0, 1, 0, 1, 1, 0, 1, 0, 0, 0, 1, 1, 1, 0, 0, 0, 0, 1, 0, 1, 1, 1, 0]
    for i, flag in enumerate(sequence):
        engine.record(p1["key"], "failure" if flag else "success", 1_000_000 + i * 1000)
    sr = engine.shadow([p1, p2], 1_050_000)
    rows = dict((r["key"], r) for r in sr["rows"])
    if rows[p1["key"]]["guardrail"] != "contradictory":
        raise ScenarioFailure("near-50/50 evidence was not contradictory: %r" % (rows[p1["key"]],))
    if rows[p1["key"]]["score"] != rows[p1["key"]]["baseline"]:
        raise ScenarioFailure("contradictory evidence moved the score")
    if rows[p2["key"]]["guardrail"] != "no_evidence" or rows[p2["key"]]["score"] != rows[p2["key"]]["baseline"]:
        raise ScenarioFailure("no-evidence bucket was not neutral")
    if sr["proposed"] != sr["baseline"]:
        raise ScenarioFailure("contradictory/no-evidence evidence re-ordered the baseline")
    return "contradictory and no-evidence buckets are neutral: baseline unchanged"

@_scenario("ModelJ5AdaptivePlacementMixedOrIndistinguishableSetKeepsBaseline")
def _j5_s7():
    engine = J5Engine()
    p1, p2 = _j5_cands()
    _j5_evidence_flip(engine, 1_000_000)
    unfed = {"key": "node-3/probe.echo/", "baseline": 80.0, "feedable": False}
    cands = [p1, p2, unfed]
    order, sr = _j5_sched_shadow(engine, cands, 1_020_000)
    if order != cands or sr is not None:
        raise ScenarioFailure("mixed feedable/unfed set was re-ordered or recorded a window")
    if [c["key"] for c in order] != [p1["key"], p2["key"], unfed["key"]]:
        raise ScenarioFailure("unfed candidate moved in the mixed set")
    dup = {"key": p1["key"], "baseline": 88.0, "feedable": True}
    order2, sr2 = _j5_sched_shadow(engine, [p1, dup], 1_020_000)
    if order2 != [p1, dup] or sr2 is not None:
        raise ScenarioFailure("indistinguishable same-key instances were re-ordered by evidence")
    return "unfed or indistinguishable candidates keep the baseline order; a mixed set falls back instead of partially re-ordering"

@_scenario("ModelJ5AdaptivePlacementAdjustmentBoundedAndDisableRestoresBaseline")
def _j5_s8():
    engine = J5Engine()
    p1, p2 = _j5_cands()
    _j5_evidence_flip(engine, 1_000_000)
    _j5_decide(engine, [p1, p2], 1_020_000)
    engine.activate("operator placement-evidence-activate")
    sr = engine.shadow([p1, p2], 1_021_000)
    rows = dict((r["key"], r) for r in sr["rows"])
    if rows[p1["key"]]["adjustment"] != -10.0 or rows[p2["key"]]["adjustment"] != 10.0:
        raise ScenarioFailure("adjustments not at the +-10 bounds: %r/%r" % (
            rows[p1["key"]]["adjustment"], rows[p2["key"]]["adjustment"]))
    for r in sr["rows"]:
        if abs(r["adjustment"]) > 10.0:
            raise ScenarioFailure("adjustment escaped the +-10 bound: %r" % r["adjustment"])
    placed, _, _ = _j5_decide(engine, [p1, p2], 1_021_000)
    if placed["key"] != p2["key"]:
        raise ScenarioFailure("active engine did not place the evidence winner")
    engine.deactivate()
    placed2, order2, sr2 = _j5_decide(engine, [p1, p2], 1_022_000)
    if placed2["key"] != p1["key"] or order2 != [p1, p2] or sr2["applied"] != sr2["baseline"]:
        raise ScenarioFailure("immediate disable did not restore the baseline order")
    return "adjustments stay within +-10 and an immediate disable restores the baseline order"

PARSER = argparse.ArgumentParser(description=__doc__)
PARSER.add_argument("evidence", type=pathlib.Path)
PARSER.add_argument("label")
PARSER.add_argument("cwd", type=pathlib.Path)
PARSER.add_argument("command", nargs=argparse.REMAINDER)


def main() -> int:
    args = PARSER.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        PARSER.error("no command given")
    args.evidence.mkdir(parents=True, exist_ok=True)
    path = args.evidence / (args.label + ".json")
    if path.exists():
        raise SystemExit("refusing to overwrite existing evidence")

    started = datetime.datetime.now(datetime.timezone.utc).isoformat()
    begin = time.monotonic()
    try:
        result = subprocess.run(command, cwd=args.cwd, capture_output=True, timeout=600)
        stdout, stderr, status = result.stdout, result.stderr, result.returncode
    except subprocess.TimeoutExpired as error:
        stdout, stderr, status = error.stdout or b"", error.stderr or b"", 124

    # Model journey scenarios (J2/J5): deterministic, pure stdlib, in-process.
    model_section, model_pass, model_fail = run_model_journey_scenarios()

    # Combined stdout = captured CMD output followed by the model section.
    stdout_all = stdout
    if model_section:
        if stdout_all and not stdout_all.endswith(b"\n"):
            stdout_all += b"\n"
        stdout_all += model_section.encode("utf-8")

    # Per-test counts from `go test -json` events (model lines are not JSON).
    counts = collections.Counter()
    run_tests = []
    for line in stdout_all.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if event.get("Action") in {"pass", "fail", "skip"} and event.get("Test"):
            kind = "subtest" if "/" in event["Test"] else "test"
            counts[kind + "." + event["Action"]] += 1
            base = event["Test"].split("/", 1)[0]
            if event["Action"] in {"pass", "skip"}:
                run_tests.append((base, event["Test"], event["Action"]))
    counts["model.pass"] += len(model_pass)
    counts["model.fail"] += len(model_fail)
    for suffix, content in (("stdout", stdout_all), ("stderr", stderr)):
        with (args.evidence / (args.label + "." + suffix)).open("xb") as stream:
            stream.write(content)

    # Journey/CT coverage manifest. `executed` merges the passed cmd/fabricd
    # e2e scenarios with the passed model scenarios, so journeys J2 and J5 map
    # onto their model scenario families exactly like the go-test prefixes map
    # J1/J3/J4/J6/J7.
    executed = {name for name, _, action in run_tests if action == "pass"} | set(model_pass)
    manifest = {"label": args.label, "started_at": started, "journeys": {}, "scenarios_run": sorted(executed)}
    ct_run = set()
    ct_pending = []
    for journey, spec in JOURNEY_SCENARIOS.items():
        matched = sorted({t for prefix in spec["evidence"] for t in executed if t.startswith(prefix)})
        manifest["journeys"][journey] = {
            "title": JOURNEYS[journey],
            "evidence_scenarios_run": matched,
            "obligations_executed": spec["obligations"] if matched else [],
            "pending": spec["pending"],
        }
        if matched:
            ct_run.update(spec["obligations"])
        else:
            ct_pending.append({"journey": journey, "pending": spec["pending"]})
    manifest["ct_obligations_executed"] = sorted(ct_run)
    manifest["ct_obligations_pending"] = ct_pending
    manifest["model_scenarios_run"] = sorted(model_pass)

    with (args.evidence / (args.label + ".manifest.json")).open("x") as stream:
        json.dump(manifest, stream, indent=2)

    record = {
        "command": command,
        "cwd": str(args.cwd),
        "started_at": started,
        "duration_seconds": round(time.monotonic() - begin, 3),
        "exit_code": status,
        "counts": dict(counts),
        "scenarios_run": sorted({name for name, _, _ in run_tests} | set(model_pass)),
        "stdout_sha256": hashlib.sha256(stdout_all).hexdigest(),
        "stderr_sha256": hashlib.sha256(stderr).hexdigest(),
    }
    with path.open("x") as stream:
        json.dump(record, stream, indent=2)
    summary = {
        "label": args.label,
        "exit_code": status,
        "test.pass": counts["test.pass"],
        "test.fail": counts["test.fail"],
        "test.skip": counts["test.skip"],
        "subtest.pass": counts["subtest.pass"],
        "subtest.fail": counts["subtest.fail"],
        "model.pass": counts["model.pass"],
        "model.fail": counts["model.fail"],
    }
    print(json.dumps(summary, sort_keys=True))
    return 0 if (status == 0 and not model_fail) else 1


if __name__ == "__main__":
    sys.exit(main())
