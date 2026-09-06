#!/usr/bin/env python3
"""Run one bounded local acceptance check; preserve command, output, status
and test counts (phase01_check.py discipline), and emit a journey/CT
coverage manifest mapping the executed cmd/fabricd e2e scenarios onto the
seven grand-plan journeys (Phase-9 acceptance-runner seed).

Usage:
  python3 scripts/phase9_acceptance.py <evidence-dir> <label> <cwd> [--] CMD...

The CMD should be a `go test -json ...` invocation so per-test events can be
counted and matched against the journey manifest. The runner writes:
  <evidence>/<label>.json            machine record (command, exit, counts)
  <evidence>/<label>.stdout|stderr   captured output
  <evidence>/<label>.manifest.json   journey -> evidence scenarios / gaps
Refuses to overwrite existing evidence.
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
        "evidence": [],
        "obligations": [],
        "pending": "proven in sched/placement/score suites (concurrent owner), not a fabricd e2e",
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
        "evidence": [],
        "obligations": [],
        "pending": "proven in sched score/evidence suites (concurrent owner), not a fabricd e2e",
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

    # Per-test counts from `go test -json` events.
    counts = collections.Counter()
    run_tests = []
    for line in stdout.splitlines():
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
    for suffix, content in (("stdout", stdout), ("stderr", stderr)):
        with (args.evidence / (args.label + "." + suffix)).open("xb") as stream:
            stream.write(content)

    # Journey/CT coverage manifest.
    executed = {name for name, _, action in run_tests if action == "pass"}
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

    with (args.evidence / (args.label + ".manifest.json")).open("x") as stream:
        json.dump(manifest, stream, indent=2)

    record = {
        "command": command,
        "cwd": str(args.cwd),
        "started_at": started,
        "duration_seconds": round(time.monotonic() - begin, 3),
        "exit_code": status,
        "counts": dict(counts),
        "scenarios_run": sorted({name for name, _, _ in run_tests}),
        "stdout_sha256": hashlib.sha256(stdout).hexdigest(),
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
    }
    print(json.dumps(summary, sort_keys=True))
    return 0 if status == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
