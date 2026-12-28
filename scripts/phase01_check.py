#!/usr/bin/env python3
"""Run one bounded local check; preserve command, output, status and test counts."""
import argparse
import collections
import datetime
import hashlib
import json
import pathlib
import subprocess
import time

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("evidence", type=pathlib.Path)
parser.add_argument("label")
parser.add_argument("cwd", type=pathlib.Path)
parser.add_argument("command", nargs=argparse.REMAINDER)
args = parser.parse_args()
command = args.command[1:] if args.command[:1] == ["--"] else args.command
args.evidence.mkdir(parents=True, exist_ok=True)
path = args.evidence / (args.label + ".json")
if path.exists():
    raise SystemExit("refusing to overwrite existing evidence")
started = datetime.datetime.now(datetime.timezone.utc).isoformat()
begin = time.monotonic()
try:
    result = subprocess.run(command, cwd=args.cwd, capture_output=True, timeout=300)
    stdout, stderr, status = result.stdout, result.stderr, result.returncode
except subprocess.TimeoutExpired as error:
    stdout, stderr, status = error.stdout or b"", error.stderr or b"", 124
counts = collections.Counter()
for line in stdout.splitlines():
    try:
        event = json.loads(line)
        if event.get("Action") in {"pass", "fail", "skip"}:
            kind = "package" if "Test" not in event else "subtest" if "/" in event["Test"] else "test"
            counts[kind + "." + event["Action"]] += 1
    except (ValueError, AttributeError):
        pass
for suffix, content in (("stdout", stdout), ("stderr", stderr)):
    with (args.evidence / (args.label + "." + suffix)).open("xb") as stream:
        stream.write(content)
record = {"command": command, "cwd": str(args.cwd), "started_at": started,
          "duration_seconds": round(time.monotonic() - begin, 3), "exit_code": status,
          "counts": dict(counts), "stdout_sha256": hashlib.sha256(stdout).hexdigest(),
          "stderr_sha256": hashlib.sha256(stderr).hexdigest()}
with path.open("x") as stream:
    json.dump(record, stream, indent=2)
    stream.write("\n")
print(json.dumps(record, indent=2))
if status:
    print(stderr.decode(errors="replace")[-8000:])
raise SystemExit(status)
