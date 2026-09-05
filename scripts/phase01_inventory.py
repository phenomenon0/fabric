#!/usr/bin/env python3
"""Read-only repository inventory. Writes a new JSON evidence file, never overwrites."""
import argparse
import datetime
import hashlib
import json
import pathlib
import subprocess


def git(root, *args):
    return subprocess.check_output(["git", "-C", str(root), *args])


def inventory(root):
    changes = []
    records = git(root, "status", "--porcelain=v1", "-z", "--untracked-files=all").split(b"\0")
    index = 0
    while index < len(records):
        record = records[index]
        index += 1
        if not record:
            continue
        status, name = record[:2].decode(), record[3:].decode()
        item = {"status": status, "path": name}
        if "R" in status or "C" in status:
            item["original_path"] = records[index].decode()
            index += 1
        path = root / name
        if path.is_symlink():
            item["symlink"] = str(path.readlink())
        elif path.is_file():
            with path.open("rb") as stream:
                item["sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
            item["size"] = path.stat().st_size
        changes.append(item)
    return {
        "path": str(root),
        "head": git(root, "rev-parse", "HEAD").decode().strip(),
        "branch": git(root, "branch", "--show-current").decode().strip(),
        "worktrees": git(root, "worktree", "list", "--porcelain").decode(),
        "changes": changes,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=pathlib.Path)
    parser.add_argument("repositories", nargs="+", type=pathlib.Path)
    args = parser.parse_args()
    result = {"captured_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
              "repositories": [inventory(p.resolve()) for p in args.repositories]}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as stream:
        json.dump(result, stream, indent=2, ensure_ascii=True)
        stream.write("\n")
    print(args.output)
