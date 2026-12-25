#!/usr/bin/env python3
"""Sample PSS for persistent AGC workers and their live descendants."""

import argparse
import json
from pathlib import Path
import subprocess
import time


def descendants(pid):
    found = set()
    pending = [pid]
    while pending:
        child = pending.pop()
        if child in found:
            continue
        found.add(child)
        tasks = Path("/proc", str(child), "task")
        for thread in tasks.glob("*"):
            try:
                pending.extend(map(int, (thread / "children").read_text().split()))
            except (FileNotFoundError, ProcessLookupError, PermissionError):
                continue
    return found


def memory_fields(pid):
    root = Path("/proc", str(pid))
    fields = {"Rss", "Pss", "Private_Clean", "Private_Dirty"}
    try:
        info = {}
        for line in (root / "smaps_rollup").read_text().splitlines():
            key, _, value = line.partition(":")
            if key in fields:
                info[key] = int(value.split()[0])
        return info | {"comm": (root / "comm").read_text().strip(), "pid": pid}
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return None


def workers(pid):
    candidates = {}
    nested = set()
    for child in descendants(pid):
        try:
            arguments = Path("/proc", str(child), "cmdline").read_bytes().split(b"\0")
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        if b"--worker-output" in arguments and b"--worker" in arguments:
            tree = descendants(child)
            candidates[child] = tree
            nested.update(tree - {child})
    return {pid: [memory_fields(child) for child in sorted(tree)]
            for pid, tree in candidates.items() if pid not in nested}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not args.command:
        parser.error("provide the AGC controller command")

    with args.output.open("x") as stream:
        process = subprocess.Popen(args.command)
        started = time.monotonic()
        while process.poll() is None:
            trees = workers(process.pid)
            if trees:
                stream.write(json.dumps({"elapsed_s": time.monotonic() - started, "trees": trees}) + "\n")
                stream.flush()
            time.sleep(0.08)
    return process.returncode


if __name__ == "__main__":
    raise SystemExit(main())
