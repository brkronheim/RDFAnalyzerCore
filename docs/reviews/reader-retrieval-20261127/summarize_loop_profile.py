"""Summarize the interrupted instruction and recovered stack in one phase-marked RDF loop."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import re
import subprocess


def reader(symbol):
    if "10ZeroReader7GetImplEx" in symbol:
        return "zero"
    if "13RDefineReader7GetImplEx" in symbol:
        return "define"
    return None


def samples(lines):
    period = None
    stack = []
    for line in lines:
        header = re.match(r"^\s*\d+\.\d+:\s+(\d+)\s+\S+", line)
        if header:
            if period is not None:
                yield period, stack
            period = int(header[1])
            stack = []
            continue
        frame = re.match(r"\s*[0-9a-f]+\s+(.*?)\s+\((.*)\)\s*$", line)
        if frame:
            symbol, sep, offset = frame[1].rpartition("+0x")
            stack.append((symbol if sep else frame[1], int(offset, 16) if sep else 0, frame[2]))
    if period is not None:
        yield period, stack


def measure(lines):
    total = count = 0
    flat, inclusive, events = Counter(), Counter(), Counter()
    offsets, callers = defaultdict(Counter), defaultdict(Counter)
    for period, stack in samples(lines):
        count += 1
        total += period
        if not stack:
            continue
        active = {reader(symbol) for symbol, _, _ in stack} - {None}
        for member in active:
            inclusive[member] += period
        if active:
            inclusive["union"] += period
        symbol, offset, library = stack[0]
        member = reader(symbol)
        if member:
            flat[member] += period
            events[member] += 1
            offsets[member][(library, offset)] += period
            caller = stack[1][0] if len(stack) > 1 else "[unwound caller unavailable]"
            callers[member][caller] += period
    if not total:
        raise ValueError("No weighted samples in the loop window")

    def periods(counter):
        return {k: {"period": v, "loop_pct": round(v * 100 / total, 4)} for k, v in counter.items()}

    report = dict(samples=count, period=total, self_period=periods(flat),
                  inclusive_period=periods(inclusive), self_samples=dict(events))
    for member, cycles in flat.items():
        report[member] = {
            "self_offsets": [
                dict(dso=library, offset=hex(offset), percent_of_self=round(v * 100 / cycles, 2))
                for (library, offset), v in offsets[member].most_common()
            ],
            "sampled_immediate_callers": [
                dict(symbol=caller, percent_of_self=round(v * 100 / cycles, 2))
                for caller, v in callers[member].most_common(12)
            ],
        }
    return report


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("profile", type=Path, help="perf record --clockid mono --call-graph dwarf data")
    p.add_argument("worker_log", type=Path)
    p.add_argument("--perf", default="perf", help="perf executable from the recording toolchain")
    args = p.parse_args()
    bounds = re.findall(r"RDF_BENCHMARK_LOOP (start|finish) ([\d.]+)", args.worker_log.read_text())
    if [kind for kind, _ in bounds] != ["start", "finish"]:
        p.error("Expected one matched start/finish interval in worker log")
    cmd = [args.perf, "script", "--no-inline", "--no-demangle", "--ns", "--time",
           ",".join(t for _, t in bounds), "-F", "time,event,period,ip,sym,symoff,dso",
           "-i", str(args.profile)]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as proc:
        report = measure(proc.stdout)
        if proc.wait():
            raise SystemExit("perf script failed")
    print(json.dumps(report, indent=2))
