"""Record a small capture/verify/replay smoke benchmark using a prepared request."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import time

from rdfproduction.joint_rows import read
from run_bundle import write_json


def phase(name, arguments, work):
    start = time.monotonic()
    stats = work / f"{name}.time"
    with (work / f"{name}.log").open("w") as log:
        subprocess.run(["/usr/bin/time", "-o", stats, "-f", "%U %S %M", sys.executable,
                        "-m", "rdfproduction.joint_rows", name, *arguments],
                       stdout=log, stderr=subprocess.STDOUT, check=True)
    user, system, rss = map(float, stats.read_text().split())
    return {"cpu_s": user + system, "peak_kib": int(rss), "wall_s": time.monotonic() - start}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("request", "projector", "work"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--edit", default="")
    parser.add_argument("--limits", type=Path, help="Optional JSON maximums for capture_cpu_s, verify_cpu_s, replay_cpu_s and rows_bytes")
    args = parser.parse_args()
    limits = read(args.limits) if args.limits else {}
    maximums = {"capture_cpu_s", "verify_cpu_s", "replay_cpu_s", "rows_bytes"}
    if set(limits) - maximums or any(type(limit) not in (int, float) or limit <= 0 for limit in limits.values()):
        parser.error("Benchmark limits must be recognized, positive numbers")
    args.work.mkdir(exist_ok=False)
    product = args.work / "capture"
    recorded = {"capture": phase("capture", [args.request, product], args.work)}
    manifest = read(product / "product.json")
    evidence = ["--expect", manifest["product_id"], "--request", args.request]
    recorded["verify"] = phase("verify", [product, *evidence], args.work)
    recorded["replay"] = phase("replay", [product, args.work / "projection", *evidence,
                                         "--projector", args.projector, "--edit=" + args.edit], args.work)
    summary = {f"{name}_cpu_s": metrics["cpu_s"] for name, metrics in recorded.items()}
    summary["rows_bytes"] = (product / "native/rows.root").stat().st_size
    failures = [name for name, limit in limits.items() if summary[name] > limit]
    report = {"status": "REGRESSION" if failures else "PASS", "exceeded_limits": failures,
              "product_id": manifest["product_id"], "rows": manifest["rows"], "phases": recorded, **summary}
    write_json(args.work / "benchmark.json", report)
    print(json.dumps(report, sort_keys=True))
    sys.exit(bool(failures))


if __name__ == "__main__":
    main()
