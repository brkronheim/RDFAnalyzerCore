"""Run compiled systematic-scale fixtures in fresh pinned processes."""
import argparse
import itertools
import json
import os
from pathlib import Path
import subprocess
import tempfile


def measure(worker, root, identifier, labels, states, outputs, *, entries, slots, cores,
            depth=6, group=10000, mode="disabled", route="packed", measure_calls=False,
            keep_shapes=False):
    target = root / identifier
    target.mkdir()
    plan = target / "plan.json"
    config = target / "worker.yaml"
    settings = {
        "observationalPlan": mode,
        "observationalPlanFile": str(plan),
        "threads": str(slots),
        "saveDirectory": str(target),
        "sample": "native-systematic-fixture",
    }
    if measure_calls:
        settings["observationalPlanEvaluate"] = ",".join(
            ["GeneratorWeights", "Feature_0", "Reconstruction", "Pass"]
            + [f"{name}_Shift{state}" for state in range(1, states)
               for name in ("Reconstruction", "Pass")]
        )
    config.write_text("".join(f"{key}: {json.dumps(value)}\n" for key, value in settings.items()))
    # Retain logs and plans. Temporary file isolates repeated sweeps from
    # accumulated ROOT product pressure unless explicitly asked to keep them.
    with tempfile.TemporaryDirectory(dir=target) as scratch:
        shapes = (target if keep_shapes else Path(scratch)) / "shapes.root"
        command = [
            "taskset", "-c", ",".join(map(str, cores[:slots])), str(worker), str(entries),
            str(labels), str(states), str(outputs), str(depth), str(slots), str(group),
            str(config), str(shapes), route,
        ]
        (target / "command.json").write_text(json.dumps(command, indent=2) + "\n")
        with (target / "worker.log").open("w") as log:
            subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True)
        lines = (target / "worker.log").read_text().splitlines()
        line, = (line for line in lines if line.startswith("SCALE "))
        row = dict(identifier=identifier, mode=mode, group=group, cores=cores[:slots],
                   measured_calls=measure_calls, config_bytes=config.stat().st_size,
                   plan_bytes=plan.stat().st_size if plan.exists() else 0,
                   root_bytes=shapes.stat().st_size, passed_signed_flow_oracle=True)
        for field in line.split()[1:]:
            key, value = field.split("=", 1)
            row[key] = value if key == "route" else (
                float(value) if key.endswith(("_wall", "_cpu")) else int(value)
            )
        if row["rdf_loops"] != 1:
            raise ValueError(f"Expected one RDF loop: {target}")
        if plan.exists():
            observed = json.loads(plan.read_text())
            if observed["event_loops"] != 1 or observed["slots"] != slots:
                raise ValueError(f"Plan loop/slot count differs: {target}")
            row["plan_counts"] = observed["counts"]
            row["structural_producers"] = sum(record.get("id", "").startswith("p")
                                              for record in observed["records"])
            row["structural_lanes"] = observed["counts"].get("lane") or 0
            if mode == "full" and route == "packed":
                records = [record for record in observed["records"] if record["kind"] == "lane"]
                if len(records) != outputs or not all(
                    all(record["roles"].values()) for record in records
                ):
                    raise ValueError(f"Incomplete packed lane evidence: {target}")
            if measure_calls:
                if observed["evaluation_unmatched"]:
                    raise ValueError(f"Unused evaluation selections: {target}")
                row["evaluations"] = {
                    item["physical"]: item["calls"] for item in observed["evaluations"]
                }
                for name, calls in row["evaluations"].items():
                    expected = row["union_entries"] if name == "GeneratorWeights" else entries
                    if calls != expected:
                        raise ValueError(f"{target}: {name} evaluated {calls} times, expected {expected}")
        (target / "result.json").write_text(json.dumps(row, indent=2) + "\n")
        return row


def scenarios(max_slots):
    for labels in (1, 10, 100, 1000, 5000):
        yield f"weight-{labels}", labels, 1, labels, {}
        yield f"labels-only-{labels}", labels, 1, 1, {}
    for states in (1, 5, 10, 25, 50, 100):
        yield f"shape-{states}", states, states, states, {}
    for outputs in (1, 10, 100, 1000, 5000):
        yield f"output-{outputs}", 1, 1, outputs, {}
    for mode, (labels, states) in itertools.product(("disabled", "summary", "full"),
                                                    ((5000, 1), (100, 100), (1000, 25))):
        yield f"{mode}-{labels}-{states}", labels, states, labels, {"mode": mode}
    for labels in (10, 100, 1000):
        yield f"ordinary-{labels}", labels, 1, labels, {"route": "ordinary"}
    for group in (10, 100, 1000):
        yield f"group-{group}", 1000, 1, 1000, {"group": group}
    for slots in (1, 4, 8):
        if slots > max_slots:
            continue
        for labels, states in ((5000, 1), (100, 100), (1000, 25)):
            yield f"counter-{slots}-{labels}-{states}", labels, states, labels, {
                "mode": "full", "measure_calls": True, "slots": slots,
            }
            if slots > 1:
                yield f"slots-{slots}-{labels}-{states}", labels, states, labels, {"slots": slots}
    for depth in (1, 12, 48):
        for labels in (1, 1000, 5000):
            yield f"depth-{depth}-{labels}", labels, 1, 1, {"depth": depth}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worker", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--cores", default=",".join(map(str, sorted(os.sched_getaffinity(0))[:8])))
    parser.add_argument("--entries", type=int, default=8192)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--select", default="", help="Comma-separated exact scenario names")
    parser.add_argument("--keep-shapes", action="store_true")
    args = parser.parse_args()
    cores = [int(value) for value in args.cores.split(",")]
    selected = set(args.select.split(",")) if args.select else None
    args.output.mkdir()
    for repeat in range(args.repeats):
        for name, labels, states, outputs, options in scenarios(len(cores)):
            if selected is not None and name not in selected:
                continue
            alternates = dict(slots=1)
            alternates.update(options)
            row = measure(args.worker.resolve(), args.output.resolve(), f"{name}-{repeat}", labels, states,
                          outputs, entries=args.entries, cores=cores, keep_shapes=args.keep_shapes, **alternates)
            with (args.output / "results.jsonl").open("a") as stream:
                stream.write(json.dumps(row, sort_keys=True) + "\n")
            print(row["identifier"], row["L"], row["P"], row["O"], row["loop_cpu"], flush=True)


if __name__ == "__main__":
    main()
