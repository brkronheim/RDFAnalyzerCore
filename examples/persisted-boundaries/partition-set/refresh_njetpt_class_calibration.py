#!/usr/bin/env python3
"""Refresh offline Boundary D rates from exact paired local captures.

Report calibration sensitivities separately from the order-of-dispatch study.
All catalogue fills, file membership, and archived timing remain pinned.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from dataclasses import replace
import json
from pathlib import Path
from statistics import median

from audit_njetpt_capture_dispatch import (
    DEFAULT_SEEDS, SLOTS, audit_dispatch, file_digest, load_inputs,
    plan_inventory, read_replay_work, scope_samples, write_json,
)
from model_njetpt_capture_waves import pack, quantiles, require


PRIMARY = ("DY", "WJets", "ZNuNu")


def read_evidence(path):
    raw = path.read_bytes()
    proof = json.loads(raw)
    require(proof["physics"] == "EXACT", f"Unpaired or unverified local capture: {path}")
    counts = proof["counts"]
    shards = proof["input"]["shards"]
    timings = [proof["capture"][shard["shard_id"]] for shard in shards]
    lfns = sorted(lfn for shard in shards for lfn in shard["lfns"])
    require(len(lfns) == len(set(lfns)) == counts["files"], "Ambiguous file membership in evidence")
    require(sum(shard["entries"] for shard in shards) == counts["entries"] > 0,
            "Event coverage in evidence differs")
    require(all(t["vjet_capture_timing"]["event_loops"] == 1 for t in timings),
            "Estimating from a different event-loop mode")
    loops = [t["vjet_capture_timing"]["run_cpu_s"] for t in timings]
    require(all(t > 0 for t in loops), "Measured useful CPU required")
    return {
        "path": str(path), "sha256": file_digest(path), "files": lfns,
        "entries": counts["entries"], "rows": counts["rows"], "artifact_bytes": counts["artifact_bytes"],
        "useful_cpu_s": sum(loops),
        "capture_cpu_s": sum(t["cpu_s"] for t in timings),
        "fresh_cpu_s": proof["fresh"]["cpu_s"], "replay_cpu_s": proof["replay"]["cpu_s"],
        "fixed_s_by_shard": [t["cpu_s"] - cpu for t, cpu in zip(timings, loops)],
    }


def calibrate(evidence):
    files = [lfn for value in evidence for lfn in value["files"]]
    require(len(set(files)) == len(files), "Overlapping measurements must be compared, not pooled")
    entries = sum(row["entries"] for row in evidence)
    return {
        "startup_seconds": median(value for row in evidence for value in row["fixed_s_by_shard"]),
        "capture_ms_per_entry": 1000 * sum(row["useful_cpu_s"] for row in evidence) / entries,
        "admitted_fraction": sum(row["rows"] for row in evidence) / entries,
        "retained_bytes_per_entry": sum(row["artifact_bytes"] for row in evidence) / entries,
        "entries": entries, "files": len(files), "support": evidence,
    }


def measure_grouped(samples, target, max_files, seeds):
    groups = {name: pack(sources, fixed, target, max_files)
              for name, (_, fixed, sources) in scope_samples(samples, "selective").items()}
    jobs = [job for groups in groups.values() for job in groups]
    return {
        "jobs": len(jobs), "useful_cpu_h": sum(j.work for j in jobs) / 3600,
        "fixed_cpu_h": sum(j.fixed for j in jobs) / 3600, "projected_d_gb": sum(j.output for j in jobs) / 1e9,
        "files_per_shard": quantiles(j.sources for j in jobs),
        "useful_s_per_shard": quantiles(j.work for j in jobs),
        "jobs_per_slot": {str(n): len(jobs) / n for n in SLOTS},
        "elapsed_s_shuffled_orders": {str(n): audit_dispatch(jobs, n, n, seeds=seeds)["random"] for n in SLOTS},
    }


def vary_rates(samples, measured, changes):
    """Perturb extrapolated useful CPU only. Membership is repacked downstream."""
    return {name: (kind, fixed, [replace(src, work=src.work * changes[kind]) for src in sources]
                          if kind in changes and name not in measured else sources)
            for name, (kind, fixed, sources) in samples.items()}


def summarize_classes(plan, historical):
    result = {}
    for category, totals in plan["per_class"].items():
        samples = [name for name, row in plan["per_sample"].items() if row["category"] == category]
        actual = [plan["per_sample"][name] for name in samples]
        prior = [historical["per_sample"][name] for name in samples]
        rate = lambda rows: sum(row["planned_useful_cpu_s"] for row in rows) * 1000 / sum(
            row["entries"] for row in rows)
        result[category] = {
            **totals,
            "samples": len(samples), "local_pilot_units": sum(row["timing_current_pilot"] for row in actual),
            "prior_forecast_ms_per_entry": rate(prior), "refreshed_forecast_ms_per_entry": rate(actual),
            "forecast_delta_cpu_h": (sum(row["planned_useful_cpu_s"] for row in actual) -
                                     sum(row["planned_useful_cpu_s"] for row in prior)) / 3600,
            "useful_cpu_h": sum(row["planned_useful_cpu_s"] for row in actual) / 3600,
            "extrapolated_useful_cpu_h": sum(row["planned_useful_cpu_s"] for row in actual
                                            if not row["timing_current_pilot"]) / 3600,
            "uncapped_archived_lane_fills": sum(row["archived_replay_fills"] for row in actual),
            "archive_row_bytes_proxy_bounds": [sum(row["archive_storage_sensitivity_at_proxy_row_bytes"][i]
                                                   for row in actual) for i in range(2)],
        }
    return result


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--before", type=Path, required=True, help="Pinned previous full-inventory forecast")
    cli.add_argument("--profiles", type=Path, required=True, help="Previous exact-sample overlay")
    cli.add_argument("--measure", type=Path, action="append", required=True,
                     help="One exact paired qualification.json; repeat for disjoint files")
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--seeds", type=int, default=DEFAULT_SEEDS)
    cli.add_argument("--sensitivity", type=float, default=.20)
    args = cli.parse_args(argv)
    require(args.seeds >= 2 and 0 < args.sensitivity < 1, "Invalid sensitivity settings")

    inputs = {key: {"path": str(path), "sha256": file_digest(path)} for key, path in
              (("before", args.before), ("prior_exact_profiles", args.profiles))}
    previous = json.loads(args.before.read_text())
    previous_plan = previous["final_inventory"]
    previous_profiles = json.loads(args.profiles.read_text())
    require(previous["profile_overlay"]["sha256"] == inputs["prior_exact_profiles"]["sha256"],
            "Previous overlay does not match its forecast")
    target = previous["assumptions"]["full_inventory_target_useful_s"]
    max_files = previous["assumptions"]["full_inventory_source_cap"]
    grouped = defaultdict(list)
    for path in args.measure:
        name = json.loads((path.parent / "plan-target600.json").read_text())["sample"]
        require(name in previous_plan["per_sample"], f"Measured sample absent from catalogue: {name}")
        grouped[name].append(read_evidence(path))
    refreshed = previous_profiles | {name: calibrate(measurements) for name, measurements in grouped.items()}
    args.output.mkdir(parents=True, exist_ok=True)
    profiles = args.output / "profiles.json"
    write_json(profiles, refreshed)
    models, rows, archived = load_inputs(previous["inputs"], profiles)
    require(len(rows) == len(previous_plan["per_sample"]), "Catalogue projection shrank")
    lane_pin = previous["archived_fill_work"]
    lane = Path(lane_pin["path"])
    require(file_digest(lane) == lane_pin["sha256"], "Archived lane-work pin changed")
    fills = read_replay_work(lane, rows, archived)
    main_model = models["local-scaled"]
    plan = plan_inventory(main_model, rows, archived, fills, target, max_files)
    central = measure_grouped(main_model, target, max_files, args.seeds)

    measured = set(name for name, row in rows.items() if row["timing_current_pilot"])
    scenarios = {}
    class_sets = [(kind, (kind,)) for kind in PRIMARY]
    class_sets.append(("joint", PRIMARY))
    for label, classes in class_sets:
        for name, factor in (("lower", 1 - args.sensitivity), ("upper", 1 + args.sensitivity)):
            perturbed = vary_rates(main_model, measured, dict.fromkeys(classes, factor))
            scenarios[f"{label}:{name}"] = measure_grouped(perturbed, target, max_files, args.seeds)
    for key, pin in inputs.items():
        require(file_digest(Path(pin["path"])) == pin["sha256"], f"Forecast input changed: {key}")
    require(file_digest(lane) == lane_pin["sha256"], "Archived lane-work pin changed during read")

    write_json(args.output / "forecast.json", {
        "schema": "rdf-njetpt-class-calibration-v1", "inputs": previous["inputs"],
        "archived_fill_work": lane_pin, "provenance_inputs": inputs,
        "profile_overlay": {"path": str(profiles), "sha256": file_digest(profiles)},
        "assumptions": {
            "target_useful_cpu_s": target, "max_files": max_files,
            "packing": "ascending LFN within each sample, cold plan",
            "exact_measurements": sorted(grouped), "dispatch_seeds": args.seeds,
            "sensitivity": args.sensitivity,
            "scenario_scope": "explicit useful CPU shifts on extrapolated units only; not confidence intervals",
        },
        "selected": central, "extrapolation_scenarios": scenarios,
        "class_summary": summarize_classes(plan, previous_plan), "final_inventory": plan,
    })


if __name__ == "__main__":
    main()
