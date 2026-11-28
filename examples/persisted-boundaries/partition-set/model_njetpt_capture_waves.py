#!/usr/bin/env python3
"""Offline Boundary D sizing on pinned njet/pt file and timing evidence."""

from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass
import gzip
import heapq
import json
import math
from pathlib import Path
import random
from statistics import median

from compare_njetpt_shard_policies import bounded_groups, quantiles, require, write_json
from run_bundle import file_digest

TARGETS = (60, 65, 300, 600, 900, 1800, 2700, 3600)
CAPS = (4, 16, 32, 64, None)
SLOTS = (16, 32, 64, 128, 256)
SELECTED = {"DY", "ZNuNu", "WJets"}
FIXED = 14.0
RUNTIME_OVER_CPU = 1.05


@dataclass(frozen=True)
class Source:
    entries: int
    size: int
    work: float
    output: float


@dataclass(frozen=True)
class Shard:
    sources: int
    entries: int
    size: int
    work: float
    output: float
    fixed: float

    @property
    def cpu(self):
        return self.work + self.fixed


def timing_groups(path):
    groups = {}
    with gzip.open(path, "rt") as stream:
        for row in csv.DictReader(stream, delimiter="\t"):
            entries, cpu = int(row["entries"]), float(row["cpu_s"])
            if entries <= 0 or cpu <= FIXED or not math.isfinite(cpu):
                continue
            name, era, kind = (row[key] for key in ("sample", "era", "category"))
            family = "data" if kind == "Data" else "mc"
            for key in (("sample", name, era), ("class-era", kind, era), ("class", kind),
                        ("family-era", family, era), ("family", family)):
                groups.setdefault(key, []).append((cpu - FIXED) / entries)
    return {key: (median(rates), len(rates)) for key, rates in groups.items()}


def prior(dataset, timings):
    name, era, kind = (dataset[key] for key in ("sample", "era", "category"))
    family = "data" if kind == "Data" else "mc"
    for key in (("sample", name, era), ("class-era", kind, era), ("class", kind),
                ("family-era", family, era), ("family", family)):
        rate, count = timings.get(key, (None, 0))
        if count >= 5:
            return rate, key[0], count
    raise ValueError(f"No timing support for {name}")


def campaign_inputs(catalogue, earlier, timings, archived):
    direct = {s["sample"]: s["profile"] for s in earlier["samples"] if s["profile"]}
    class_ratios, class_bytes = {}, {}
    for dataset in catalogue:
        if (profile := direct.get(dataset["sample"])) is None:
            continue
        kind = dataset["category"]
        local_to_archive = profile["capture_ms_per_entry"] / 1000 / prior(dataset, timings)[0]
        class_ratios.setdefault(kind, []).append(local_to_archive)
        if profile.get("admitted_fraction"):
            row_bytes = profile["retained_bytes_per_entry"] / profile["admitted_fraction"]
            class_bytes.setdefault(kind, []).append(row_bytes)
    ratio = {kind: median(values) for kind, values in class_ratios.items()}
    bytes_per_row = {kind: median(values) for kind, values in class_bytes.items()}
    default_ratio = median(v for k, v in ratio.items() if k != "Data")
    default_d_bytes = median(bytes_per_row.values())
    models, report = {"archive": {}, "local-scaled": {}}, {}
    require(len({row["sample"] for row in catalogue}) == len(catalogue), "Duplicate sample-era ID")
    all_names = set()
    for dataset in catalogue:
        name, kind = dataset["sample"], dataset["category"]
        history, scope, observations = prior(dataset, timings)
        profile = direct.get(name)
        fixed = profile["startup_seconds"] if profile else FIXED
        local_rate = history * ratio.get(kind, default_ratio)
        rates = {"archive": history, "local-scaled": local_rate}
        if profile:
            rates = dict.fromkeys(rates, profile["capture_ms_per_entry"] / 1000)
        rows = sorted(dataset["sources"], key=lambda row: row["lfn"])
        names = {row["lfn"] for row in rows}
        require(len(names) == len(rows) and not names & all_names and len(rows) == dataset["files"],
                f"Catalogue source coverage disagrees for {name}")
        all_names.update(names)
        total_entries = sum(row["entries"] for row in rows)
        counts = archived[name]
        require(int(counts["catalogue_entries"]) == total_entries, f"Archived coverage differs for {name}")
        # These are conditional storage estimates. A lane count does not establish the current D row union.
        lower = int(counts["strongest_lane_lower_bound_on_union"])
        upper = min(total_entries, int(counts["lane_fill_upper_bound_on_union"]))
        row_bytes = bytes_per_row.get(kind, default_d_bytes)
        retained = lower / total_entries
        payload = retained * row_bytes
        payload_scope = "archived maximum lane count times current per-row size proxy"
        if profile and profile.get("admitted_fraction"):
            retained = profile["admitted_fraction"]
            payload = profile["retained_bytes_per_entry"]
            payload_scope = "current pilot rates projected over full sample"
        for model, rate in rates.items():
            models[model][name] = (kind, fixed, [
                Source(row["entries"], row["bytes"], rate * row["entries"], payload * row["entries"])
                for row in rows])
        report[name] = {"category": kind, "era": dataset["era"], "files": len(rows), "entries": total_entries,
                        "source_bytes": sum(row["bytes"] for row in rows), "timing_scope": scope,
                        "timing_jobs": observations, "timing_current_pilot": profile is not None,
                        "retained_fraction": retained, "d_bytes": payload * total_entries,
                        "payload_scope": payload_scope, "archived_nominal_rows": int(
                            counts["nominal_selected_historical_snapshot"]),
                        "archived_row_count_bounds": [lower, upper],
                        "archive_storage_sensitivity_at_proxy_row_bytes": [lower * row_bytes, upper * row_bytes],
                        "fixed_cpu_s_per_job": fixed, "rate_cpu_s_per_entry": rates,
                        "file_work_cpu_s": {model: quantiles(f.work for f in models[model][name][2])
                                            for model in rates}}
    return models, report


def pack(sources, fixed, target, cap, input_ceiling=None):
    limits = {"work": target}
    if input_ceiling is not None:
        limits["size"] = input_ceiling
    return [Shard(len(group), sum(s.entries for s in group), sum(s.size for s in group),
                  sum(s.work for s in group), sum(s.output for s in group), fixed)
            for group in bounded_groups(sources, max_files=cap, ceilings=limits, weight=getattr)]


def schedule(jobs, slots, *, rematch=15, initial=0, slow=1.0, reverse=False,
             retry_probability=0, seed=0, jobs_per_second=None, wall_over_cpu=RUNTIME_OVER_CPU,
             per_source_cpu=0):
    """List-schedule elapsed occupancy. A retry is appended behind pending work."""
    speeds = [slow if i >= math.ceil(.75 * slots) else 1.0 for i in range(slots)]
    available = [(0.0, i) for i in range(slots)]
    jobs = list(reversed(jobs)) if reverse else jobs
    finish = [0.0] * slots
    used = 0.0
    busy = 0.0
    launch_at = 0.0
    attempts = 0
    rand = random.Random(seed)

    def execute(job, ready_at=0):
        nonlocal used, busy, launch_at, attempts
        free, index = heapq.heappop(available)
        cpu = job.cpu + per_source_cpu * job.sources
        occupied = wall_over_cpu * cpu * speeds[index]
        start = max(free + (initial if free == 0 else rematch), launch_at, ready_at)
        if jobs_per_second:
            launch_at = start + 1 / jobs_per_second
        end = start + occupied
        used += cpu
        busy += occupied
        attempts += 1
        heapq.heappush(available, (end, index))
        finish[index] = end
        return end

    failed = []
    for i, job in enumerate(jobs):
        end = execute(job)
        if retry_probability and rand.random() < retry_probability:
            heapq.heappush(failed, (end, i, job))
    # A failed shard can rematch only once its previous attempt has finished.
    while failed:
        ready, i, job = heapq.heappop(failed)
        end = execute(job, ready)
        if rand.random() < retry_probability:
            heapq.heappush(failed, (end, i, job))
    durations = [job.cpu + per_source_cpu * job.sources for job in jobs]
    makespan = max(finish)
    capacity = makespan * slots
    return {"wall_s": makespan, "slot_utilization": busy / capacity,
            "useful_work_fraction_of_worker_wall": sum(j.work for j in jobs) / busy,
            "starts": attempts, "cpu_s": used,
            "isolated_rematch_free_lower_bound_s": wall_over_cpu * max(max(durations), sum(durations) / slots),
            "idle_tail_s": sum(makespan - end for end in finish) / slots,
            "last_finish_spread_s": makespan - min(finish), "nominal_waves": math.ceil(len(jobs) / slots)}


def summarize(grouped):
    pairs = []
    for sample_jobs in grouped.values():
        sample_entries = sum(job.entries for job in sample_jobs)
        pairs.extend((job, sample_entries) for job in sample_jobs)
    # Stable longest-first is a feasible queue order if all inputs are ready and priority is honored.
    # The plain order is a contrast, not a claim about any site's dispatch order.
    jobs = [job for job, _ in pairs]
    ordered = sorted(jobs, key=lambda job: -job.cpu)
    work = sum(job.work for job in jobs)
    fixed = sum(job.fixed for job in jobs)
    full = work + fixed
    return ordered, {
        "jobs": len(jobs), "work_cpu_s": work, "fixed_cpu_s": fixed, "fixed_cpu_fraction": fixed / full,
        "d_bytes_modeled": sum(job.output for job in jobs),
        "sources_per_shard": quantiles(job.sources for job in jobs),
        "input_bytes_per_shard": quantiles(job.size for job in jobs),
        "work_per_shard_s": quantiles(job.work for job in jobs),
        "runtime_per_shard_s": quantiles(job.cpu * RUNTIME_OVER_CPU for job in jobs),
        "repair_cpu_s_source_weighted": quantiles(job.cpu for job in jobs for _ in range(job.sources)),
        "repair_d_bytes_source_weighted": quantiles(job.output for job in jobs for _ in range(job.sources)),
        "repair_sample_fraction_source_weighted": quantiles(
            job.entries / total for job, total in pairs for _ in range(job.sources)),
        "jobs_over_runtime_at_factor_1_5": {str(seconds): sum(
            1.5 * job.cpu > seconds for job in jobs) for seconds in (1800, 3600, 7200)},
        "one_replacement_per_sample_cpu_s": sum(
            sum(job.cpu * job.sources for job in group) / sum(job.sources for job in group)
            for group in grouped.values()),
        "independent_source_replacement": {str(p): {
            "cpu_s": sum(job.cpu * (1 - (1 - p) ** job.sources) for job in jobs),
            "rewrite_d_bytes": sum(job.output * (1 - (1 - p) ** job.sources) for job in jobs)}
            for p in (0.0, 0.001, 0.01)},
        "retry_runtime_hazard_cpu_s": {str(p_per_hour): sum(
            job.cpu * (1 - p_per_hour) ** (-job.cpu / 3600) - job.cpu for job in jobs)
            for p_per_hour in (0.01, 0.05, 0.10)},
        "expected_cpu_s_for_full_job_retries": {
            str(p): full * p / (1 - p) for p in (.001, .005, .01, .02, .05)}}


def study(models):
    summary = {}
    for model, samples in models.items():
        cases = {}
        for target in TARGETS:
            for cap in CAPS:
                cases[f"{target}/{cap or 'none'}"] = (target, cap, None)
        for cap in (32, 64):
            for target in (900, 1800):
                for gb in (8, 16, 32):
                    cases[f"{target}/{cap}/{gb}GB"] = (target, cap, gb * 10**9)
        result = {}
        for label, (target, cap, ceiling) in cases.items():
            grouped = {name: pack(sources, fixed, target - fixed if (target, cap) == (65, 4) else target,
                                  cap, ceiling)
                       for name, (_, fixed, sources) in samples.items()}
            scoped = {"all": grouped,
                      "selective": {n: j for n, j in grouped.items() if samples[n][0] in SELECTED},
                      "dy-z": {n: j for n, j in grouped.items() if samples[n][0] in {"DY", "ZNuNu"}}}
            result[label] = {"planning": {"file_cap": cap, "input_byte_ceiling": ceiling,
                                          "target_s": target, "target_includes_fixed_cpu": (target, cap) == (65, 4)}}
            for scope, by_sample in scoped.items():
                detailed = scope == "selective" and (cap == 64 or (target, cap) == (65, 4)) and ceiling is None
                if detailed:
                    ordered, metrics = summarize(by_sample)
                else:
                    ordered = sorted((job for jobs in by_sample.values() for job in jobs), key=lambda j: -j.cpu)
                    metrics = {"jobs": len(ordered), "work_cpu_s": sum(j.work for j in ordered),
                               "d_bytes_modeled": sum(j.output for j in ordered),
                               "fixed_cpu_s": sum(j.fixed for j in ordered),
                               "sources_per_shard": quantiles(j.sources for j in ordered),
                               "work_per_shard_s": quantiles(j.work for j in ordered),
                               "input_bytes_per_shard": quantiles(j.size for j in ordered)}
                metrics["intrinsic_singleton_over_target"] = sum(j.sources == 1 and j.work > target for j in ordered)
                metrics["slots"] = {str(n): schedule(ordered, n) for n in SLOTS}
                if detailed:
                    priority = [job for name, jobs in by_sample.items()
                                if samples[name][0] == "DY" and "2J" in name and "2022_preEE" in name
                                for job in jobs]
                    if priority:
                        metrics["small_scope_256"] = schedule(sorted(priority, key=lambda j: -j.cpu), 256)
                    metrics["delay_128"] = {str(d): schedule(ordered, 128, rematch=d) for d in (0, 5, 15, 30, 60)}
                    metrics["tail_256"] = {
                        "plain_queue": schedule([j for group in by_sample.values() for j in group], 256),
                        "wall_over_cpu_1_5": schedule(ordered, 256, wall_over_cpu=1.5),
                        "extra_one_second_per_source": schedule(ordered, 256, per_source_cpu=1),
                        "half_slots": schedule(ordered, 128),
                        "slow_slots": schedule(ordered, 256, slow=1.5),
                        "reverse_slow_slots": schedule(ordered, 256, slow=1.5, reverse=True),
                        "launch_budget_half_job_per_second": schedule(ordered, 256, jobs_per_second=.5)}
                    metrics["retry_128"] = {
                        str(p): quantiles(schedule(ordered, 128, retry_probability=p, seed=seed)["wall_s"]
                                          for seed in range(8))
                        for p in (.005, .01, .02, .05)}
                    metrics["samples"] = {name: {
                        "jobs": len(group), "median_cpu_s": quantiles(j.cpu for j in group)["p50"],
                        "one_source_mean_repair_cpu_s": sum(j.cpu * j.sources for j in group) /
                        sum(j.sources for j in group)}
                        for name, group in by_sample.items()}
                result[label][scope] = metrics
        summary[model] = result
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalogue", type=Path, required=True)
    parser.add_argument("--prior-study", type=Path, required=True)
    parser.add_argument("--timings", type=Path, required=True)
    parser.add_argument("--archived-counts", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    inputs = {key: {"path": str(path), "sha256": file_digest(path)} for key, path in vars(args).items()
              if key != "output"}
    with args.archived_counts.open() as stream:
        archived = {r["sample"]: r for r in csv.DictReader(stream, delimiter="\t")}
    models, report = campaign_inputs(json.loads(args.catalogue.read_text())["samples"],
                                     json.loads(args.prior_study.read_text()), timing_groups(args.timings), archived)
    require(all(file_digest(Path(row["path"])) == row["sha256"] for row in inputs.values()),
            "Input evidence changed while loading")
    document = {"schema": "rdf-vjet-d-capture-wave-study-v1", "inputs": inputs, "status": "offline-planning",
                "assumptions": {"fixed_cpu_fallback_s": FIXED, "wall_to_cpu": RUNTIME_OVER_CPU,
                                "rematch_s": 15, "initial_delay_s": 0, "selective_categories": sorted(SELECTED)},
                "samples": report, "policies": study(models)}
    write_json(args.output, document)


if __name__ == "__main__":
    main()
