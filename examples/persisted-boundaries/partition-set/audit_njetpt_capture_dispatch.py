#!/usr/bin/env python3
"""Audit Boundary D capture makespan without contacting a scheduler."""

from __future__ import annotations

import argparse
from collections import Counter
import csv
import heapq
import json
from itertools import chain
import math
from pathlib import Path
import random
from statistics import fmean, median

from model_njetpt_capture_waves import (
    RUNTIME_OVER_CPU, SELECTED, bounded_groups, campaign_inputs, file_digest,
    pack, quantiles, require, schedule, summarize, timing_groups, write_json,
)

LEGACY = ((65, 4), (300, 64), (600, 64), (900, 64), (1800, 64))
TARGETS = (600, 900, 1800)
SLOTS = (32, 64, 128, 256)
REMATCH = 15
WINDOW = 1800
DEFAULT_SEEDS = 256


def scope_samples(samples, scope):
    kinds = {"selective": SELECTED, "dy-z": {"DY", "ZNuNu"}}
    return {name: row for name, row in samples.items()
            if scope == "all" or row[0] in kinds[scope]}


def load_inputs(pinned, profiles):
    for item in pinned.values():
        require(file_digest(Path(item["path"])) == item["sha256"], "Pinned input digest mismatch")
    paths = {label: Path(item["path"]) for label, item in pinned.items()}
    earlier = json.loads(paths["prior_study"].read_text())
    if profiles:
        measured = json.loads(profiles.read_text())
        by_name = {row["sample"]: row for row in earlier["samples"]}
        require(set(measured) <= by_name.keys(), "Unexpected measurement sample")
        for name, profile in measured.items():
            require(profile["startup_seconds"] > 0 and profile["capture_ms_per_entry"] > 0,
                    "Expected positive measured work")
            if "admitted_fraction" in profile:
                require(0 <= profile["admitted_fraction"] <= 1 and profile["retained_bytes_per_entry"] >= 0,
                        "Invalid measured storage")
            by_name[name]["profile"] = profile
    with paths["archived_counts"].open() as stream:
        archived = {r["sample"]: r for r in csv.DictReader(stream, delimiter="\t")}
    catalogue = json.loads(paths["catalogue"].read_text())["samples"]
    models, per_sample = campaign_inputs(catalogue, earlier, timing_groups(paths["timings"]), archived)
    for item in pinned.values():
        require(file_digest(Path(item["path"])) == item["sha256"], "Pinned input changed while reading")
    return models, per_sample, archived


def available_time(t, restricted, window, high_first):
    """Return the next time an extra slot may start new work."""
    if restricted:
        phase = int(t // window)
        if phase % 2 == int(high_first):
            return (phase + 1) * window
    return t


def dispatch_wall(durations, low, high=None, *, window=WINDOW, high_first=False, rematch=REMATCH):
    """List schedule. Restricted slots finish current work when capacity drops."""
    high = low if high is None else high
    require(0 < low <= high and window > 0 and rematch >= 0, "Invalid slot capacity or timing")
    available = [(available_time(0, i >= low, window, high_first), i) for i in range(high)]
    heapq.heapify(available)
    makespan = 0.0
    for duration in durations:
        start, i = available[0]
        end = start + duration
        makespan = max(makespan, end)
        heapq.heapreplace(available, (available_time(end + rematch, i >= low, window, high_first), i))
    return makespan


def distribution(values, catalogue):
    ordered = sorted(values)
    percentile = (sum(value < catalogue for value in ordered) +
                  .5 * sum(value == catalogue for value in ordered)) / len(ordered)
    limits = quantiles(ordered)
    p05 = ordered[math.ceil(.05 * len(ordered)) - 1]
    center = median(ordered)
    return {"trials": len(ordered), "min_s": limits["min"], "p05_s": p05, "median_s": center,
            "mean_s": fmean(values), "p95_s": limits["p95"], "max_s": limits["max"],
            "catalogue_percentile": 100 * percentile,
            "p95_minus_p05_s": limits["p95"] - p05,
            "range_s": limits["max"] - limits["min"],
            "p95_minus_p05_fraction_of_median": (limits["p95"] - p05) / center,
            "range_fraction_of_median": (limits["max"] - limits["min"]) / center}


def audit_dispatch(jobs, low, high, *, seeds, high_first=False):
    durations = [job.cpu * RUNTIME_OVER_CPU for job in jobs]
    useful_order = sorted(range(len(jobs)), key=lambda i: jobs[i].work)
    policies = {"catalogue": durations, "reverse_catalogue": reversed(durations),
                "longest_first": (durations[i] for i in reversed(useful_order)),
                "shortest_first": (durations[i] for i in useful_order),
                "longest_total_cpu_first": sorted(durations, reverse=True)}
    fixed = {name: dispatch_wall(queue, low, high, high_first=high_first) for name, queue in policies.items()}
    samples = []
    for seed in range(seeds):
        shuffled = durations.copy()
        random.Random(seed).shuffle(shuffled)
        samples.append(dispatch_wall(shuffled, low, high, high_first=high_first))
    return {"deterministic_wall_seconds": fixed, "random": distribution(samples, fixed["catalogue"]),
            "random_wall_seconds_by_seed": samples}


def constraint_counts(sources, target, cap, input_bytes=None, d_bytes=None):
    """Count actual next-source blockers, with simultaneous constraints explicit."""
    limits = {"work": target}
    if input_bytes is not None:
        limits["size"] = input_bytes
    if d_bytes is not None:
        limits["output"] = d_bytes
    groups = list(bounded_groups(sources, max_files=cap, ceilings=limits, weight=getattr))
    intersections, marginal = Counter(), Counter()
    offset = 0
    for group in groups:
        offset += len(group)
        totals = {key: sum(getattr(row, key) for row in group) for key in limits}
        exceeded = [key for key, limit in limits.items() if totals[key] > limit]
        if exceeded:
            require(len(group) == 1, "Over-limit group contains multiple sources")
            marginal["oversized_source"] += 1
        if offset == len(sources):
            key = "end_of_sample"
            marginal[key] += 1
        else:
            candidate = sources[offset]
            active = [key for key, limit in limits.items() if totals[key] + getattr(candidate, key) > limit]
            if cap == len(group):
                active.append("file_cap")
            require(bool(active), "Split unrelated to any active constraint")
            marginal.update(active)
            key = "+".join(active)
        intersections[key] += 1
    return len(groups), marginal, intersections


def reproduce(models, previous):
    result = {}
    for key, samples in models.items():
        result[key] = {}
        for target, cap in LEGACY:
            label = f"{target}/{cap}"
            grouped = {name: pack(sources, fixed, target - fixed if label == "65/4" else target, cap)
                       for name, (_, fixed, sources) in samples.items()}
            all_jobs = sum(map(len, grouped.values()))
            selected = {name: jobs for name, jobs in grouped.items() if samples[name][0] in SELECTED}
            ordered, metrics = summarize(selected)
            catalogue = list(chain.from_iterable(selected.values()))
            lpt = {str(slot): schedule(ordered, slot)["wall_s"] for slot in (16, *SLOTS)}
            canonical = schedule(catalogue, 256)["wall_s"]
            prior = previous["policies"][key][label]
            require(prior["all"]["jobs"] == all_jobs and prior["selective"]["jobs"] == len(ordered),
                    f"Previous job count did not reproduce for {key} {label}")
            require(all(value == prior["selective"]["slots"][slot]["wall_s"] for slot, value in lpt.items())
                    and canonical == prior["selective"]["tail_256"]["plain_queue"]["wall_s"],
                    f"Previous makespan did not reproduce for {key} {label}")
            result[key][label] = {"all_jobs": all_jobs, "selective_jobs": len(ordered), "lpt_wall_s": lpt,
                                  "canonical_256_wall_s": canonical,
                                  "median_repair_s": metrics["repair_cpu_s_source_weighted"]["p50"]}
    return result


def interruption_exposure(jobs, loss_in_one_hour):
    """CPU exposure to a hypothetical independent exponential slot-time hazard."""
    mean_hours = -1 / math.log1p(-loss_in_one_hour)
    hazard_per_cpu_s = RUNTIME_OVER_CPU / (3600 * mean_hours)
    immed, full = 0.0, 0.0
    for job in jobs:
        exponent = job.cpu * hazard_per_cpu_s
        error_exponential = math.expm1(exponent)
        immed += error_exponential / hazard_per_cpu_s - job.cpu
        full += job.cpu * error_exponential
    return {"extra_cpu_s_immediate_detection": immed, "extra_cpu_s_full_attempt_lost": full}


def study(samples, seeds, *, scopes):
    cases = {}
    for scope in scopes:
        scoped = scope_samples(samples, scope)
        rows = {}
        for target in TARGETS:
            groups = {name: pack(sources, fixed, target, 64)
                      for name, (_, fixed, sources) in scoped.items()}
            jobs = list(chain.from_iterable(groups.values()))
            _, metrics = summarize(groups)
            rows[str(target)] = {"metrics": metrics, "dispatch": {}, "slot_time_hazard": {
                str(p): interruption_exposure(jobs, p) for p in (.01, .05, .10)}}
            simulations = [(slots, slots, False) for slots in SLOTS]
            simulations.extend((low, 2 * low, high_first) for low in (64, 128) for high_first in (False, True))
            for low, high, high_first in simulations:
                label = str(low) if low == high else f"{low}-{high}/" + ("high-first" if high_first else "low-first")
                rows[str(target)]["dispatch"][label] = audit_dispatch(
                    jobs, low, high, seeds=seeds, high_first=high_first)
        cases[scope] = rows
    return cases


def binding(samples):
    output = {}
    for scope in ("all", "selective", "dy-z"):
        scoped = scope_samples(samples, scope)
        rows = {}
        for target in TARGETS:
            alternatives = [(cap, None, None) for cap in (64, 128, 256, None)]
            alternatives.extend((64, limit, None) for limit in (16_000_000_000, 32_000_000_000))
            alternatives.append((64, None, 128_000_000))
            for cap, limit, d_limit in alternatives:
                key = f"{target}/{cap or 'uncapped'}/input={limit}/D={d_limit}"
                count, margin, overlaps = 0, Counter(), Counter()
                for _, _, sources in scoped.values():
                    n, active, intersection = constraint_counts(sources, target, cap, limit, d_limit)
                    count += n
                    margin.update(active)
                    overlaps.update(intersection)
                require(count == sum(overlaps.values()), "Shards not fully classified")
                rows[key] = {"shards": count, "marginal_counts": dict(margin),
                             "mutually_exclusive_break_masks": dict(overlaps)}
        output[scope] = rows
    return output


def read_replay_work(path, per_sample, archived_counts):
    """Use uncapped lane fills only from the separately verified ledger."""
    with path.open() as stream:
        rows = list(csv.DictReader(stream, delimiter="\t"))
    by_sample = {row["sample"]: row for row in rows}
    require(len(by_sample) == len(rows) and by_sample.keys() == per_sample.keys(),
            "Archived lane ledger sample coverage differs")
    fills = {}
    for name, row in by_sample.items():
        planned = per_sample[name]
        count = int(row["actual_fill_count_all_lanes"])
        require(int(row["input_entries"]) == planned["entries"] and
                int(row["source_files"]) == planned["files"] and
                min(planned["entries"], count) == int(archived_counts[name]["lane_fill_upper_bound_on_union"]),
                f"Archived lane ledger coverage differs for {name}")
        fills[name] = count
    return fills


def plan_inventory(samples, per_sample, archive_counts, replay_work, target, cap):
    """Return projected queue, sample summaries and class totals."""
    jobs = []
    rows = {}
    class_groups = {}
    for name, (kind, fixed, sources) in samples.items():
        groups = pack(sources, fixed, target, cap)
        rows[name] = per_sample[name] | {
            "planned_jobs": len(groups), "selected_queue": kind in SELECTED,
            "planned_useful_cpu_s": sum(job.work for job in groups),
            "planned_fixed_cpu_s": fixed * len(groups),
            "sources_per_shard": quantiles(job.sources for job in groups),
            "source_bytes_per_shard": quantiles(job.size for job in groups),
            "D_bytes_per_shard": quantiles(job.output for job in groups),
            "useful_cpu_s_per_shard": quantiles(job.work for job in groups),
            "archived_distinct_admitted_upper_bound": int(archive_counts[name]["lane_fill_upper_bound_on_union"]),
            "archived_replay_fills": replay_work.get(name),
        }
        class_groups.setdefault(kind, []).extend(groups)
        offset = 0
        for i, job in enumerate(groups):
            end = offset + job.sources
            jobs.append({"sample": name, "group_number": i, "sources": job.sources, "entries": job.entries,
                         "source_bytes": job.size, "expected_D_bytes": job.output, "useful_cpu_s": job.work,
                         "fixed_cpu_s": job.fixed, "selected_queue": kind in SELECTED,
                         "sorted_catalogue_lfn_half_open_range": [offset, end]})
            offset = end
    classes = {key: {"files": sum(job.sources for job in group), "shards": len(group),
                     "sources_per_shard": quantiles(job.sources for job in group),
                     "input_bytes_per_shard": quantiles(job.size for job in group),
                     "useful_cpu_s_per_shard": quantiles(job.work for job in group),
                     "D_bytes_per_shard": quantiles(job.output for job in group),
                     "projected_D_bytes_total": sum(job.output for job in group)}
               for key, group in class_groups.items()}
    return {"per_sample": rows, "per_class": classes, "projected_jobs": jobs}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous", type=Path, required=True, help="Pinned capture-wave model.json")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seeds", type=int, default=DEFAULT_SEEDS)
    parser.add_argument("--profiles", type=Path, help="Measured overrides by exact sample, applied after reproduction")
    parser.add_argument("--archived-fill-work", type=Path, help="Independently verified uncapped lane-fill ledger")
    parser.add_argument("--target-seconds", type=int, default=600)
    parser.add_argument("--max-files", type=int, default=64)
    args = parser.parse_args(argv)
    require(args.seeds >= 2 and args.target_seconds > 0 and args.max_files > 0, "Invalid audit settings")
    previous_hash = file_digest(args.previous)
    previous = json.loads(args.previous.read_text())
    models, per_sample, archived = load_inputs(previous["inputs"], None)
    reproduction = reproduce(models, previous)
    profile_pin = None
    if args.profiles:
        profile_pin = {"path": str(args.profiles), "sha256": file_digest(args.profiles)}
        models, per_sample, archived = load_inputs(previous["inputs"], args.profiles)
        require(file_digest(args.profiles) == profile_pin["sha256"], "Measured profiles changed while reading")
    archive_queue = scope_samples(models["archive"], "selective")
    main_queue = models["local-scaled"]
    main_audit = study(main_queue, args.seeds, scopes=("selective", "dy-z"))
    archive_audit = study(archive_queue, args.seeds, scopes=("selective",))
    fill_pin = None
    replay_work = {}
    if args.archived_fill_work:
        lane_ledger = args.archived_fill_work
        fill_pin = {"path": str(lane_ledger), "sha256": file_digest(lane_ledger)}
        replay_work = read_replay_work(lane_ledger, per_sample, archived)
        require(file_digest(lane_ledger) == fill_pin["sha256"], "Archived lane ledger changed while reading")
    plan = plan_inventory(main_queue, per_sample, archived, replay_work, args.target_seconds, args.max_files)
    require(file_digest(args.previous) == previous_hash, "Previous model changed while reading")
    write_json(args.output, {
        "schema": "rdf-vjet-d-dispatch-uncertainty-v1",
        "inputs": previous["inputs"],
        "previous": {"path": str(args.previous), "sha256": previous_hash},
        "profile_overlay": profile_pin,
        "archived_fill_work": fill_pin,
        "reproduction": reproduction,
        "assumptions": {
            "dispatch_is_hypothetical": True, "all_ready_at_start": True,
            "slot_rematch_s": REMATCH, "wall_over_cpu": RUNTIME_OVER_CPU,
            "variable_capacity_window_s": WINDOW, "running_jobs_drain_when_extra_slots_close": True,
            "uniform_random_seeds": [0, args.seeds - 1], "selective_classes": sorted(SELECTED),
            "full_inventory_target_useful_s": args.target_seconds, "full_inventory_source_cap": args.max_files,
            "full_inventory_job_membership_order": "ascending LFN within sample of pinned catalogue",
        },
        "dispatch": {"local-scaled": main_audit, "archive": archive_audit},
        "bindings": binding(main_queue),
        "final_inventory": plan,
    })


if __name__ == "__main__":
    main()
