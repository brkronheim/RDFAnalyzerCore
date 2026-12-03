#!/usr/bin/env python3
"""Project Boundary D whole-file policies from a local catalogue and capture profiles.

The output is a sizing study. Catalogue tokens never become prepared identities,
and the study has no worker, transport, catalogue query, or scheduler entrypoint.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, replace
import csv
import gzip
import hashlib
import io
import json
import math
from pathlib import Path
import sys

CORE = Path(__file__).resolve().parents[3] / "core/python"
sys.path.insert(0, str(CORE))
from rdfproduction.joint_rows_packing import bounded_groups, preserve_groups
from run_bundle import content_digest, write_json

SCHEMA = "rdf-vjet-d-catalogue-sizing-study-v1"
FIELDS = ("entries", "bytes", "capture_ms", "retained_bytes", "admitted")
MATCH_FIELDS = ("sample", "era", "category")
ARM_LABELS = ("A_4", "B_8", "B_16", "B_uncapped", "C_input_hybrid", "C_hybrid")


@dataclass(frozen=True)
class File:
    key: str
    token: tuple
    entries: int | None
    bytes: int | None
    capture_ms: int | None
    retained_bytes: int | None
    admitted: float | None

    def weight(self, metric):
        return getattr(self, metric)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def _nonnegative_int(value, name):
    require(value is None or (type(value) is int and value >= 0), f"Invalid {name}: {value!r}")
    return value


def _positive_rate(value, label, *, allow_zero=False):
    require(type(value) in (float, int) and math.isfinite(value) and
            (value >= 0 if allow_zero else value > 0), f"Invalid {label}: {value!r}")
    return value


def project(row, profile):
    name = row["lfn"]
    require(type(name) is str and name, "Missing catalogue source LFN")
    entries = _nonnegative_int(row.get("entries"), f"entries for {name}")
    size = _nonnegative_int(row.get("bytes"), f"size for {name}")
    # Order and replacement metadata have no prepared-source meaning.
    checksum = row.get("checksum")
    token = ("catalogue-estimate", name, json.dumps(checksum, sort_keys=True))
    if checksum is None:
        token += (entries, size)
    rate = None if profile is None else profile["capture_ms_per_entry"]
    retention = None if profile is None else profile.get("retained_bytes_per_entry")
    admitted = None if profile is None else profile.get("admitted_fraction")
    return File(name, token, entries, size,
                math.ceil(entries * rate) if entries is not None and rate is not None else None,
                math.ceil(entries * retention) if entries is not None and retention is not None else None,
                entries * admitted if entries is not None and admitted is not None else None)


def load_profiles(document):
    """Accept explicit profile matching or the exact-sample capture artifact."""
    if "profiles" in document:
        return document["profiles"]
    records = []
    for sample, profile in document.items():
        require(isinstance(profile.get("support"), list) and profile["support"], "Missing bounded capture evidence")
        records.append({**profile, "match": {"sample": sample},
                        "support": "bounded-measurement", "evidence": profile["support"]})
    return records


def select_profile(profiles, dataset):
    candidates = []
    for profile in profiles:
        match = profile["match"]
        require(type(match) is dict and match and set(match) <= set(MATCH_FIELDS), "Unknown profile selectors")
        if any(dataset.get(k) != v for k, v in match.items()):
            continue
        # Exact sample measurements outrank category-only priors.
        rank = ("sample" in match, len(match))
        candidates.append((rank, profile))
    if not candidates:
        return None
    rank = max(r for r, _ in candidates)
    selected = [profile for r, profile in candidates if rank == r]
    require(len(selected) == 1, f"Ambiguous capture profile for {dataset['sample']} / {dataset['era']}")
    profile = selected[0]
    require(profile.get("support") in ("bounded-measurement", "extrapolation"), "Unlabeled profile support")
    _positive_rate(profile["startup_seconds"], "startup seconds", allow_zero=True)
    _positive_rate(profile["capture_ms_per_entry"], "capture ms per entry")
    if "retained_bytes_per_entry" in profile:
        _positive_rate(profile["retained_bytes_per_entry"], "D bytes per entry", allow_zero=True)
    if "admitted_fraction" in profile:
        rate = _positive_rate(profile["admitted_fraction"], "admitted fraction", allow_zero=True)
        require(rate <= 1, "Admitted fraction may not exceed one")
    return profile


def historical_profiles(archive, samples, startup, minimum):
    """Project historical CPU only, with no inferred D payload or admissions."""
    by_sample, by_category = {}, {}
    with io.TextIOWrapper(gzip.GzipFile(fileobj=io.BytesIO(archive))) as stream:
        jobs = csv.DictReader(stream, delimiter="\t")
        for row in jobs:
            entries = int(row["entries"])
            cpu = float(row["cpu_s"])
            if entries <= 0 or not math.isfinite(cpu) or cpu <= startup:
                continue
            rate = 1000 * (cpu - startup) / entries
            by_sample.setdefault((row["sample"], row["era"]), []).append(rate)
            by_category.setdefault((row["category"], row["era"]), []).append(rate)
    result = []
    for sample in samples:
        exact = sample["sample"], sample["era"]
        rates = by_sample.get(exact, [])
        level = "same archived sample and era"
        if len(rates) < minimum:
            rates = by_category.get((sample["category"], sample["era"]), [])
            level = "same archived category and era"
        if len(rates) < minimum:
            continue
        result.append({"match": {"sample": sample["sample"], "era": sample["era"]},
                       "support": "extrapolation", "startup_seconds": startup,
                       "capture_ms_per_entry": quantiles(rates)["p50"],
                       "job_rate_support": {"scope": level, "rates": quantiles(rates),
                                            "model": "archived accepted job CPU less assumed shared setup per entry"}})
    return result


def quantiles(values):
    ordered = sorted(v for v in values if v is not None)
    if not ordered:
        return None
    at = lambda p: ordered[math.ceil(p * len(ordered)) - 1]
    return {"known": len(ordered), "min": ordered[0], "p50": at(.50), "p90": at(.90),
            "p95": at(.95), "p99": at(.99), "max": ordered[-1], "sum": sum(ordered)}


def optional_sum(records, field):
    values = [file.weight(field) for file in records]
    return sum(values) if all(value is not None for value in values) else None


def canonical(records):
    require(len({rec.key for rec in records}) == len(records), "Duplicate catalogue source")
    return {rec.key: rec for rec in sorted(records, key=lambda rec: rec.key)}


def group_files(records, ceilings, cap, *, previous=None, carry_limits=None):
    current = canonical(records)
    if previous is None:
        kept, remaining = [], current
    else:
        kept, remaining = preserve_groups(
            [[(file.key, file.token) for file in group] for group in previous],
            {key: file.token for key, file in current.items()})
    kept = [[current[key] for key in group] for group in kept]
    if carry_limits:
        kept = [bounded for group in kept for bounded in bounded_groups(
            group, max_files=None, ceilings=carry_limits, weight=File.weight)]
    ordered = (current[key] for key in current if key in remaining)
    added = bounded_groups(ordered, max_files=cap, ceilings=ceilings, weight=File.weight)
    return sorted([*kept, *added], key=lambda group: min(file.key for file in group))


def summarize(groups, limits, startup_ms):
    def work(group):
        cpu = optional_sum(group, "capture_ms")
        return cpu + startup_ms if cpu is not None else None

    violations = {}
    for metric, limit in limits.items():
        oversize = [group for group in groups if optional_sum(group, metric) > limit]
        violations[metric] = {"indivisible": sum(len(group) == 1 for group in oversize),
                              "grouped": sum(len(group) > 1 for group in oversize)}
    shard_work = [(group, work(group), optional_sum(group, "retained_bytes"),
                   optional_sum(group, "entries")) for group in groups]
    total_entries = sum(n for _, _, _, n in shard_work if n is not None)
    return {"shards": len(groups),
            "files_per_shard": quantiles(len(group) for group in groups),
            "shard_entries": quantiles(n for _, _, _, n in shard_work),
            "shard_source_bytes": quantiles(optional_sum(group, "bytes") for group in groups),
            "shard_capture_cpu_ms": quantiles(cpu for _, cpu, _, _ in shard_work),
            "shard_retained_bytes": quantiles(retained for _, _, retained, _ in shard_work),
            "shard_admitted": quantiles(optional_sum(group, "admitted") for group in groups),
            "source_change_repair_cpu_ms": quantiles(cpu for group, cpu, _, _ in shard_work for _ in group),
            "source_change_rewrite_d_bytes": quantiles(
                retained for group, _, retained, _ in shard_work for _ in group),
            "source_change_recapture_input_fraction": quantiles(
                n / total_entries for group, _, _, n in shard_work for _ in group
                if n is not None and total_entries),
            "source_change_repair_cpu_amplification": quantiles(
                cpu / (startup_ms + file.capture_ms) for group, cpu, _, _ in shard_work for file in group
                if cpu is not None and file.capture_ms is not None and startup_ms + file.capture_ms),
            "d_shards_below_one_mb": sum(retained < 1_000_000 for _, _, retained, _ in shard_work
                                         if retained is not None),
            "single_file_shards": sum(len(group) == 1 for group in groups),
            "over_target": violations,
            "requires_individual_review": sum(
                len(group) == 1 and any(optional_sum(group, metric) > limit for metric, limit in limits.items())
                for group in groups)}


def perturb(records):
    pivot = records[len(records) // 2]
    middle = replace(pivot, key=pivot.key + ".study_added", token=("catalogue-study-addition", pivot.key))
    end = [replace(rec, key=f"~study_append/{i}", token=("catalogue-study-append", i))
           for i, rec in enumerate(records[:3])]
    replaced = (replace(pivot, token=("catalogue-study-replacement", pivot.key)) if pivot.entries is None else
                replace(pivot, token=("catalogue-study-replacement", pivot.key),
                        entries=math.ceil(pivot.entries * 1.1),
                        bytes=None if pivot.bytes is None else math.ceil(pivot.bytes * 1.1),
                        capture_ms=None if pivot.capture_ms is None else math.ceil(pivot.capture_ms * 1.1),
                        retained_bytes=None if pivot.retained_bytes is None else math.ceil(pivot.retained_bytes * 1.1),
                        admitted=None if pivot.admitted is None else pivot.admitted * 1.1))
    return {"add_middle": ([*records, middle], set(), 1),
            "remove_one": ([r for r in records if r.key != pivot.key], {pivot.key}, 1),
            "replace_one": ([replaced if r.key == pivot.key else r for r in records], {pivot.key}, 1),
            "append_up_to_three": ([*records, *end], set(), len(end)),
            "reverse_metadata_order": (list(reversed(records)), set(), 0)}


def churn(previous, updated, necessary, startup_ms, limits):
    def membership(g):
        return frozenset(file.token for file in g)
    old = {membership(group): group for group in previous}
    new = {membership(group): group for group in updated}
    retired = [old[key] for key in old.keys() - new.keys()]
    added = [new[key] for key in new.keys() - old.keys()]
    unnecessary = [group for group in retired if not any(file.key in necessary for file in group)]
    current_bytes = [file.bytes for group in unnecessary for file in group]
    work = [optional_sum(group, "capture_ms") for group in added]
    return {"retired_shards": len(retired), "new_shards": len(added), "reused_shards": len(old) - len(retired),
            "unnecessary_retired_shards": len(unnecessary),
            "unnecessary_recapture_source_bytes_known": sum(n for n in current_bytes if n is not None),
            "unnecessary_recapture_sources_missing_bytes": sum(n is None for n in current_bytes),
            "new_or_repaired_capture_cpu_ms_known": sum(n + startup_ms for n in work if n is not None),
            "new_or_repaired_shards_missing_cpu": sum(n is None for n in work),
            "changed_grouped_shards_over_limit": sum(
                len(group) > 1 and any(optional_sum(group, metric) > limit for metric, limit in limits.items())
                for group in added)}


def compare_policy(records, limits, cap, startup_ms, *, total):
    modeled = [file for file in records if all(file.weight(field) is not None for field in limits)]
    assessment = {"model_input_status": "complete" if len(modeled) == total else
                  "partial" if modeled else "unavailable", "modeled_files": len(modeled),
                  "complete_inventory_files": total,
                  "modeled_inventory_key_sha256": content_digest([file.key for file in modeled]),
                  "max_files": cap, "limits": limits}
    if not modeled:
        return assessment
    initial = group_files(modeled, limits, cap)
    assessment.update(summarize(initial, limits, startup_ms))
    changes = {}
    for name, (modified, necessary, num) in perturb(modeled).items():
        carry_limits = {field: n for field, n in limits.items() if field != "capture_ms"}
        stable = group_files(modified, limits, cap, previous=initial, carry_limits=carry_limits)
        cold = group_files(modified, limits, cap)
        changes[name] = {"changed_sources": num, "stable": churn(initial, stable, necessary, startup_ms, limits),
                         "cold_repack": churn(initial, cold, necessary, startup_ms, limits)}
    assessment["changes"] = changes
    return assessment


def compare_sample(sample, profiles, target_ms, source_ceiling, d_ceiling, slowdown=1):
    profile = select_profile(profiles, sample)
    effective = None if profile is None else profile | {
        "capture_ms_per_entry": profile["capture_ms_per_entry"] * slowdown}
    records = list(canonical([project(row, effective) for row in sample["sources"]]).values())
    source_metadata = {field: quantiles(file.weight(field) for file in records) for field in FIELDS}
    require("files" not in sample or sample["files"] == len(records), "Declared file count differs from catalogue")
    output = {key: sample[key] for key in MATCH_FIELDS}
    output.update({"catalogue_files": len(records),
                   "lower_bound_shards_from_file_caps_only": {str(cap): math.ceil(len(records) / cap)
                                                               for cap in (4, 8, 16)},
                   "sources_without_positive_entries": sum(file.entries in (None, 0) for file in records),
                   "sources_without_positive_bytes": sum(file.bytes in (None, 0) for file in records),
                   "source_metadata": source_metadata,
                   "profile": profile, "profile_status": profile["support"] if profile else "unknown",
                   "policies": {}})
    if not records or profile is None:
        return output
    # Unknown or zero entries cannot represent accepted prepared file units.
    # Known zero byte files are also outside real sources; unknown byte counts
    # still allow a timing-only arm if entries and a profile are pinned.
    eligible = [file for file in records if file.entries and file.bytes != 0]
    startup_ms = round(1000 * profile["startup_seconds"])
    output["startup_exceeds_target"] = startup_ms >= target_ms
    worker = {"capture_ms": max(0, target_ms - startup_ms)}
    arms = {"A_4": (4, worker), "B_8": (8, worker), "B_16": (16, worker), "B_uncapped": (None, worker),
            "C_input_hybrid": (None, worker | {"bytes": source_ceiling}),
            "C_hybrid": (None, worker | {"bytes": source_ceiling, "retained_bytes": d_ceiling})}
    output["policies"] = {key: compare_policy(eligible, limits, cap, startup_ms, total=len(records))
                          for key, (cap, limits) in arms.items()}
    hybrid = output["policies"]["C_hybrid"]
    if 0 < hybrid["modeled_files"] < output["policies"]["A_4"]["modeled_files"]:
        common = [file for file in eligible if file.bytes is not None and file.retained_bytes is not None]
        output["hybrid_common_cohort"] = {
            key: compare_policy(common, limits, cap, startup_ms, total=len(records))
            for key, (cap, limits) in arms.items() if key in {"A_4", "B_uncapped"}}
    return output


def _aggregate(samples, group):
    output = {}
    by = {}
    for sample in samples:
        by.setdefault(sample[group] if group else "all", []).append(sample)
    for category, members in by.items():
        policies = {}
        for key in ARM_LABELS:
            selected = [s["policies"][key] for s in members if s["policies"].get(key, {}).get("modeled_files")]
            if not selected:
                continue
            policies[key] = {"modeled_samples": len(selected),
                             "modeled_files": sum(r["modeled_files"] for r in selected),
                             "projected_shards": sum(r["shards"] for r in selected),
                             "projected_singletons": sum(r["single_file_shards"] for r in selected),
                             "projected_compute_cpu_ms": sum(r["shard_capture_cpu_ms"]["sum"] for r in selected),
                             "shards_known_d_payload": sum(r["shard_retained_bytes"]["known"]
                                                           for r in selected if r["shard_retained_bytes"]),
                             "projected_d_payload_bytes_known": sum(r["shard_retained_bytes"]["sum"]
                                                                   for r in selected if r["shard_retained_bytes"])}
        output[category] = {"configured_samples": len(members),
                            "catalogue_files": sum(sample["catalogue_files"] for sample in members),
                            "lower_bound_shards_from_file_caps_only": {
                                str(cap): sum(s["lower_bound_shards_from_file_caps_only"][str(cap)] for s in members)
                                for cap in (4, 8, 16)},
                            "source_entries_known_files": sum(s["source_metadata"]["entries"]["known"]
                                                              for s in members if s["source_metadata"]["entries"]),
                            "source_bytes_known_files": sum(s["source_metadata"]["bytes"]["known"]
                                                            for s in members if s["source_metadata"]["bytes"]),
                            "policy_shard_counts_by_profile_status": {
                                status: {key: sum(s["policies"].get(key, {}).get("shards", 0) for s in members
                                                  if s["profile_status"] == status)
                                         for key in ARM_LABELS}
                                for status in ("bounded-measurement", "extrapolation")},
                            "policies": policies}
    return output


def pinned_json(path):
    exact_bytes = path.read_bytes()
    return json.loads(exact_bytes), hashlib.sha256(exact_bytes).hexdigest()


def main(argv=None):
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("catalogue", type=Path)
    cli.add_argument("profiles", type=Path)
    cli.add_argument("report", type=Path)
    cli.add_argument("--target-seconds", type=float, default=65)
    cli.add_argument("--source-ceiling-bytes", type=int, default=2_000_000_000)
    cli.add_argument("--d-ceiling-bytes", type=int, default=64_000_000)
    cli.add_argument("--historical-job-timing", type=Path,
                     help="archived CPU/entries TSV.GZ for a separate proxy sensitivity")
    cli.add_argument("--historical-startup-seconds", type=float,
                     help="explicit setup assumption for the historical-only sensitivity")
    cli.add_argument("--minimum-historical-jobs", type=int, default=5)
    cli.add_argument("--capture-slowdown", type=float, default=1,
                     help="multiply estimated per-entry CPU for sensitivity; keep measured setup")
    args = cli.parse_args(argv)
    try:
        target = round(1000 * _positive_rate(args.target_seconds, "target seconds"))
        require(args.source_ceiling_bytes > 0 and args.d_ceiling_bytes > 0, "Expected positive hybrid bounds")
        step = _positive_rate(args.capture_slowdown, "capture slowdown")
        require(args.report.resolve() not in (args.catalogue.resolve(), args.profiles.resolve()),
                "Report may not replace catalogue or profile inputs")
        history_path = args.historical_job_timing
        require((history_path is None) == (args.historical_startup_seconds is None),
                "Historical timing requires an explicit setup assumption")
        if history_path:
            require(args.report.resolve() != history_path.resolve(), "Report may not replace historical evidence")
        catalogue, catalogue_digest = pinned_json(args.catalogue)
        profile_document, profile_digest = pinned_json(args.profiles)
        profiles = load_profiles(profile_document)
        samples = sorted(catalogue["samples"], key=lambda row: (row["era"], row["sample"]))
        require(len({(row["era"], row["sample"]) for row in samples}) == len(samples),
                "Duplicate sample in an era")
        rows = [compare_sample(sample, profiles, target, args.source_ceiling_bytes, args.d_ceiling_bytes, step)
                for sample in samples]
        report = {"schema": SCHEMA, "catalogue_sha256": catalogue_digest,
                  "profiles_sha256": profile_digest,
                  "status": "metadata_and_projected_estimates_only",
                  "catalogue_order_key": "LFN; production prepared-content order can differ",
                  "unique_catalogue_lfns": len({r["lfn"] for s in samples for r in s["sources"]}),
                  "work_target_ms": target, "capture_per_entry_multiplier": step,
                  "model_comparison": "Compare outputs on identical modeled_inventory_key_sha256 values only.",
                  "hybrid_source_ceiling_bytes": args.source_ceiling_bytes,
                  "hybrid_d_ceiling_bytes": args.d_ceiling_bytes,
                  "totals": _aggregate(rows, None)["all"], "eras": _aggregate(rows, "era"),
                  "categories": _aggregate(rows, "category"), "samples": rows}
        if history_path:
            startup = _positive_rate(args.historical_startup_seconds, "historical setup", allow_zero=True)
            require(args.minimum_historical_jobs > 0, "Historical support cutoff must be positive")
            archive = history_path.read_bytes()
            historical = historical_profiles(archive, samples, startup, args.minimum_historical_jobs)
            observed = [compare_sample(s, historical, target, args.source_ceiling_bytes, args.d_ceiling_bytes, step)
                        for s in samples]
            report["historical_sensitivity"] = {
                "timing_sha256": hashlib.sha256(archive).hexdigest(),
                "proxy_status": "not_current_capture_calibration",
                "startup_assumed_seconds": startup, "minimum_historical_jobs": args.minimum_historical_jobs,
                "totals": _aggregate(observed, None)["all"], "eras": _aggregate(observed, "era"),
                "categories": _aggregate(observed, "category"), "samples": observed}
        write_json(args.report, report)
    except (KeyError, OSError, TypeError, ValueError) as error:
        cli.exit(1, f"njet/pt catalogue sizing: {error}\n")


if __name__ == "__main__":
    main()
