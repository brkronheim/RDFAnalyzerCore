"""Read-only partition metrics joined from a batch, scheduler and optional stdout."""

from collections import defaultdict
from math import ceil
from pathlib import Path
import re
from statistics import median

from job_sizing import file_key
from native_config_io import job_config_path

from .observability import _duration, _id
from .output_index import _partition, _read_config


def _stdout_metrics(path, partition):
    entries, sites = {}, set()
    transferred, read_us, traffic_seen = 0, 0, False
    reader_counts = defaultdict(int)
    audit_sites = {}
    result = {}
    with path.open(errors="replace") as lines:
        for line in lines:
            if line.startswith("[InputCache] reading statistics "):
                match = re.search(r"\btree=(\S+).*?\bfile=(\S+).*?\btree_entries=(\d+) last_loaded_entry=(\d+)", line)
                if match and partition and match[1] == partition["tree"] and int(match[4]) + 1 == int(match[3]):
                    entries[file_key(match[2])] = int(match[3])
            elif line.startswith("[XrdAdaptor] read-audit-summary "):
                result["xrd_audit"] = {key: int(value) for key, value in re.findall(r"(\w+)=(\d+)", line)}
            elif line.startswith("[XrdAdaptor] read-audit-site "):
                fields = dict(re.findall(r"(\w+)=(\S+)", line))
                site = fields.pop("site", None)
                if site:
                    audit_sites[site] = {key: float(value) if key in {"response_seconds", "response_mb_s"}
                                         else int(value) for key, value in fields.items()}
            elif line.startswith("[XrdAdaptor] read-traffic "):
                for key, value in re.findall(
                    r"\b(replica_opens|stall_hedges|hedge_wins|replacements|losing_bytes|exploration_bytes|full_outstanding)=(\d+)", line
                ):
                    reader_counts[key] += int(value)
                match = re.search(r"\bwinning_bytes=(\d+).*?\bforeground_read_us=(\d+)", line)
                if match:
                    traffic_seen = True
                    transferred += int(match[1])
                    read_us += int(match[2])
            elif line.startswith("[XrdAdaptor] source "):
                match = re.search(r"\bsite=(\S+)", line)
                if match:
                    sites.add(match[1])
            elif line.startswith(("Analysis time: ", "Stage-out time: ")):
                match = re.search(r"(\d+)s", line)
                if match:
                    result["analysis_seconds" if line.startswith("Analysis") else "stage_out_seconds"] = int(match[1])
    if traffic_seen:
        result.update(remote_winning_bytes=transferred, foreground_read_seconds=read_us / 1_000_000,
                      xrd_response_counts=dict(reader_counts))
    if audit_sites:
        result["xrd_audit_sites"] = audit_sites
    if sites:
        result["observed_source_sites"] = sorted(sites)
    if partition and not partition["range"] and entries.keys() == set(partition["files"]):
        result["input_entries"] = sum(entries.values())
        result["entries_source"] = "worker_inputcache"
    return result


def _summary(rows, target):
    complete = [row for row in rows if row["exit_code"] == 0 and row["scheduler_worker_wall_seconds"] is not None]
    times = sorted(row["scheduler_worker_wall_seconds"] for row in complete)
    result = {"attempts": len(rows), "timed_successes": len(times), "retried_attempts": sum(bool(row["retry"]) for row in rows)}
    if not times:
        return result
    for key in ("input_files", "input_entries", "queue_wait_seconds", "foreground_read_seconds"):
        known = [row[key] for row in complete if row.get(key) is not None]
        result[f"median_{key}"] = median(known) if known else None
        result[f"{key}_observations"] = len(known)
    result.update(median_wall_seconds=median(times), p90_wall_seconds=times[ceil(.90 * len(times)) - 1],
                  p95_wall_seconds=times[ceil(.95 * len(times)) - 1], max_wall_seconds=times[-1],
                  above_target=sum(t > target for t in times), below_quarter_target=sum(t < target / 4 for t in times))
    return result


def partition_stats(production, stage_name, sample_filter, target, worker_logs, *, live=False, supplied=None):
    if target <= 0:
        raise ValueError("target seconds must be positive")
    spec = production.stages[stage_name]
    if spec["kind"] != "batch":
        raise ValueError(f"{stage_name} is not a partitioned batch")
    batch = production.batch(spec)
    production.scheduler({stage_name: batch}, supplied, live)
    run_dir, _, submitted, monitor, _ = batch
    record, _ = production._receipt(spec, {})
    indexed = (record or {}).get("datasets", {})
    attempts = {}
    for row in submitted:
        for job in row["jobs"]:
            slot = str(job["job_index"])
            attempts[_id(row["cluster_id"], job["job_index"])] = (row["dataset_name"], slot, 0, job.get("job_dir"), None)
    for sample, dataset in monitor.items():
        for slot, state in dataset["jobs"].items():
            key = _id(state["cluster"], state["proc"])
            attempts[key] = (sample, slot, state.get("retries"), state.get("job_dir"), state["status"])
    accepted = {}
    for sample, dataset in indexed.items():
        for slot, leaf in dataset["jobs"].items():
            cluster, proc, retry = leaf["attempt"]
            key = _id(cluster, proc)
            accepted[key] = leaf
            attempts.setdefault(key, (sample, slot, retry, None, None))
    groups = defaultdict(list)
    for key, (sample, slot, retry, job_dir, state) in sorted(attempts.items()):
        if sample_filter and sample_filter.lower() not in sample.lower():
            continue
        leaf = accepted.get(key)
        partition = leaf["partition"] if leaf else None
        logs = run_dir / "condor_submissions" / sample / "condor_logs"
        if partition is None and job_dir and Path(job_dir).is_relative_to(logs.parent):
            try:
                config = job_config_path(job_dir)
                partition = _partition(_read_config(config)[0])
                production.reads.add(str(config))
            except (OSError, ValueError):
                pass
        row = production.attempt(key, retry, run_dir=run_dir)
        queue = _duration(row["submitted"], row["started"]) if row["starts"] in (None, 1) else None
        row.update(sample=sample, logical_slot=slot, controller_status=state, accepted=leaf is not None,
                   queue_wait_seconds=queue["seconds"] if queue else None,
                   input_files=len(partition["files"]) if partition else None,
                   partition=partition)
        if partition and partition["range"]:
            row.update(input_entries=partition["range"][1] - partition["range"][0], entries_source="declared_interval")
        if worker_logs and row["exit_code"] is not None:
            out = Path(production.ads_for(run_dir).get(key, {}).get("Out") or "")
            if out.parent != logs:
                out = logs / f"log_{key[0]}_{key[1]}.stdout"
            try:
                row.update(_stdout_metrics(out, partition))
                read_seconds = row.get("foreground_read_seconds")
                wall = row["scheduler_worker_wall_seconds"]
                if read_seconds is not None and wall:
                    row["xrd_foreground_fraction"] = read_seconds / wall
                if read_seconds:
                    row["xrd_response_mb_per_foreground_s"] = row["remote_winning_bytes"] / 1e6 / read_seconds
                production.reads.add(str(out))
            except OSError:
                pass
        groups[sample].append(row)
    summary = {sample: _summary(rows, target) for sample, rows in groups.items()}
    return production.envelope(stage=stage_name, target_seconds=target, samples=summary,
                               attempts=[dict(row, above_target=bool(row["scheduler_worker_wall_seconds"]
                                                                     and row["scheduler_worker_wall_seconds"] > target))
                                         for rows in groups.values() for row in rows])


def print_partition_stats(result):
    print(f"{result['stage']}   scheduler {result['scheduler_observation']}   target {result['target_seconds']} s")
    print(f"{'Sample':38} {'Timed':>6} {'Median':>8} {'p90':>8} {'p95':>8} {'Max':>8} {'Above':>6}")
    for sample, row in result["samples"].items():
        columns = [row.get(key, "-") for key in (
            "timed_successes", "median_wall_seconds", "p90_wall_seconds", "p95_wall_seconds", "max_wall_seconds", "above_target",
        )]
        print(f"{sample:38} " + " ".join(f"{v:>8}" for v in columns))
