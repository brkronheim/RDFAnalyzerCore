"""Capture independently verifiable Boundary D leaves from one V+jets RDF graph."""
from __future__ import annotations

import argparse
from collections.abc import Mapping
from contextlib import ExitStack
from dataclasses import replace
import errno
import gzip
from hashlib import md5
import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import time

from rdfplan import load_plan
from run_bundle import BundleError, atomic_directory, content_digest, file_digest, write_json
from . import joint_rows as product
from . import joint_rows_capture as native
from .joint_rows_batch import LIMIT, capture_sequence, upstream_settings
from .joint_rows_scope import SCHEMA, decoded_rows_digest, science_identity, verify_gate

MEMBER = "vjet_shared_member="
METRICS = {"vjet_capture_timing=": "phases", "vjet_shared_timing=": "timing",
           "vjet_shared_coverage=": "coverage"}


def dispatch_policy(ranges):
    """Choose from already compatible ranges. Keep gap scanning off by default."""
    product.required(len(ranges) > 0, "No prepared capture ranges")
    if len(ranges) == 1:
        return "independent", "one prepared range"
    if len(ranges) > LIMIT:
        raise ValueError(f"Capture groups are limited to {LIMIT} ranges")
    ordered = sorted(ranges)
    product.required(all(a < b for a, b in ordered) and
                     all(b <= c for (_, b), (c, _) in zip(ordered, ordered[1:])), "Capture ranges overlap")
    if all(b == c for (_, b), (c, _) in zip(ordered, ordered[1:])):
        return "shared-graph", "adjacent ranges cover the complete traversed span"
    return "bounded-process", "gaps would require additional graph traversal"


def share_member(source, target):
    """Store one physical context when colocated. Every leaf still owns its link."""
    try:
        os.link(source, target)
    except OSError as error:
        if error.errno != errno.EXDEV:
            raise
        shutil.copyfile(source, target)


def _md5(path):
    with path.open("rb") as stream:
        checksum = md5(usedforsecurity=False)
        for data in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(data)
        return checksum.hexdigest()


def scientific_identity(directory):
    """Return a single-slot scientific identity independent of the storage container."""
    import uproot

    path = Path(directory)
    record = product.verify(path)
    config = product.read(path / "native/worker.yaml")
    product.required(int(config.get("threads", 1)) == 1, "Decoded science identity requires single-slot capture")
    with uproot.open(path / "native/rows.root") as root:
        rows_hash = decoded_rows_digest(root["JointIterationRows"])
    scope = product.read(path / "attestation/prepared.json")
    identity = science_identity(scope, record["dependency_sha256"],
                                record["files"]["attestation/schema.json"], rows_hash)
    if record["schema"] == product.GRAPH_PRODUCT_SCHEMA:
        product.required(identity == product.read(path / product.GRAPH_EXECUTION)["science_id"],
                         "Decoded rows disagree with the range receipt")
    return identity


def _check_native_files(raw, member):
    for filename, key in (("rows.root", "rows_md5"), ("meta.root", "metadata_md5")):
        product.required(_md5(raw / filename) == member[key],
                         f"Native completion does not bind scoped {filename}")


def verify_execution(root, record, scope, receipt):
    execution = product.read(root / product.GRAPH_EXECUTION)
    context = execution["context"]
    member = execution["member"]
    product.required(execution["schema"] == SCHEMA and context["id"] == content_digest(
        {k: v for k, v in context.items() if k != "id"}), "Shared execution identity changed")
    product.required(receipt["shared_execution"] == context["id"] and
                     context["plan_sha256"] == receipt["outputs"]["plan.json"] and
                     context["metadata_sha256"] == record["files"][product.GRAPH_META] and
                     context["config_sha256"] == record["files"][product.GRAPH_CONFIG] and
                     context["source_sha256"] == scope["input"]["sha256"] and
                     context["upstream_sha256"] == content_digest(receipt["lock"]),
                     "Shared execution context differs from the captured source, plan or runtime")
    config = product.read(root / product.GRAPH_CONFIG)
    scoped = product.read(root / "native/worker.yaml")
    bounds = (int(config["firstEntry"]), int(config["lastEntry"]))
    first, stop = scope["input"]["ranges"][0]
    product.required(config["fileList"] == scoped["fileList"] and
                     config["treeList"] == scoped["treeList"] == scope["input"]["tree"] and
                     upstream_settings(config) == upstream_settings(scoped) and
                     bounds[0] <= first < stop <= bounds[1] and
                     [int(scoped["firstEntry"]), int(scoped["lastEntry"])] == [first, stop],
                     "Executed shared configuration does not cover this prepared scope")
    plan = load_plan(root / "attestation/plan.json.gz")
    attrs = verify_gate(plan, member, scope)
    product.required(attrs["output"] == scoped["vjetJointIterationRowsFile"] and
                     attrs["metadata"] == scoped["metaFile"], "Recorded sink does not bind this scoped output")
    _check_native_files(root / "native", member)
    product.required(record["rows"] == member["admitted"] and execution["science_id"] == science_identity(
        scope, record["dependency_sha256"], record["files"]["attestation/schema.json"],
        product.digest(execution["decoded_rows_sha256"], "decoded row bytes")),
        "Completed gate receipt does not bind this partition's rows")


def _read_completion(log, expected):
    members = {}
    metrics = {}
    with log.open() as stream:
        for line in stream:
            if line.startswith(MEMBER):
                member = json.loads(line[len(MEMBER):])
                pid = member["partition_id"]
                product.required(pid in expected and pid not in members, "Unexpected or duplicate native range receipt")
                members[pid] = member
            else:
                prefix, separator, payload = line.partition("=")
                role = METRICS.get(prefix + separator)
                if role:
                    product.required(role not in metrics, "Duplicate native shared graph metric")
                    metrics[role] = json.loads(payload)
    return members, metrics


def capture_shared(items, *, allow_sparse=False):
    """Capture a dense compatible group using independent output transactions."""
    product.required(2 <= len(items) <= LIMIT, f"Shared graph needs 2 to {LIMIT} prepared ranges")
    product.required(all(isinstance(item, Mapping) and set(item) == {"request", "request_id", "destination"}
                         for item in items), "Malformed shared graph request")
    destinations = [Path(item["destination"]).resolve() for item in items]
    for i, dest in enumerate(destinations):
        product.required(not dest.exists() and all(not dest.is_relative_to(other) and not other.is_relative_to(dest)
                         for other in destinations[:i]), "Duplicate, existing or nested shared capture destination")
        dest.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    with ExitStack() as held, TemporaryDirectory(prefix="capture-graph-", dir=destinations[0].parent) as tmp:
        opened = [held.enter_context(product.open_request(item["request"])) for item in items]
        base, cfg0, scope0, first = opened[0]
        product.required(first.source_record is not None, "Shared graph requires a prepared source")
        spans = []
        for spec, cfg, scope, lease in opened:
            product.required(spec["stage"] == base["stage"] and spec["worker"] == base["worker"] and
                             lease.path == first.path and lease.source_record == first.source_record and
                             (scope["sample"], scope["era"]) == (scope0["sample"], scope0["era"]) and
                             isinstance(scope["authority"].get("partition"), str),
                             "Requests do not share one prepared source, sample, era and runtime")
            product.required(upstream_settings(cfg) == upstream_settings(cfg0) and
                             int(cfg.get("threads", 1)) == 1 and cfg.get("normalizationMode") == "post_job",
                             "Shared graph needs identical one-slot post-job physics settings")
            product.required(not cfg.get("vjetCountJointProducers") or cfg["vjetCountJointProducers"] in ("0", "false"),
                             "Producer diagnostic switches the native physics route")
            spans.append(tuple(scope["input"]["ranges"][0]))
        mode, reason = dispatch_policy(spans)
        product.required(mode == "shared-graph" or allow_sparse, reason)
        ordered = sorted(zip(spans, items, destinations, opened, strict=True), key=lambda entry: entry[0])
        execution = Path(tmp) / "execution"
        stage, worker = Path(base["stage"]), Path(base["worker"])
        source = first, scope0
        common = native.resolve_config(execution, dict(cfg0, firstEntry=str(ordered[0][0][0]),
                                                       lastEntry=str(ordered[-1][0][1])), source)
        # Only individual Snapshot sinks own rows in shared mode.
        del common["vjetJointIterationRowsFile"]
        native.write(execution / "worker.yaml", common)
        runtime = native.locked_runtime()
        lock = native.lock_upstream(stage, worker, common, runtime, source)
        cmd = [worker, "--capture-shared", execution / "worker.yaml"]
        candidates = {}
        for ordinal, ((begin, end), item, destination, (spec, cfg, scope, lease)) in enumerate(ordered):
            lease = replace(lease, fd=first.fd)
            lease.check()
            product.required(content_digest({"scope": scope, "lock": lock}) ==
                product.digest(item["request_id"], "expected request"), "Prepared request changed")
            pid = scope["authority"]["partition"]
            product.required(pid not in candidates, "Duplicate controller partition")
            raw = Path(tmp) / f"range-{ordinal}"
            config = native.resolve_config(raw, dict(cfg, firstEntry=str(begin), lastEntry=str(end)), (lease, scope))
            candidates[pid] = raw, config, destination, spec, scope, lease
            cmd.extend((pid, str(begin), str(end), raw / "rows.root", raw / "meta.root"))
        setup = time.monotonic() - started
        before, ticks = time.monotonic(), os.times()
        log = execution / "worker.log"
        with log.open("w") as stream:
            process = subprocess.run(cmd, cwd=stage / "resources/bundle", env={**runtime, "HOME": tmp},
                                     stdout=stream, stderr=subprocess.STDOUT, pass_fds=(first.fd,))
        after = os.times()
        worker_wall = time.monotonic() - before
        worker_cpu = after.children_user - ticks.children_user + after.children_system - ticks.children_system
        members, metrics = _read_completion(log, candidates)
        if not members or not (execution / "plan.json").is_file() or not (execution / "meta.root").is_file():
            tail = log.read_text(errors="replace").splitlines()[-12:]
            return {"mode": "shared-graph", "policy_reason": reason, "worker_returncode": process.returncode,
                    "member_status": [{"partition_id": pid, "status": "incomplete"} for pid in candidates],
                    "worker_wall_s": worker_wall, "worker_cpu_s": worker_cpu, "diagnostics": tail}
        product.required(native.lock_upstream(stage, worker, common, runtime, source) == lock
                         and product.read(execution / "worker.yaml") == common, "Shared upstream context changed")
        if mode != "shared-graph":
            return {"mode": "shared-graph-diagnostic", "policy_reason": reason, "shared_metrics": metrics,
                    "worker_returncode": process.returncode, "worker_wall_s": worker_wall, "worker_cpu_s": worker_cpu,
                    "source_span": [ordered[0][0][0], ordered[-1][0][1]],
                    "member_status": [{"partition_id": pid, "status": "diagnostic"} for pid in candidates]}
        plan_path = execution / "plan.json"
        meta_path = execution / "meta.root"
        plan = load_plan(plan_path, meta_path)
        config_path = execution / "worker.yaml"
        context = {"plan_sha256": file_digest(plan_path), "metadata_sha256": file_digest(meta_path),
                   "config_sha256": file_digest(config_path), "source_sha256": scope0["input"]["sha256"],
                   "upstream_sha256": content_digest(lock)}
        context["id"] = content_digest(context)
        compressed = execution / "plan.json.gz"
        with plan_path.open("rb") as data, compressed.open("wb") as target:
            with gzip.GzipFile(filename="", mode="wb", fileobj=target, mtime=0) as stream:
                shutil.copyfileobj(data, stream)
        outcomes = []
        for pid, (raw, config, destination, spec, scope, lease) in candidates.items():
            member = members.get(pid)
            status = {"partition_id": pid, "destination": str(destination), "range": scope["input"]["ranges"][0]}
            if member is None or member["status"] != 0:
                outcomes.append({**status, "status": "failed" if member else "incomplete"})
                continue
            begin_attestation = time.monotonic()
            try:
                attrs = verify_gate(plan, member, scope)
                product.required(attrs["output"] == str(raw / "rows.root") and
                                 attrs["metadata"] == str(raw / "meta.root"), "Unexpected shared sink destination")
                _check_native_files(raw, member)
                product.required(product.read(raw / "worker.yaml") == config, "Scoped request config changed")
                share_member(plan_path, raw / "plan.json")
                native.record_capture(raw, lock, runtime, worker_wall, worker_cpu, shared_execution=context["id"])
                with atomic_directory(destination) as output:
                    shutil.move(raw, output / "native")
                    attestation = output / "attestation"
                    decoded = native.prepare(output / "native", stage, worker, attestation, (lease, scope),
                                             verified_lock=lock, observed=(plan, member))
                    share_member(meta_path, output / product.GRAPH_META)
                    share_member(config_path, output / product.GRAPH_CONFIG)
                    boundary = product.read(attestation / "receipt.json")
                    sid = science_identity(scope, boundary["dependency_sha256"], file_digest(attestation / "schema.json"),
                                           decoded)
                    write_json(output / product.GRAPH_EXECUTION, {"schema": SCHEMA, "context": context,
                               "member": member, "decoded_rows_sha256": decoded, "science_id": sid})
                    manifest = product.seal_capture(output, spec, scope, lease, compressed_plan=compressed)
                outcomes.append({**status, "status": "captured", "product_id": manifest["product_id"],
                                 "science_id": sid, "rows": manifest["rows"],
                                 "attestation_wall_s": time.monotonic() - begin_attestation})
            except (ValueError, KeyError, OSError, BundleError, RuntimeError) as error:
                outcomes.append({**status, "status": "rejected", "error": str(error)})
    return {"mode": "shared-graph", "policy_reason": reason, "worker_returncode": process.returncode,
            "member_status": outcomes, "worker_wall_s": worker_wall, "worker_cpu_s": worker_cpu,
            "setup_wall_s": setup, "total_wall_s": time.monotonic() - started, "full_source_hashes": 0,
            "shared_metrics": metrics, "execution_id": context["id"]}



def plan_groups(items):
    """Group dispatched requests by source and settings, with a bounded size."""
    buckets = {}
    singles = []
    for item in items:
        with product.open_request(item["request"]) as (spec, config, scope, lease):
            if (lease.source_record is None or int(config.get("threads", 1)) != 1
                    or config.get("normalizationMode") != "post_job"
                    or config.get("vjetCountJointProducers") not in (None, "", "0", "false")):
                singles.append({"mode": "independent", "reason": "capture lacks compatible shared settings",
                                "items": [item]})
                continue
            key = content_digest({"source": lease.source_record, "path": str(lease.path),
                                  "stage": spec["stage"], "worker": spec["worker"],
                                  "settings": upstream_settings(config), "sample": scope["sample"],
                                  "era": scope["era"]})
            buckets.setdefault(key, []).append((tuple(scope["input"]["ranges"][0]), item))
    groups = singles
    for ranked in buckets.values():
        ranked.sort(key=lambda pair: pair[0])
        for start in range(0, len(ranked), LIMIT):
            ranges, compatible = zip(*ranked[start:start + LIMIT], strict=True)
            mode, reason = dispatch_policy(ranges)
            groups.append({"mode": mode, "reason": reason, "items": list(compatible)})
    return groups


def run_group(group):
    """Produce successes and failed-scope evidence for controller admission."""
    mode, items = group["mode"], group["items"]
    try:
        if mode == "shared-graph":
            return capture_shared(items)
        if mode == "bounded-process":
            receipt = capture_sequence(items)
            return {**receipt, "mode": mode, "policy_reason": group["reason"], "member_status": receipt["members"]}
        item, = items
        receipt = product.capture(item["request"], item["destination"], expected_request=item["request_id"])
        statuses = [{**receipt, "status": "captured", "destination": item["destination"]}]
    except (ValueError, KeyError, OSError, BundleError, RuntimeError, subprocess.CalledProcessError) as error:
        statuses = [{"status": "failed", "error": str(error), "destination": item["destination"]} for item in items]
    return {"mode": mode, "policy_reason": group["reason"], "member_status": statuses}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("requests", type=Path)
    parser.add_argument("report", type=Path)
    parser.add_argument("--allow-sparse", action="store_true", help="Measure span scans in a diagnostic run")
    args = parser.parse_args()
    try:
        result = capture_shared(product.read(args.requests), allow_sparse=args.allow_sparse)
        write_json(args.report, result)
    except (ValueError, KeyError, TypeError, OSError, BundleError) as error:
        parser.exit(1, f"shared graph capture: {error}\n")
    return int(result["worker_returncode"] != 0 or any(r["status"] not in ("captured", "diagnostic") for r in result["member_status"]))


if __name__ == "__main__":
    raise SystemExit(main())
