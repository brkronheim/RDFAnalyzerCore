"""Capture independent V+jets ranges with one bounded native process."""
from __future__ import annotations

import argparse
from contextlib import ExitStack
from dataclasses import replace
import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import time

from run_bundle import BundleError, atomic_directory, content_digest, write_json
from . import joint_rows as product
from . import joint_rows_capture as native

LIMIT = 10
BEGIN = "vjet_capture_begin="
RESULT = "vjet_capture_result="
PHASE = "vjet_capture_timing="


def upstream_settings(config):
    return {name: value for name, value in config.items()
            if name not in native.FILE_ID_KEYS and name not in native.DOWNSTREAM_KEYS}


def execution_results(path, runs):
    """Collect only positively completed ranges from the same worker invocation."""
    result = {}
    active = None
    with path.open() as stream, ExitStack() as logs:
        for line in stream:
            if line.startswith(BEGIN):
                index = int(line[len(BEGIN):])
                product.required(active is None and index == len(result) < len(runs),
                                 "Invalid capture sequence begin marker")
                active = index
                log = logs.enter_context((runs[index] / "worker.log").open("w"))
                phases = None
                continue
            if line.startswith(RESULT):
                marker = json.loads(line[len(RESULT):])
                product.required(active is not None and type(marker["index"]) is int and
                                 marker["index"] == active and type(marker["status"]) is int,
                                 "Invalid capture sequence result marker")
                result[active] = {**marker, "phases": phases}
                log.close()
                active = None
                continue
            if active is not None:
                if line.startswith(PHASE):
                    product.required(phases is None, "Duplicate worker timing record")
                    phases = json.loads(line[len(PHASE):])
                log.write(line)
    return result


def capture_sequence(items):
    """Run ≤10 disjoint requests and independently publish the verified successes."""
    product.required(1 <= len(items) <= LIMIT, f"Capture sequence needs 1 to {LIMIT} requests")
    wanted = {"request", "request_id", "destination"}
    product.required(all(set(item) == wanted for item in items), "Malformed sequence request")
    destinations = [Path(item["destination"]).resolve() for item in items]
    product.required(all(not d.exists() for d in destinations), "Capture destination already exists")
    for i, path in enumerate(destinations):
        product.required(all(not path.is_relative_to(other) and not other.is_relative_to(path)
                             for other in destinations[:i]), "Overlapping capture destinations")
        path.parent.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    with ExitStack() as held, TemporaryDirectory(prefix="capture-sequence-", dir=destinations[0].parent) as temp:
        scope_runs = [held.enter_context(product.open_request(item["request"])) for item in items]
        spec0, cfg0, scope0, first = scope_runs[0]
        product.required(first.source_record is not None, "Sequence requires shared-source leases")
        expected = upstream_settings(cfg0)
        spans = []
        for spec, config, scope, lease in scope_runs:
            product.required(lease.path == first.path and lease.source_record == first.source_record and
                             (scope["sample"], scope["era"]) == (scope0["sample"], scope0["era"]) and
                             spec["stage"] == spec0["stage"] and spec["worker"] == spec0["worker"],
                             "Capture sequence requests do not share source, sample, era and runtime")
            product.required(upstream_settings(config) == expected and int(config.get("threads", 1)) == 1 and
                             config.get("normalizationMode") == "post_job",
                             "Capture sequence requires matching single-slot post-job settings")
            spans.append(tuple(scope["input"]["ranges"][0]))
        order = sorted(range(len(spans)), key=spans.__getitem__)
        product.required(all(spans[a][1] <= spans[b][0] for a, b in zip(order, order[1:])),
                         "Capture sequence ranges overlap")
        ordered = [(items[i], destinations[i], scope_runs[i]) for i in order]
        runs = [Path(temp) / f"run-{i}" for i in range(len(ordered))]
        prepared = [(replace(lease, fd=first.fd), scope) for _, _, (_, _, scope, lease) in ordered]
        configs = []
        for raw, (_, _, (_, config, scope, _)), pair in zip(runs, ordered, prepared, strict=True):
            first_entry, stop = scope["input"]["ranges"][0]
            explicit = dict(config, firstEntry=str(first_entry), lastEntry=str(stop))
            configs.append(native.resolve_config(raw, explicit, pair))
        runtime = native.locked_runtime()
        stage, worker = Path(spec0["stage"]), Path(spec0["worker"])
        lock = native.lock_upstream(stage, worker, configs[0], runtime, prepared[0])
        for (item, _, (_, _, scope, _)), (lease, _) in zip(ordered, prepared, strict=True):
            lease.check()
            product.required(content_digest({"scope": scope, "lock": lock}) == product.digest(
                item["request_id"], "expected request"), "Prepared request changed since workflow planning")
        setup_s = time.monotonic() - started
        start = time.monotonic()
        cpu = os.times()
        log_path = Path(temp) / "sequence.log"
        with log_path.open("w") as log:
            process = subprocess.run([worker, "--capture-sequence", *(raw / "worker.yaml" for raw in runs)],
                                     cwd=stage / "resources" / "bundle", env={**runtime, "HOME": temp},
                                     stdout=log, stderr=subprocess.STDOUT, pass_fds=(first.fd,))
        elapsed = time.monotonic() - start
        end = os.times()
        worker_cpu = end.children_user - cpu.children_user + end.children_system - cpu.children_system
        product.required(native.lock_upstream(stage, worker, configs[0], runtime, prepared[0]) == lock,
                         "Upstream inputs changed during capture sequence")
        results = execution_results(log_path, runs)
        outcomes = []
        for index, ((item, dest, (spec, _, scope, _)), raw, config, pair) in enumerate(
            zip(ordered, runs, configs, prepared, strict=True)
        ):
            marker = results.get(index)
            status = {"destination": str(dest), "request_id": item["request_id"], "range": list(
                scope["input"]["ranges"][0])}
            if not marker or marker["status"] != 0:
                outcomes.append({**status, "status": "failed" if marker else "unfinished"})
                continue
            member_start = time.monotonic()
            try:
                product.required(product.read(raw / "worker.yaml") == config,
                                 "Effective worker configuration changed")
                native.record_capture(raw, lock, runtime, marker["worker_wall_s"], marker["worker_cpu_s"],
                                      sequence={k: v for k, v in marker.items() if k not in
                                                ("worker_wall_s", "worker_cpu_s")})
                with atomic_directory(dest) as output:
                    shutil.move(raw, output / "native")
                    native.prepare(output / "native", stage, worker, output / "attestation", pair,
                                   verified_lock=lock)
                    manifest = product.seal_capture(output, spec, scope, pair[0])
                outcomes.append({**status, "status": "captured", "product_id": manifest["product_id"],
                                 "rows": manifest["rows"], "native": marker,
                                 "attestation_wall_s": time.monotonic() - member_start})
            except (ValueError, KeyError, OSError, BundleError, RuntimeError) as error:
                outcomes.append({**status, "status": "rejected", "error": str(error)})
    return {"schema": "rdf-vjet-joint-capture-sequence-v1", "members": outcomes,
            "worker_returncode": process.returncode, "worker_wall_s": elapsed, "worker_cpu_s": worker_cpu,
            "setup_wall_s": setup_s, "total_wall_s": time.monotonic() - started, "full_source_hashes": 0}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("requests", type=Path, help="JSON array of request, request_id and destination mappings")
    parser.add_argument("report", type=Path)
    args = parser.parse_args(argv)
    try:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        items = product.read(args.requests)
        result = capture_sequence(items)
        write_json(args.report, result)
    except (ValueError, KeyError, TypeError, OSError, BundleError) as error:
        parser.exit(1, f"capture sequence: {error}\n")
    return int(result["worker_returncode"] != 0 or any(m["status"] != "captured" for m in result["members"]))


if __name__ == "__main__":
    raise SystemExit(main())
