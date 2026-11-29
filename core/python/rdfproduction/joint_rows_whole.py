"""Capture independently attested Boundary D shards from prepared whole sources."""
from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

from rdfplan import load_plan
from run_bundle import atomic_directory, content_digest, file_digest, write_json

from . import joint_rows as leaf
from . import joint_rows_capture as native
from . import joint_rows_replay as projection
from . import joint_rows_shard_plan as planning
from . import execute_preflight
from .prepared_input import verify_range_record

SCHEMA = "rdf-vjet-joint-whole-shard-v1"
RECIPE_SCHEMA = "rdf-vjet-joint-whole-recipe-v1"
ROW_TYPES = native.ROW_TYPES | {"rdfvjet_source_ordinal": "uint32_t", "rdfvjet_source_entry": "uint64_t"}
OBSERVED = "attestation/source-execution.json"
PROOFS = "attestation/prepared-files.json"
RECIPE = "attestation/recipe.json"
FILES = {"native/rows.root", "native/meta.root", "native/worker.yaml", "native/capture.json",
         "attestation/labels.txt", "attestation/schema.json", "attestation/evidence.json",
         "attestation/receipt.json", "attestation/bindings.json", "attestation/plan.json.gz",
         "attestation/closure.json", OBSERVED, PROOFS, RECIPE}
KEYS = ("run", "luminosityBlock", "event")


def _identity(document, field, expected):
    value = leaf.digest(expected, field)
    leaf.required(document[field] == value == content_digest({k: v for k, v in document.items() if k != field}),
                  f"Wrong {field}")
    return document


def upstream_id(lock):
    return content_digest({field: lock[field] for field in ("components", "resources", "settings")})


def _source_mapping(plan):
    return {f"{source['sha256']}#{source['tree']}": source for source in plan["sources"]}


def recipe_for(plan, shard, sources):
    """Retain only scientific membership and source descriptors in a shard recipe."""
    sources = {member["file_id"]: {k: sources[member["file_id"]][k] for k in ("sha256", "tree", "entries", "bytes")}
               for member in shard["members"]}
    scope = {k: plan[k] for k in ("campaign", "sample", "era")}
    recipe = {"schema": RECIPE_SCHEMA, **scope, "shard_id": shard["shard_id"],
              "members": shard["members"], "sources": sources}
    recipe["recipe_id"] = content_digest(recipe)
    return recipe


def read_recipe(path, expected):
    return _validate_recipe(leaf.read(path), expected)


def _validate_recipe(recipe, expected):
    recipe = _identity(recipe, "recipe_id", expected)
    leaf.required(recipe["schema"] == RECIPE_SCHEMA and
                  recipe["shard_id"] == planning.shard_identity(recipe["campaign"], recipe["sample"],
                                                               recipe["era"], recipe["members"]),
                  "Bad shard membership identity")
    by_file = {}
    for member in recipe["members"]:
        by_file.setdefault(member["file_id"], []).append(member)
    leaf.required(set(by_file) == set(recipe["sources"]), "Recipe sources and members differ")
    exceptional = is_range(recipe)
    for file_id, members in by_file.items():
        source = recipe["sources"][file_id]
        leaf.required(file_id == f"{source['sha256']}#{source['tree']}" and source["tree"] == "Events",
                      "Whole capture needs prepared Events sources")
        ends = [0] + [m["stop"] for m in members]
        leaf.required(exceptional or ([m["start"] for m in members] == ends[:-1] and ends[-1] == source["entries"]),
                      "Whole capture requires complete accepted tiling of each source")
    return recipe


def is_range(recipe):
    if len(recipe["members"]) != 1:
        return False
    member = recipe["members"][0]
    return (member["start"], member["stop"]) != (0, recipe["sources"][member["file_id"]]["entries"])


def recipes(plan_path, plan_id, requests, requests_id, destination, *, expected_upstream=None):
    """Split independently pinned working requests into one small file per shard."""
    plan = planning.open_plan(plan_path, plan_id)
    local = leaf.read(requests)
    leaf.required(content_digest(local) == leaf.digest(requests_id, "working request document"),
                  "Working request document changed")
    all_members = {m["partition_id"] for shard in plan["shards"] for m in shard["members"]}
    leaf.required(set(local) == all_members, "Requests must cover exactly the planned partition set")
    source_lookup = _source_mapping(plan)
    if expected_upstream is not None:
        _verify_request_set(plan, local, source_lookup, leaf.digest(expected_upstream, "current upstream"))
    with atomic_directory(destination) as work:
        inventory = []
        for shard in plan["shards"]:
            recipe = recipe_for(plan, shard, source_lookup)
            sid = recipe["shard_id"]
            resolved = {m["partition_id"]: local[m["partition_id"]] for m in recipe["members"]}
            task = {"recipe": recipe, "controller_plan": plan["controller_plan_digest"], "requests": resolved}
            task["task_id"] = content_digest(task)
            write_json(work / f"{sid}.json", task)
            inventory.append({"shard_id": sid, "task_id": task["task_id"]})
        write_json(work / "tasks.json", {"shard_plan_id": plan_id, "tasks": inventory})


def _check_scope(scope, member, recipe, controller):
    descriptor = recipe["sources"][member["file_id"]]
    expected = {"sha256": descriptor["sha256"], "tree": descriptor["tree"], "entries": descriptor["entries"],
                "ranges": [[member["start"], member["stop"]]]}
    leaf.required(scope["input"] == expected and scope["bytes"] == descriptor["bytes"] and
                  scope["sample"] == recipe["sample"] and scope["era"] == recipe["era"] and
                  scope["authority"] == {"kind": "sealed-partition-plan", "id": controller,
                                         "partition": member["partition_id"], "campaign": recipe["campaign"]},
                  "Prepared request differs from the accepted shard member")


def _verify_request_set(plan, local, sources, expected_upstream):
    """Check current request closure once per distinct worker/settings before any reuse."""
    locks = {}
    runtime = native.locked_runtime()
    scope_context = {k: plan[k] for k in ("campaign", "sample", "era")} | {"sources": sources}
    for shard in plan["shards"]:
        for member in shard["members"]:
            requested = local[member["partition_id"]]
            with leaf.open_request(requested["request"]) as (spec, config, scope, lease):
                _check_scope(scope, member, scope_context, plan["controller_plan_digest"])
                leaf.required(config.get("threads") == "1" and config.get("normalizationMode") == "post_job",
                              "Whole-source datasets require one slot and post-job normalization")
                settings = {k: v for k, v in config.items()
                            if k not in native.FILE_ID_KEYS and k not in native.DOWNSTREAM_KEYS}
                key = spec["stage"], spec["worker"], content_digest(settings)
                if key not in locks:
                    locks[key] = native.lock_upstream(Path(spec["stage"]), Path(spec["worker"]),
                                                      config | {"fileList": lease.fd_path}, runtime, (lease, scope))
                    leaf.required(upstream_id(locks[key]) == expected_upstream, "Stale upstream reuse policy")
                current = locks[key] | {"input": scope["input"]["sha256"]}
                leaf.required(content_digest({"scope": scope, "lock": current}) == requested["request_id"],
                              "Current request differs from the independently pinned closure")


@contextmanager
def _open_members(task, recipe, *, mount_origins=None, execute_roots=()):
    with ExitStack() as stack:
        files, proofs = {}, []
        reference = base = None
        for member in recipe["members"]:
            pid, fid = member["partition_id"], member["file_id"]
            working = task["requests"][pid]
            with ExitStack() as opened:
                spec, config, scope, lease = opened.enter_context(
                    leaf.open_request(working["request"], mount_origins=mount_origins, execute_roots=execute_roots))
                _check_scope(scope, member, recipe, task["controller_plan"])
                leaf.required(lease.source_record and lease.source_record["prepared_source_id"] == member["source_id"],
                              "Expected prepared-source attestation for each range")
                definition = (spec["stage"], spec["worker"], {k: v for k, v in config.items()
                              if k not in native.FILE_ID_KEYS and k not in native.DOWNSTREAM_KEYS})
                if reference is None:
                    reference = definition
                    base = (spec["stage"], spec["worker"], {k: v for k, v in config.items()
                             if k not in native.FILE_ID_KEYS})
                leaf.required(reference == definition and config.get("threads") == "1" and
                              config.get("normalizationMode") == "post_job",
                              "Sources need a single compatible one-slot post-job configuration")
                if fid not in files:
                    stack.enter_context(opened.pop_all())
                    files[fid] = (lease, scope)
                proofs.append({"partition_id": pid, "scope": scope, "range_lease": lease.record,
                               "source_attestation": lease.source_record, "request_id": working["request_id"]})
        yield base, files, proofs
        for lease, _ in files.values():
            lease.check()


def _check_execution(recipe, observed, admitted, completion):
    ids = list(dict.fromkeys(m["file_id"] for m in recipe["members"]))
    by_file = {m["file_id"]: m["source_id"] for m in recipe["members"]}
    leaf.required(len(observed) == len(ids), "Worker omitted or inserted a source transition")
    leaf.required(completion["entries"] == sum(s["entries"] for s in recipe["sources"].values()) and
                  completion["admitted"] == sum(admitted) and completion["file_transitions"] == len(ids) - 1,
                  "Whole-source traversal and admitted counts disagree")
    offset = 0
    for n, (entry, fid, rows) in enumerate(zip(observed, ids, admitted, strict=True)):
        leaf.required(entry["ordinal"] == n and entry["source_id"] == by_file[fid] and
                      entry["entries"] == recipe["sources"][fid]["entries"] and entry["admitted"] == rows and
                      entry["first"] == offset,
                      "Incorrect executed source, entry count or admitted coverage")
        offset += entry["entries"]


def _physical_rows(path, files, observed):
    """Compare saved physical keys to held source descriptors and hash decoded rows."""
    import awkward as ak
    import numpy as np
    import uproot

    names = tuple(ROW_TYPES)
    ordered = tuple(files.values())
    admitted = [0] * len(ordered)
    offsets = np.cumsum([0] + [scope["input"]["entries"] for _, scope in ordered], dtype=np.int64)
    record_hash = hashlib.sha256()
    physical_id, previous_entry = -1, -1
    for (lease, scope), source in zip(ordered, observed, strict=True):
        leaf.required(lease.fd_path == source["path"], "Executed a different source path")
        with uproot.open(lease.fd_path) as opened:
            events = opened["Events"]
            stop = scope["input"]["entries"]
            for i, k in ((0, "first_event_key"), (stop - 1, "last_event_key")):
                edge = events.arrays(KEYS, entry_start=i, entry_stop=i+1, library="np")
                leaf.required([int(edge[name][0]) for name in KEYS] == source[k],
                              "Observed source transition key differs from prepared source")
    with uproot.open(path) as persisted, ExitStack() as sources:
        rows = persisted["JointIterationRows"]
        leaf.required(rows.classname == "TTree" and rows.typenames() == ROW_TYPES, "Wrong whole-shard row schema")
        source_tree = None
        for fields in rows.iterate(names, step_size="16 MB", library="ak", how=dict):
            ordinals = ak.to_numpy(fields["rdfvjet_source_ordinal"])
            entries = ak.to_numpy(fields["rdfvjet_source_entry"])
            absolute = ak.to_numpy(fields["rdfvjet_iteration_entry"])
            packets = fields["joint_hist_fills"]
            lengths = ak.to_numpy(ak.num(packets))
            weights = ak.to_numpy(ak.flatten(packets))
            leaf.required(np.all((lengths > 0) & (lengths % 4 == 0)) and np.isfinite(weights).all(),
                          "Invalid captured fill layout")
            groups = np.concatenate(([0], np.flatnonzero(ordinals[:-1] != ordinals[1:]) + 1, [len(entries)]))
            for low, high in zip(groups[:-1], groups[1:], strict=True):
                idx = int(ordinals[low])
                leaf.required(0 <= idx < len(ordered) and idx >= physical_id, "Unexpected source ordinal")
                if idx != physical_id:
                    sources.close()
                    lease, _ = ordered[idx]
                    lease.check()
                    source_tree = sources.enter_context(uproot.open(lease.fd_path))["Events"]
                    previous_entry, physical_id = -1, idx
                selected = entries[low:high]
                leaf.required(int(selected[0]) > previous_entry and np.all(selected[1:] > selected[:-1]) and
                              int(selected[-1]) < source_tree.num_entries and
                              np.array_equal(absolute[low:high], selected + int(offsets[idx])),
                              "An admitted row has a duplicate or wrong physical source entry")
                left, right = int(selected[0]), int(selected[-1]) + 1
                keys = source_tree.arrays(KEYS, entry_start=left, entry_stop=right, library="np")
                for k in KEYS:
                    leaf.required(np.array_equal(ak.to_numpy(fields[k][low:high]), keys[k][selected - left]),
                                  f"Physical event witness differs from the prepared source: {k}")
                admitted[idx] += int(high - low)
                previous_entry = right - 1
            # Per-row framed bytes make the digest invariant to reader chunking.
            positions = np.concatenate(([0], np.cumsum(lengths, dtype=np.int64)))
            columns = [absolute, ordinals, entries, *(ak.to_numpy(fields[k]) for k in KEYS), lengths]
            keys = np.column_stack([np.asarray(column, dtype="<u8") for column in columns])
            weights = weights.astype("<f8", copy=False)
            for i, key in enumerate(keys):
                record_hash.update(key.tobytes())
                record_hash.update(weights[positions[i]:positions[i + 1]].tobytes())
        leaf.required(sum(admitted) == rows.num_entries == sum(o["admitted"] for o in observed),
                      "Admitted source total differs from the snapshot")
    return admitted, record_hash.hexdigest()


def _checked_task_recipe(task):
    recipe = task["recipe"]
    leaf.required(set(task["requests"]) == {m["partition_id"] for m in recipe["members"]}, "Wrong task membership")
    return _validate_recipe(recipe, recipe["recipe_id"])


def _useful_cpu(log_lines):
    records = [line.partition("=")[2] for line in log_lines if line.startswith("vjet_capture_timing=")]
    if not records:
        return None  # Native workers predating phase reporting remain supported.
    leaf.required(len(records) == 1, "Ambiguous native capture timing")
    value = json.loads(records[0])["run_cpu_s"]
    leaf.required(type(value) in (int, float) and value >= 0 and math.isfinite(value),
                  "Invalid useful native capture CPU")
    return value


def capture_metrics(directory, expected):
    """Read product-pinned accounting without reopening the potentially large rows."""
    root = Path(directory).resolve(strict=True)
    manifest_path = root / "product.json"
    leaf.required(manifest_path.resolve() == manifest_path, "Capture manifest must be local")
    manifest = _identity(leaf.read(manifest_path), "product_id", expected)
    leaf.required(manifest["schema"] == SCHEMA, "Wrong product for whole-shard accounting")
    path = root / "native/capture.json"
    leaf.required(path.resolve() == path, "Capture accounting must be a local product member")
    data = path.read_bytes()
    leaf.required(hashlib.sha256(data).hexdigest() == manifest["files"]["native/capture.json"],
                  "Capture accounting differs from its pinned product")
    report = json.loads(data)
    return {name: report.get(name) for name in ("worker_cpu_s", "worker_wall_s", "useful_capture_cpu_s")}


def _check_request_locks(proofs, lock):
    for proof in proofs:
        scope = proof["scope"]
        per_file = lock | {"input": scope["input"]["sha256"]}
        leaf.required(content_digest({"scope": scope, "lock": per_file}) ==
                      leaf.digest(proof["request_id"], "resolved request"),
                      "Current source or upstream request differs from its pin")


def _execute_task(task_path, task_id, execute_roots):
    if execute_roots:
        execute_preflight.visible_path(__file__, "Core controller runtime", execute_roots)
        execute_preflight.visible_path(sys.executable, "Python launcher", execute_roots, executable=True)
        execute_preflight.visible_path(task_path, "Capture task", execute_roots)
    task = _identity(leaf.read(task_path), "task_id", task_id)
    recipe = _checked_task_recipe(task)
    return task, recipe


def preflight(task_path, task_id, destination, *, mount_origins=None, execute_roots=()):
    """Verify task, live prepared leases, native closure and staging before capture."""
    roots = execute_preflight.shared_roots(execute_roots)
    task, recipe = _execute_task(task_path, task_id, roots)
    target = execute_preflight.check_destination(destination, roots)
    runtime = native.locked_runtime()
    if is_range(recipe):
        member = recipe["members"][0]
        working = task["requests"][member["partition_id"]]
        with leaf.open_request(working["request"], mount_origins=mount_origins, execute_roots=roots) as (
                spec, config, scope, lease):
            _check_scope(scope, member, recipe, task["controller_plan"])
            lock = native.lock_upstream(Path(spec["stage"]), Path(spec["worker"]),
                                        config | {"fileList": lease.fd_path}, runtime, (lease, scope),
                                        execute_roots=roots)
            _check_request_locks([{"scope": scope, "request_id": working["request_id"]}], lock)
    else:
        with _open_members(task, recipe, mount_origins=mount_origins, execute_roots=roots) as (
                (stage, worker, config), files, proofs):
            first = next(iter(files.values()))
            lock = native.lock_upstream(Path(stage), Path(worker), config | {"fileList": first[0].fd_path},
                                        runtime, first, execute_roots=roots)
            _check_request_locks(proofs, lock)
    return {"schema": "rdf-persisted-capture-preflight-v1", "task_id": task_id,
            "shard_id": recipe["shard_id"], "sources": len(recipe["sources"]), "full_source_hashes": 0,
            "upstream_id": upstream_id(lock), "destination": str(target),
            "shared_roots": [str(root) for root in roots]}


def capture(task_path, task_id, destination, *, mount_origins=None, execute_roots=()):
    """Publish one atomic shard. Each source is held through worker and attestation."""
    started = time.monotonic()
    roots = execute_preflight.shared_roots(execute_roots)
    task, recipe = _execute_task(task_path, task_id, roots)
    if roots:
        execute_preflight.check_destination(destination, roots)
    if is_range(recipe):
        member = recipe["members"][0]
        working = task["requests"][member["partition_id"]]
        with leaf.open_request(working["request"], mount_origins=mount_origins, execute_roots=roots) as (
                _, _, scope, _):
            _check_scope(scope, member, recipe, task["controller_plan"])
            return leaf.capture(working["request"], destination, expected_request=working["request_id"],
                                mount_origins=mount_origins, execute_roots=roots)
    with atomic_directory(destination) as output:
        raw, att = output / "native", output / "attestation"
        att.mkdir()
        write_json(output / RECIPE, task["recipe"])
        with _open_members(task, recipe, mount_origins=mount_origins, execute_roots=roots) as (
                (stage, worker, cfg), files, proofs):
            stage, worker = Path(stage), Path(worker)
            first = next(iter(files.values()))
            template = dict(cfg, treeList="Events", threads="1")
            config = native.resolve_config(raw, template, first)
            runtime = native.locked_runtime()
            lock = native.lock_upstream(stage, worker, config, runtime, first, execute_roots=roots)
            _check_request_locks(proofs, lock)
            config["fileList"] = ",".join(lease.fd_path for lease, _ in files.values())
            native.write(raw / "worker.yaml", config)
            file_list = raw / "sources.tsv"
            ids = {m["file_id"]: m["source_id"] for m in recipe["members"]}
            file_list.write_text("".join(f"{ids[fid]}\t{scope['input']['entries']}\t{lease.fd_path}\n"
                                         for fid, (lease, scope) in files.items()))
            before, times = time.monotonic(), os.times()
            native.run_worker([worker, "--capture-files", raw / "worker.yaml", file_list],
                              stage=stage, runtime={**runtime, "HOME": str(raw)}, log=raw / "worker.log",
                              pass_fds=tuple(lease.fd for lease, _ in files.values()))
            elapsed, after = time.monotonic() - before, os.times()
            log_lines = (raw / "worker.log").read_text().splitlines()
            probe = [json.loads(line.partition("=")[2]) for line in log_lines if line.startswith("vjet_whole_source=")]
            completions = [json.loads(line.partition("=")[2]) for line in log_lines if line.startswith("vjet_whole_capture=")]
            leaf.required(len(completions) == 1, "Missing native whole-source completion")
            completion = completions[0]
            admitted, decoded = _physical_rows(raw / "rows.root", files, probe)
            _check_execution(recipe, probe, admitted, completion)
            leaf.required(leaf.read(raw / "worker.yaml") == config and
                          native.lock_upstream(stage, worker, config | {"fileList": first[0].fd_path},
                                               runtime, first, execute_roots=roots) == lock,
                          "Upstream changed during whole capture")
            file_list.unlink()
            attestation = {"schema": "rdf-vjet-whole-observation-v1", "sources": probe, "completion": completion, "decoded_sha256": decoded}
            write_json(output / OBSERVED, attestation)
            write_json(output / PROOFS, proofs)
            plan = load_plan(raw / "plan.json", raw / "meta.root")
            action, schema = native.observe_bank(plan, raw / "meta.root", att, recipe)
            upstream = lock | {"input": [s["input"]["sha256"] for _, s in files.values()]}
            native.record_capture(raw, upstream, runtime, elapsed,
                                  after.children_user - times.children_user + after.children_system - times.children_system,
                                  useful_capture_cpu_s=_useful_cpu(log_lines))
            approval = {"shard_id": recipe["shard_id"], "membership": recipe["members"]}
            receipt = native.write_attestation(raw, att, plan, action, schema, ROW_TYPES, upstream,
                                               [s["input"] | {"ranges": [[0, s["input"]["entries"]]]}
                                                for _, s in files.values()], approval, sum(admitted))
        with (raw / "plan.json").open("rb") as src, (att / "plan.json.gz").open("wb") as target:
            with gzip.GzipFile(filename="", mode="wb", fileobj=target, mtime=0) as zipped:
                shutil.copyfileobj(src, zipped)
        (raw / "plan.json").unlink()
        manifest = {"schema": SCHEMA, "shard_id": recipe["shard_id"], "recipe_id": recipe["recipe_id"],
                    "upstream_id": upstream_id(lock), "rows": sum(admitted), "rows_size": (raw / "rows.root").stat().st_size,
                    "dependency_sha256": receipt["dependency_sha256"],
                    "files": {name: file_digest(output / name) for name in sorted(FILES)}}
        manifest["science_id"] = _science_id(manifest, decoded)
        manifest["product_id"] = content_digest(manifest)
        write_json(output / "product.json", manifest)
        verify(output, manifest["product_id"])
    return {"product_id": manifest["product_id"], "shard_id": manifest["shard_id"],
            "rows": manifest["rows"], "worker_wall_s": elapsed, "capture_wall_s": time.monotonic() - started}


def _science_id(manifest, decoded):
    return content_digest({"shard": manifest["shard_id"], "dependency": manifest["dependency_sha256"],
                           "schema": manifest["files"]["attestation/schema.json"], "decoded": decoded})


def verify_files(directory, expected, *, dependency=None):
    directory = Path(directory).resolve(strict=True)
    leaf.required(not (directory / "product.json").is_symlink(), "Product manifest must be local")
    product = _identity(leaf.read(directory / "product.json"), "product_id", expected)
    leaf.required(product["schema"] == SCHEMA and set(product["files"]) == FILES and
                  (dependency is None or dependency == product["dependency_sha256"]),
                  "Wrong whole-shard schema, dependency or file inventory")
    leaf._verify_members(directory, product)
    leaf.required((directory / "native/rows.root").stat().st_size == product["rows_size"], "Changed row size")
    return product


def verify(directory, expected):
    """Audit the portable shard proof independently of original source locators."""
    root = Path(directory).resolve(strict=True)
    body = verify_files(root, expected)
    recipe = read_recipe(root / RECIPE, body["recipe_id"])
    proofs = leaf.read(root / PROOFS)
    observed = leaf.read(root / OBSERVED)
    execution = leaf.read(root / "native/capture.json")
    lock = execution["lock"]
    leaf.required(upstream_id(lock) == body["upstream_id"] and recipe["shard_id"] == body["shard_id"] and
                  body["science_id"] == _science_id(body, leaf.digest(observed["decoded_sha256"], "decoded rows")),
                  "Changed shard science or upstream capsule")
    inputs = {}
    controller = proofs[0]["scope"]["authority"]["id"]
    for proof, member in zip(proofs, recipe["members"], strict=True):
        scope = proof["scope"]
        _check_scope(scope, member, recipe, controller)
        verify_range_record(proof["range_lease"], proof["source_attestation"], scope)
        leaf.required(proof["partition_id"] == member["partition_id"] and
                      proof["source_attestation"]["prepared_source_id"] == member["source_id"] and
                      proof["request_id"] == content_digest({"scope": scope, "lock": lock | {"input": scope["input"]["sha256"]}}),
                      "Wrong scoped prepared-source or dependency proof")
        inputs[member["file_id"]] = scope["input"] | {"ranges": [[0, scope["input"]["entries"]]]}
    leaf.required(lock["input"] == [d["sha256"] for d in inputs.values()], "Worker input order differs from shard")
    _check_execution(recipe, observed["sources"], [s["admitted"] for s in observed["sources"]], observed["completion"])
    evidence = leaf.read(root / "attestation/evidence.json")
    attest = root / "attestation"
    bindings = leaf.read(attest / "bindings.json")
    files = body["files"]
    leaf.required(observed["schema"] == "rdf-vjet-whole-observation-v1" and type(body["rows"]) is int and
                  body["rows"] >= 0 and all(type(s["admitted"]) is int and 0 <= s["admitted"] <= s["entries"]
                                           for s in observed["sources"]) and
                  sum(s["admitted"] for s in observed["sources"]) == body["rows"] == bindings["persisted_rows"] and
                  evidence["inputs"] == list(inputs.values()) and
                  evidence["coverage"]["approval_sha256"] ==
                  content_digest({"shard_id": recipe["shard_id"], "membership": recipe["members"]}) and
                  evidence["coverage"]["partition_manifest_sha256"] == content_digest(list(inputs.values())) and
                  all(evidence[k] == lock[k] for k in ("components", "resources")) and
                  evidence["settings"]["settings"] == lock["settings"] and evidence["settings"]["row_columns"] == ROW_TYPES,
                  "Whole-shard execution or dependency evidence is out of scope")
    leaf.required(all(execution["outputs"][name] == files[f"native/{name}"] for name in ("rows.root", "meta.root", "worker.yaml"))
                  and all(bindings[f"{key}_sha256"] == files[filename] for key, filename in
                          (("capture", "native/capture.json"), ("metadata", "native/meta.root"),
                           ("schema", "attestation/schema.json"), ("labels", "attestation/labels.txt"))) and
                  bindings["recorded_plan_sha256"] == execution["outputs"]["plan.json"],
                  "Whole-shard capture bytes and binding receipts differ")
    with gzip.open(attest / "plan.json.gz", "rb") as source:
        leaf.required(hashlib.file_digest(source, "sha256").hexdigest() == execution["outputs"]["plan.json"],
                      "Compressed graph differs from executed graph")
    plan = load_plan(attest / "plan.json.gz")
    config = leaf.read(root / "native/worker.yaml")
    actual = observed["completion"]["action_id"]
    action = next(r for r in plan["records"] if r.get("id") == actual and r["kind"] == "action")
    leaf.required(action["name"] == "vjet_joint_rows.whole_sources" and
                  action["attributes"]["tree"] == "JointIterationRows" and action["attributes"]["science_action"] == "vjet_joint"
                  and action["attributes"]["output"] == config["vjetJointIterationRowsFile"] and
                  config["fileList"].split(",") == [s["path"] for s in observed["sources"]],
                  "Snapshot execution is not bound to the shard")
    verified = projection.check_request(root / "native/rows.root", attest / "receipt.json", attest / "schema.json",
                                        attest / "labels.txt", attest / "plan.json.gz", attest / "evidence.json")
    leaf.required(verified["dependency_sha256"] == body["dependency_sha256"], "Resolved shard dependency changed")
    return body


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser("recipes")
    for argument in ("plan", "plan_id", "requests", "requests_id", "destination"):
        p.add_argument(argument)
    p.add_argument("--expected-upstream")
    for command in ("capture", "preflight", "capture-shared"):
        p = commands.add_parser(command)
        for argument in ("task", "task_id", "destination"):
            p.add_argument(argument)
        if command != "capture":
            p.add_argument("--shared-root", action="append", required=True,
                           help="Declared execute-visible filesystem root")
            p.add_argument("--mount-origins", help="Pinned same-host source origin manifest")
            p.add_argument("--mount-origins-id", help="Independent SHA-256 content pin for the source origin manifest")
    p = commands.add_parser("verify")
    p.add_argument("directory")
    p.add_argument("product_id")
    args = parser.parse_args(argv)
    if args.command == "recipes":
        recipes(args.plan, args.plan_id, args.requests, args.requests_id, args.destination,
                expected_upstream=args.expected_upstream)
    elif args.command in ("capture", "preflight", "capture-shared"):
        try:
            inputs = (args.task, args.task_id, args.destination)
            if args.command == "capture":
                report = capture(*inputs)
            else:
                origins = None
                if args.mount_origins or args.mount_origins_id:
                    from .prepared_input import open_mount_origins

                    if not (args.mount_origins and args.mount_origins_id):
                        raise ValueError("Both --mount-origins and --mount-origins-id are required")
                    roots = execute_preflight.shared_roots(args.shared_root)
                    execute_preflight.visible_path(args.mount_origins, "Prepared source mount origins", roots)
                    origins = open_mount_origins(args.mount_origins, args.mount_origins_id)
                options = {"mount_origins": origins, "execute_roots": args.shared_root}
                report = preflight(*inputs, **options)
                if args.command == "capture-shared":
                    report = capture(*inputs, **options) | {"execute_preflight": report}
        except (ValueError, OSError, subprocess.SubprocessError) as error:
            parser.exit(1, f"Boundary D {args.command}: {error}\n")
        print(json.dumps(report, sort_keys=True))
    else:
        print(json.dumps(verify(args.directory, args.product_id)))


if __name__ == "__main__":
    main()
