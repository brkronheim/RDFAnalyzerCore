"""Bind a real V+jets joint-row snapshot and its explicit reuse request."""
import argparse
import json
from pathlib import Path
import os
import subprocess
import time

from rdfplan import load_plan
from rdfplan_boundary import artifact_receipt, file_sha256, fingerprint, identity, resolve

from .execute_preflight import visible_path


# Only physics-independent paths and runtime controls inspected for this pilot.
# Unknown settings remain upstream. Histogram axis definitions consumed by
# the existing row encoder (e.g. vjetRecoFitPtEdges*) stay upstream.
DOWNSTREAM_KEYS = {
    "histogramConfig", "observationalPlan", "observationalPlanFile",
    "saveDirectory", "saveFile", "metaFile", "vjetJointIterationRowsFile",
    "threads", "saveConfig", "vjetJointIterationEdits",
}
FILE_ID_KEYS = {"fileList", "treeList", "firstEntry", "lastEntry"}


def write(path, value):
    path.write_text(json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n")


CAPTURE_OUTPUTS = ("rows.root", "meta.root", "plan.json", "worker.yaml")
ROW_TYPES = {
    "rdfvjet_iteration_entry": "uint64_t",
    "run": "uint32_t",
    "luminosityBlock": "uint32_t",
    "event": "uint64_t",
    "joint_hist_fills": "RVec<double>",
}
RUNTIME_KEYS = ("PATH", "LD_LIBRARY_PATH", "ROOTSYS", "PYTHONPATH", "RDF_ANALYSIS_ROOT",
                "RDF_DATA_DIR", "RDFANALYZER_CMS_PAYLOAD_ROOT", "RDF_JIT_CXXFLAGS")


def locked_runtime():
    return {key: os.environ[key] for key in RUNTIME_KEYS if key in os.environ} | {"LANG": "C"}


def trigger_resources(recipe, bundle, resources):
    # The CMS trigger loader registers each leg's file relative to the worker's
    # working directory. Follow those exact references even outside assets/.
    import yaml

    legs = yaml.safe_load(recipe.read_text())
    if not isinstance(legs, list):
        raise ValueError("Expected a sequence in the staged trigger recipe")
    for leg in legs:
        name = leg.get("file") if isinstance(leg, dict) else None
        if not isinstance(name, str) or not name:
            raise ValueError("Expected a staged file for each trigger recipe leg")
        path = (bundle / name).resolve()
        if not path.is_relative_to(resources) or not path.is_file():
            raise ValueError(f"Unknown or missing staged trigger resource {name}")
        yield path


def lock_upstream(stage, worker, config, runtime, prepared=None, *, execute_roots=()):
    if execute_roots:
        visible_path(stage / "resources/bundle", "Native capture working directory", execute_roots, directory=True)
    resource_root = (stage / "resources").resolve()
    # Generated catalogues and other samples' launch configs are workflow
    # evidence, not payloads read by the qualified worker. Keep all staged CMS
    # and recursively referenced analysis assets because native hooks are opaque.
    resource_files = set()
    for folder in (resource_root / "cms", resource_root / "bundle" / "assets"):
        resource_files.update(path for path in folder.rglob("*") if path.is_file())
    settings = {}
    for key, value in config.items():
        if key in DOWNSTREAM_KEYS or key in FILE_ID_KEYS:
            continue
        if isinstance(value, str) and value:
            here = resource_root / "bundle" / value
            path = here if here.exists() else Path(value)
            file_setting = key.lower().endswith(("file", "config", "path")) and key != "treeCachePrefetchNextFile"
            if path.is_absolute() or file_setting:
                if not path.is_absolute():
                    raise ValueError(f"Resolve relative resource {key} to its immutable staged path")
                if execute_roots:
                    visible_path(path, f"Staged resource {key}", execute_roots, directory=path.is_dir())
                path = path.resolve()
                if path.is_dir() and path == (resource_root / "cms").resolve():
                    settings[key] = {"inventory": "cms"}
                elif path.is_file() and path.is_relative_to(resource_root.resolve()):
                    resource_files.add(path)
                    settings[key] = fingerprint(path, md5=True)
                    if key == "vjetTriggerSfConfig":
                        resource_files.update(trigger_resources(path, resource_root / "bundle", resource_root))
                else:
                    raise ValueError(f"Unknown or missing staged resource {key}")
                continue
        settings[key] = value
    resources = {}
    for path in sorted(resource_files):
        if execute_roots:
            visible_path(path, "Staged physics resource", execute_roots)
        if not path.resolve().is_relative_to(resource_root):
            raise ValueError(f"Staged physics resource escapes the resource inventory: {path}")
        resources[path.relative_to(resource_root).as_posix()] = fingerprint(path, md5=True)

    components = {"vjet_joint_row_worker": file_sha256(worker)}
    # Bind actual staged runtime declarations and local native dependency bytes.
    for folder in (stage / "runtime", stage / "environment"):
        for path in sorted(folder.rglob("*")):
            if path.is_file():
                if execute_roots:
                    visible_path(path, "Staged runtime component", execute_roots)
                components[path.relative_to(stage).as_posix()] = file_sha256(path)
    # The immutable CVMFS declarations do not pin host-supplied loader
    # dependencies. Include the actual ELF library bytes selected for this run.
    libraries = subprocess.run(["/usr/bin/ldd", worker], env=runtime,
                               capture_output=True, text=True, check=True).stdout
    for line in libraries.splitlines():
        if "=> not found" in line:
            raise ValueError(f"Unresolved native library: {line.strip()}")
        prefix = line.partition(" (")[0].strip()
        name, arrow, path = prefix.partition(" => ")
        if not arrow:
            path, name = name, Path(name).name
        if path.startswith("/"):
            if execute_roots:
                visible_path(path, f"Linked native library {name}", execute_roots)
            components[f"linked/{name}"] = file_sha256(path)
    components["process_environment"] = identity(runtime)
    if prepared is None:
        source_digest = file_sha256(config["fileList"])
    else:
        lease, scope = prepared
        if config["fileList"] != str(lease.fd_path):
            raise ValueError("Worker input is not the held prepared file")
        lease.check()
        source_digest = scope["input"]["sha256"]
    return {"components": components, "resources": resources, "settings": settings,
            "input": source_digest}


def resolve_config(run, template, prepared=None):
    run.mkdir(parents=True)
    config = dict(template) if isinstance(template, dict) else json.loads(template.read_text())
    if prepared is not None:
        config["fileList"] = str(prepared[0].fd_path)
    config.update(saveDirectory=str(run), saveFile=str(run / "skim.root"),
                  metaFile=str(run / "meta.root"), observationalPlan="full",
                  observationalPlanFile=str(run / "plan.json"),
                  vjetJointIterationRowsFile=str(run / "rows.root"))
    config.pop("vjetJointIterationEdits", None)
    write(run / "worker.yaml", config)
    return config


def record_capture(run, lock, runtime, wall, cpu, **measurements):
    write(run / "capture.json", {
        "schema": "rdf-joint-capture-v1",
        "lock": lock,
        "runtime": runtime,
        "outputs": {name: file_sha256(run / name) for name in CAPTURE_OUTPUTS},
        "worker_wall_s": wall,
        "worker_cpu_s": cpu,
        **measurements,
    })


def run_worker(arguments, *, stage, runtime, log, pass_fds):
    """Capture a bounded diagnostic when unpublished work is rolled back."""
    try:
        with log.open("w") as stream:
            subprocess.run(arguments, check=True, cwd=stage / "resources/bundle", env=runtime,
                           stdout=stream, stderr=subprocess.STDOUT, pass_fds=pass_fds)
    except subprocess.CalledProcessError as error:
        with log.open("rb") as stream:
            stream.seek(max(0, log.stat().st_size - 2048))
            tail = stream.read().decode(errors="replace").strip()
        detail = f"\nLast worker output:\n{tail}" if tail else ""
        raise ValueError(f"Native Boundary D capture exited with status {error.returncode}{detail}") from error


def capture(run, stage, worker, template, prepared=None, *, expected_request=None, execute_roots=()):
    config = resolve_config(run, template, prepared)
    runtime = locked_runtime()
    runtime["HOME"] = str(run)
    # The private HOME pathname has no reusable configuration content.
    scope = {key: value for key, value in runtime.items() if key != "HOME"}
    before = lock_upstream(stage, worker, config, scope, prepared, execute_roots=execute_roots)
    if expected_request is not None and identity({"scope": prepared[1], "lock": before}) != expected_request:
        raise ValueError("Prepared request changed since workflow planning")
    start = time.monotonic()
    start_cpu = os.times()
    run_worker([worker, run / "worker.yaml"], stage=stage, runtime=runtime, log=run / "worker.log",
               pass_fds=() if prepared is None else (prepared[0].fd,))
    end_cpu = os.times()
    worker_wall = time.monotonic() - start
    after = lock_upstream(stage, worker, config, scope, prepared, execute_roots=execute_roots)
    if before != after or json.loads((run / "worker.yaml").read_text()) != config:
        raise ValueError("Upstream inputs or effective configuration changed during capture")
    record_capture(run, before, scope, worker_wall,
                   end_cpu.children_user - start_cpu.children_user
                   + end_cpu.children_system - start_cpu.children_system)


def checked_capture(run, stage, worker, config, prepared=None, *, verified_lock=None):
    receipt = json.loads((run / "capture.json").read_text())
    if receipt["schema"] != "rdf-joint-capture-v1" or set(receipt["outputs"]) != set(CAPTURE_OUTPUTS):
        raise ValueError("Missing capture-time receipt for this product")
    for name, digest in receipt["outputs"].items():
        if file_sha256(run / name) != digest:
            raise ValueError(f"Capture product changed after execution: {name}")
    lock = lock_upstream(stage, worker, config, receipt["runtime"], prepared) if verified_lock is None else verified_lock
    if receipt["lock"] != lock:
        raise ValueError("Input or upstream bytes differ from the capture-time lock")
    return receipt


def observe_bank(plan, meta, output, scope):
    """Record the schema of the actual native bank and ordered observed lanes."""
    import ROOT

    action = next(row for row in plan["records"]
                  if row["kind"] == "action" and row["name"] == "vjet_joint")
    with ROOT.TFile.Open(str(meta)) as root:
        schema = json.loads(str(root.Get("__vjet_joint_schema_v1").GetString()))
    if scope is not None:
        for key in ("sample", "era"):
            if plan["context"].get(key) != scope[key]:
                raise ValueError(f"Worker observation {key} differs from the prepared scope")
    expected_labels = [r["label"] for r in sorted(
        (item for item in plan["records"]
         if item["kind"] == "lane" and item["action_id"] == action["id"]),
        key=lambda row: int(row["attributes"]["index"]))]
    if schema["labels"] != expected_labels or len(set(expected_labels)) != len(expected_labels):
        raise ValueError("Snapshot lane schema differs from the observed execution")
    (output / "labels.txt").write_text("\n".join(expected_labels) + "\n")
    write(output / "schema.json", schema)

    return action, schema


def write_attestation(run, output, plan, action, schema, layout, upstream, inputs, approval, rows):
    """Bind recorded native execution, typed packets, sources and dependencies."""
    components, resources, settings = (upstream[k] for k in ("components", "resources", "settings"))
    capsule = {"scope": "native joint-packet flattening and event identity",
               "components": components, "settings": settings,
               "row_columns": layout, "layout": "row,component,lane,signed double weight",
               "bank_schema_sha256": identity(schema)}
    evidence = {
        "schema": "rdf-boundary-evidence-v1", "inputs": inputs,
        "columns": [{"name": name, "type": action["attributes"][f"producer.input_type.{i}"]}
                    for i, name in enumerate(action["inputs"])],
        "components": components, "resources": resources, "settings": capsule,
        "coverage": {"status": "approved_partial",
                     "partition_manifest_sha256": identity(inputs),
                     "approval_sha256": identity(approval)},
        "opaque": {"policy": "sealed-upstream-capsule", "sha256": identity(capsule)},
    }
    analytical_identity = resolve(plan, action["name"], evidence)
    receipt = artifact_receipt(run / "rows.root", analytical_identity["dependency_sha256"])
    write(output / "evidence.json", evidence)
    write(output / "closure.json", {key: analytical_identity[key] for key in
                                    ("schema", "dependency_sha256", "diagnostics")})
    write(output / "receipt.json", receipt)
    write(output / "bindings.json", {"persisted_rows": rows, "schema_sha256": file_sha256(output / "schema.json"),
          "labels_sha256": file_sha256(output / "labels.txt"), "snapshot_scope": approval,
          "recorded_plan_sha256": file_sha256(run / "plan.json"), "metadata_sha256": file_sha256(run / "meta.root"),
          "capture_sha256": file_sha256(run / "capture.json")})
    return receipt


def prepare(run, stage, worker, output, prepared=None, *, verified_lock=None, observed=None):
    import awkward as ak
    import numpy as np
    import uproot

    config = json.loads((run / "worker.yaml").read_text())
    upstream = checked_capture(run, stage, worker, config, prepared, verified_lock=verified_lock)["lock"]
    output.mkdir(parents=True)
    source = Path(config["fileList"])
    if config["treeList"] != "Events" or not source.is_file():
        raise ValueError("Pilot requires one immutable local Events input")
    if config.get("enableSkim") != "false" or config.get("vjetJointHistogramCampaign") != "true":
        raise ValueError("Pilot scopes only compact joint-campaign rows with ordinary skim disabled")
    if bool(config.get("firstEntry")) != bool(config.get("lastEntry")):
        raise ValueError("Incomplete source interval")
    plan_path = run / "plan.json"
    meta = run / "meta.root"
    plan = load_plan(plan_path, meta) if observed is None else observed[0]
    action, schema = observe_bank(plan, meta, output, None if prepared is None else prepared[1])

    # Compare each saved event key to the actual source entry, without requiring
    # slot order. There is at most one row per physical source entry.
    rows = run / "rows.root"
    with uproot.open(source) as raw, uproot.open(rows) as persisted:
        tree = raw["Events"]
        start = int(config.get("firstEntry", 0))
        stop = int(config.get("lastEntry", tree.num_entries))
        saved = persisted["JointIterationRows"]
        layout = saved.typenames()
        if saved.classname != "TTree" or layout != ROW_TYPES:
            raise ValueError("Unexpected persisted TTree or typed row schema")
        if observed is not None:
            from .joint_rows_scope import check_rows, decoded_rows_digest
            check_rows(tree, saved, start, stop, observed[1]["admitted"])
            decoded_digest = decoded_rows_digest(saved)
        entries = saved["rdfvjet_iteration_entry"].array(library="np")
        if observed is None:
            if len(set(entries)) != len(entries):
                raise ValueError("Invalid persisted row-token inventory")
            event_fields = ("run", "luminosityBlock", "event")
            persisted_keys = set(zip(*(saved[column].array(library="np") for column in event_fields)))
            if len(persisted_keys) != len(entries):
                raise ValueError("Nonunique persisted physical event keys")
            # Count membership of admitted keys in bounded source chunks. A
            # duplicate source key for an admitted row is ambiguous under IMT.
            matched = set()
            for chunk in tree.iterate(event_fields, entry_start=start, entry_stop=stop,
                                      step_size=100_000, library="np"):
                for key in zip(*(chunk[column] for column in event_fields)):
                    if key in persisted_keys:
                        if key in matched:
                            raise ValueError("Ambiguous physical event key in source range")
                        matched.add(key)
            if matched != persisted_keys:
                raise ValueError("Persisted event outside the prepared range")
        packets = saved["joint_hist_fills"].array()
        sizes = ak.to_numpy(ak.num(packets))
        if np.any((sizes == 0) | (sizes % 4 != 0)) or not np.isfinite(ak.to_numpy(ak.flatten(packets))).all():
            raise ValueError("Invalid persisted fill tuple layout")
        input_identity = {
            "sha256": upstream["input"], "tree": "Events",
            "ranges": [[start, stop]], "entries": tree.num_entries,
        }

    authority = None if prepared is None else prepared[1]
    if authority is not None and authority["input"] != input_identity:
        raise ValueError("Worker tree, source count or entry range differs from prepared scope")
    approval = {"scope": "explicit single-file development or release partition",
                "input": input_identity, "authority": authority}
    receipt = write_attestation(run, output, plan, action, schema, layout, upstream,
                                [input_identity], approval, len(entries))
    print(json.dumps(receipt, sort_keys=True))
    return None if observed is None else decoded_digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("run", "stage", "worker", "output"):
        parser.add_argument("--" + key, type=Path, required=True)
    parser.add_argument("--capture-config", type=Path,
                        help="Run the native worker into a fresh directory before attesting its outputs")
    args = parser.parse_args()
    run, stage, worker, output = (getattr(args, key).resolve()
                                  for key in ("run", "stage", "worker", "output"))
    if args.capture_config:
        capture(run, stage, worker, args.capture_config.resolve())
    prepare(run, stage, worker, output)


if __name__ == "__main__":
    main()
