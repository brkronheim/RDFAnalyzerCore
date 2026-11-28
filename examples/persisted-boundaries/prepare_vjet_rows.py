"""Bind a real V+jets joint-row snapshot and its explicit reuse request."""
import argparse
import json
from pathlib import Path
import os
import subprocess
import time

import awkward as ak
import numpy as np
import ROOT
import uproot

from rdfplan import load_plan
from rdfplan_boundary import artifact_receipt, file_sha256, fingerprint, identity, resolve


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
RUNTIME_KEYS = ("PATH", "LD_LIBRARY_PATH", "ROOTSYS", "PYTHONPATH", "RDF_ANALYSIS_ROOT",
                "RDF_DATA_DIR", "RDFANALYZER_CMS_PAYLOAD_ROOT", "RDF_JIT_CXXFLAGS")


def locked_runtime():
    return {key: os.environ[key] for key in RUNTIME_KEYS if key in os.environ} | {"LANG": "C"}


def lock_upstream(stage, worker, config, runtime):
    resource_root = stage / "resources"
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
                path = path.resolve()
                if path.is_dir() and path == (resource_root / "cms").resolve():
                    settings[key] = {"inventory": "cms"}
                elif path.is_file() and path.is_relative_to(resource_root.resolve()):
                    resource_files.add(path)
                    settings[key] = fingerprint(path, md5=True)
                else:
                    raise ValueError(f"Unknown or missing staged resource {key}")
                continue
        settings[key] = value
    resources = {path.relative_to(resource_root).as_posix(): fingerprint(path, md5=True)
                 for path in sorted(resource_files)}

    components = {"vjet_joint_row_worker": file_sha256(worker)}
    # Bind actual staged runtime declarations and local native dependency bytes.
    for folder in (stage / "runtime", stage / "environment"):
        for path in sorted(folder.rglob("*")):
            if path.is_file():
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
            components[f"linked/{name}"] = file_sha256(path)
    components["process_environment"] = identity(runtime)
    return {"components": components, "resources": resources, "settings": settings,
            "input": file_sha256(config["fileList"])}


def capture(run, stage, worker, template):
    run.mkdir(parents=True)
    config = json.loads(template.read_text())
    config.update(saveDirectory=str(run), saveFile=str(run / "skim.root"),
                  metaFile=str(run / "meta.root"), observationalPlan="full",
                  observationalPlanFile=str(run / "plan.json"),
                  vjetJointIterationRowsFile=str(run / "rows.root"))
    config.pop("vjetJointIterationEdits", None)
    write(run / "worker.yaml", config)
    runtime = locked_runtime()
    runtime["HOME"] = str(run)
    # The private HOME pathname has no reusable configuration content.
    scope = {key: value for key, value in runtime.items() if key != "HOME"}
    before = lock_upstream(stage, worker, config, scope)
    start = time.monotonic()
    start_cpu = os.times()
    with (run / "worker.log").open("w") as log:
        subprocess.run([worker, run / "worker.yaml"], check=True,
                       cwd=stage / "resources" / "bundle", env=runtime,
                       stdout=log, stderr=subprocess.STDOUT)
    end_cpu = os.times()
    worker_wall = time.monotonic() - start
    after = lock_upstream(stage, worker, config, scope)
    if before != after or json.loads((run / "worker.yaml").read_text()) != config:
        raise ValueError("Upstream inputs or effective configuration changed during capture")
    receipt = {
        "schema": "rdf-joint-capture-v1",
        "lock": before,
        "runtime": scope,
        "outputs": {name: file_sha256(run / name) for name in CAPTURE_OUTPUTS},
        "worker_wall_s": worker_wall,
        "worker_cpu_s": (end_cpu.children_user - start_cpu.children_user
                         + end_cpu.children_system - start_cpu.children_system),
    }
    write(run / "capture.json", receipt)


def checked_capture(run, stage, worker, config):
    receipt = json.loads((run / "capture.json").read_text())
    if receipt["schema"] != "rdf-joint-capture-v1" or set(receipt["outputs"]) != set(CAPTURE_OUTPUTS):
        raise ValueError("Missing capture-time receipt for this product")
    for name, digest in receipt["outputs"].items():
        if file_sha256(run / name) != digest:
            raise ValueError(f"Capture product changed after execution: {name}")
    if receipt["lock"] != lock_upstream(stage, worker, config, receipt["runtime"]):
        raise ValueError("Input or upstream bytes differ from the capture-time lock")
    return receipt


def prepare(run, stage, worker, output):
    config = json.loads((run / "worker.yaml").read_text())
    upstream = checked_capture(run, stage, worker, config)["lock"]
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
    plan = load_plan(plan_path, meta)
    action = next(row for row in plan["records"]
                  if row["kind"] == "action" and row["name"] == "vjet_joint")
    with ROOT.TFile.Open(str(meta)) as root:
        schema = json.loads(str(root.Get("__vjet_joint_schema_v1").GetString()))
    expected_labels = [r["label"] for r in sorted(
        (item for item in plan["records"]
         if item["kind"] == "lane" and item["action_id"] == action["id"]),
        key=lambda row: int(row["attributes"]["index"]))]
    if schema["labels"] != expected_labels or len(set(expected_labels)) != len(expected_labels):
        raise ValueError("Snapshot lane schema differs from the observed execution")
    (output / "labels.txt").write_text("\n".join(expected_labels) + "\n")
    write(output / "schema.json", schema)

    # Compare each saved event key to the actual source entry, without requiring
    # slot order. There is at most one row per physical source entry.
    rows = run / "rows.root"
    with uproot.open(source) as raw, uproot.open(rows) as persisted:
        tree = raw["Events"]
        start = int(config.get("firstEntry", 0))
        stop = int(config.get("lastEntry", tree.num_entries))
        saved = persisted["JointIterationRows"]
        layout = saved.typenames()
        if set(layout) != {"rdfvjet_iteration_entry", "run", "luminosityBlock",
                           "event", "joint_hist_fills"}:
            raise ValueError("Unexpected persisted row schema")
        entries = saved["rdfvjet_iteration_entry"].array(library="np")
        if not len(entries) or len(set(entries)) != len(entries):
            raise ValueError("Invalid persisted row-token inventory")
        event_fields = ("run", "luminosityBlock", "event")
        source_keys = set(zip(*(tree[column].array(entry_start=start, entry_stop=stop, library="np")
                                for column in event_fields)))
        persisted_keys = set(zip(*(saved[column].array(library="np") for column in event_fields)))
        # ROOT's IMT entry token cannot be used as a physical file offset.
        if (len(source_keys) != stop-start or len(persisted_keys) != len(entries)
                or not persisted_keys <= source_keys):
            raise ValueError("Nonunique event identity or snapshot row outside source range")
        packets = saved["joint_hist_fills"].array()
        sizes = ak.to_numpy(ak.num(packets))
        if np.any((sizes == 0) | (sizes % 4 != 0)) or not np.isfinite(ak.to_numpy(ak.flatten(packets))).all():
            raise ValueError("Invalid persisted fill tuple layout")
        input_identity = {
            "sha256": upstream["input"], "tree": "Events",
            "ranges": [[start, stop]], "entries": tree.num_entries,
        }

    # Byte-lock the native implementation and its sealed runtime. The action
    # graph supplies the packet ancestry. The flattening and source IDs have no
    # corresponding Snapshot record, so the pilot scopes them conservatively.
    components = upstream["components"]
    resources = upstream["resources"]
    settings = upstream["settings"]
    capsule = {"scope": "native joint-packet flattening and event identity",
               "components": components, "settings": settings,
               "row_columns": layout, "layout": "row,component,lane,signed double weight",
               "bank_schema_sha256": identity(schema)}
    approval = {"scope": "explicit DY development slice, not sample-complete",
                "input": input_identity}
    evidence = {
        "schema": "rdf-boundary-evidence-v1", "inputs": [input_identity],
        "columns": [{"name": name, "type": action["attributes"][f"producer.input_type.{i}"]}
                    for i, name in enumerate(action["inputs"])],
        "components": components, "resources": resources, "settings": capsule,
        "coverage": {"status": "approved_partial",
                     "partition_manifest_sha256": identity([input_identity]),
                     "approval_sha256": identity(approval)},
        "opaque": {"policy": "sealed-upstream-capsule", "sha256": identity(capsule)},
    }
    analytical_identity = resolve(plan, action["name"], evidence)
    receipt = artifact_receipt(rows, analytical_identity["dependency_sha256"])
    write(output / "evidence.json", evidence)
    write(output / "closure.json", {key: analytical_identity[key] for key in
                                    ("schema", "dependency_sha256", "diagnostics")})
    write(output / "receipt.json", receipt)
    write(output / "bindings.json", {"persisted_rows": len(entries), "schema_sha256": file_sha256(output / "schema.json"),
          "labels_sha256": file_sha256(output / "labels.txt"), "snapshot_scope": approval,
          "recorded_plan_sha256": file_sha256(plan_path), "metadata_sha256": file_sha256(meta),
          "capture_sha256": file_sha256(run / "capture.json")})
    print(json.dumps(receipt, sort_keys=True))


if __name__ == "__main__":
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
