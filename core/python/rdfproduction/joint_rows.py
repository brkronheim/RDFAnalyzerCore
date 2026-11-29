"""Capture, verify and replay the versioned V+jets joint-row product."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import gzip
import json
from pathlib import Path
import re
import shutil
import subprocess
import time

from rdfplan_boundary import identity
from run_bundle import BundleError, atomic_directory, file_digest, write_json

from . import joint_rows_replay as projection
from .execute_preflight import visible_path


PRODUCT_SCHEMA = "rdf-vjet-joint-rows-v1"
REQUEST_SCHEMA = "rdf-vjet-joint-request-v1"
SHARED_REQUEST_SCHEMA = "rdf-vjet-joint-request-v2"
SHARED_PRODUCT_SCHEMA = "rdf-vjet-joint-rows-v2"
SOURCE_PROOF = "attestation/source-import.json"
GRAPH_PRODUCT_SCHEMA = "rdf-vjet-joint-rows-v3"
GRAPH_EXECUTION = "attestation/execution.json"
GRAPH_META = "attestation/execution-meta.root"
GRAPH_CONFIG = "attestation/execution-config.json"
GRAPH_FILES = {GRAPH_EXECUTION, GRAPH_META, GRAPH_CONFIG}
BOUNDARY = "vjet-joint-rows"
FILE_SET = {
    "native/rows.root", "native/meta.root", "native/worker.yaml", "native/capture.json",
    "attestation/labels.txt", "attestation/schema.json", "attestation/evidence.json",
    "attestation/receipt.json", "attestation/plan.json.gz", "attestation/prepared.json",
    "attestation/bindings.json", "attestation/input-import.json",
}


def read(path):
    return json.loads(Path(path).read_text())


def required(condition, message):
    if not condition:
        raise ValueError(message)


def digest(value, name):
    required(isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value),
             f"Expected a SHA-256 for {name}")
    return value


def _manifest(root):
    manifest_file = root / "product.json"
    required(not manifest_file.is_symlink(), "Product manifest must be a regular local member")
    record = read(manifest_file)
    manifest = {key: value for key, value in record.items() if key != "product_id"}
    required(set(manifest) == {"schema", "format", "dependency_sha256", "scope_id",
                               "coverage", "lanes", "rows", "files"},
             "Unsupported joint-row manifest fields")
    required(manifest["schema"] in (PRODUCT_SCHEMA, SHARED_PRODUCT_SCHEMA, GRAPH_PRODUCT_SCHEMA) and manifest["format"] == "root-ttree",
             "Unsupported joint-row product/schema")
    required(record.get("product_id") == identity(manifest), "Joint-row manifest identity changed")
    return record


def _validate_config(config, source_locator, scope):
    for key in ("directory", "friends", "friendConfig", "friendTrees", "friendTreeConfig",
                "inputFriends", "workerInputFileList", "rdfPhysicalEntryRanges", "inputEntryRanges"):
        required(not config.get(key), f"Unsupported additional input binding {key}")
    required(config.get("fileList") in (None, "", source_locator),
             "Configured input file is outside the selected prepared source")
    required(config.get("treeList") == scope["input"]["tree"] == "Events",
             "Configured tree differs from prepared Events scope")
    required(config.get("sample") == scope["sample"], "Configured sample differs from prepared scope")
    required(config.get("era") == scope["era"], "Configured era differs from prepared scope")
    ranges = scope["input"]["ranges"]
    required(len(ranges) == 1, "Joint rows v1 needs one prepared contiguous interval")
    first, stop = ranges[0]
    # Full-file clustered replicas use the ordinary implicit-MT entry path.
    if "firstEntry" in config or "lastEntry" in config:
        required("firstEntry" in config and "lastEntry" in config, "Incomplete worker interval")
        requested = [int(config["firstEntry"]), int(config["lastEntry"])]
    else:
        requested = [0, scope["input"]["entries"]]
    required(requested == [first, stop], "Configured half-open range differs from prepared scope")
    required(config.get("enableSkim") == "false" and config.get("vjetJointHistogramCampaign") == "true",
             "Joint rows require compact joint-campaign mode and ordinary skim disabled")


@contextmanager
def open_request(path, *, mount_origins=None, execute_roots=()):
    from .prepared_input import open_prepared, open_range_lease, verify_scope

    if execute_roots:
        visible_path(path, "Prepared request", execute_roots)
    request = read(path)
    common = {"schema", "stage", "worker", "template", "source_locator", "scope", "scope_id", "store"}
    schema = request["schema"]
    if schema == REQUEST_SCHEMA:
        required(set(request) == common | {"store_id"}, "Malformed joint-row capture request")
    else:
        required(schema == SHARED_REQUEST_SCHEMA and set(request) == common | {"lease", "lease_id"},
                 "Malformed shared-source capture request")
        required(Path(request["lease"]).is_absolute(), "Expected an absolute lease path")
    for name in ("stage", "worker", "template", "scope", "store"):
        required(Path(request[name]).is_absolute(), f"Expected an absolute request path for {name}")
    if execute_roots:
        for key, role in (("template", "Worker configuration"), ("scope", "Prepared source scope"),
                          ("lease", "Prepared range lease")):
            if key in request:
                visible_path(request[key], role, execute_roots)
        visible_path(request["stage"], "Staged runtime and resources", execute_roots, directory=True)
        visible_path(request["worker"], "Native capture executable", execute_roots, executable=True)
        visible_path(request["store"], "Prepared source store", execute_roots, directory=True)
    scope = verify_scope(request["scope"], request["scope_id"])
    cfg = read(request["template"])
    _validate_config(cfg, request["source_locator"], scope)
    if schema == REQUEST_SCHEMA:
        prepared = open_prepared(request["store"], request["store_id"], scope)
    else:
        prepared = open_range_lease(request["store"], read(request["lease"]), request["lease_id"], scope,
                                    mount_origins=mount_origins)
    with prepared as lease:
        yield request, cfg, scope, lease
        lease.check()


def capture(request, destination, *, expected_request=None, mount_origins=None, execute_roots=()):
    # Replay and integrity verification need no Python ROOT or uproot.
    from . import joint_rows_capture as native

    start = time.monotonic()
    with atomic_directory(destination) as product, open_request(
            request, mount_origins=mount_origins, execute_roots=execute_roots) as (spec, cfg, scope, lease):
        stage, worker = Path(spec["stage"]), Path(spec["worker"])
        raw = product / "native"
        prepared = lease, scope
        if expected_request is not None:
            digest(expected_request, "expected request")
        native.capture(raw, stage, worker, cfg, prepared, expected_request=expected_request,
                       execute_roots=execute_roots)
        native.prepare(raw, stage, worker, product / "attestation", prepared)
        record = seal_capture(product, spec, scope, lease)
    return {"operation": "capture", "persisted_boundary": BOUNDARY, "validation": "MATCH",
            "reused": False, "product_id": record["product_id"], "rows": record["rows"],
            "full_source_hashes": 0, "wall_s": time.monotonic() - start}


def seal_capture(product, spec, scope, lease, *, compressed_plan=None):
    """Seal one completed and independently checked native capture."""
    raw = product / "native"
    attestation = product / "attestation"
    capture_receipt = read(raw / "capture.json")
    capture_receipt["prepared_store_id"] = identity(lease.record)
    write_json(raw / "capture.json", capture_receipt)
    binding_path = attestation / "bindings.json"
    bindings = read(binding_path)
    bindings["capture_sha256"] = file_digest(raw / "capture.json")
    write_json(binding_path, bindings)
    write_json(attestation / "prepared.json", scope)
    write_json(attestation / "input-import.json", lease.record)
    members = FILE_SET
    schema = PRODUCT_SCHEMA
    if lease.source_record is not None:
        write_json(product / SOURCE_PROOF, lease.source_record)
        members = members | {SOURCE_PROOF}
        schema = SHARED_PRODUCT_SCHEMA
    if (product / GRAPH_EXECUTION).is_file():
        required(lease.source_record is not None, "Shared graph requires prepared source evidence")
        members = members | GRAPH_FILES
        schema = GRAPH_PRODUCT_SCHEMA
    target_plan = attestation / "plan.json.gz"
    if compressed_plan is None:
        with (raw / "plan.json").open("rb") as original, (target_plan).open("wb") as compressed:
            with gzip.GzipFile(filename="", mode="wb", fileobj=compressed, mtime=0) as stream:
                shutil.copyfileobj(original, stream)
    else:
        from .joint_rows_shared import share_member
        share_member(compressed_plan, target_plan)
    (raw / "plan.json").unlink()
    lease.check()
    evidence = read(attestation / "evidence.json")
    receipt = read(attestation / "receipt.json")
    record = {
        "schema": schema, "format": "root-ttree", "scope_id": spec["scope_id"],
        "coverage": evidence["coverage"], "dependency_sha256": receipt["dependency_sha256"],
        "lanes": read(attestation / "schema.json")["labels"], "rows": bindings["persisted_rows"],
        "files": {name: file_digest(product / name) for name in sorted(members)},
    }
    record["product_id"] = identity(record)
    write_json(product / "product.json", record)
    verify(product, expected=record["product_id"])
    return record


def request_dependencies(request_path):
    from . import joint_rows_capture as native

    with open_request(request_path) as (request, config, scope, lease):
        config["fileList"] = str(lease.fd_path)
        runtime = native.locked_runtime()
        current = native.lock_upstream(Path(request["stage"]), Path(request["worker"]),
                                      config, runtime, (lease, scope))
        return {"scope": scope, "lock": current}


def _verify_current_request(root, request_path, scope, expected_request):
    saved = read(root / "native/capture.json")["lock"]
    prospective = request_dependencies(request_path)
    if expected_request is not None:
        required(identity(prospective) == digest(expected_request, "expected request"),
                 "Prepared request changed since workflow planning")
    required(scope == prospective["scope"], "Prepared input, era or coverage differs from the product")
    current = prospective["lock"]
    for section in ("settings", "resources", "components"):
        keys = sorted(set(saved[section]) | set(current[section]))
        changed = [key for key in keys if saved[section].get(key) != current[section].get(key)]
        required(not changed, f"Upstream {section} changed: {', '.join(changed[:8])}")


def _verify_members(root, record):
    for name, wanted in record["files"].items():
        path = root / name
        required(path.resolve() == path and path.is_file() and
                 file_digest(path) == digest(wanted, name), f"Persisted product member changed: {name}")


def verify_files(directory, *, expected=None, dependency=None):
    """Verify the exact product bytes without re-deriving the physics attestation."""
    root = Path(directory).resolve()
    record = _manifest(root)
    if expected is not None:
        required(record["product_id"] == digest(expected, "expected product"),
                 "Product belongs to a different capture")
    if dependency is not None:
        required(record["dependency_sha256"] == digest(dependency, "requested dependency"),
                 "Upstream dependency identity changed")
    members = FILE_SET if record["schema"] == PRODUCT_SCHEMA else FILE_SET | {SOURCE_PROOF}
    if record["schema"] == GRAPH_PRODUCT_SCHEMA:
        members |= GRAPH_FILES
    required(set(record["files"]) == members, "Incomplete product member inventory")
    _verify_members(root, record)
    return record


def verify(directory, *, expected=None, dependency=None, request=None, expected_request=None):
    root = Path(directory).resolve()
    record = verify_files(root, expected=expected, dependency=dependency)
    raw, attest = root / "native", root / "attestation"
    scope = read(attest / "prepared.json")
    required(identity(scope) == record["scope_id"], "Prepared scope identity changed")
    native = read(raw / "capture.json")
    evidence = read(attest / "evidence.json")
    imported = read(attest / "input-import.json")
    required(identity(imported) == native["prepared_store_id"], "Source import receipt changed")
    if record["schema"] in (SHARED_PRODUCT_SCHEMA, GRAPH_PRODUCT_SCHEMA):
        from .prepared_input import verify_range_record

        verify_range_record(imported, read(root / SOURCE_PROOF), scope)
    else:
        required(imported["scope_sha256"] == record["scope_id"], "Source import scope changed")
    required(evidence["inputs"] == [scope["input"]] and
             native["lock"]["input"] == scope["input"]["sha256"], "Capture input identity changed")
    for key in ("rows.root", "meta.root", "worker.yaml"):
        required(native["outputs"][key] == record["files"][f"native/{key}"],
                 f"Capture receipt does not bind {key}")
    with gzip.open(attest / "plan.json.gz", "rb") as source:
        from hashlib import sha256
        required(sha256(source.read()).hexdigest() == native["outputs"]["plan.json"],
                 "Compressed plan differs from worker observation")
    required(evidence["coverage"] == record["coverage"] and
             record["lanes"] == read(attest / "schema.json")["labels"], "Scope or lane inventory changed")
    bindings = read(attest / "bindings.json")
    required(type(record["rows"]) is int and record["rows"] >= 0
             and record["rows"] == bindings["persisted_rows"], "Invalid recorded row count")
    required(bindings["recorded_plan_sha256"] == native["outputs"]["plan.json"]
             and bindings["metadata_sha256"] == record["files"]["native/meta.root"]
             and bindings["capture_sha256"] == record["files"]["native/capture.json"]
             and bindings["schema_sha256"] == record["files"]["attestation/schema.json"]
             and bindings["labels_sha256"] == record["files"]["attestation/labels.txt"],
             "Capture and boundary binding receipts disagree")
    verified = projection.check_request(raw / "rows.root", attest / "receipt.json",
                                        attest / "schema.json", attest / "labels.txt",
                                        attest / "plan.json.gz", attest / "evidence.json")
    required(verified["dependency_sha256"] == record["dependency_sha256"],
             "Product differs from verified dependency closure")
    if record["schema"] == GRAPH_PRODUCT_SCHEMA:
        from .joint_rows_shared import verify_execution
        verify_execution(root, record, scope, native)
    if request is not None:
        _verify_current_request(root, request, scope, expected_request)
    return record


def replay(directory, *, expected, projector, edit, slots, destination, request=None,
           expected_request=None, expected_projector=None):
    root = Path(directory).resolve()
    required(expected is not None or request is not None, "Replay needs a pinned product or current request")
    record = verify(root, expected=expected, request=request, expected_request=expected_request)
    stage = root / "attestation"
    out = Path(destination).resolve()
    required(root != out and root not in out.parents and out not in root.parents,
             "Replay product must be outside the immutable capture directory")
    with atomic_directory(out) as temporary:
        projection.project(root / "native/rows.root", stage / "receipt.json", stage / "schema.json",
                           stage / "labels.txt", stage / "plan.json.gz", stage / "evidence.json",
                           Path(projector).resolve(), edit, slots,
                           temporary / "joint.root", temporary / "replay.json",
                           verified_artifact=read(stage / "receipt.json"))
        _verify_members(root, record)
        required(_manifest(root)["product_id"] == record["product_id"], "Product changed during replay")
        usage = read(temporary / "replay.json")
        if expected_projector is not None:
            required(usage["projection"]["projector_sha256"] == digest(expected_projector, "expected projector"),
                     "Projector changed since workflow planning")
        usage["source_product_id"] = record["product_id"]
        write_json(temporary / "replay.json", usage)
    return {"operation": "replay", "persisted_boundary": BOUNDARY, "validation": "MATCH",
            "reused": True, "product_id": record["product_id"], "rows": record["rows"]}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="operation", required=True)
    create = commands.add_parser("capture")
    create.add_argument("request", type=Path)
    create.add_argument("destination", type=Path)
    create.add_argument("--expect-request")
    for name in ("verify", "replay", "replay-current"):
        command = commands.add_parser(name)
        command.add_argument("product", type=Path)
        if name == "replay-current":
            command.add_argument("--request", type=Path, required=True)
            command.add_argument("--expect-request")
            command.add_argument("--expect-projector")
        else:
            command.add_argument("--expect", required=True)
            command.add_argument("--request", type=Path)
        if name != "verify":
            command.add_argument("destination", type=Path)
            command.add_argument("--projector", type=Path, required=True)
            command.add_argument("--edit", default="")
            command.add_argument("--slots", type=int, default=1)
    args = parser.parse_args(argv)
    try:
        if args.operation == "capture":
            print(json.dumps(capture(args.request, args.destination, expected_request=args.expect_request),
                             sort_keys=True))
        elif args.operation == "verify":
            record = verify(args.product, expected=args.expect, request=args.request)
            print(json.dumps({"operation": "verify", "persisted_boundary": BOUNDARY,
                              "validation": "MATCH", "product": record}, sort_keys=True))
        else:
            print(json.dumps(replay(args.product, expected=getattr(args, "expect", None), projector=args.projector,
                                    edit=args.edit, slots=args.slots, destination=args.destination,
                                    request=args.request, expected_request=getattr(args, "expect_request", None),
                                    expected_projector=getattr(args, "expect_projector", None)),
                             sort_keys=True))
    except (ValueError, OSError, KeyError, BundleError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"persisted_boundary={BOUNDARY} validation=INVALIDATED: {error}\n")


if __name__ == "__main__":
    main()
