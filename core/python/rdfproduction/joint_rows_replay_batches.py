"""Plan and execute checked, order-preserving terminal replay of one D dataset."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import time

from run_bundle import BundleError, atomic_directory, content_digest, file_digest, write_json
from . import joint_rows, joint_rows_dataset as dataset
from .joint_rows_dataset import require, stamp

PLAN_SCHEMA = "rdf-vjet-replay-batch-plan-v1"
BATCH_SCHEMA = "rdf-vjet-replay-batch-v1"
PARTIAL_SCHEMA = "rdf-vjet-ordered-replay-partial-v1"
FINAL_SCHEMA = "rdf-vjet-ordered-replay-reduction-v1"
DEFAULT_SHARDS = 5
DEFAULT_BYTES = 6_000_000


def greedy(items, max_shards, target_bytes=None):
    """Keep canonical file/range order and bound each batch by both limits."""
    require(type(max_shards) is int and max_shards > 0, "Expected a positive shard cap")
    require(target_bytes is None or (type(target_bytes) is int and target_bytes > 0),
            "Expected a positive payload target")
    batch, size = [], 0
    for item in items:
        payload = item["size"]
        require(type(payload) is int and payload > 0, "Invalid D payload size")
        if batch and (len(batch) == max_shards or (target_bytes is not None and size + payload > target_bytes)):
            yield batch
            batch, size = [], 0
        batch.append(item)
        size += payload
    if batch:
        yield batch


def _checked_document(path, field, expected, schema):
    data = joint_rows.read(path)
    require(data["schema"] == schema and data[field] == stamp(expected) ==
            content_digest({k: v for k, v in data.items() if k != field}), f"Changed {field} or unsupported schema")
    return data


def _assign(document, field):
    document[field] = content_digest(document)
    return document


def accept_specs(root, base):
    for record in dataset.file_rows(root / "members.jsonl"):
        if record["status"] == "accepted":
            folder = dataset.folder(base, record["locator"])
            size = (folder / "native/rows.root").stat().st_size
            yield {"partition_id": record["partition"][0], "locator": record["locator"],
                   "product_id": record["product_id"], "rows_sha256": record["rows_sha256"],
                   "dependency_sha256": record["dependency_sha256"], "rows": record["rows"], "size": size}


def plan(index, index_id, products_root, projector, edit, destination, *, expected_projector,
         max_shards=DEFAULT_SHARDS, target_bytes=DEFAULT_BYTES):
    """Publish per-task input pins once from the accepted, portable index."""
    from . import joint_rows_whole_dataset as whole
    source = whole if joint_rows.read(Path(index) / "index.json")["schema"] == whole.SCHEMA else dataset
    root, base, accepted = source.open_dataset(index, index_id, products_root, destination=destination)
    projector_sha = file_digest(Path(projector).resolve(strict=True))
    require(projector_sha == stamp(expected_projector), "Projector differs from its external pin")
    science = {k: accepted[k] for k in ("index_id", "dataset_id", "science_sha256", "coverage", "reduction")}
    science.update(projector_sha256=projector_sha, edit=edit, labels_sha256=accepted["files"]["labels.txt"],
                   schema_sha256=accepted["files"]["schema.json"])
    science_id = content_digest(science)
    batches = []
    with atomic_directory(destination) as out:
        (out / "batches").mkdir()
        members = (whole.member_specs(root, base, accepted["files"]["members.jsonl"], out)
                   if source == whole else accept_specs(root, base))
        with (out / "membership.jsonl").open("wb") as table:
            for selected in greedy(members, max_shards, target_bytes):
                group = _assign({"schema": BATCH_SCHEMA, "science_id": science_id, "science": science,
                                 "members": selected}, "batch_id")
                bid = group["batch_id"]
                write_json(out / "batches" / f"{bid}.json", group)
                batches.append({"batch_id": bid, "shards": len(selected), "size": sum(m["size"] for m in selected),
                                "rows": sum(m["rows"] for m in selected)})
                for item in selected:
                    table.write(dataset.encoded({"partition_id": item["partition_id"], "batch_id": bid}))
        require(sum(b["shards"] for b in batches) == accepted["coverage"]["accepted"] and
                file_digest(root / "members.jsonl") == accepted["files"]["members.jsonl"], "Dataset changed during planning")
        layout = {}
        for metric in ("size", "rows", "shards"):
            values = [b[metric] for b in batches]
            layout[metric] = {"total": sum(values), "min": min(values),
                              "median": statistics.median(values), "max": max(values)}
        output = _assign({"schema": PLAN_SCHEMA, "science_id": science_id, "science": science, "batches": batches,
                          "policy": {"max_shards": max_shards, "target_bytes": target_bytes},
                          "layout": layout, "membership_sha256": file_digest(out / "membership.jsonl")}, "plan_id")
        write_json(out / "plan.json", output)
    return output


def _check_tools(science, root, projector):
    for name, digest in (("labels.txt", science["labels_sha256"]), ("schema.json", science["schema_sha256"])):
        require(file_digest(root / name) == stamp(digest), f"Changed replay schema member {name}")
    require(file_digest(projector) == stamp(science["projector_sha256"]), "Projector changed")


def _run_projector(projector, flag, input_file, root, edit, target, logfile, *, batch_id=None, witness=None):
    env = dict(os.environ)
    env.pop("RDF_VJET_EVENT_WITNESS", None)
    env.pop("RDF_VJET_REPLAY_BATCH", None)
    if witness is not None:
        env["RDF_VJET_EVENT_WITNESS"] = str(witness)
    if batch_id is not None:
        env["RDF_VJET_REPLAY_BATCH"] = batch_id
    with logfile.open("w+b") as log:
        try:
            subprocess.run([projector, flag, input_file, root / "labels.txt", root / "schema.json", "1", edit, target],
                           env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
        except subprocess.CalledProcessError as error:
            # The atomic staging directory is removed on failure. Report a
            # bounded tail before its native diagnostic disappears.
            log.seek(max(0, log.tell() - 4096))
            detail = log.read().decode(errors="replace").strip()
            if detail:
                raise ValueError(f"Projector {flag} exited {error.returncode}: {detail}") from error
            raise


def _ordinary_path(path):
    p = Path(path).resolve(strict=True)
    require(not any(c in str(p) for c in "\t\r\n"), "Unrepresentable manifest path")
    return p


def _disjoint(destination, path):
    require(not (destination.is_relative_to(path) or path.is_relative_to(destination)),
            "Replay output overlaps a pinned input")


def _verify_member(product, record):
    from . import joint_rows_whole as whole
    if record.get("artifact_schema") == whole.SCHEMA:
        manifest = whole.verify_files(product, record["product_id"], dependency=record["dependency_sha256"])
    else:
        manifest = joint_rows.verify_files(product, expected=record["product_id"], dependency=record["dependency_sha256"])
    rows = _ordinary_path(product / "native/rows.root")
    require(manifest["files"]["native/rows.root"] == record["rows_sha256"] and
            manifest["rows"] == record["rows"] and rows.stat().st_size == record["size"],
            "Partial would read a different D member")
    return rows


def task(batch_file, batch_id, index, products_root, projector, destination):
    """Verify only this batch's artifacts and stage one lossless terminal partial."""
    start = time.monotonic()
    batch = _checked_document(batch_file, "batch_id", batch_id, BATCH_SCHEMA)
    root = Path(index).resolve(strict=True)
    base = Path(products_root).resolve(strict=True)
    projector = Path(projector).resolve(strict=True)
    dest = Path(destination).resolve()
    _disjoint(dest, root)
    _disjoint(dest, Path(batch_file).resolve(strict=True))
    science = batch["science"]
    require(batch["science_id"] == content_digest(science), "Changed replay science")
    _check_tools(science, root, projector)
    members = batch["members"]
    ids = set()
    paths = []
    for record in members:
        pid = stamp(record["partition_id"])
        require(pid not in ids, "Duplicate partition in replay batch")
        ids.add(pid)
        product = dataset.folder(base, record["locator"])
        _disjoint(dest, product)
        rows = _verify_member(product, record)
        paths.append((pid, rows))
    require(paths, "Empty replay batch")
    verified = time.monotonic()
    with atomic_directory(dest) as out:
        table = out / "input.tsv"
        table.write_text("".join(f"{pid}\t{path}\n" for pid, path in paths))
        _run_projector(projector, "--emit-partial", table, root, science["edit"], out / "partial.root", out / "worker.log",
                       batch_id=batch_id)
        worker_end = time.monotonic()
        for record, (_, path) in zip(members, paths, strict=True):
            require(file_digest(path) == record["rows_sha256"], "D bytes changed during replay")
        _check_tools(science, root, projector)
        require(_checked_document(batch_file, "batch_id", batch_id, BATCH_SCHEMA) == batch,
                "Batch plan changed during replay")
        table.unlink()
        receipt = {"schema": PARTIAL_SCHEMA, "batch_id": batch_id, "science_id": batch["science_id"],
                   "members_sha256": content_digest(members), "output_sha256": file_digest(out / "partial.root"),
                   "verification_wall_s": verified - start, "worker_wall_s": worker_end - verified,
                   "postcheck_wall_s": time.monotonic() - worker_end}
        write_json(out / "receipt.json", receipt)
    return receipt


def reduce(planned, plan_id, index, projector, partials, destination):
    """Validate exact task coverage and reduce finished contributions in canonical order."""
    started = time.monotonic()
    planned = Path(planned).resolve(strict=True)
    root = Path(index).resolve(strict=True)
    dest = Path(destination).resolve()
    _disjoint(dest, planned)
    _disjoint(dest, root)
    projector = Path(projector).resolve(strict=True)
    partials = Path(partials).resolve(strict=True)
    _disjoint(dest, partials)
    spec = _checked_document(planned / "plan.json", "plan_id", plan_id, PLAN_SCHEMA)
    science = spec["science"]
    require(spec["science_id"] == content_digest(science), "Changed replay science")
    _check_tools(science, root, projector)
    selected = {}
    inventory = {}
    receipt_list = {}
    for group in spec["batches"]:
        bid = stamp(group["batch_id"])
        require(bid not in selected, "Range batch listed twice")
        batch = _checked_document(planned / "batches" / f"{bid}.json", "batch_id", bid, BATCH_SCHEMA)
        require(batch["science"] == science and batch["science_id"] == spec["science_id"], "Batch science differs")
        directory = dataset.folder(partials, bid)
        body = joint_rows.read(directory / "receipt.json")
        require(body["schema"] == PARTIAL_SCHEMA and body["batch_id"] == bid and
                body["science_id"] == spec["science_id"] and body["members_sha256"] == content_digest(batch["members"]),
                "Partial receipt does not match its expected work")
        target = dataset.folder(directory, "partial.root")
        require(file_digest(target) == stamp(body["output_sha256"]), "Changed partial bytes")
        selected[bid] = _ordinary_path(target)
        receipt_list[bid] = body["output_sha256"]
        for member in batch["members"]:
            pid = stamp(member["partition_id"])
            require(pid not in inventory, "Repeat scientific partition in replay plan")
            inventory[pid] = bid
    require(len(inventory) == science["coverage"]["accepted"], "Incomplete batch membership")
    native = planned / "membership.jsonl"
    canonical = hashlib.sha256()
    with atomic_directory(dest) as out:
        table = out / "inputs.tsv"
        with native.open("rb") as manifest, table.open("w") as transport:
            for line in manifest:
                canonical.update(line)
                member = json.loads(line)
                pid, bid = member["partition_id"], member["batch_id"]
                require(inventory.pop(pid, None) == bid, "Conflicting canonical membership")
                transport.write(f"{pid}\t{selected[bid]}\t{bid}\n")
        require(not inventory and canonical.hexdigest() == spec["membership_sha256"],
                "Changed or incomplete canonical membership")
        checked = time.monotonic()
        _run_projector(projector, "--reduce-partials", table, root, science["edit"], out / "joint.root",
                       out / "reduction.log")
        finished = time.monotonic()
        for bid, path in selected.items():
            require(file_digest(path) == receipt_list[bid], "Partial bytes changed during reduction")
        _check_tools(science, root, projector)
        table.unlink()
        record = {"schema": FINAL_SCHEMA, "plan_id": plan_id, "science_id": spec["science_id"],
                  "index_id": science["index_id"], "dataset_id": science["dataset_id"],
                  "member_science_sha256": science["science_sha256"], "coverage": science["coverage"],
                  "reduction": science["reduction"], "partials": receipt_list,
                  "output_sha256": file_digest(out / "joint.root"), "verification_wall_s": checked - started,
                  "worker_wall_s": finished - checked, "postcheck_wall_s": time.monotonic() - finished}
        write_json(out / "replay.json", record)
    return record


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("plan", "task", "reduce"):
        cli = commands.add_parser(name)
        for arg in ("index", "projector", "destination"):
            cli.add_argument(arg, type=Path)
        cli.add_argument("--expect", required=True)
        if name in ("plan", "task"):
            cli.add_argument("--products-root", type=Path, required=True)
        if name == "plan":
            cli.add_argument("--expect-projector", required=True)
            cli.add_argument("--edit", default="")
            cli.add_argument("--max-shards", type=int, default=DEFAULT_SHARDS)
            cli.add_argument("--target-bytes", type=int, default=DEFAULT_BYTES)
        elif name == "task":
            cli.add_argument("--batch-file", type=Path, required=True)
        else:
            cli.add_argument("--planned", type=Path, required=True)
            cli.add_argument("--partials", type=Path, required=True)
    a = parser.parse_args(argv)
    try:
        if a.command == "plan":
            report = plan(a.index, a.expect, a.products_root, a.projector, a.edit, a.destination,
                          expected_projector=a.expect_projector, max_shards=a.max_shards, target_bytes=a.target_bytes)
        elif a.command == "task":
            report = task(a.batch_file, a.expect, a.index, a.products_root, a.projector, a.destination)
        else:
            report = reduce(a.planned, a.expect, a.index, a.projector, a.partials, a.destination)
    except (ValueError, OSError, KeyError, BundleError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"joint-row batched replay: {error}\n")
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
