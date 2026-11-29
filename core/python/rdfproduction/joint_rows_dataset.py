"""Publish accepted Boundary D root partitions and replay their TTree rows in order."""
from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import tempfile
import time

from run_bundle import BundleError, atomic_directory, content_digest, file_digest, write_json
from . import joint_rows
from .partition_publication import _approved
from .partition_store import PartitionStore, ROOT_SELECT, VERSION, _encode, attempt_id, partition_id

SCHEMA = "rdf-vjet-joint-dataset-v1"
REDUCTION = "canonical-partition-ordered-fill-bank-v1"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode() + b"\n"


def stamp(value):
    require(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value), "Expected a SHA-256 pin")
    return value


def file_rows(path):
    with Path(path).open("rb") as inp:
        for row in inp:
            yield json.loads(row)


@contextmanager
def snapshot(ledger):
    with closing(sqlite3.connect(Path(ledger).resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        require(db.execute("PRAGMA user_version").fetchone()[0] == VERSION, "Unknown partition ledger")
        yield db


def check_root(row, campaign, previous):
    pid, sample, fileid, start, stop, _ = row
    require(isinstance(fileid, str) and re.fullmatch(r"[0-9a-f]{64}#Events", fileid) and
            type(start) is int and type(stop) is int and 0 <= start < stop,
            "Malformed prepared Events interval")
    require(pid == partition_id(campaign, sample, fileid, start, stop), "Partition identity differs from interval")
    if previous is not None:
        _, old_sample, old_file, old_start, old_stop, _ = previous
        require(sample == old_sample, "A D dataset may contain only one sample")
        require((fileid, start) > (old_file, old_start), "Duplicate or out-of-order partition")
        require(fileid != old_file or start >= old_stop, "Overlapping root partitions")
    return row


def check_plan(db, expected):
    meta = dict(db.execute("SELECT key,value FROM meta"))
    campaign = meta["campaign_id"]
    h = hashlib.sha256()
    previous = None
    count = 0
    for r in db.execute(ROOT_SELECT):
        row = list(r)
        previous = check_root(row, campaign, previous)
        h.update(_encode(row) + b"\n")
        count += 1
    require(count > 0 and count == int(meta["root_count"]) and h.hexdigest() == stamp(expected) == meta["plan_digest"],
            "Controller roots differ from the independently pinned plan")
    require(db.execute("SELECT 1 FROM partitions WHERE parent_id IS NOT NULL OR status='split' LIMIT 1").fetchone() is None,
            "Split descendants lack prepared-input authority in this dataset version")
    return campaign


def product_info(directory, product_id, root, campaign, plan, current=None):
    path = Path(directory)
    manifest = joint_rows.verify(path, expected=stamp(product_id))
    scope = joint_rows.read(path / "attestation/prepared.json")
    capture = joint_rows.read(path / "native/capture.json")
    worker = joint_rows.read(path / "native/worker.yaml")
    require(int(worker.get("threads", 1)) == 1, "Ordered aggregate v1 requires single-slot capture")
    pid, sample, fileid, start, stop, _ = root
    source = scope["input"]
    require(scope["sample"] == sample and source["sha256"] + "#" + source["tree"] == fileid and
            source["ranges"] == [[start, stop]], "Product sample, source or range differs from the prepared partition")
    authority = {"kind": "sealed-partition-plan", "partition": pid, "id": plan, "campaign": campaign}
    captured_authority = scope["authority"]
    if captured_authority != authority:
        # Revising a plan does not change surviving root identities within the
        # same controller campaign. Rebind only the plan attestation. The old
        # product continues to carry its exact capture-time evidence.
        require({**captured_authority, "id": plan} == authority,
                "Product authority is not the accepted root and sealed plan")
    require(manifest["rows"] <= stop - start, "Admitted row count exceeds coverage")
    authorized_scope = dict(scope, authority=authority)
    requested = content_digest({"scope": authorized_scope, "lock": capture["lock"]})
    if current is not None:
        declared = joint_rows.request_dependencies(current["request"])
        require(content_digest(declared) == stamp(current["request_id"]), "Current request changed after preparation")
        require(requested == current["request_id"], "Stale product for the current partition request")
    lock = capture["lock"]
    # The ordered bank contract predates the prepared-source range product.
    # Its encoding is independent of the admitted artifact schema.
    contract = {
        "era": scope["era"], "schema": "rdf-vjet-joint-rows-v1", "format": manifest["format"],
        "bank_schema": manifest["files"]["attestation/schema.json"],
        "ordered_labels": manifest["files"]["attestation/labels.txt"],
        "upstream": content_digest({k: lock[k] for k in ("components", "resources", "settings")}),
        "normalization_mode": lock["settings"].get("normalizationMode", "worker-default"),
    }
    return {
        "product_id": manifest["product_id"], "scope_id": manifest["scope_id"],
        "request_id": requested, "dependency_sha256": manifest["dependency_sha256"],
        "rows_sha256": manifest["files"]["native/rows.root"], "rows": manifest["rows"],
        "member_coverage": manifest["coverage"], "contract": contract,
    }


@contextmanager
def pinned_rows(path, expected, *, scratch=None):
    """Freeze an intake manifest before it can change controller state."""
    digest = hashlib.sha256()
    with tempfile.TemporaryFile(dir=scratch or Path(path).resolve().parent) as frozen, Path(path).open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
            frozen.write(chunk)
        require(digest.hexdigest() == stamp(expected), "Candidate list differs from its external pin")
        frozen.seek(0)
        yield (json.loads(row) for row in frozen)


def admit(ledger, expected, candidates, expected_candidates):
    """Accept verified products from dispatched attempts using existing controller receipt rules."""
    import ROOT

    with snapshot(ledger) as db:
        campaign = check_plan(db, expected)
    with closing(PartitionStore(ledger)) as store, pinned_rows(candidates, expected_candidates) as receipt_rows:
        for item in receipt_rows:
            attempt = store.db.execute("SELECT partition_id FROM attempts WHERE attempt_id=?", (item["attempt_id"],)).fetchone()
            require(attempt is not None and attempt[0] == item["partition_id"], "Attempt does not own this partition")
            row = store.db.execute("""SELECT partition_id,sample,file_id,start,stop,resource_class FROM partitions
                                      WHERE partition_id=? AND parent_id IS NULL""", (item["partition_id"],)).fetchone()
            require(row is not None, "Unknown root partition")
            directory = Path(item["product"]).resolve(strict=True)
            info = product_info(directory, item["product_id"], list(row), campaign, expected, item)
            # These are bank diagnostics for the controller receipt, not a
            # normalization denominator or an inclusive coverage count.
            with ROOT.TFile.Open(str(directory / "native/meta.root")) as native:
                bank = native.Get("vjet_joint_sumw")
                require(bool(bank), "Native output lacks the joint weight bank")
                sumw, sumw2 = float(bank.GetSumw()), float(bank.GetSumw2())
            fields = dict(zip(("partition_id", "sample", "file_id", "start", "stop"), row))
            verdict = store.accept({**fields, "attempt_id": item["attempt_id"], "artifact_digest": info["product_id"],
                                    "artifact_uri": str(directory), "events": info["rows"], "sumw": sumw, "sumw2": sumw2})
            print(json.dumps({"partition_id": row[0], "product_id": info["product_id"], "status": verdict}))


def withdraw(ledger, expected_plan, pid, expected_product, reason):
    """Retain an accepted generation as history and reopen only its named root."""
    require(isinstance(reason, str) and reason.strip(), "Record a reason for recapture")
    with snapshot(ledger) as db:
        check_plan(db, expected_plan)
    with closing(PartitionStore(ledger)) as store, store.transaction():
        row = store.db.execute("SELECT * FROM accepted WHERE partition_id=?", (stamp(pid),)).fetchone()
        require(row is not None and row["artifact_digest"] == stamp(expected_product),
                "Withdrawal must name the current accepted product")
        store.db.execute("CREATE TABLE IF NOT EXISTS joint_row_withdrawals "
                         "(attempt_id TEXT PRIMARY KEY, partition_id TEXT NOT NULL, artifact_digest TEXT NOT NULL, "
                         "receipt TEXT NOT NULL, reason TEXT NOT NULL, UNIQUE(partition_id,artifact_digest))")
        store.db.execute("INSERT INTO joint_row_withdrawals VALUES (?,?,?,?,?)",
                         (row["attempt_id"], pid, expected_product, encoded(dict(row)).decode(), reason))
        store.db.execute("DELETE FROM accepted WHERE partition_id=?", (pid,))
        # The earlier scheduler success remains in the evidence. Its historical
        # attempt cannot be dispatched or selected as the current generation.
        store.db.execute("UPDATE partitions SET status='pending' WHERE partition_id=?", (pid,))


def science(record):
    return {k: v for k, v in record.items() if k not in ("locator", "attempt_id")}


def request_set_digest(requests):
    """Identify the ordered (controller root, current-request pin) list, without locators."""
    digest = hashlib.sha256()
    for row in file_rows(requests):
        digest.update(encoded([stamp(row["partition_id"]), stamp(row["request_id"])]))
    return digest.hexdigest()


def folder(base, name):
    rel = Path(name)
    require(not rel.is_absolute() and rel.parts and ".." not in rel.parts, "Unsafe product locator")
    target = base / rel
    require(target.resolve() == target, "Product locator crosses a symlink")
    return target


def width_ok(meta, first, root, contract):
    if first != root[2]:
        require(contract["normalization_mode"] == "post_job",
                "Multi-file D requires deferred post-job normalization")
    require(meta is None or contract == meta, "Incompatible D schema, systematic lanes, or upstream contract")


def publish(ledger, expected, requests, expected_requests, products_root, destination, *, approval=None):
    """Verify current requests and accepted generations, then publish a portable receipt."""
    products_root = Path(products_root).resolve(strict=True)
    with snapshot(ledger) as db, atomic_directory(destination) as out:
        campaign = check_plan(db, expected)
        coverage = _approved(db, approval)
        coverage["sample_complete"] = None  # Full dataset membership is a separate release boundary.
        pinned = file_rows(requests)
        leaf_hash = hashlib.sha256()
        request_hash = hashlib.sha256()
        contract = first = None
        with (out / "members.jsonl").open("wb") as stream:
            for row in db.execute(ROOT_SELECT):
                root = list(row)
                if first is None:
                    first = root[2]
                request = next(pinned, None)
                require(request is not None and request["partition_id"] == root[0],
                        "Supply exactly one current request per root in controller order")
                record = {"partition": root, "status": "missing", "request_id": stamp(request["request_id"])}
                request_hash.update(encoded([root[0], record["request_id"]]))
                accepted = db.execute("""SELECT a.*, t.status, t.number, p.status AS partition_status
                    FROM accepted a JOIN attempts t ON t.attempt_id=a.attempt_id AND t.partition_id=a.partition_id
                    JOIN partitions p ON p.partition_id=a.partition_id WHERE a.partition_id=?""", (root[0],)).fetchone()
                if accepted:
                    _, aid, product_id, path, events, _, _, status, number, partition_status = accepted
                    require(status == partition_status == "accepted" and aid == attempt_id(root[0], number),
                            "Invalid accepted generation")
                    native = Path(path)
                    require(native.is_relative_to(products_root), "Accepted product is outside the portable root")
                    locator = native.relative_to(products_root).as_posix()
                    info = product_info(folder(products_root, locator), product_id, root, campaign, expected, request)
                    require(events == info["rows"], "Controller row count differs from the accepted product")
                    width_ok(contract, first, root, info["contract"])
                    if contract is None:
                        contract = info["contract"]
                        for name in ("labels.txt", "schema.json"):
                            shutil.copyfile(native / "attestation" / name, out / name)
                    record.update(info, status="accepted", locator=locator, attempt_id=aid)
                else:
                    require(db.execute("SELECT status FROM partitions WHERE partition_id=?", (root[0],)).fetchone()[0] == "failed",
                            "Missing acceptance for a nonterminal partition")
                leaf_hash.update(encoded(science(record)))
                stream.write(encoded(record))
        require(next(pinned, None) is None, "Excess or duplicate current requests")
        require(request_hash.hexdigest() == stamp(expected_requests),
                "Current request table differs from its external pin")
        parameters = {"schema": SCHEMA, "plan_digest": expected, "campaign_id": campaign, "contract": contract,
                      "coverage": coverage, "reduction": REDUCTION, "science_sha256": leaf_hash.hexdigest(),
                      "requests_sha256": expected_requests}
        meta = {**parameters, "dataset_id": content_digest(parameters),
                "files": {name: file_digest(out / name) for name in ("labels.txt", "schema.json", "members.jsonl")}}
        meta["index_id"] = content_digest(meta)
        write_json(out / "index.json", meta)
    return meta


def open_dataset(directory, expected, products_root, *, destination=None):
    """Verify the pinned index with bounded metadata reads. Products stream separately."""
    root = Path(directory).resolve(strict=True)
    base = Path(products_root).resolve(strict=True)
    if destination is not None:
        dest = Path(destination).resolve()
        require(not (dest.is_relative_to(root) or root.is_relative_to(dest)),
                "Replay destination overlaps its published index")
    meta = joint_rows.read(root / "index.json")
    parts = {key: value for key, value in meta.items() if key != "index_id"}
    require(meta["index_id"] == stamp(expected) == content_digest(parts), "Index differs from its external pin")
    require(meta["schema"] == SCHEMA and meta["reduction"] == REDUCTION, "Unsupported dataset semantics")
    require(set(meta["files"]) == {"labels.txt", "schema.json", "members.jsonl"}, "Incomplete index")
    for name, digest in meta["files"].items():
        path = root / name
        require(path.resolve() == path and file_digest(path) == stamp(digest), f"Changed index member {name}")
    params = {k: v for k, v in parts.items() if k not in ("files", "dataset_id")}
    require(meta["dataset_id"] == content_digest(params), "Dataset identity changed")
    contract = meta["contract"]
    require(contract["bank_schema"] == meta["files"]["schema.json"] and
            contract["ordered_labels"] == meta["files"]["labels.txt"], "Published bank schema changed")
    roots, scientific, requests = hashlib.sha256(), hashlib.sha256(), hashlib.sha256()
    count = accepted = 0
    previous = first = None
    for member in file_rows(root / "members.jsonl"):
        row = member["partition"]
        previous = check_root(row, meta["campaign_id"], previous)
        if first is None:
            first = row[2]
        count += 1
        roots.update(_encode(row) + b"\n")
        scientific.update(encoded(science(member)))
        requests.update(encoded([row[0], stamp(member["request_id"])]))
        if member["status"] == "accepted":
            width_ok(contract, first, row, member["contract"])
            native = folder(base, member["locator"])
            if destination is not None:
                require(not (dest.is_relative_to(native) or native.is_relative_to(dest)),
                        "Replay destination overlaps its input products")
            accepted += 1
        else:
            require(member["status"] == "missing", "Unknown coverage member state")
    coverage = meta["coverage"]
    require(accepted > 0 and count == coverage["roots"] and accepted == coverage["accepted"] and
            count - accepted == coverage["failed"] and coverage["unresolved"] == 0 and coverage["split"] == 0 and
            roots.hexdigest() == coverage["plan_id"] == meta["plan_digest"] and
            scientific.hexdigest() == meta["science_sha256"] and requests.hexdigest() == meta["requests_sha256"],
            "Missing, contradictory or changed dataset membership")
    require(coverage["status"] == ("complete" if accepted == count else "partial-approved") and
            (accepted == count or coverage["approval"]["missing_id"] == coverage["missing_id"]),
            "Missing exact coverage approval")
    return root, base, meta


def verified_members(root, base, meta, *, audit=True):
    h = hashlib.sha256()
    with (root / "members.jsonl").open("rb") as stream:
        for line in stream:
            h.update(line)
            record = json.loads(line)
            if record["status"] == "missing":
                continue
            directory = folder(base, record["locator"])
            if audit:
                info = product_info(directory, record["product_id"], record["partition"],
                                    meta["campaign_id"], meta["plan_digest"])
                require(all(record[k] == v for k, v in info.items()), "Accepted member science or generation changed")
            else:
                # The external index pin binds the result of the full publication
                # audit. Recheck every member byte without rebuilding its plan.
                manifest = joint_rows.verify_files(directory, expected=record["product_id"],
                                                   dependency=record["dependency_sha256"])
                require(manifest["files"]["native/rows.root"] == record["rows_sha256"],
                        "TTree does not match the published member")
            yield record, directory
    require(h.hexdigest() == meta["files"]["members.jsonl"], "Index changed while streaming members")


def replay(directory, expected, products_root, projector, edit, destination, *, witness=False, expected_projector=None):
    """Validate one member at a time and load its TTree into the native ordered projector."""
    start = time.monotonic()
    root, base, meta = open_dataset(directory, expected, products_root, destination=destination)
    load_wall = time.monotonic() - start
    projector = Path(projector).resolve(strict=True)
    projector_sha = file_digest(projector)
    if expected_projector is not None:
        require(projector_sha == stamp(expected_projector), "Projector differs from its external pin")
    with atomic_directory(destination) as out:
        start = time.monotonic()
        with (out / "inputs.tsv").open("w") as files:
            for record, product in verified_members(root, base, meta, audit=False):
                path = str(product / "native/rows.root")
                require(not any(c in path for c in "\t\n\r"), "Unrepresentable TTree path")
                files.write(f"{record['partition'][0]}\t{path}\n")
        verify_wall = time.monotonic() - start
        env = dict(os.environ)
        env.pop("RDF_VJET_EVENT_WITNESS", None)
        if witness:
            env["RDF_VJET_EVENT_WITNESS"] = str(out / "events.txt")
        start = time.monotonic()
        with (out / "projector.log").open("w") as log:
            subprocess.run([projector, "--input-list", out / "inputs.tsv", root / "labels.txt", root / "schema.json",
                            "1", edit, out / "joint.root"], env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
        replay_wall = time.monotonic() - start
        require(projector_sha == file_digest(projector), "Projector changed during replay")
        # Cooperating immutable-product contract: recheck row bytes after use,
        # without reparsing each large worker plan a second time.
        h = hashlib.sha256()
        with (root / "members.jsonl").open("rb") as stream:
            for line in stream:
                h.update(line)
                record = json.loads(line)
                if record["status"] == "accepted":
                    require(file_digest(folder(base, record["locator"]) / "native/rows.root") == record["rows_sha256"],
                            "Persisted rows changed during aggregate replay")
        require(h.hexdigest() == meta["files"]["members.jsonl"] and
                all(file_digest(root / n) == meta["files"][n] for n in ("schema.json", "labels.txt")),
                "Published index changed during aggregate replay")
        receipt = {"schema": "rdf-vjet-joint-dataset-replay-v1", "index_id": expected,
                   "dataset_id": meta["dataset_id"], "coverage": meta["coverage"],
                   "member_science_sha256": meta["science_sha256"], "reduction": REDUCTION,
                   "projection": {"projector_sha256": projector_sha, "edit": edit, "slots": 1},
                   "output_sha256": file_digest(out / "joint.root"), "index_wall_s": load_wall,
                   "verification_wall_s": verify_wall, "projector_wall_s": replay_wall,
                   "postcheck_wall_s": time.monotonic() - start - replay_wall}
        if witness:
            receipt["event_witness_sha256"] = file_digest(out / "events.txt")
            with (out / "partition-witnesses.jsonl").open("wb") as stream:
                ordinal = 0
                for record in file_rows(root / "members.jsonl"):
                    if record["status"] == "accepted":
                        name = f"events.txt.{ordinal}"
                        stream.write(encoded({"partition_id": record["partition"][0],
                                              "member": name, "sha256": file_digest(out / name)}))
                        ordinal += 1
            receipt["partition_witnesses_sha256"] = file_digest(out / "partition-witnesses.jsonl")
        (out / "inputs.tsv").unlink()
        write_json(out / "replay.json", receipt)
    return receipt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="op", required=True)
    for name in ("admit", "withdraw", "publish"):
        command = commands.add_parser(name)
        command.add_argument("ledger", type=Path)
        command.add_argument("--expect-plan", required=True)
        if name == "admit":
            command.add_argument("candidates", type=Path)
            command.add_argument("--expect-candidates", required=True)
        elif name == "withdraw":
            command.add_argument("partition")
            command.add_argument("--expect-product", required=True)
            command.add_argument("--reason", required=True)
        else:
            command.add_argument("requests", type=Path)
            command.add_argument("--expect-requests", required=True)
            command.add_argument("destination", type=Path)
            command.add_argument("--products-root", type=Path, required=True)
            command.add_argument("--approval", type=Path)
    for name in ("verify", "replay"):
        command = commands.add_parser(name)
        command.add_argument("directory", type=Path)
        command.add_argument("--expect", required=True)
        command.add_argument("--products-root", type=Path, required=True)
        if name == "replay":
            command.add_argument("destination", type=Path)
            command.add_argument("--projector", type=Path, required=True)
            command.add_argument("--expect-projector")
            command.add_argument("--edit", default="")
            command.add_argument("--witness", action="store_true")
    args = parser.parse_args(argv)
    try:
        if args.op == "admit":
            admit(args.ledger, args.expect_plan, args.candidates, args.expect_candidates)
        elif args.op == "withdraw":
            withdraw(args.ledger, args.expect_plan, args.partition, args.expect_product, args.reason)
        elif args.op == "publish":
            print(json.dumps(publish(args.ledger, args.expect_plan, args.requests, args.expect_requests,
                                     args.products_root, args.destination,
                                     approval=joint_rows.read(args.approval) if args.approval else None), sort_keys=True))
        elif args.op == "verify":
            root, base, meta = open_dataset(args.directory, args.expect, args.products_root)
            count = sum(1 for _ in verified_members(root, base, meta))
            print(json.dumps({"index_id": meta["index_id"], "dataset_id": meta["dataset_id"],
                              "coverage": meta["coverage"], "products_verified": count}, sort_keys=True))
        else:
            print(json.dumps(replay(args.directory, args.expect, args.products_root, args.projector, args.edit,
                                    args.destination, witness=args.witness,
                                    expected_projector=args.expect_projector), sort_keys=True))
    except (KeyError, ValueError, OSError, BundleError, sqlite3.Error, subprocess.CalledProcessError) as error:
        parser.exit(1, f"joint-row dataset: {error}\n")


if __name__ == "__main__":
    main()
