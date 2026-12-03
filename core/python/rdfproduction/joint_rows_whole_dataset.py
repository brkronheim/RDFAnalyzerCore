"""Publish exact coverage of a whole-source Boundary D recipe and replay it."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import time

from run_bundle import atomic_directory, content_digest, file_digest, write_json

from . import joint_rows as leaf
from . import joint_rows_dataset as existing
from . import joint_rows_shard_plan as planning
from . import joint_rows_whole as whole

SCHEMA = "rdf-vjet-joint-whole-dataset-v1"
REDUCTION = "canonical-shard-source-ordered-fill-bank-v1"
ACCEPTED = {"controller-plan.json", "members.jsonl", "labels.txt", "schema.json"}


def _generation(path, recipe, entry, planned):
    chosen = existing.stamp(entry["product_id"])
    if whole.is_range(recipe):
        m = recipe["members"][0]
        scope = leaf.read(path / "attestation/prepared.json")
        whole._check_scope(scope | {"authority": scope["authority"] | {"id": planned}},
                           m, recipe, planned)
        record = existing.product_info(path, chosen,
                                       (m["partition_id"], recipe["sample"], m["file_id"], m["start"], m["stop"], ""),
                                       recipe["campaign"], planned)
        science_id = content_digest({"range": recipe["shard_id"], "dependency": record["dependency_sha256"],
                                     "rows_sha256": record["rows_sha256"]})
        return record | {"rows_size": (path / "native/rows.root").stat().st_size, "artifact_schema": "range",
                         "science_id": science_id, "upstream_id": record["contract"]["upstream"]}
    body = whole.verify(path, chosen)
    existing.require(body["recipe_id"] == recipe["recipe_id"] and body["shard_id"] == recipe["shard_id"],
                     "Product belongs to another shard or constituent source set")
    return body | {"rows_sha256": body["files"]["native/rows.root"], "artifact_schema": whole.SCHEMA}


def _coverage(plan, groups, missing, approval):
    complete = not missing
    exact = content_digest(missing)
    if complete:
        existing.require(approval is None, "Unexpected approval on complete coverage")
    else:
        existing.require(isinstance(approval, dict) and set(approval) == {"missing_sha256", "reason"} and
                         approval["missing_sha256"] == exact and isinstance(approval["reason"], str) and
                         approval["reason"].strip(), "Missing shards need an exact separately approved inventory")
    return {"status": "complete" if complete else "partial-approved", "accepted": groups,
            "roots": len(plan["shards"]), "missing_sha256": exact, "approval": approval}


def _science(member):
    return {k: member[k] for k in ("shard_id", "recipe_id", "status")} | (
        {"science_id": member["science_id"]} if member["status"] == "accepted" else {})


def publish(plan, expected_plan, generations, expected_generations, products_root, destination, *, approval=None):
    """Verify externally selected generations against exact recipes and current upstream."""
    plan = planning.open_plan(plan, expected_plan)
    selected = whole._identity(leaf.read(generations), "selection_id", expected_generations)
    existing.require(selected["schema"] == "rdf-vjet-joint-generation-selection-v1" and
                     selected["plan_id"] == expected_plan, "Generation selection belongs to another plan")
    upstream = existing.stamp(selected["upstream_id"])
    by_id = {r["shard_id"]: r for r in selected["products"]}
    existing.require(len(by_id) == len(selected["products"]), "Ambiguous accepted shard generation")
    base = Path(products_root).resolve(strict=True)
    target = Path(destination).resolve()
    missing, count = [], 0
    bank = None
    science = hashlib.sha256()
    sources = whole._source_mapping(plan)
    with atomic_directory(target) as out:
        with (out / "members.jsonl").open("wb") as stream:
            for shard in plan["shards"]:
                sid = shard["shard_id"]
                recipe = whole.recipe_for(plan, shard, sources)
                entry = by_id.pop(sid, None)
                member = {"shard_id": sid, "recipe_id": recipe["recipe_id"]}
                if entry is None:
                    missing.append(sid)
                    member["status"] = "missing"
                else:
                    path = existing.folder(base, entry["locator"])
                    _disjoint(target, path)
                    body = _generation(path, recipe, entry, plan["controller_plan_digest"])
                    existing.require(body["upstream_id"] == upstream, "Stale accepted shard upstream")
                    if "files" in body:
                        bank_schema = {name: body["files"][f"attestation/{name}"]
                                       for name in ("labels.txt", "schema.json")}
                    else:
                        bank_schema = {"labels.txt": body["contract"]["ordered_labels"],
                                       "schema.json": body["contract"]["bank_schema"]}
                    if bank is None:
                        bank = bank_schema
                        for name in bank:
                            (out / name).write_bytes((path / "attestation" / name).read_bytes())
                            existing.require(file_digest(out / name) == bank[name], "Bank schema changed after verification")
                    existing.require(bank == bank_schema, "Incompatible shard schema or systematic inventory")
                    member |= {k: body[k] for k in ("product_id", "science_id", "artifact_schema", "rows",
                                                    "rows_size", "dependency_sha256", "rows_sha256")}
                    member |= {"status": "accepted", "locator": entry["locator"]}
                    count += 1
                stream.write(existing.encoded(member))
                science.update(existing.encoded(_science(member)))
        existing.require(count and not by_id, "Empty or foreign accepted shard membership")
        coverage = _coverage(plan, count, missing, approval)
        write_json(out / "controller-plan.json", plan)
        meta = {"schema": SCHEMA, "shard_plan_id": expected_plan, "sample": plan["sample"], "era": plan["era"],
                "coverage": coverage, "upstream_id": upstream, "reduction": REDUCTION, "science_sha256": science.hexdigest()}
        meta["dataset_id"] = content_digest(meta)
        meta["files"] = {name: file_digest(out / name) for name in sorted(ACCEPTED)}
        meta["index_id"] = content_digest(meta)
        write_json(out / "index.json", meta)
    return meta


def _disjoint(destination, path):
    existing.require(not (destination.is_relative_to(path) or path.is_relative_to(destination)),
                     "Replay/publication output overlaps a pinned input")


def open_dataset(directory, expected, products_root, *, destination=None):
    """Validate the receipt and exact coverage without opening source or persisted rows."""
    root, base = (Path(d).resolve(strict=True) for d in (directory, products_root))
    dest = Path(destination).resolve() if destination is not None else None
    if dest is not None:
        _disjoint(dest, root)
    data = whole._identity(leaf.read(root / "index.json"), "index_id", expected)
    existing.require(data["schema"] == SCHEMA and data["reduction"] == REDUCTION and set(data["files"]) == ACCEPTED and
                     data["dataset_id"] == content_digest({k: v for k, v in data.items()
                                                          if k not in ("files", "index_id", "dataset_id")}),
                     "Invalid dataset identity or schema")
    for name, digest in data["files"].items():
        file = root / name
        existing.require(file.resolve() == file and file_digest(file) == existing.stamp(digest),
                         "Changed dataset evidence")
    plan = planning.open_plan(root / "controller-plan.json", data["shard_plan_id"])
    sources = whole._source_mapping(plan)
    missing, count = [], 0
    science = hashlib.sha256()
    for shard, member in zip(plan["shards"], existing.file_rows(root / "members.jsonl"), strict=True):
        recipe = whole.recipe_for(plan, shard, sources)
        existing.require(member["shard_id"] == recipe["shard_id"] and member["recipe_id"] == recipe["recipe_id"],
                         "Foreign, reordered or missing planned shard")
        if member["status"] == "missing":
            missing.append(shard["shard_id"])
        else:
            kind = "range" if whole.is_range(recipe) else whole.SCHEMA
            existing.require(member["status"] == "accepted" and member["artifact_schema"] == kind,
                             "Unknown or wrong shard format")
            if dest is not None:
                _disjoint(dest, existing.folder(base, member["locator"]))
            count += 1
        science.update(existing.encoded(_science(member)))
    existing.require(count and data["coverage"] == _coverage(plan, count, missing, data["coverage"]["approval"])
                     and data["science_sha256"] == science.hexdigest(), "Changed accepted evidence")
    return root, base, data


def member_specs(root, base, expected, scratch):
    with existing.pinned_rows(root / "members.jsonl", expected, scratch=scratch) as rows:
        for record in rows:
            if record["status"] == "accepted":
                path = existing.folder(base, record["locator"]) / "native/rows.root"
                existing.require(record["rows_size"] == path.stat().st_size, "Changed admitted row payload size")
                yield {k: record[k] for k in ("locator", "product_id", "rows_sha256", "dependency_sha256",
                                              "artifact_schema", "rows")} | {
                           "partition_id": record["shard_id"], "size": record["rows_size"]}


def replay(directory, expected, products_root, projector, projector_id, edit, destination, *, witness=False):
    """Run direct replay over pinned whole-source shards in their canonical order."""
    from . import joint_rows_replay_batches as batches

    start = time.monotonic()
    root, base, meta = open_dataset(directory, expected, products_root, destination=destination)
    projector = Path(projector).resolve(strict=True)
    existing.require(file_digest(projector) == existing.stamp(projector_id), "Changed replay executable")
    with atomic_directory(destination) as out:
        table = out / "inputs.tsv"
        paths = []
        with table.open("w") as stream:
            for item in member_specs(root, base, meta["files"]["members.jsonl"], out):
                product = existing.folder(base, item["locator"])
                batches._verify_member(product, item)
                path = batches._ordinary_path(product / "native/rows.root")
                stream.write(f"{item['partition_id']}\t{path}\n")
                paths.append((path, item["rows_sha256"]))
        checked = time.monotonic()
        batches._run_projector(projector, "--input-list", table, root, edit, out / "joint.root", out / "projector.log",
                               witness=out / "events.txt" if witness else None)
        completed = time.monotonic()
        existing.require(all(file_digest(path) == pin for path, pin in paths), "Rows changed during replay")
        batches._check_tools({"projector_sha256": projector_id,
                              "labels_sha256": meta["files"]["labels.txt"], "schema_sha256": meta["files"]["schema.json"]},
                             root, projector)
        table.unlink()
        report = {"dataset_id": meta["dataset_id"], "index_id": meta["index_id"], "coverage": meta["coverage"],
                  "reduction": REDUCTION, "projection": {"edit": edit, "projector_sha256": projector_id},
                  "output_sha256": file_digest(out / "joint.root"), "verification_wall_s": checked - start,
                  "worker_wall_s": completed - checked, "postcheck_wall_s": time.monotonic() - completed}
        if witness:
            report["event_witness_sha256"] = file_digest(out / "events.txt")
        write_json(out / "replay.json", report)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("publish")
    for argument in ("plan", "expected_plan", "generations", "expected_generations", "products_root", "destination"):
        p.add_argument(argument)
    p.add_argument("--approval", type=Path)
    p = sub.add_parser("replay")
    for argument in ("directory", "expected", "products_root", "projector", "projector_id", "edit", "destination"):
        p.add_argument(argument)
    p.add_argument("--witness", action="store_true")
    a = vars(parser.parse_args(argv))
    if a.pop("command") == "publish":
        if a["approval"] is not None:
            a["approval"] = leaf.read(a["approval"])
        print(json.dumps(publish(**a), sort_keys=True))
    else:
        print(json.dumps(replay(**a), sort_keys=True))


if __name__ == "__main__":
    main()
