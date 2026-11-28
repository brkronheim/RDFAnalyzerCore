"""Benchmark local optional transport using the pinned ten-partition DY evidence."""
import argparse
from itertools import combinations
import json
from pathlib import Path
import statistics
import time

from rdfproduction import joint_rows_transport as transport
from rdfproduction.joint_rows_dataset import file_rows, require
from run_bundle import atomic_directory, file_digest, write_json

BASE = "5fff281b71b9b963b32b6e63a40c82b2cdda2d8c8d001c5481fa2a8a57fd3381"
REPAIRS = {
    "one": "7abef0c9b6682f52f89c616f37264a5e3beb8c9545e525aaf4bee9bc3fa46ec2",
    "two": "279438a5766e685a4bb88fd3a38193fc3d507d1a4b1b03b886bbf972a77acae7",
}
REMOTE = {
    "serial-eos/serial.json": "b768b21479dbd792ad60e873ca377a080b03d11d7cc91ea9768496e3d8c4443a",
    "grouped-eos/experiment.json": "16a251f5014e8ca78effc712543936c5e0ad8f16a5e4edf9d70ed12e9bf4d924",
}


def pinned(path, digest):
    require(file_digest(path) == digest, f"Changed experiment receipt: {path}")
    return json.loads(path.read_bytes())


def sizes(manifest):
    return {member["partition_id"]: member["bytes"] for group in manifest["groups"] for member in group["members"]}


def layout_metrics(manifest):
    return {group["sha256"]: group["bytes"] for group in manifest["groups"]}


def measure(function):
    wall, cpu = time.monotonic(), time.process_time()
    result = function()
    return result, {"wall": time.monotonic() - wall, "cpu": time.process_time() - cpu}


def recovery(original, new):
    by_id = {m["partition_id"]: m for g in original["groups"] for m in g["members"]}
    current = {m["partition_id"]: m for g in new["groups"] for m in g["members"]}
    require(list(by_id) == list(current), "Unexpected changed scientific interval membership")
    affected = [m for partition, m in current.items() if by_id[partition] != m]
    logical_bytes = sum(m["bytes"] for m in affected)
    old_objects = layout_metrics(original)
    new_objects = layout_metrics(new)
    rewritten_bytes = sum(size for digest, size in new_objects.items() if digest not in old_objects)
    return {"changed": len(affected), "logical_bytes": logical_bytes, "physical_bytes": rewritten_bytes,
            "objects_retained": len(new_objects.keys() & old_objects.keys()),
            "objects_rewritten": len(new_objects.keys() - old_objects.keys()),
            "amplification": rewritten_bytes / logical_bytes}


def whole_group_half_repair(manifest):
    """Enumerate affected layouts at current sizes, with no assumed change distribution."""
    payload = sizes(manifest)
    physical = {m["partition_id"]: (group["sha256"], group["bytes"])
                for group in manifest["groups"] for m in group["members"]}
    results = []
    for changed in combinations(payload, len(payload) // 2):
        objects = dict(physical[partition] for partition in changed)
        results.append(sum(objects.values()) / sum(payload[partition] for partition in changed))
    return {"min": min(results), "max": max(results), "scenarios": len(results)}


def report(base, destination):
    index = base / "index-v1"
    direct, grouped = (pinned(base / path, digest) for path, digest in REMOTE.items())
    require(direct["index_id"] == grouped["scientific_index_id"] == BASE, "Unmatched remote controls")
    remote_by_size = {trial["files_per_group"]: trial for trial in grouped["trials"]}
    remote_by_size[1] = next(trial for trial in direct["trials"] if trial["members"] == 10)
    results = []
    with atomic_directory(destination) as out:
        for size in (1, 2, 5, 10):
            target = out / f"g{size}"
            first, saved = measure(lambda: transport.pack(index, BASE, base, target, members_per_group=size))
            restored, replay = measure(lambda: transport.extract(index, BASE, target, first["transport_id"],
                                                                 out / f"g{size}-rows"))
            want = [row["rows_sha256"] for row in file_rows(index / "members.jsonl") if row["status"] == "accepted"]
            require([file_digest(path) for path in restored] == want, "Restored rows differ")
            row = {"size": size, "transport_id": first["transport_id"],
                   "objects": len(first["groups"]), "archive_bytes": sum(layout_metrics(first).values()),
                   "pack_seconds": saved, "extract_seconds": replay, "repairs": {},
                   "half_changed_modeled": whole_group_half_repair(first)}
            if size in remote_by_size:
                remote = remote_by_size[size]
                row["prior_serial_eos"] = {
                    "mode": "native" if size == 1 else "stored_zip",
                    "seconds": remote["worker_wall_s"] if size == 1 else remote["total_through_output_s"],
                    "opens_or_downloads": remote["xrd_opens"] if size == 1 else remote["remote_groups"],
                }
            for name, pin in REPAIRS.items():
                replacement = base / f"recapture-qualification/{name}/index"
                new_path = out / f"g{size}-{name}-repair"
                new, repair_time = measure(lambda: transport.pack(replacement, pin, base, new_path,
                                                                  members_per_group=size, reuse=target,
                                                                  reuse_id=first["transport_id"]))
                metrics = recovery(first, new)
                require(metrics["changed"] == (1 if name == "one" else 2), "Repair scope changed")
                # Verify unchanged ZIP object generations are physically linked, not rewritten.
                for unchanged in layout_metrics(first).keys() & layout_metrics(new).keys():
                    name_zip = unchanged + ".zip"
                    require((target / name_zip).samefile(new_path / name_zip), "Unnecessary archive rewrite")
                row["repairs"][name] = {**metrics, "repack_seconds": repair_time}
            results.append(row)
        source_sizes = list(sizes(first).values())
        document = {"index_id": BASE, "network_requests": 0, "accepted_partitions": len(source_sizes),
                    "member_bytes": {"min": min(source_sizes), "max": max(source_sizes),
                                     "mean": statistics.mean(source_sizes),
                                     "population_cv": statistics.pstdev(source_sizes) / statistics.mean(source_sizes)},
                    "remote_receipts": REMOTE, "replacement_indexes": REPAIRS, "layouts": results}
        write_json(out / "metrics.json", document)
    return document


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("corpus", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    print(json.dumps(report(args.corpus, args.destination), sort_keys=True))
