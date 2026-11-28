"""Pack and verify optional stored ZIP transport for a published Boundary D dataset."""
from __future__ import annotations

import argparse
import errno
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import zipfile

from run_bundle import atomic_directory, content_digest, write_json
from . import joint_rows_dataset as dataset

SCHEMA = "rdf-vjet-joint-rows-transport-v1"
MANIFEST = "transport.json"
BLOCK = 1024 * 1024


def _ordinary(path):
    dataset.require(path.resolve() == path and path.is_file(), f"Expected ordinary file: {path}")
    return path


def _scientific_members(index, index_id, root, destination):
    directory, base, pinned = dataset.open_dataset(index, index_id, root, destination=destination)
    checksum = hashlib.sha256()
    with (directory / "members.jsonl").open("rb") as stream:
        for raw in stream:
            checksum.update(raw)
            row = json.loads(raw)
            if row["status"] == "accepted":
                member = {
                    "partition_id": dataset.stamp(row["partition"][0]),
                    "product_id": dataset.stamp(row["product_id"]),
                    "sha256": dataset.stamp(row["rows_sha256"]),
                }
                yield member, dataset.folder(base, row["locator"]) / "native/rows.root"
    dataset.require(checksum.hexdigest() == pinned["files"]["members.jsonl"], "Index changed while reading members")


def _member_name(member):
    return member["partition_id"] + ".root"


def _object_name(group):
    return group["sha256"] + ".zip"


def _positive_int(value, label):
    dataset.require(type(value) is int and value > 0, f"Invalid {label}")
    return value


def _copy_and_digest(src, dst=None):
    checksum = hashlib.sha256()
    size = 0
    for block in iter(lambda: src.read(BLOCK), b""):
        checksum.update(block)
        size += len(block)
        if dst is not None:
            dst.write(block)
    return size, checksum.hexdigest()


def _pack(path, batch):
    with zipfile.ZipFile(path, "x") as archive:
        for member, source in batch:
            entry = zipfile.ZipInfo(_member_name(member))
            entry.compress_type = zipfile.ZIP_STORED
            entry.create_system = 3
            entry.external_attr = (stat.S_IFREG | 0o600) << 16
            entry.file_size = member["bytes"]
            with archive.open(entry, "w") as output, _ordinary(source).open("rb") as rows:
                dataset.require(_copy_and_digest(rows, output) == (member["bytes"], member["sha256"]),
                                f"Changed row bytes: {member['partition_id']}")
    with path.open("rb") as stream:
        return _copy_and_digest(stream)


def _extract(path, group, destination=None):
    # Use one open descriptor for both the outer checksum and entry reads.
    with _ordinary(path).open("rb") as stream:
        dataset.require(_copy_and_digest(stream) == (group["bytes"], group["sha256"]),
                        f"Transport object bytes changed: {path.name}")
        stream.seek(0)
        with zipfile.ZipFile(stream) as archive:
            entries = archive.infolist()
            dataset.require(len(entries) == len(group["members"]), "Wrong transport object member count")
            for info, member in zip(entries, group["members"]):
                name = _member_name(member)
                dataset.require(info.filename == name and info.compress_type == zipfile.ZIP_STORED
                                and info.file_size == info.compress_size == member["bytes"]
                                and not info.flag_bits & 1 and stat.S_ISREG(info.external_attr >> 16),
                                f"Wrong transport entry name, order, type or size: {name}")
                with archive.open(info) as rows:
                    if destination is None:
                        measured = _copy_and_digest(rows)
                    else:
                        # Use only a file name derived from the pinned scientific membership.
                        with (destination / name).open("xb") as output:
                            measured = _copy_and_digest(rows, output)
                dataset.require(measured == (member["bytes"], member["sha256"]), f"Changed row bytes: {name}")


def _read_transport(directory, expected):
    root = Path(directory).resolve(strict=True)
    manifest = json.loads(_ordinary(root / MANIFEST).read_bytes())
    separate_id = manifest.pop("transport_id")
    dataset.require(separate_id == dataset.stamp(expected) == content_digest(manifest),
                    "Transport manifest differs from its external pin")
    dataset.require(set(manifest) == {"schema", "index_id", "members_per_group", "groups"}
                    and manifest["schema"] == SCHEMA, "Unsupported transport manifest")
    dataset.stamp(manifest["index_id"])
    limit = _positive_int(manifest["members_per_group"], "group size")
    groups = manifest["groups"]
    dataset.require(isinstance(groups, list) and groups, "Empty transport manifest")
    partitions, objects = set(), set()
    for position, group in enumerate(groups):
        dataset.require(set(group) == {"bytes", "sha256", "members"}, "Wrong transport object fields")
        _positive_int(group["bytes"], "object size")
        object_digest = dataset.stamp(group["sha256"])
        dataset.require(object_digest not in objects, "Duplicate transport object")
        objects.add(object_digest)
        members = group["members"]
        dataset.require(isinstance(members, list) and 0 < len(members) <= limit
                        and (len(members) == limit or position == len(groups) - 1),
                        "Wrong transport layout")
        for member in members:
            dataset.require(set(member) == {"bytes", "partition_id", "product_id", "sha256"},
                            "Wrong transport member fields")
            _positive_int(member["bytes"], "member size")
            partition = dataset.stamp(member["partition_id"])
            dataset.stamp(member["product_id"])
            dataset.stamp(member["sha256"])
            dataset.require(partition not in partitions, "Duplicate transport member")
            partitions.add(partition)
    return root, manifest


def _archive_key(members):
    # Archives carry row bytes and entry names. Product identity is in the manifest.
    return tuple((m["partition_id"], m["sha256"], m["bytes"]) for m in members)


def _require_disjoint(left, right):
    dataset.require(not left.is_relative_to(right) and not right.is_relative_to(left),
                    "Transport destination overlaps its input")


def pack(index, index_id, products_root, destination, *, members_per_group, reuse=None, reuse_id=None):
    """Publish a portable transport generation with deterministic archives of per-partition rows."""
    limit = _positive_int(members_per_group, "group size")
    target = Path(destination).resolve()
    dataset.require((reuse is None) == (reuse_id is None), "Group reuse needs a separate transport pin")
    previous = {}
    if reuse is not None:
        old_root, old = _read_transport(reuse, reuse_id)
        _require_disjoint(target, old_root)
        previous = {_archive_key(group["members"]): group for group in old["groups"]}

    with atomic_directory(target) as staging:
        groups = []
        batch = []

        def publish_group():
            members = [member for member, _ in batch]
            old_group = previous.get(_archive_key(members))
            if old_group is not None:
                original = old_root / _object_name(old_group)
                replica = staging / _object_name(old_group)
                # Link and verify the exact inode that will actually be published.
                _ordinary(original)
                try:
                    os.link(original, replica)
                except OSError as error:
                    if error.errno != errno.EXDEV:
                        raise
                    shutil.copyfile(original, replica)
                _extract(replica, old_group)
                groups.append({**old_group, "members": members})
            else:
                scratch = staging / "creating.zip"
                size, checksum = _pack(scratch, batch)
                group = {"bytes": size, "sha256": checksum, "members": members}
                scratch.rename(staging / _object_name(group))
                groups.append(group)
            batch.clear()

        for member, source in _scientific_members(index, index_id, products_root, target):
            member["bytes"] = _positive_int(_ordinary(source).stat().st_size, "member size")
            batch.append((member, source))
            if len(batch) == limit:
                publish_group()
        if batch:
            publish_group()
        manifest = {"schema": SCHEMA, "index_id": index_id, "members_per_group": limit, "groups": groups}
        manifest["transport_id"] = content_digest(manifest)
        write_json(staging / MANIFEST, manifest)
    return manifest


def extract(index, index_id, transport, transport_id, destination):
    """Extract verified row TTrees for one independently pinned scientific dataset."""
    root, manifest = _read_transport(transport, transport_id)
    dataset.require(manifest["index_id"] == index_id, "Transport belongs to a different scientific generation")
    target = Path(destination).resolve()
    _require_disjoint(target, root)
    # The index loader validates locator syntax against this directory but does not require
    # scientific product directories. Only the pinned index and transport are read here.
    scientific = _scientific_members(index, index_id, root, target)
    for group in manifest["groups"]:
        for member in group["members"]:
            declared = next(scientific, None)
            dataset.require(declared is not None and declared[0] == {k: v for k, v in member.items() if k != "bytes"},
                            "Transport member differs from the pinned scientific index")
    dataset.require(next(scientific, None) is None, "Transport is missing accepted scientific members")

    with atomic_directory(target) as staging:
        for group in manifest["groups"]:
            _extract(root / _object_name(group), group, staging)
    return [target / _member_name(member) for group in manifest["groups"] for member in group["members"]]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("pack")
    restore = commands.add_parser("extract")
    for command in (create, restore):
        command.add_argument("index", type=Path)
        command.add_argument("destination", type=Path)
        command.add_argument("--index-id", required=True)
    create.add_argument("--products-root", type=Path, required=True)
    create.add_argument("--members-per-group", type=int, default=5)
    create.add_argument("--reuse", type=Path)
    create.add_argument("--reuse-id")
    restore.add_argument("--transport", type=Path, required=True)
    restore.add_argument("--transport-id", required=True)
    args = parser.parse_args()
    try:
        if args.command == "pack":
            manifest = pack(args.index, args.index_id, args.products_root, args.destination,
                            members_per_group=args.members_per_group, reuse=args.reuse, reuse_id=args.reuse_id)
            print(manifest["transport_id"])
        else:
            for path in extract(args.index, args.index_id, args.transport, args.transport_id, args.destination):
                print(path)
    except (ValueError, KeyError, OSError, zipfile.BadZipFile) as error:
        parser.exit(1, f"{parser.prog}: {error}\n")


if __name__ == "__main__":
    main()
