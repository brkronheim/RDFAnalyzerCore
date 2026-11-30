"""Discover authenticated fit artifacts without interpreting a likelihood."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from hashlib import sha256
import json
from os import fstat
from pathlib import Path

from run_bundle import content_digest, file_digest, write_json

SCHEMA = "rdf-statistical-model-package-v1"
MANIFEST = "model-package.json"


def _path(directory, relative):
    name = Path(relative)
    if name.is_absolute() or not name.parts or ".." in name.parts:
        raise ValueError(f"Expected a package-relative artifact path: {relative}")
    path = (directory / name).resolve(strict=True)
    if directory not in path.parents or not path.is_file():
        raise ValueError(f"Artifact is outside the package or is not a file: {relative}")
    return path


def write_manifest(directory, *, model, artifacts, backends):
    """Index small semantic roles and existing artifacts in a staged directory."""
    directory = Path(directory).resolve(strict=True)
    records = {}
    for role, name in artifacts.items():
        path = _path(directory, name)
        records[role] = {"path": str(name), "sha256": file_digest(path)}
    record = {"schema": SCHEMA, "model": model, "artifacts": records, "backends": backends}
    package_id = content_digest(record)
    write_json(directory / MANIFEST, {**record, "package_id": package_id})
    return package_id


class ModelPackage:
    """Open a manifest by an independently supplied ID and verify files on demand."""

    def __init__(self, directory, expected_id):
        self.directory = Path(directory).resolve(strict=True)
        record = json.loads((self.directory / MANIFEST).read_bytes())
        package_id = record.pop("package_id", None)
        if record.get("schema") != SCHEMA or package_id != expected_id or content_digest(record) != expected_id:
            raise ValueError("Statistical model package differs from its pinned identity")
        self._record = record
        self.package_id = package_id

    def describe(self):
        """Return metadata without opening any result, template bank or contract."""
        return {**json.loads(json.dumps(self._record)), "package_id": self.package_id}

    @contextmanager
    def open(self, role):
        """Yield the same seekable descriptor whose content digest was checked."""
        artifact = self._record["artifacts"][role]
        path = _path(self.directory, artifact["path"])
        with path.open("rb") as stream:
            before = fstat(stream.fileno())
            digest = sha256()
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
            if digest.hexdigest() != artifact["sha256"]:
                raise ValueError(f"Changed statistical artifact {role}: {artifact['path']}")
            stream.seek(0)
            yield stream
            after = fstat(stream.fileno())
            if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (after.st_size, after.st_mtime_ns, after.st_ctime_ns):
                raise ValueError(f"Statistical artifact changed during access: {role}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--expect", required=True, help="Independently pinned package ID")
    parser.add_argument("--verify", action="append", default=[], metavar="ROLE")
    args = parser.parse_args()
    package = ModelPackage(args.directory, args.expect)
    for role in args.verify:
        with package.open(role):
            pass
    print(json.dumps(package.describe(), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
