"""Seal, verify and relocate a bounded campaign. Uses only the Python standard library."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import zipfile

import run_bundle

from run_bundle import atomic_directory, content_digest, file_digest, write_json

SCHEMA = "rdf-campaign-closure-v1"
SECTIONS = {"sources", "environment", "dataset", "physics_resources", "workflow",
            "coverage", "normalization", "fit_inputs"}
HEX = re.compile(r"[0-9a-f]{64}")


def relative(value):
    if not isinstance(value, str) or not value or "\\" in value or "\0" in value:
        raise ValueError(f"Expected portable campaign member: {value!r}")
    path = PurePosixPath(value)
    if path.is_absolute() or ".." in path.parts or path.as_posix() != value or value == ".":
        raise ValueError(f"Invalid campaign member: {value!r}")
    return value


def _validate(doc):
    if doc.get("schema") != SCHEMA:
        raise ValueError("Expected an rdf-campaign-closure-v1 manifest")
    ident = doc.get("campaign_id")
    if content_digest({k: v for k, v in doc.items() if k != "campaign_id"}) != ident:
        raise ValueError("Resolved release description differs from campaign_id")
    files = doc["files"]
    if not isinstance(files, dict) or not files:
        raise ValueError("Campaign has no archived members")
    for name, entry in files.items():
        relative(name)
        if (not isinstance(entry, dict) or not HEX.fullmatch(str(entry.get("sha256", "")))
                or type(entry.get("bytes")) is not int or entry["bytes"] < 0
                or type(entry.get("executable")) is not bool):
            raise ValueError(f"Invalid archived file declaration: {name}")
        if any(str(parent) in files for parent in PurePosixPath(name).parents):
            raise ValueError(f"File/directory collision: {name}")
    release = doc["release"]
    if not release.get("name") or not release.get("boundary"):
        raise ValueError("A release requires a name and scientific boundary")
    for section in sorted(SECTIONS):
        records = release["evidence"].get(section)
        if not isinstance(records, list) or not records:
            raise ValueError(f"Missing release evidence: {section}")
        for name in records:
            if relative(name) not in files:
                raise ValueError(f"Missing {section} evidence member: {name}")
    for dep in release["external_requirements"]:
        if dep.get("class") not in {"immutable-external", "host-requirement", "unresolved"} or not dep.get("name"):
            raise ValueError("Invalid external dependency classification")
        if relative(dep["evidence"]) not in files:
            raise ValueError(f"Missing external dependency evidence: {dep['name']}")
    entry = relative(release["restore_driver"])
    if entry not in files:
        raise ValueError(f"Missing restore driver: {entry}")
    return doc


def _object(root, digest):
    return root / "objects" / digest[:2] / digest


def _write_bootstrap(target):
    """A relocated release can verify and materialize itself using system Python."""
    with zipfile.ZipFile(target, "w") as archive:
        files = {"__main__.py": b"from campaign_closure import main\nmain()\n",
                 "campaign_closure.py": __loader__.get_data(__file__),
                 "run_bundle.py": run_bundle.__loader__.get_data(run_bundle.__file__)}
        for name, data in files.items():
            archive.writestr(zipfile.ZipInfo(name), data, compress_type=zipfile.ZIP_DEFLATED)
    return file_digest(target)


def seal(tree, description, destination):
    tree, destination = Path(tree).resolve(), Path(destination).resolve()
    if tree == destination or tree in destination.parents:
        raise ValueError("Publish the campaign outside the staged input tree")
    with atomic_directory(destination) as temp:
        inventory = {}
        for source in sorted(tree.rglob("*")):
            mode = source.lstat().st_mode
            name = relative(source.relative_to(tree).as_posix())
            if stat.S_ISDIR(mode):
                continue
            if not stat.S_ISREG(mode):
                raise ValueError(f"Stage actual regular bytes for {name}")
            digest = file_digest(source)
            obj = _object(temp, digest)
            if not obj.exists():
                obj.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, obj)
                if file_digest(obj) != digest:
                    raise ValueError(f"Source changed during publication: {name}")
            inventory[name] = dict(sha256=digest, bytes=obj.stat().st_size, executable=bool(mode & 0o111))
        doc = dict(schema=SCHEMA, release=description, files=inventory,
                   bootstrap_sha256=_write_bootstrap(temp / "campaign.pyz"))
        doc["campaign_id"] = content_digest(doc)
        _validate(doc)
        write_json(temp / "manifest.json", doc)
    return doc


def verify(directory, expected=None):
    directory = Path(directory).resolve()
    doc = _validate(json.loads((directory / "manifest.json").read_text()))
    bootstrap = directory / "campaign.pyz"
    if not bootstrap.is_file() or bootstrap.resolve() != bootstrap or file_digest(bootstrap) != doc.get("bootstrap_sha256"):
        raise ValueError("Missing or changed campaign.pyz bootstrap")
    if expected is not None and expected != doc["campaign_id"]:
        raise ValueError("Release does not match the expected campaign ID")
    checked = {}
    for name, entry in doc["files"].items():
        digest = entry["sha256"]
        obj = _object(directory, digest)
        if digest not in checked:
            if obj.resolve() != obj or not obj.is_file():
                raise ValueError(f"Missing archived member {name} ({digest})")
            if file_digest(obj) != digest:
                raise ValueError(f"Changed archived member {name} ({digest})")
            checked[digest] = obj.stat().st_size
        if checked[digest] != entry["bytes"]:
            raise ValueError(f"Incorrect archived size for {name}")
    return doc


def restore(directory, destination, *, expected=None, run=None, rebuild=False):
    directory, destination = Path(directory).resolve(), Path(destination).resolve()
    if directory == destination or directory in destination.parents:
        raise ValueError("Materialize outside the sealed campaign")
    if rebuild and run is None:
        raise ValueError("A rebuild requires --run with a new work directory")
    doc = verify(directory, expected)
    release = doc["release"]
    if run is not None and any(d["class"] == "unresolved" for d in release["external_requirements"]):
        raise ValueError("Execution requested with an unresolved required dependency")
    with atomic_directory(destination) as temp:
        for name, entry in doc["files"].items():
            target = temp / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(_object(directory, entry["sha256"]), target)
            if file_digest(target) != entry["sha256"]:
                raise ValueError(f"Restored bytes differ for {name}")
            target.chmod(0o755 if entry["executable"] else 0o644)
    if run is not None:
        output = Path(run).resolve()
        if output == destination or destination in output.parents or output == directory or directory in output.parents:
            raise ValueError("Use a fresh work directory outside the materialized and sealed campaign")
        output.mkdir(parents=True, exist_ok=False)
        # Running a publisher's program is explicit. A digest is not a signature.
        with tempfile.TemporaryDirectory() as home:
            subprocess.run([sys.executable, "-I", str(destination / release["restore_driver"]),
                            str(destination), str(output), *(["--rebuild"] if rebuild else [])], check=True, cwd=output,
                           env={"HOME": home, "PATH": "/usr/bin:/bin", "LANG": "C",
                                "RDF_CAMPAIGN_ID": doc["campaign_id"]})
    return doc


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="op", required=True)
    pack = subs.add_parser("seal")
    pack.add_argument("tree", type=Path)
    pack.add_argument("description", type=Path)
    pack.add_argument("destination", type=Path)
    for mode in ("verify", "restore"):
        p = subs.add_parser(mode)
        p.add_argument("campaign", type=Path)
        p.add_argument("--expect", help="Previously obtained release ID")
        if mode == "restore":
            p.add_argument("destination", type=Path)
            p.add_argument("--rebuild", action="store_true", help="Ask the release driver to rebuild from source")
            p.add_argument("--run", type=Path, metavar="NEW_WORK_DIR",
                           help="Execute the verified publisher's restore driver; requires a trusted release")
    a = parser.parse_args(argv)
    try:
        if a.op == "seal":
            d = seal(a.tree, json.loads(a.description.read_text()), a.destination)
        elif a.op == "verify":
            d = verify(a.campaign, a.expect)
        else:
            d = restore(a.campaign, a.destination, expected=a.expect, run=a.run, rebuild=a.rebuild)
    except (KeyError, ValueError, OSError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f"campaign {a.op}: {exc}\n")
    print(f"{a.op} completed for {d['campaign_id']} ({len(d['files'])} file references)")


if __name__ == "__main__":
    main()
