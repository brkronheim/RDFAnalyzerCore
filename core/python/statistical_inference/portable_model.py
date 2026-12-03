"""Verify portable model packages and explicitly run trusted native-model recipes."""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
from time import monotonic

from run_bundle import content_digest, file_digest, write_json
from .model_package import MANIFEST, _path

SCHEMA = "rdf-portable-statistical-model-v2"
_LEVELS = {"inspection", "referenced", "self-contained"}
_SHA256 = re.compile(r"[0-9a-f]{64}")
_SLOT = re.compile(r"\{(resolution|output|package|artifact:([A-Za-z0-9_.-]+))\}")


def _science_id(record):
    identities = {}
    for role in record["scientific_roles"]:
        artifact = record["artifacts"][role]
        identities[role] = artifact["sha256"]
    return content_digest({"schema": SCHEMA,
                           "artifacts": identities,
                           "model_configuration": record["model_configuration"]})


def _check_record(record):
    if record["level"] not in _LEVELS:
        raise ValueError("Unknown model package portability level")
    artifacts = record["artifacts"]
    for role, artifact in artifacts.items():
        if not re.fullmatch(r"[A-Za-z0-9_.-]+", role):
            raise ValueError(f"Invalid model artifact role: {role}")
        if not _SHA256.fullmatch(artifact["sha256"]) or type(artifact["size"]) is not int or artifact["size"] < 0:
            raise ValueError(f"Invalid digest or size for {role}")
        if "path" not in artifact and not (artifact.get("schema") and artifact.get("needed_for")):
            raise ValueError(f"External artifact {role} requires schema and purpose")
        if "path" in artifact:
            relative = Path(artifact["path"])
            if relative.is_absolute() or not relative.parts or ".." in relative.parts:
                raise ValueError(f"Artifact {role} needs a package-relative path")
    science = record["scientific_roles"]
    if not science or len(set(science)) != len(science) or not set(science) <= set(artifacts):
        raise ValueError("Invalid scientific roles")
    entrypoints = record["entrypoints"]
    if record["level"] == "inspection" and entrypoints:
        raise ValueError("Inspection package cannot advertise execution")
    if record["level"] != "inspection" and not entrypoints:
        raise ValueError("Executable package has no entrypoint")
    for name, entry in entrypoints.items():
        flag = entry.get("parameters_flag")
        if flag is not None and not re.fullmatch(r"--[a-z][a-z0-9-]*", flag):
            raise ValueError(f"Invalid parameter option on entrypoint {name}")
        required = set(entry["requires"])
        script = entry["script"]
        if not required <= set(artifacts) or script not in artifacts or "path" not in artifacts[script]:
            raise ValueError(f"Invalid artifact requirements for entrypoint {name}")
        if record["level"] == "self-contained" and any("path" not in artifacts[r] for r in required):
            raise ValueError(f"Entrypoint {name} requires external artifacts")
        for arg in entry.get("args", []):
            match = _SLOT.fullmatch(arg)
            if match and match[2] and match[2] not in required | {script}:
                raise ValueError(f"Undeclared argument artifact in entrypoint {name}: {arg}")
            if not match and ("{" in arg or "}" in arg):
                raise ValueError(f"Unknown entrypoint placeholder: {arg}")


def write_manifest(directory, *, model, level, artifacts, scientific_roles, backends,
                   entrypoints, external=None, metadata=None, model_configuration=None):
    """Index a staged directory, with external identities supplied by the model owner."""
    root = Path(directory).resolve(strict=True)
    records = {}
    for role, relative in artifacts.items():
        path = _path(root, relative)
        records[role] = {"path": str(relative), "sha256": file_digest(path),
                         "size": path.stat().st_size}
    for role, item in (external or {}).items():
        if role in records or "path" in item:
            raise ValueError(f"External role overlaps or declares a package path: {role}")
        records[role] = dict(item)
    record = {"schema": SCHEMA, "model": model, "level": level, "artifacts": records,
              "scientific_roles": sorted(scientific_roles), "backends": backends,
              "entrypoints": entrypoints, "metadata": metadata or {},
              "model_configuration": model_configuration or {}}
    _check_record(record)
    record["science_id"] = _science_id(record)
    package_id = content_digest(record)
    write_json(root / MANIFEST, {**record, "package_id": package_id})
    return package_id


def _snapshot(path):
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


class PortableModel:
    def __init__(self, directory, expected_id):
        self.directory = Path(directory).resolve(strict=True)
        record = json.loads((self.directory / MANIFEST).read_bytes())
        identity = record.pop("package_id", None)
        if record.get("schema") != SCHEMA or identity != expected_id or content_digest(record) != expected_id:
            raise ValueError("Portable model differs from its independently pinned package identity")
        _check_record(record)
        if record["science_id"] != _science_id(record):
            raise ValueError("Invalid scientific model identity")
        self.package_id = identity
        self.science_id = record["science_id"]
        self._record = record

    def describe(self):
        return {**json.loads(json.dumps(self._record)), "package_id": self.package_id}

    def _verify(self, roles, external):
        artifacts = self._record["artifacts"]
        resolved = {}
        for role in sorted(artifacts if roles is None else set(roles)):
            artifact = artifacts[role]
            expected = artifact["sha256"]
            hint = artifact.get("hint", "")
            try:
                if "path" in artifact:
                    path = _path(self.directory, artifact["path"])
                else:
                    filename = (external or {}).get(role)
                    if filename is None:
                        raise FileNotFoundError(hint)
                    path = Path(filename).resolve(strict=True)
                before = _snapshot(path)
                if not path.is_file() or before[2] != artifact["size"] or file_digest(path) != expected:
                    raise ValueError(f"Changed artifact {role}. Expected SHA-256 {expected} and {artifact['size']} bytes")
                if _snapshot(path) != before:
                    raise ValueError(f"Artifact changed while it was checked: {role}")
            except FileNotFoundError as error:
                raise ValueError(f"Missing artifact {role}. Expected SHA-256 {expected}. {hint}") from error
            resolved[role] = (path, before)
        return resolved

    def verify(self, roles=None, *, external=None):
        """Verify selected artifacts using explicit role-to-local-path resolutions."""
        return {role: path for role, (path, _) in self._verify(roles, external).items()}

    def _preservation_snapshot(self):
        paths = [self.directory / MANIFEST]
        paths.extend(_path(self.directory, item["path"])
                     for item in self._record["artifacts"].values() if "path" in item)
        return ({path: _snapshot(path) for path in paths},
                sorted(str(p.relative_to(self.directory)) for p in self.directory.rglob("*")))

    def run(self, name, output, *, python, external=None, parameters=None):
        """Authenticate an explicit recipe and record a separate execution receipt."""
        entry = self._record["entrypoints"][name]
        script = entry["script"]
        if parameters is not None:
            if not entry.get("parameters_flag"):
                raise ValueError(f"Entrypoint {name} does not accept parameter points")
            if not isinstance(parameters, dict) or any(
                    not isinstance(key, str) or type(value) not in (int, float) or not math.isfinite(value)
                    for key, value in parameters.items()):
                raise ValueError("Parameter point requires finite numeric values by name")
        output = Path(output).resolve()
        if output == self.directory or self.directory in output.parents:
            raise ValueError("Reproduction output must be outside the package")
        verified = self._verify([script, *entry["requires"]], external)
        resolved = {role: path for role, (path, _) in verified.items()}
        output.mkdir(parents=True, exist_ok=False)
        resolution = output / "resolved-artifacts.json"
        write_json(resolution, {role: str(path) for role, path in resolved.items()})
        values = {"resolution": resolution, "package": self.directory, "output": output}
        interpreter = Path(os.path.abspath(python))
        if not interpreter.is_file():
            raise ValueError(f"Missing Python interpreter: {interpreter}")
        argv = [str(interpreter), "-B", str(resolved[script])]
        for arg in entry.get("args", []):
            match = _SLOT.fullmatch(arg)
            if match:
                path = resolved[match[2]] if match[2] else values[match[1]]
                argv.append(str(path))
            else:
                argv.append(arg)
        if parameters is not None:
            point = output / "parameter-point.json"
            write_json(point, parameters)
            argv.extend([entry["parameters_flag"], str(point)])
        for role, (path, checked) in verified.items():
            if _snapshot(path) != checked:
                raise ValueError(f"Verified input changed before execution: {role}")
        preservation = self._preservation_snapshot()
        started = monotonic()
        with (output / "execution.log").open("wb") as log:
            result = subprocess.run(argv, cwd=output, stdout=log, stderr=subprocess.STDOUT, check=False)
        elapsed = monotonic() - started
        changed = [role for role, (path, checked) in verified.items()
                   if not path.exists() or _snapshot(path) != checked]
        try:
            package_changed = self._preservation_snapshot() != preservation
        except (OSError, ValueError):
            package_changed = True
        files = {}
        for path in sorted(output.rglob("*")):
            if path.is_file() and not path.is_symlink() and path != resolution:
                files[path.relative_to(output).as_posix()] = file_digest(path)
        receipt = {"schema": "rdf-model-reproduction-v1", "package_id": self.package_id,
                   "science_id": self.science_id, "entrypoint": name,
                   "declared_backends": self._record["backends"], "argv": argv,
                   "verified_inputs": {role: {"path": str(path), "sha256": self._record["artifacts"][role]["sha256"]}
                                       for role, path in resolved.items()},
                   "exit_code": result.returncode, "elapsed_s": elapsed,
                   "parameters": parameters, "changed_inputs": changed,
                   "package_changed": package_changed, "outputs": files}
        write_json(output / "reproduction-receipt.json", receipt)
        if changed or package_changed:
            raise ValueError(f"Inputs or package inventory changed during reproduction: {changed}")
        if result.returncode:
            raise RuntimeError(f"Model recipe exited with {result.returncode}. See {output / 'execution.log'}")
        return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("inspect", "verify", "run"))
    parser.add_argument("directory", type=Path)
    parser.add_argument("--expect", required=True)
    parser.add_argument("--external", type=Path, help="JSON mapping of external roles to local paths")
    parser.add_argument("--role", action="append", help="Limit verification to this role")
    parser.add_argument("--entrypoint")
    parser.add_argument("--parameters", type=Path, help="Optional JSON parameter point accepted by the recipe")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--python", default=sys.executable)
    args = parser.parse_args()
    package = PortableModel(args.directory, args.expect)
    external = json.loads(args.external.read_bytes()) if args.external else None
    if args.action == "inspect":
        result = package.describe()
    elif args.action == "verify":
        result = {role: str(path) for role, path in package.verify(args.role, external=external).items()}
    else:
        if not args.entrypoint or not args.output:
            parser.error("run requires --entrypoint and --output and executes trusted model code")
        parameters = json.loads(args.parameters.read_bytes()) if args.parameters else None
        result = package.run(args.entrypoint, args.output, python=args.python,
                             external=external, parameters=parameters)
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
