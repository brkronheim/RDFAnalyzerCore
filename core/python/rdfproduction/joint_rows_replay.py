"""Validate the prospective V+jets boundary and explicitly project its rows."""
import argparse
import json
from pathlib import Path
import subprocess

from rdfplan import load_plan
from rdfplan_boundary import file_sha256, identity, resolve, verify_artifact


def read(path):
    return json.loads(Path(path).read_text())


def check_request(rows, receipt, schema, labels, request_plan, request_evidence):
    evidence = read(request_evidence)
    requested = resolve(load_plan(request_plan), "vjet_joint", evidence)
    digest = requested["dependency_sha256"]
    verified = verify_artifact(rows, read(receipt), digest)
    described = read(schema)
    expected = [lane["label"] for lane in requested["dependencies"]["lanes"]]
    if (identity(described) != evidence["settings"]["bank_schema_sha256"]
            or described["labels"] != expected or Path(labels).read_text().splitlines() != expected):
        raise ValueError("Persisted schema or ordered lane labels changed")
    return verified


def projection_request(verified, projector, edit, slots):
    return {"materialized_artifact": verified,
            "projection": {"edit": edit, "slots": slots, "projector_sha256": file_sha256(projector)}}


def check_projection(target, usage, requested):
    if target.exists() and usage.exists():
        receipt = read(usage)
        if any(receipt.get(key) != value for key, value in requested.items()):
            raise ValueError("Existing projection belongs to a different downstream request")
        if file_sha256(target) != receipt["output_sha256"]:
            raise ValueError("Existing projected ROOT bytes disagree with their reuse receipt")


def project(rows, receipt, schema, labels, request_plan, request_evidence,
            projector, edit, slots, target, usage, *, verified_artifact=None):
    input_paths = (receipt, schema, labels, request_plan, request_evidence)
    input_hashes = tuple(map(file_sha256, input_paths))
    verified = verified_artifact or check_request(rows, receipt, schema, labels, request_plan, request_evidence)
    request = projection_request(verified, projector, edit, slots)
    check_projection(target, usage, request)
    target.parent.mkdir(parents=True, exist_ok=True)
    usage.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_suffix(".tmp.root")
    temporary.unlink(missing_ok=True)
    projector_digest = request["projection"]["projector_sha256"]
    subprocess.run([projector, rows, labels, schema, str(slots), edit, temporary], check=True)
    verify_artifact(rows, verified, verified["dependency_sha256"])
    if (file_sha256(projector) != projector_digest
            or tuple(map(file_sha256, input_paths)) != input_hashes):
        raise ValueError("Projection code or dependency evidence changed during reuse")
    record = {
        "schema": "rdf-joint-row-reuse-v1",
        "persisted_boundary": "vjet-joint-rows",
        "validation": "MATCH",
        "reused": True,
        **request,
        "output_sha256": file_sha256(temporary),
    }
    usage_tmp = usage.with_suffix(".tmp")
    usage_tmp.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
    temporary.replace(target)
    usage_tmp.replace(usage)
    print(f"persisted_boundary=vjet-joint-rows validation=MATCH dependency_sha256={verified['dependency_sha256']}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("rows", "receipt", "schema", "labels", "request-plan", "request-evidence",
                     "projector", "target", "usage"):
        parser.add_argument("--" + argument, type=Path, required=True)
    parser.add_argument("--edit", default="")
    parser.add_argument("--slots", type=int, default=1)
    try:
        project(**vars(parser.parse_args()))
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as failure:
        parser.exit(1, f"persisted_boundary=vjet-joint-rows validation=INVALIDATED: {failure}\n")


if __name__ == "__main__":
    main()
