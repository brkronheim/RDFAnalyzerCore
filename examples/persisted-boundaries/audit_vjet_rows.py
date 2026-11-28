"""Adversarial checks for a bound real compact-row product."""
import argparse
from copy import deepcopy
import json
import os
from pathlib import Path
import shutil
import tempfile

from prepare_vjet_rows import checked_capture, lock_upstream
from rdfplan_boundary import file_sha256, resolve
from reuse_vjet_rows import check_projection, check_request, projection_request


def rejected(label, operation):
    try:
        operation()
    except (ValueError, KeyError, OSError) as error:
        return {"case": label, "rejected": True, "reason": str(error)}
    raise AssertionError(f"Expected rejection: {label}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("run", "attestation", "stage", "worker", "projector", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    root, attest = args.run, args.attestation
    plan_path = root / "plan.json"
    evidence_path = attest / "evidence.json"
    evidence = json.loads(evidence_path.read_text())
    schema, labels = attest / "schema.json", attest / "labels.txt"
    receipt, rows = attest / "receipt.json", root / "rows.root"
    validate = lambda path, request=evidence_path, plan=plan_path: check_request(
        path, receipt, schema, labels, plan, request)
    reference = validate(rows)
    checks = []
    with tempfile.TemporaryDirectory(prefix="vjet-boundary-audit-") as temporary:
        tmp = Path(temporary)
        altered = tmp / "rows.root"
        shutil.copy2(rows, altered)
        timestamp = altered.stat()
        with altered.open("r+b") as stream:
            stream.seek(-1, 2)
            byte = stream.read(1)
            stream.seek(-1, 2)
            stream.write(bytes([byte[0] ^ 1]))
        os.utime(altered, ns=(timestamp.st_atime_ns, timestamp.st_mtime_ns))
        checks.append(rejected("same-length row tamper with original mtime",
                               lambda: validate(altered)))

        for name in ("capture.json", "worker.yaml", "meta.root", "plan.json"):
            shutil.copy2(root / name, tmp / name)
        worker = args.worker
        config = json.loads((tmp / "worker.yaml").read_text())
        checks.append(rejected("bless modified rows under existing capture",
                               lambda: checked_capture(tmp, args.stage, worker, config)))

        def changed(label, modify):
            candidate = deepcopy(evidence)
            modify(candidate)
            request = tmp / "request.json"
            request.write_text(json.dumps(candidate))
            checks.append(rejected(label, lambda: validate(rows, request)))

        changed("different source range", lambda e: e["inputs"][0]["ranges"][0].__setitem__(0, 1))
        changed("different input bytes", lambda e: e["inputs"][0].__setitem__("sha256", "a"*64))
        changed("top fit implementation", lambda e: e["components"].__setitem__("vjet_joint_row_worker", "c"*64))
        changed("selected jet settings", lambda e: e["settings"]["settings"].__setitem__(
            "vjet_tight_btag_threshold", "0.8"))
        jec = next(name for name in evidence["resources"] if name.endswith("/jet_jerc.json.gz"))
        changed("different CMS JEC resource", lambda e: e["resources"][jec].update(
            sha256="b"*64, md5="b"*32))

        plan = json.loads(plan_path.read_text())
        key = reference["dependency_sha256"]
        alternate = deepcopy(plan)
        next(rec for rec in alternate["records"] if rec["kind"] == "lane")["label"] = "DifferentRouting"
        changed_plan = tmp / "alternate.json"
        changed_plan.write_text(json.dumps(alternate))
        checks.append(rejected("different physical label/routing contract",
                               lambda: validate(rows, plan=changed_plan)))
        # Header/settings outside the joint-action closure are analysis consumer evidence.
        plan["provenance"]["downstream.histogram"] = "new shape title and style"
        plan["provenance"]["downstream.pdf"] = "different replica reduction prescription"
        if resolve(plan, "vjet_joint", evidence)["dependency_sha256"] != key:
            raise ValueError("Downstream report metadata invalidated the upstream identity")

        fake = tmp / "projection.root"
        fake.write_bytes(b"coherent result for a different edit")
        use = tmp / "reuse.json"
        stored = projection_request(reference, args.projector, "other valid edit", 1)
        use.write_text(json.dumps(dict(stored, output_sha256=file_sha256(fake))))
        requested = projection_request(reference, args.projector, "requested edit", 1)
        checks.append(rejected("coherent output/receipt pair from a different edit",
                               lambda: check_projection(fake, use, requested)))

        stage = tmp / "minimal-stage"
        bundle = stage / "resources" / "bundle"
        bundle.mkdir(parents=True)
        cut_file = bundle / "cut.txt"
        cut_file.write_text("jet_pt 30\n")
        lookup = {"fileList": str(root / "rows.root"), "floatConfig": "cut.txt"}
        first = lock_upstream(stage, Path("/usr/bin/true"), lookup, {"LANG": "C"})
        cut_file.write_text("jet_pt 90\n")
        second = lock_upstream(stage, Path("/usr/bin/true"), lookup, {"LANG": "C"})
        if first == second:
            raise ValueError("CWD-relative active configuration was omitted")

    args.output.write_text(json.dumps({"verified_boundary": reference, "rejections": checks,
                                       "downstream_header_reused": True,
                                       "relative_file_change_detected": True}, indent=2) + "\n")


if __name__ == "__main__":
    main()

