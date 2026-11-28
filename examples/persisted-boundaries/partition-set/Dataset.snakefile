"""Capture dispatched D roots, publish their accepted generations, and replay."""
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(workflow.basedir).resolve().parents[2] / "core/python"))
from rdfproduction import joint_rows, joint_rows_dataset as dataset, joint_rows_shared
from run_bundle import BundleError, content_digest, file_digest, write_json

LEDGER = Path(config["ledger"]).resolve(strict=True)
PLAN_PIN = dataset.stamp(config["plan_id"])
REQUESTS = Path(config["requests"]).resolve(strict=True)
REQUEST_PIN = dataset.stamp(config["requests_sha256"])
ROOT = Path(config["products_root"]).resolve(strict=True)
PROJECTOR = Path(config["projector"]).resolve(strict=True)
PROJECTOR_PIN = dataset.stamp(config["projector_sha256"])
EDIT = config.get("edit", "")
# Use a fresh publication path for each accepted generation set. Existing
# captures and published indexes remain addressable.
INDEX = str(Path(config["index"]).resolve())
RESULT = str(Path(config["projection"]).resolve())
DISPATCH = Path(config["dispatch"]).resolve(strict=True) if config.get("dispatch") else None
APPROVAL = Path(config["approval"]).resolve(strict=True) if config.get("approval") else None

if dataset.request_set_digest(REQUESTS) != REQUEST_PIN:
    raise ValueError("Current request table differs from its external pin")
attempts = {}
if DISPATCH:
    current = {row["partition_id"]: row for row in dataset.file_rows(REQUESTS)}
    for row in dataset.file_rows(DISPATCH):
        attempt = dataset.stamp(row["attempt_id"])
        request = current.pop(row["partition_id"])
        if attempt in attempts:
            raise ValueError("Duplicate dispatched attempt")
        attempts[attempt] = dict(request, attempt_id=attempt)

PATTERN = str(ROOT / "captures" / "{attempt}")
SHARED_CAPTURE = config.get("shared_capture", False)
targets = [(PATTERN.format(attempt=attempt), selected) for attempt, selected in attempts.items()]
if SHARED_CAPTURE:
    pending = [{"request": selected["request"], "request_id": selected["request_id"], "destination": directory}
               for directory, selected in targets if not Path(directory).exists()]
    groups = {content_digest(group): group for group in joint_rows_shared.plan_groups(pending)}
else:
    groups = {}
GROUP_LOG = str(ROOT / "capture-receipts" / "{batch}.json")
CAPTURES = [GROUP_LOG.format(batch=group) for group in groups] if SHARED_CAPTURE else [
    directory for directory, _ in targets]

EVIDENCE = [str(REQUESTS)] + [str(p) for p in (DISPATCH, APPROVAL) if p]


rule all:
    input: RESULT


rule capture_dispatched_root:
    input: lambda wc: attempts[wc.attempt]["request"]
    output: protected(directory(PATTERN))
    wildcard_constraints: attempt="[0-9a-f]{64}"
    run:
        selected = attempts[wildcards.attempt]
        joint_rows.capture(input[0], output[0], expected_request=selected["request_id"])


rule capture_dispatched_group:
    input: lambda wc: [item["request"] for item in groups[wc.batch]["items"]]
    output: protected(GROUP_LOG)
    wildcard_constraints: batch="[0-9a-f]{64}"
    run:
        # Snakemake owns the job receipt. The controller owns separately
        # validated scientific products and retries. Never delete siblings
        # because one leaf or the whole loop failed.
        receipt = joint_rows_shared.run_group(groups[wildcards.batch])
        write_json(output[0], receipt)


rule publish_accepted_dataset:
    input:
        evidence=EVIDENCE,
        captures=CAPTURES,
    output: protected(directory(INDEX))
    localrule: True
    run:
        with TemporaryDirectory(dir=Path(output[0]).parent) as temp:
            candidates = Path(temp) / "candidates.jsonl"
            with candidates.open("wb") as rows:
                for directory, selected in targets:
                    if SHARED_CAPTURE and not Path(directory).exists():
                        continue
                    try:
                        manifest = joint_rows.verify(directory)
                    except (ValueError, KeyError, OSError, BundleError) as error:
                        if not SHARED_CAPTURE:
                            raise
                        print(f"Unverified partition {selected['partition_id']}: {error}")
                        continue
                    rows.write(dataset.encoded(dict(selected, product=directory, product_id=manifest["product_id"])))
            if candidates.stat().st_size:
                dataset.admit(LEDGER, PLAN_PIN, candidates, file_digest(candidates))
        dataset.publish(LEDGER, PLAN_PIN, REQUESTS, REQUEST_PIN, ROOT, output[0],
                        approval=joint_rows.read(APPROVAL) if APPROVAL else None)


rule terminal_projection:
    input:
        index=INDEX,
        projector=str(PROJECTOR),
    output: protected(directory(RESULT))
    run:
        published = joint_rows.read(Path(input.index) / "index.json")
        dataset.replay(input.index, published["index_id"], ROOT, input.projector, EDIT, output[0],
                       expected_projector=PROJECTOR_PIN)
