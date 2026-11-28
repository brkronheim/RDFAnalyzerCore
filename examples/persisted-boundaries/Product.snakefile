"""Local scientific DAG for a prepared, immutable V+jets joint-row product."""
from pathlib import Path

from rdfplan_boundary import identity
from rdfproduction.joint_rows import read, request_dependencies, verify
from run_bundle import file_digest

REQUEST = Path(config["request"]).resolve()
PROJECTOR = Path(config["projector"]).resolve()
EDIT = config.get("edit", "")
SLOTS = int(config.get("slots", 1))
NATIVE_SLOTS = int(read(read(REQUEST)["template"]).get("threads", 1))
SCOPE = request_dependencies(REQUEST)
REQUEST_ID = identity(SCOPE)
BASE = identity({"request": SCOPE, "generation": config.get("force_generation", "")})


def next_generation(parent, stem, validate):
    # Keep prior evidence. Mutation or a stale receipt causes a fresh immutable
    # sibling rather than overwriting the old artifact in place.
    attempt = 0
    while True:
        path = Path(parent) / (stem if not attempt else f"{stem}.{attempt}")
        if not path.exists():
            return path, None
        try:
            return path, validate(path)
        except (OSError, KeyError, ValueError) as failure:
            print(f"persisted_boundary=vjet-joint-rows validation=INVALIDATED path={path} reason={failure}")
            attempt += 1


def validate_capture(path):
    product = verify(path)
    emitted = {"scope": read(path / "attestation/prepared.json"),
               "lock": read(path / "native/capture.json")["lock"]}
    if emitted != SCOPE:
        raise ValueError("Product was captured for a different prepared request")
    return product


PRODUCT, EXISTING = next_generation("captures", BASE, validate_capture)
if EXISTING is not None:
    print(f"persisted_boundary=vjet-joint-rows validation=MATCH reused=true product={EXISTING['product_id']}")
PROJECTOR_ID = file_digest(PROJECTOR)
PROJECT_KEY = identity({"capture": str(PRODUCT), "edit": EDIT, "slots": SLOTS,
                        "projector": PROJECTOR_ID})


def validate_projection(path):
    provenance = read(path / "replay.json")
    if (EXISTING is None or EXISTING["product_id"] != provenance["source_product_id"]
            or provenance["projection"] != {"edit": EDIT, "slots": SLOTS,
                                             "projector_sha256": PROJECTOR_ID}
            or file_digest(path / "joint.root") != provenance["output_sha256"]):
        raise ValueError("Projection belongs to a different request or ROOT bytes changed")
    return provenance


RESULT, REPLAYED = next_generation("templates", PROJECT_KEY, validate_projection)


rule all:
    input: str(RESULT)


if EXISTING is None:
    rule capture_joint_rows:
        output: directory(str(PRODUCT))
        params:
            request=str(REQUEST),
            request_id=REQUEST_ID,
            requested_slots=NATIVE_SLOTS,
        threads: NATIVE_SLOTS
        shell:
            "test {threads} -eq {params.requested_slots} && "
            "python3 -m rdfproduction.joint_rows capture {params.request:q} {output:q} "
            "--expect-request {params.request_id:q}"


if REPLAYED is None:
    rule terminal_projection:
        input:
            capture=str(PRODUCT),
            projector=str(PROJECTOR),
        output: directory(str(RESULT))
        params:
            requested_slots=SLOTS,
            request=str(REQUEST),
            request_id=REQUEST_ID,
            projector_id=PROJECTOR_ID,
            edit="--edit=" + EDIT,
        threads: SLOTS
        shell:
            "test {threads} -eq {params.requested_slots} && "
            "python3 -m rdfproduction.joint_rows replay-current {input.capture:q} {output:q} "
            "--request {params.request:q} --projector {input.projector:q} "
            "--expect-request {params.request_id:q} --expect-projector {params.projector_id:q} "
            "--slots {threads} {params.edit:q}"
