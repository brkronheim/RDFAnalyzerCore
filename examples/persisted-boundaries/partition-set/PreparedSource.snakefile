"""Import each source once and generate independently pinned D range requests."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(workflow.basedir).resolve().parents[2] / "core/python"))
from rdfproduction.joint_rows import SHARED_REQUEST_SCHEMA, read
from rdfproduction.prepared_input import create_range_lease, prepare_source, source_identity, verify_scope
from run_bundle import content_digest, write_json

PLAN = Path(config["prepare_plan"]).resolve(strict=True)
INPUT = read(PLAN)
ROOT = Path(INPUT["root"]).resolve()
SOURCE_ROOT = Path(INPUT.get("source_root", ROOT)).resolve()
SOURCES = INPUT["sources"]
PARTITIONS = INPUT["partitions"]
PROOF = str(SOURCE_ROOT / "proofs" / "{source}.json")
STORE = str(SOURCE_ROOT / "sources" / "{source}")
LEASE = str(ROOT / "leases" / "{partition}.json")
REQUEST = str(ROOT / "requests" / "{partition}.json")


rule all:
    input: expand(REQUEST, partition=PARTITIONS)


rule import_prepared_source:
    input:
        replica=lambda wc: SOURCES[wc.source]["replica"],
        scope=lambda wc: SOURCES[wc.source]["scope"],
    output: protected(PROOF)
    wildcard_constraints: source="[0-9a-f]{64}"
    run:
        source = SOURCES[wildcards.source]
        scope = verify_scope(input.scope, source["scope_id"])
        if content_digest(source_identity(scope)) != wildcards.source:
            raise ValueError("Source inventory does not match its independently pinned scope")
        store = STORE.format(source=wildcards.source)
        pin = prepare_source(input.replica, store, scope)
        write_json(output[0], {"store": store, "source_attestation_id": pin})


rule bind_prepared_range:
    input:
        proof=lambda wc: PROOF.format(source=PARTITIONS[wc.partition]["source"]),
        scope=lambda wc: PARTITIONS[wc.partition]["scope"],
        config=lambda wc: PARTITIONS[wc.partition]["template"],
    output:
        lease=protected(LEASE),
        request=protected(REQUEST),
    wildcard_constraints: partition="[0-9a-f]{64}"
    run:
        partition = PARTITIONS[wildcards.partition]
        proof = read(input.proof)
        scope = verify_scope(input.scope, partition["scope_id"])
        if scope["authority"].get("partition") != wildcards.partition or content_digest(
                source_identity(scope)) != partition["source"]:
            raise ValueError("Controller range does not match its planned source")
        lease = create_range_lease(proof["store"], proof["source_attestation_id"], scope)
        write_json(output.lease, lease)
        write_json(output.request, {"schema": SHARED_REQUEST_SCHEMA,
                    "stage": partition["stage"], "worker": partition["worker"],
                    "source_locator": SOURCES[partition["source"]]["replica"],
                    "template": str(input.config), "scope": str(input.scope),
                    "scope_id": partition["scope_id"], "store": proof["store"],
                    "lease": str(output.lease), "lease_id": content_digest(lease)})
