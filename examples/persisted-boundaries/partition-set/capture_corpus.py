"""Capture ten independent local DY joint-row products from the qualified prefix."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import time

from rdfproduction.interval_plan import prepare_interval_store
from rdfproduction.joint_rows import request_dependencies, verify
from rdfproduction.partition_store import partition_id
from rdfproduction.prepared_input import campaign_input, ledger_input
from rdfproduction.prepared_input import prepare_input
from run_bundle import content_digest, file_digest, write_json


RELEASE_ID = "be1c9889e3298cdcdc6eb2b5e34a707a1e56b3add196104cf7f22fc7c946ab0e"
DY_SCOPE = "615c1307d6f25a864f1268c79613f199f79e2569839d4fd932893842812d9836"
DY_PRODUCT = "b3a1344bbec040f6085eb9537a7a6f951f31ebcc0a91ff09515747c5045667c2"
RANGES = tuple((first, first + 2000) for first in range(0, 20000, 2000))


def read(path):
    return json.loads(Path(path).read_bytes())


def require(ok, message):
    if not ok:
        raise ValueError(message)


def prepare(base, campaign, destination):
    start_time = time.monotonic()
    require(destination.resolve() == destination and (not destination.exists() or
            (destination.is_dir() and destination.stat().st_uid == os.getuid() and not any(destination.iterdir()))),
            "Prepare needs a fresh direct local output directory")
    qualification = base / "dy"
    reference = qualification / "product-v1"
    source = qualification / "store/input.root"
    scope = campaign_input(campaign, RELEASE_ID, "data/DY.root", ranges=[[0, 20000]])
    require(content_digest(scope) == DY_SCOPE, "Wrong archived DY source scope")
    verify(reference, expected=DY_PRODUCT)
    qualified = read(qualification / "request.json")
    config = read(qualified["template"])
    require(config["threads"] == "1" and config["enableSkim"] == "false",
            "Expected the qualified one-slot compact worker config")
    free = shutil.disk_usage(destination.parent).free
    require(free >= (len(RANGES) + 1) * scope["bytes"], "Insufficient disk for verified range imports")
    destination.mkdir(mode=0o700, exist_ok=True)
    plan_input = destination / "partitions.jsonl"
    data = scope["input"]
    plan_rows = [dict(sample=scope["sample"], file_sha256=data["sha256"], tree=data["tree"],
                      start=first, stop=stop) for first, stop in RANGES]
    plan_input.write_text("".join(json.dumps(row, sort_keys=True) + "\n" for row in plan_rows))
    plan_sha256 = file_digest(plan_input)
    campaign_id = content_digest({"scope_id": DY_SCOPE, "intervals": plan_sha256})
    ledger = destination / "intervals.sqlite"
    summary = prepare_interval_store(plan_input, ledger, campaign_id, plan_sha256,
                                     window=3, batch=3, max_attempts=3)
    plan_digest = summary["plan_digest"]
    members = []
    for first, stop in RANGES:
        pid = partition_id(campaign_id, scope["sample"], f"{data['sha256']}#{data['tree']}", first, stop)
        member = destination / f"range-{first:05d}-{stop:05d}"
        member.mkdir(mode=0o700)
        child_scope = ledger_input(ledger, plan_digest, pid, era=scope["era"],
                                   entries=data["entries"], size=scope["bytes"])
        scope_path = member / "scope.json"
        write_json(scope_path, child_scope)
        store = member / "store"
        staging_start = time.monotonic()
        store_id = prepare_input(source, store, child_scope)
        staging_s = time.monotonic() - staging_start
        template = member / "template.json"
        write_json(template, dict(config, firstEntry=str(first), lastEntry=str(stop)))
        request = member / "request.json"
        write_json(request, dict(qualified, template=str(template), scope=str(scope_path),
                                 scope_id=content_digest(child_scope), store=str(store), store_id=store_id))
        request_id = content_digest(request_dependencies(request))
        members.append(dict(partition_id=pid, range=[first, stop], request=str(request),
                            request_id=request_id, scope_id=content_digest(child_scope),
                            product=str(member / "product"), metrics={"import_wall_s": staging_s,
                            "import_bytes": scope["bytes"]}))
        print(f"DY_RANGE_PREPARED [{first},{stop}) {pid}", flush=True)
    prepared = dict(schema="rdf-local-dy-row-corpus-v1", source_scope=scope, scope_id=DY_SCOPE,
                    campaign_id=campaign_id, ledger=str(ledger), plan_digest=plan_digest,
                    plan_input_sha256=plan_sha256, reference=str(reference), reference_product_id=DY_PRODUCT,
                    prepare_wall_s=time.monotonic() - start_time, members=members)
    write_json(destination / "prepared.json", prepared)


def physical_core(cpu):
    topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
    return tuple((topology / key).read_text().strip() for key in ("physical_package_id", "core_id"))


def capture_member(member, cpu, path=None):
    request = Path(member["request"])
    product = Path(path or member["product"])
    begin = time.monotonic()
    tool = ("import sys; sys.path.insert(0,sys.argv.pop(1)); "
            "from rdfproduction.joint_rows import main; main()")
    module_path = Path(__file__).resolve().parents[3] / "core/python"
    command = ["/usr/bin/taskset", "-c", str(cpu), sys.executable, "-c", tool, str(module_path),
               "capture", str(request), str(product), "--expect-request", member["request_id"]]
    with product.with_suffix(".capture.log").open("x") as log:
        subprocess.run(command, check=True, stdout=log, stderr=subprocess.STDOUT)
    end = time.monotonic()
    captured = verify(product, request=request, expected_request=member["request_id"])
    receipt = read(product / "native/capture.json")
    sizes = {name: (product / name).stat().st_size for name in captured["files"]}
    result = dict(member, product=str(product), product_id=captured["product_id"])
    result["metrics"] = dict(member["metrics"], cpu_affinity=cpu, capture_wall_s=end - begin,
                             verify_wall_s=time.monotonic() - end, admitted_rows=captured["rows"],
                             worker_wall_s=receipt["worker_wall_s"], worker_cpu_s=receipt["worker_cpu_s"],
                             row_bytes=sizes["native/rows.root"], member_bytes=sum(sizes.values()))
    print(f"DY_RANGE_CAPTURED {member['range']} {result['product_id']}", flush=True)
    return result


def capture(destination, cpus):
    require(1 <= len(cpus) <= 3 and set(cpus) <= os.sched_getaffinity(0)
            and len({physical_core(cpu) for cpu in cpus}) == len(cpus),
            "Choose one to three available distinct physical cores")
    prepared = read(destination / "prepared.json")
    require([tuple(member["range"]) for member in prepared["members"]] == list(RANGES),
            "Unexpected corpus range sequence")
    end_state = destination / "corpus.json"
    require(not end_state.exists(), "Corpus already published")
    started = time.monotonic()
    # Process one fixed lane per CPU so successor work never shares its affinity
    # with an earlier member. No holder waits with a ready, unprocessed result.
    def capture_lane(lane, cpu):
        return [capture_member(member, cpu) for member in prepared["members"][lane::len(cpus)]]
    with ThreadPoolExecutor(max_workers=len(cpus)) as workers:
        pending = [workers.submit(capture_lane, lane, cpu) for lane, cpu in enumerate(cpus)]
        results = [member for task in pending for member in task.result()]
    prepared.update(members=sorted(results, key=lambda member: member["range"]),
                    cpu_affinity=list(cpus), capture_wall_s=time.monotonic() - started)
    require(sum(item["metrics"]["admitted_rows"] for item in results) == 1715,
            "Partitioned capture has the wrong total admitted event count")
    write_json(end_state, prepared)
    print(end_state)


def packets(product):
    import awkward as ak
    import numpy as np
    import uproot

    with uproot.open(Path(product) / "native/rows.root") as source:
        rows = source["JointIterationRows"].arrays(
            ["run", "luminosityBlock", "event", "joint_hist_fills"], library="ak")
    result = {}
    for run, lumi, event, fills in zip(rows.run, rows.luminosityBlock, rows.event,
                                      rows.joint_hist_fills, strict=True):
        key = (int(run), int(lumi), int(event))
        require(key not in result, "A row product repeats an admitted physical event")
        result[key] = np.asarray(ak.to_numpy(fills), dtype="<f8").tobytes()
    return result


def verify_events(destination):
    corpus = read(destination / "corpus.json")
    reference = Path(corpus["reference"])
    verify(reference, expected=corpus["reference_product_id"])
    reference_schema = file_digest(reference / "attestation/schema.json")
    expected = packets(reference)
    admitted = {}
    for member in corpus["members"]:
        product = Path(member["product"])
        verify(product, expected=member["product_id"])
        require(file_digest(product / "attestation/schema.json") == reference_schema,
                "A partition's joint row schema differs from the unsplit product")
        rows = packets(product)
        require(not (admitted.keys() & rows.keys()), "Partitions repeat an admitted physical event")
        admitted.update(rows)
    require(admitted.keys() == expected.keys(), "Partitioned and unsplit event membership differ")
    checksum = hashlib.sha256()
    for key, payload in sorted(admitted.items()):
        require(payload == expected[key], f"Partitioned and unsplit fill packets differ for event {key}")
        checksum.update(struct.pack("<IIQQ", *key, len(payload)))
        checksum.update(payload)
    proof = dict(status="EXACT_ROWS", members=len(corpus["members"]), admitted=len(admitted),
                 holdout=sum(event % 4 == 3 for _, _, event in admitted), packets_sha256=checksum.hexdigest(),
                 schema_sha256=reference_schema, reference_product_id=corpus["reference_product_id"],
                 ordered_product_ids=[member["product_id"] for member in corpus["members"]])
    write_json(destination / "row-oracle.json", proof)
    print(json.dumps(proof, sort_keys=True))



def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    init = actions.add_parser("prepare")
    init.add_argument("qualification", type=Path)
    init.add_argument("campaign", type=Path)
    init.add_argument("destination", type=Path)
    run = actions.add_parser("capture")
    run.add_argument("destination", type=Path)
    run.add_argument("--cpus", nargs="+", type=int, required=True)
    events = actions.add_parser("verify-events")
    events.add_argument("destination", type=Path)
    args = parser.parse_args()
    if args.action == "prepare":
        prepare(args.qualification, args.campaign, args.destination)
    elif args.action == "capture":
        capture(args.destination, args.cpus)
    else:
        verify_events(args.destination)


if __name__ == "__main__":
    main()
