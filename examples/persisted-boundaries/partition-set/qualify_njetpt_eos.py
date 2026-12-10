#!/usr/bin/env python3
"""Prepare or explicitly gate a two-shard CERN EOS Boundary D replay pilot."""

import argparse
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import resource
import shutil
import signal
import socket
import subprocess
import tarfile
import tempfile
import time

import qualify_eos_replay_batches as support
from rdfproduction import joint_rows_whole_dataset as dataset
from run_bundle import content_digest, file_digest, write_json

replay = support.replay
BASE = support.BASE / "njetpt-policy"
PRODUCTS = BASE / "capture"
FIXTURE = PRODUCTS / "dy-many-sources/replay-5"
INDEX = FIXTURE / "index"
AREA = BASE / "eos-ten-source"
RUN = AREA / "run"
PLAN = AREA / "plan.json"
BATCHES = AREA / "task-plan"
ARCHIVE = AREA / "evidence.tar.gz"
SCHEMA = "rdf-vjet-njetpt-eos-two-shard-v1"
EDIT = "2,1,1,*,3"
INDEX_ID = "f2df1810ac0c3b602fde0158f2d8742dd5b25d10152f36376f9031632246056c"
INPUT_BYTES = (12_029_251, 158_703)
ROWS = (31_523, 390)
PAYLOAD = sum(INPUT_BYTES)
CLIENT = [*support.CLIENT, "--xrate", "10m", "--streams", "1"]
ENDPOINT = support.ENDPOINT
HOST = support.HOST
read, pin, require = support.read, support.pin, support.require


def namespace(key):
    return "/eos/user/b/bkronhei/rdf-njetpt-d-batched-" + replay.stamp(key)[:20]


def objects(plan, key):
    for item in plan["members"]:
        name = f"{replay.stamp(item['partition_id'])}-{replay.stamp(item['sha256'])}.root"
        path = namespace(key) + "/" + name
        yield {**item, "lfn": path, "url": f"root://{ENDPOINT}/{path}"}


def task_plan(plan):
    spec = replay._checked_document(BATCHES / "plan.json", "plan_id", plan["replay_plan_id"],
                                    replay.PLAN_SCHEMA)
    require(file_digest(BATCHES / "membership.jsonl") == spec["membership_sha256"], "Changed batch membership")
    tasks = []
    for item in spec["batches"]:
        key = replay.stamp(item["batch_id"])
        tasks.append(replay._checked_document(BATCHES / "batches" / f"{key}.json", "batch_id", key,
                                              replay.BATCH_SCHEMA))
    require(len(tasks) == 2 and all(len(t["members"]) == 1 for t in tasks) and
            [t["members"][0]["partition_id"] for t in tasks] == [p["partition_id"] for p in plan["members"]],
            "Expected two one-shard replay tasks")
    return tasks


def prepare():
    require(socket.getfqdn() == HOST and not AREA.exists(), "Prepare a dedicated new area on Rubin")
    pins = {
        "runtime": support.BASE / "facility/runtime.json",
        "projector": support.BASE / "replay-granularity/native-final/projector",
        "reference": PRODUCTS / "dy-many-fresh/joint.root",
        "reference_events": PRODUCTS / "dy-many-fresh/held.txt",
        "comparator": support.BASE / "closure/staging/python/compare_worker_products.py",
        "monitor": support.BASE / "cern-eos/xrd_monitor-5.so",
        "harness": Path(__file__),
        "helpers": Path(support.__file__),
        "guard": support.HELPERS / "concurrency_process.py",
        "client_settings": support.HELPERS / "concurrency_workload.py",
        "replay": Path(replay.__file__),
        "dataset": Path(dataset.__file__),
    }
    pins = {k: pin(v) for k, v in pins.items()}
    root, base, index = dataset.open_dataset(INDEX, INDEX_ID, PRODUCTS)
    AREA.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(dir=AREA) as scratch:
        members = list(dataset.member_specs(root, base, index["files"]["members.jsonl"], Path(scratch)))
    require(tuple(r["size"] for r in members) == INPUT_BYTES and tuple(r["rows"] for r in members) == ROWS,
            "Unexpected qualified input membership")
    for ordinal, member in enumerate(members):
        path = replay._verify_member(base / member["locator"], member)
        member.update(pin(path))
        member["source_count"] = 5
        ident = member["partition_id"]
        pins[f"events_{ident}"] = pin(FIXTURE / "direct" / f"events.txt.{ordinal}")
    projector = pins["projector"]
    batch = replay.plan(INDEX, INDEX_ID, PRODUCTS, projector["path"], EDIT, BATCHES,
                        expected_projector=projector["sha256"], max_shards=1, target_bytes=64_000_000)
    pins["tasks"] = pin(BATCHES / "plan.json")
    plan = {"schema": SCHEMA, "endpoint": ENDPOINT, "host": HOST, "run": str(RUN),
            "index_id": INDEX_ID, "dataset_id": index["dataset_id"], "replay_plan_id": batch["plan_id"],
            "members": members, "pins": pins, "cpus": support.cores(), "edit": EDIT, "rdf_slots": 1,
            "worker_limit": 2, "phase_order": ["serial", "two-tasks"],
            "cache_interpretation": "SHA-256 readback precedes both arms. Serial runs first. Warmth is uncontrolled.",
            "session_wall_limit_s": 240, "worker_wall_limit_s": 45,
            "expected_worker_cpu_s": 4, "expected_end_to_end_wall_s": [20, 60],
            "placement_bytes_each_direction": PAYLOAD, "expected_projection_payload_bytes": 2 * PAYLOAD,
            "accepted_measured_payload_bytes_max": 3 * PAYLOAD}
    task_plan(plan)
    key = content_digest(plan)
    write_json(PLAN, {"plan_id": key, "plan": plan})
    print(f"plan_id={key}")


def load(key):
    require(AREA.resolve() == AREA and PLAN.resolve() == PLAN and RUN.resolve() == RUN, "Unsafe dedicated location")
    doc = read(PLAN)
    plan = doc["plan"]
    require(content_digest(plan) == doc["plan_id"] == replay.stamp(key)
            and (plan["schema"], plan["endpoint"], plan["host"], plan["run"], plan["index_id"], plan["edit"]) ==
            (SCHEMA, ENDPOINT, HOST, str(RUN), INDEX_ID, EDIT)
            and socket.getfqdn() == HOST, "Wrong qualification plan, run or facility")
    return plan


def preflight(plan):
    require(plan["cpus"] == support.cores(), "Pinned physical CPU placement changed")
    require(shutil.disk_usage(AREA).free >= 100_000_000, "Allow 100 MB for bounded replay artifacts")
    available = int(next(line.split()[1] for line in Path("/proc/meminfo").read_text().splitlines()
                         if line.startswith("MemAvailable:")))
    require(available >= 2 * 1024**2, "Allow 2 GiB of RAM for the two workers and oracle")
    for item in (*plan["pins"].values(), *plan["members"]):
        require(pin(Path(item["path"])) == {k: item[k] for k in ("path", "sha256")}, "Local input bytes changed")
    dataset.open_dataset(INDEX, INDEX_ID, PRODUCTS)
    task_plan(plan)
    for binary in ("xrdfs", "xrdcp", "voms-proxy-info", "taskset", "timeout"):
        require(Path("/usr/bin", binary).is_file(), f"Missing {binary}")


@contextmanager
def run_lock():
    fd = os.open(AREA / ".lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield fd
    finally:
        os.close(fd)


def remote_stat(row, env):
    require(support.stat(row["lfn"], env) == row["stat"], "EOS object changed after placement")


def placements(key, remote, env, check, state, status_path):
    check()
    quota = support.call(["/usr/bin/xrdfs", ENDPOINT, "spaceinfo", namespace(key).rsplit("/", 1)[0]], env)
    free = int(next(line.split(":", 1)[1] for line in quota.splitlines() if line.startswith("Free:")))
    require(free >= 2 * PAYLOAD, "Insufficient EOS quota for bounded placement")
    started = time.monotonic()
    support.call(["/usr/bin/xrdfs", ENDPOINT, "mkdir", namespace(key)], env)
    state["directory_created"] = True
    write_json(status_path, state)
    for row in remote:
        check()
        support.call([*CLIENT, row["path"], row["url"]], env)
        state["placed"].append(row["lfn"])
        write_json(status_path, state)
        row["stat"] = support.stat(row["lfn"], env)
        require(int(row["stat"]["Size"]) == row["size"], "Placed size differs")
        with tempfile.TemporaryDirectory(dir=RUN) as temp:
            local = Path(temp) / "readback.root"
            support.call([*CLIENT, row["url"], local], env)
            require(file_digest(local) == row["sha256"], "EOS readback differs from captured bytes")
    state.update(objects=remote, placement_wall_s=time.monotonic() - started, free_bytes_before_placement=free)


def run_phase(name, jobs, plan, env, lock_fd, deadline, check, state, status_path):
    resources = support.paths(plan)
    workers = []
    started = time.monotonic()
    try:
        for cpu, (bid, rows, work) in zip(plan["cpus"], jobs):
            check()
            work.mkdir(parents=True)
            (work / ".rootrc").write_text(f"NetXNG.ClientMonitor: {resources['monitor']}\n")
            table = work / "inputs.tsv"
            table.write_text("".join(f"{r['partition_id']}\t{r['url']}\n" for r in rows))
            output = work / ("partial.root" if bid else "joint.root")
            args = ["/usr/bin/nice", "-n", "5", "/usr/bin/taskset", "-c", str(cpu), resources["projector"],
                    "--emit-partial" if bid else "--input-list", table, INDEX / "labels.txt", INDEX / "schema.json",
                    "1", EDIT, output]
            child = {**env, "HOME": str(work), "TMPDIR": str(work), "XRD_CLIENTMONITOR": str(resources["monitor"]),
                     "LD_LIBRARY_PATH": f"{support.XRD}/lib64:{env['LD_LIBRARY_PATH']}",
                     "RDF_VJET_EVENT_WITNESS": str(work / "events.txt")}
            child.pop("RDF_VJET_REPLAY_BATCH", None)
            if bid:
                child["RDF_VJET_REPLAY_BATCH"] = bid
            worker = support.Worker(args, work, work, child, lock_fd, plan["worker_wall_limit_s"])
            workers.append(worker)
            state["active"].append({"stamp": worker.stamp, "directory": str(work)})
            write_json(status_path, state)
        require(len(workers) == len(jobs) and all(w.poll() is None for w in workers), "Workers did not overlap")
        support.monitor(workers, deadline, lambda: (RUN / "abort").exists())
        wall = time.monotonic() - started
        seen = [support.observe(plan, work, [{**r, "bytes": r["size"]} for r in rows]) for _, rows, work in jobs]
        state["phases"][name] = {"wall_s": wall, "workers": seen}
    finally:
        support.end_workers(workers)
        state["active"] = []
        write_json(status_path, state)


def launch(plan, key, approval):
    require(approval == f"RUN-CERN-EOS-NJETPT/{key}", "Exact plan approval is required")
    preflight(plan)
    tasks = task_plan(plan)
    with run_lock() as lock_fd:
        require(not RUN.exists(), "This one-shot budget is already reserved")
        env = support.client_env(plan)
        RUN.mkdir(mode=0o700)
        status_path = RUN / "report.json"
        state = {"plan_id": key, "status": "RUNNING", "active": [], "placed": [], "phases": {},
                 "host": HOST, "cpus": plan["cpus"], "root": env["ROOTSYS"], "xrootd_client": support.XRD,
                 "cache_interpretation": plan["cache_interpretation"]}
        write_json(status_path, state)
        remote = list(objects(plan, key))
        resources = support.paths(plan)
        deadline = time.monotonic() + plan["session_wall_limit_s"]

        def check():
            require(time.monotonic() < deadline and not any((RUN / name).exists() for name in ("stop", "abort")),
                    "Stop requested or session budget expired")

        try:
            placements(key, remote, env, check, state, status_path)
            for row in remote:
                remote_stat(row, env)
            run_phase("serial", [(None, remote, RUN / "serial")], plan, env, lock_fd, deadline, check, state, status_path)
            support.data_oracle(plan, resources["reference"], RUN / "serial/joint.root")
            require(file_digest(RUN / "serial/events.txt") == plan["pins"]["reference_events"]["sha256"],
                    "Serial event witness differs from fresh processing")
            jobs = [(task["batch_id"], [row], RUN / "partials" / task["batch_id"])
                    for task, row in zip(tasks, remote, strict=True)]
            run_phase("two-tasks", jobs, plan, env, lock_fd, deadline, check, state, status_path)
            for task, (bid, _, work) in zip(tasks, jobs, strict=True):
                write_json(work / "receipt.json", {"schema": replay.PARTIAL_SCHEMA, "batch_id": bid,
                           "science_id": task["science_id"], "members_sha256": content_digest(task["members"]),
                           "output_sha256": file_digest(work / "partial.root")})
            check()
            started, python_cpu = time.monotonic(), time.process_time()
            before = resource.getrusage(resource.RUSAGE_CHILDREN)
            replay.reduce(BATCHES, plan["replay_plan_id"], INDEX, resources["projector"], RUN / "partials", RUN / "reduced")
            after = resource.getrusage(resource.RUSAGE_CHILDREN)
            state["reduction_cpu_s"] = time.process_time() - python_cpu + after.ru_utime - before.ru_utime + after.ru_stime - before.ru_stime
            state["reduction_wall_s"] = time.monotonic() - started
            state["batched_worker_plus_reduction_wall_s"] = state["phases"]["two-tasks"]["wall_s"] + state["reduction_wall_s"]
            support.data_oracle(plan, resources["reference"], RUN / "reduced/joint.root")
            for row in remote:
                remote_stat(row, env)
            payload = sum(w["payload_bytes"] for phase in state["phases"].values() for w in phase["workers"])
            require(payload <= plan["accepted_measured_payload_bytes_max"], "Observed timed payload exceeded plan threshold")
            state.update(status="CERN_EOS_NJETPT_BATCHED_REPLAY_VERIFIED", physics="EXACT",
                         verified_physical_shards=len(remote), replay_tasks=len(jobs), total_payload_bytes=payload)
            print(state["status"])
        except BaseException as error:
            state.update(status="FAILED_OR_STOPPED", error=str(error))
            raise
        finally:
            write_json(status_path, state)


def status(key):
    path = RUN / "report.json"
    require(path.is_file() and path.resolve() == path, "No dedicated run receipt")
    state = read(path)
    require(state["plan_id"] == key and state["host"] == HOST, "Receipt belongs to another run")
    return state


def signal_run(plan, key, action):
    state = status(key)
    require(state["status"] == "RUNNING", "The run has finished")
    (RUN / action).touch(mode=0o600, exist_ok=True)
    if action == "abort":
        allowed = {RUN / "serial", *(RUN / "partials" / task["batch_id"] for task in task_plan(plan))}
        for child in state["active"]:
            stamp, directory = child["stamp"], Path(child["directory"])
            require(directory.resolve() == directory and directory in allowed, "Unexpected worker directory")
            try:
                args = set(Path(f"/proc/{stamp['pid']}/cmdline").read_bytes().split(b"\0"))
            except FileNotFoundError:
                continue
            if os.fsencode(directory / "inputs.tsv") in args and any(
                    os.fsencode(directory / name) in args for name in ("partial.root", "joint.root")):
                support.exact_timeout_signal(stamp, signal.SIGTERM)


def package(key):
    with run_lock():
        state = status(key)
        require(state["status"] != "RUNNING" and not state["active"], "Finish the run before packaging")
        with tarfile.open(ARCHIVE, "x:gz") as tar:
            tar.add(PLAN, "plan.json", recursive=False)
            for item in (BATCHES / "plan.json", BATCHES / "membership.jsonl",
                         *sorted((BATCHES / "batches").glob("*.json"))):
                require(item.is_file() and item.resolve() == item, "Unsafe archived replay plan member")
                tar.add(item, f"task-plan/{item.relative_to(BATCHES)}", recursive=False)
            reports = {"report.json", "worker.log", "time.txt", "receipt.json", "replay.json",
                       "reduction.log", "events.txt", "events.txt.0", "events.txt.1"}
            for path in RUN.rglob("*"):
                if path.name in reports and path.is_file() and path.resolve() == path:
                    tar.add(path, str(path.relative_to(RUN)), recursive=False)
        print(f"{file_digest(ARCHIVE)}  {ARCHIVE}")


def cleanup(plan, key, approval, expected_archive):
    require(approval == f"CLEAN-CERN-EOS-NJETPT/{key}", "Exact plan cleanup approval is required")
    with run_lock():
        state = status(key)
        require(state["status"] != "RUNNING" and not state["active"] and ARCHIVE.resolve() == ARCHIVE
                and file_digest(ARCHIVE) == replay.stamp(expected_archive), "Require verified archived evidence")
        with tarfile.open(ARCHIVE, "r:gz") as tar:
            require(json.load(tar.extractfile("report.json")) == state, "Archive does not contain this run")
        allowed = {obj["lfn"] for obj in objects(plan, key)}
        require(len(state["placed"]) == len(set(state["placed"])) and set(state["placed"]) <= allowed,
                "Unexpected remote placement in receipt")
        outputs = [RUN / "serial/joint.root", RUN / "reduced/joint.root"]
        outputs.extend(RUN / "partials" / t["batch_id"] / "partial.root" for t in task_plan(plan))
        require(all(path.resolve() == path and path.is_relative_to(RUN) for path in outputs), "Unsafe output path")
        if state.get("directory_created"):
            env = support.client_env(plan)
            for path in sorted(allowed):
                support.remove_remote("rm", path, env)
            support.remove_remote("rmdir", namespace(key), env)
        for path in outputs:
            path.unlink(missing_ok=True)
        print("CERN_EOS_NJETPT_BATCHED_REPLAY_OUTPUTS_CLEANED")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    sub = cli.add_subparsers(dest="action", required=True)
    sub.add_parser("prepare")
    for name in ("preflight", "dry-run", "launch", "status", "stop", "abort", "package", "cleanup"):
        command = sub.add_parser(name)
        command.add_argument("--expect", required=True)
        if name in ("launch", "cleanup"):
            command.add_argument("--approve", required=True)
        if name == "cleanup":
            command.add_argument("--sha256", required=True)
    args = cli.parse_args()
    if args.action == "prepare":
        prepare()
        return
    plan = load(args.expect)
    if args.action in ("preflight", "dry-run"):
        preflight(plan)
        print(json.dumps({"status": "LOCAL_PREFLIGHT_PASS", "remote_calls": 0, "workers_started": 0,
                          "objects": list(objects(plan, args.expect)), "phase_order": plan["phase_order"]}))
    elif args.action == "launch":
        launch(plan, args.expect, args.approve)
    elif args.action == "status":
        print(json.dumps(status(args.expect), indent=2, sort_keys=True))
    elif args.action in ("stop", "abort"):
        signal_run(plan, args.expect, args.action)
    elif args.action == "package":
        package(args.expect)
    else:
        cleanup(plan, args.expect, args.approve, args.sha256)


if __name__ == "__main__":
    main()
