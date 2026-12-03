"""Prepare, inspect and explicitly approve the fixed serial-cohort CERN EOS ladder."""
import argparse
from contextlib import contextmanager
import fcntl
from io import BytesIO
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import statistics
import subprocess
import tarfile
import time

from run_bundle import content_digest, file_digest, write_json
from concurrency_process import Worker, end_workers, exact_timeout_signal, monitor
from concurrency_workload import (DEADLINE, EDIT, ENDPOINT, HOST, LADDER, ORDER, PAYLOAD_GUARD, PLACEMENT_SHA, XRD,
                                  Oracle, check_inventory, check_release, checked_placement, eos_stats,
                                  inventory, native_command, parse_receipt)

# Local output placement and supported baseline are intentionally fixed for this approval.
BASE = Path("/data/users/bkronhei/rdf-boundary-product-qualification")
AREA = BASE / "cern-eos/concurrency"
RUN = AREA / "run"
VERSION = "rdf-cern-eos-boundary-d-ladder-v1"
NICE = 5
SESSION_LIMIT = 900
WORKERS_PER_ARM = sum(LADDER)


def read(path):
    return json.loads(Path(path).read_text())


def available_cores():
    cores = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        path = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        key = tuple((path / f).read_text().strip() for f in ("physical_package_id", "core_id"))
        cores.setdefault(key, cpu)
    cpus = list(cores.values())
    if 27 in cpus:
        cpus.remove(27)
        cpus.insert(0, 27)
    return cpus


def event_inventory(rows, output):
    import uproot

    with uproot.open(rows) as file:
        keys = file["JointIterationRows"].arrays(["run", "luminosityBlock", "event"], library="np")
        admitted = sorted(tuple(map(int, values)) for values in zip(keys["run"], keys["luminosityBlock"], keys["event"]))
    holdout = [values for values in admitted if values[2] % 4 == 3]
    if len(admitted) != 1715 or len(set(admitted)) != 1715 or len(holdout) != 448:
        raise ValueError("Unexpected released event membership")
    with output.open("x") as f:
        for name, members in (("admitted", admitted), ("holdout", holdout)):
            for row in members:
                print(name, *row, file=f)


def prepare(output):
    if output.resolve() != AREA / "plan.json" or output.exists() or RUN.exists():
        raise ValueError("Use the empty dedicated qualification area")
    local = read(BASE / "facility/plan.json")["plan"]
    placement = checked_placement(BASE / "cern-eos/placement.json")
    event_path = AREA / "events.expected.txt"
    source_paths = {name: local[name] for name in ("request", "reference", "comparator")}
    source_paths["product"] = local["product"]
    check_release(source_paths, placement["product_id"], placement["scope_id"], placement["objects"]["source"])
    with_request = read(local["request"])
    tools = BASE / "cern-eos/concurrency-tools"
    scripts = Path(__file__).resolve().parent
    paths = {name: Path(path) for name, path in source_paths.items() if name != "product"}
    paths.update({"runtime": BASE / "facility/runtime.json", "placement": BASE / "cern-eos/placement.json",
                  "event_keys": event_path, "template": Path(with_request["template"]),
                  "worker": tools / "worker", "projector": tools / "projector",
                  "monitor": BASE / "cern-eos/xrd_monitor-5.so", "ld_client": Path(XRD) / "lib64/libXrdCl.so.3",
                  "controller": scripts / "qualify_concurrency.py", "workload": scripts / "concurrency_workload.py",
                  "serial": scripts / "run_pair.py", "process_guard": scripts / "concurrency_process.py",
                  "serial_report": BASE / "cern-eos/pair-measured/report.json",
                  "local_proof": tools / "local-proof.json"})
    runtime = read(paths["runtime"])
    paths["root_net"] = Path(runtime["ROOTSYS"]) / "lib/libNetxNG.so"
    paths["root_rdf"] = Path(runtime["ROOTSYS"]) / "lib/libROOTDataFrame.so"
    paths["ld_xrdutils"] = Path(XRD) / "lib64/libXrdUtils.so.3"
    proof = read(paths["local_proof"])
    for role in ("request", "reference", "comparator"):
        if file_digest(paths[role]) != local[f"{role}_sha256"]:
            raise ValueError(f"Original qualification pin changed for {role}")
    for role in ("worker", "projector", "reference"):
        if file_digest(paths[role]) != proof[f"{role}_sha256"]:
            raise ValueError(f"Output differs from the tested local proof for {role}")
    if proof["rows_sha256"] != placement["objects"]["rows"]["sha256"]:
        raise ValueError("The local physics proof used different row bytes")
    if len(available_cores()) < max(LADDER):
        raise ValueError("Insufficient distinct physical cores for the plan")
    if not event_path.exists():
        event_inventory(Path(local["product"]) / "native/rows.root", event_path)
    if file_digest(event_path) != proof["oracle_sha256"]:
        raise ValueError("The verified event inventory differs from the witness oracle")
    serial = read(paths["serial_report"])
    if (serial["status"] != "CERN_EOS_SINGLE_WORKER_VERIFIED" or serial["placement_sha256"] != PLACEMENT_SHA
            or serial["product_id"] != placement["product_id"]):
        raise ValueError("Unexpected serial reference")
    baseline = {arm["arm"]: arm for arm in serial["arms"]}
    payload = {kind: WORKERS_PER_ARM * baseline[kind]["xrdcl_payload_bytes"] for kind in ("fresh", "replay")}
    capacity = WORKERS_PER_ARM * (placement["objects"]["source"]["bytes"]
                                  + 2 * placement["objects"]["rows"]["bytes"])
    plan = {
        "version": VERSION, "host": HOST, "order": [list(wave) for wave in ORDER],
        "worker_limit": 2 * WORKERS_PER_ARM, "cpu_affinity": available_cores()[:max(LADDER)],
        "worker_wall_limit_s": DEADLINE, "session_wall_limit_s": SESSION_LIMIT,
        "payload_worker_guard": PAYLOAD_GUARD, "nice": NICE, "slots": 1, "range": [0, 20000], "edit": EDIT,
        "endpoint": ENDPOINT, "objects": placement["objects"], "scope_id": placement["scope_id"],
        "product_id": placement["product_id"], "product": str(Path(local["product"]).resolve()),
        "pins": {name: inventory(path) for name, path in paths.items()},
        "run": str(RUN), "expected_workers_per_arm": WORKERS_PER_ARM,
        "estimates": {"xrdcl_payload_bytes_by_arm": payload, "full_file_read_capacity_bytes": capacity,
                      "worker_cpu_s": WORKERS_PER_ARM * sum(baseline[kind]["cpu_s"] for kind in baseline),
                      "expected_duration_s": [120, 240], "expected_local_output_bytes_max": 25_000_000},
    }
    record = {"plan": plan, "plan_id": content_digest(plan)}
    write_json(output, record)
    return record


def load_plan(path, expected):
    if path.resolve() != AREA / "plan.json":
        raise ValueError("Expected the dedicated pinned plan path")
    record = read(path)
    plan = record["plan"]
    if expected != record["plan_id"] or expected != content_digest(plan):
        raise ValueError("The plan differs from the external pin")
    if (plan["version"], plan["run"], plan["order"], plan["worker_limit"],
            plan["slots"], plan["edit"], plan["range"], plan["payload_worker_guard"],
            plan["worker_wall_limit_s"], plan["session_wall_limit_s"], plan["nice"], plan["host"], plan["endpoint"]) != (
            VERSION, str(RUN), [list(wave) for wave in ORDER], 2 * WORKERS_PER_ARM,
            1, EDIT, [0, 20000], PAYLOAD_GUARD, DEADLINE, SESSION_LIMIT, NICE, HOST, ENDPOINT):
        raise ValueError("The plan does not match the supported qualification bounds")
    return plan


def paths_for(plan):
    return {"product": plan["product"], **{key: item["path"] for key, item in plan["pins"].items()}}


def authorize(expected, token):
    if token != f"RUN-CERN-EOS/{expected}":
        raise ValueError("Explicit approval of the exact CERN EOS plan is required")


@contextmanager
def run_lock():
    fd = os.open(AREA / ".controller.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield fd
    finally:
        # Workers inherit the descriptor. A dead controller leaves an exclusion
        # lease until all workers time out or are aborted.
        os.close(fd)


def preflight(plan, remote):
    if socket.getfqdn() != HOST or len(set(plan["cpu_affinity"])) != max(LADDER) or (
            set(plan["cpu_affinity"]) - set(available_cores())):
        raise ValueError("Run on Rubin with the pinned distinct physical CPUs available")
    memory_kib = int(re.search(r"^MemAvailable:\s+(\d+)", Path("/proc/meminfo").read_text(), re.M)[1])
    if memory_kib < 20 * 1024**2 or shutil.disk_usage(AREA).free < 2 * 1024**3:
        raise ValueError("Allow 20 GiB available RAM and 2 GiB free local space")
    if AREA.resolve() != AREA or RUN.is_symlink():
        raise ValueError("The qualification area and run must be direct paths")
    check_inventory(plan["pins"])
    paths = paths_for(plan)
    placement = checked_placement(paths["placement"])
    if placement["objects"] != plan["objects"] or placement["product_id"] != plan["product_id"]:
        raise ValueError("Plan objects differ from the verified EOS receipt")
    release_s = check_release(paths, plan["product_id"], plan["scope_id"], plan["objects"]["source"])
    if not remote:
        return {"status": "DRY_RUN_PASS", "remote_requests": 0, "started": 0, "release_verification_s": release_s}
    if int(subprocess.check_output(["/usr/bin/voms-proxy-info", "-timeleft"], text=True)) < SESSION_LIMIT + 300:
        raise ValueError("An active proxy with at least 20 minutes is required")
    proxy = subprocess.check_output(["/usr/bin/voms-proxy-info", "-path"], text=True).strip()
    env = {**read(paths["runtime"]), "X509_USER_PROXY": proxy}
    metadata_s = eos_stats(plan["objects"], env)
    return {"status": "PREFLIGHT_PASS", "remote_metadata_checks": 3, "started": 0,
            "release_verification_s": release_s, "placement_metadata_s": metadata_s}, env


def named_wave(n, arm):
    return f"{n:02d}-{arm}"


def write_state(state):
    write_json(RUN / "state.json", state)


def verify_completed(state):
    for key, entry in state["cohorts"].items():
        area = RUN / key
        if area.resolve() != area or read(area / "cohort.json") != entry:
            raise ValueError(f"Changed completed cohort: {key}")
        names = {f"worker-{i + 1:02d}" for i in range(entry["workers"])}
        if set(entry["receipt_index"]) != names:
            raise ValueError(f"Changed committed membership: {key}")
        for name, expected in entry["receipt_index"].items():
            if not re.fullmatch(r"worker-\d{2}", name):
                raise ValueError("Invalid worker receipt path")
            prefix = area / name
            if prefix.resolve() != prefix or file_digest(prefix / "receipt.json") != expected:
                raise ValueError(f"Changed worker receipt: {key}/{name}")
            receipt = read(prefix / "receipt.json")
            for member, digest in (("output.root", "output_sha256"), ("events.txt", "witness_sha256")):
                path = prefix / member
                if path.resolve() != path or file_digest(path) != receipt[digest]:
                    raise ValueError(f"Changed {member} in {key}/{name}")


def cohort_metrics(records, makespan):
    walls = sorted(item["wall_s"] for item in records)
    cpu = [item["cpu_s"] for item in records]
    total_cpu = sum(cpu)
    total_payload = sum(item["xrdcl_payload_bytes"] for item in records)
    return {"cohort_wall_s": makespan, "median_wall_s": statistics.median(walls),
            "p95_wall_s": walls[math.ceil(.95 * len(walls)) - 1], "max_wall_s": walls[-1],
            "median_cpu_s": statistics.median(cpu), "total_cpu_s": total_cpu,
            "cpu_efficiency": total_cpu / (len(records) * makespan),
            "peak_worker_kib": max(item["peak_kib"] for item in records),
            "root_logical_bytes": sum(item["root_read_bytes"] for item in records),
            "xrdcl_payload_bytes": total_payload, "median_worker_xrdcl_payload_bytes": statistics.median(
                item["xrdcl_payload_bytes"] for item in records),
            "xrdcl_payload_bytes_per_second": total_payload / makespan,
            "errors": sum(item["xrdcl_errors"] for item in records), "physics": "PASS"}


def prepare_wave(plan, n, arm):
    area = RUN / named_wave(n, arm)
    area.mkdir()
    paths = paths_for(plan)
    obj = plan["objects"]["source" if arm == "fresh" else "rows"]
    items = []
    for i, cpu in enumerate(plan["cpu_affinity"][:n]):
        out = area / f"worker-{i + 1:02d}"
        out.mkdir()
        (out / ".rootrc").write_text(f"NetXNG.ClientMonitor: {paths['monitor']}\n")
        command, cwd = native_command(arm, paths, obj["url"], out)
        items.append((cpu, out, command, cwd))
    return area, obj, items


def run_wave(plan, n, arm, state, session, env, oracle, lock_fd, deadline, aborted):
    key = named_wave(n, arm)
    if aborted() or time.monotonic() >= deadline:
        raise RuntimeError("Emergency abort or session deadline")
    # A started or interrupted wave consumes its budget. Publish the reservation
    # before launching any child. Only untouched waves are eligible for resume.
    entry = {"status": "RUNNING", "session": session, "arm": arm, "workers": n, "active": [],
             "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    state["cohorts"][key] = entry
    write_state(state)
    processes = []
    try:
        area, obj, items = prepare_wave(plan, n, arm)
        child_env = {**env, "LD_LIBRARY_PATH": f"{XRD}/lib64:" + env["LD_LIBRARY_PATH"],
                     "XRD_CLIENTMONITOR": paths_for(plan)["monitor"],
                     "XRD_REQUESTTIMEOUT": "30", "XRD_CONNECTIONWINDOW": "10", "XRD_CONNECTIONRETRY": "1"}
        start = time.monotonic()
        for cpu, out, command, cwd in items:
            if aborted() or time.monotonic() >= deadline:
                raise RuntimeError("Wave interrupted during dispatch")
            placement = ["/usr/bin/nice", "-n", str(NICE), "/usr/bin/taskset", "-c", str(cpu)]
            worker = Worker([*placement, *command], cwd, out,
                            {**child_env, "HOME": str(out), "TMPDIR": str(out),
                             "RDF_VJET_EVENT_WITNESS": str(out / "events.txt")}, lock_fd, DEADLINE)
            processes.append(worker)
            entry["active"].append(worker.stamp)
            write_state(state)
        dispatch = time.monotonic() - start
        if any(worker.poll() is not None for worker in processes):
            raise ValueError("A worker finished before the intended cohort was fully dispatched")
        monitor(processes, deadline, aborted)
        makespan = time.monotonic() - start
        # Science and readback qualifications are outside the measured wall. Report
        # them separately and admit metrics only after every worker passes.
        validation = time.monotonic()
        eos_stats({"measured_input": obj}, env)
        records, index = [], {}
        for worker, (cpu, out, _, _) in zip(processes, items, strict=True):
            oracle.verify(out)
            result = {**parse_receipt(arm, obj, out, cpu), "start_offset_s": worker.started - start,
                      "exit_observed_offset_s": worker.ended - start}
            write_json(out / "receipt.json", result)
            records.append(result)
            index[out.name] = file_digest(out / "receipt.json")
        if aborted():
            raise RuntimeError("Emergency abort during result verification")
        entry.update(cohort_metrics(records, makespan), status="PASS", active=[], receipt_index=index,
                     dispatch_wall_s=dispatch,
                     validation_wall_s=time.monotonic() - validation)
        write_json(area / "cohort.json", entry)
        write_state(state)
    except BaseException as error:
        end_workers(processes)
        entry.update(status="FAILED", active=[], error=str(error))
        write_state(state)
        raise


def run_state(expected):
    if RUN.is_symlink() or (RUN / "state.json").is_symlink():
        raise ValueError("The receipt must be a direct run path")
    state = read(RUN / "state.json")
    if state["plan_id"] != expected or state["run"] != str(RUN):
        raise ValueError("State belongs to a different run")
    return state


def pending_waves(state):
    names = [named_wave(n, arm) for n, arm in ORDER]
    completed = list(state["cohorts"])
    if set(completed) != set(names[:len(completed)]) or any(
            entry["status"] != "PASS" for entry in state["cohorts"].values()):
        raise ValueError("An interrupted or unverified wave consumed its reservation. Review before any new approval")
    return ORDER[len(completed):]


def launch(plan, expected, approval, resume):
    authorize(expected, approval)
    with run_lock() as lock_fd:
        if resume:
            state = run_state(expected)
            waves = pending_waves(state)
            if not waves:
                raise ValueError("All planned cohorts are already qualified")
            if (RUN / "ABORT").exists():
                raise ValueError("An emergency-aborted run requires review")
            verify_completed(state)
        else:
            if RUN.exists() or RUN.is_symlink():
                raise ValueError("Run exists. Inspect receipts before resuming")
            state = {"plan_id": expected, "run": str(RUN), "cohorts": {}, "sessions": []}
            waves = ORDER
        pre, env = preflight(plan, True)
        oracle = Oracle(paths_for(plan))
        if str(oracle.root.gROOT.GetVersion()) != "6.40.04":
            raise ValueError("Use the qualified ROOT 6.40.04 runtime")
        if resume:
            (RUN / "STOP").unlink(missing_ok=True)
        else:
            RUN.mkdir(mode=0o700)
            write_json(RUN / "plan.json", {"plan_id": expected, "plan": plan})
        session = len(state["sessions"]) + 1
        record = {"session": session, "host": HOST, "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                  "root": str(oracle.root.gROOT.GetVersion()), "xrdcl": "5.7.2",
                  "kernel": os.uname().release, "allowed_logical_cpus": sorted(os.sched_getaffinity(0)),
                  "available_physical_cores": len(available_cores()), "affinity": plan["cpu_affinity"],
                  "preflight": pre, "order": [list(wave) for wave in waves],
                  "cache": "unflushed, previously accessed replicas; residency unknown"}
        state["sessions"].append(record)
        state["status"] = "RUNNING"
        write_state(state)
        abort_signal = False

        def request_abort(*_):
            nonlocal abort_signal
            abort_signal = True

        def aborted():
            return abort_signal or (RUN / "ABORT").exists()

        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, request_abort)
        deadline = time.monotonic() + SESSION_LIMIT
        try:
            for n, arm in waves:
                if (RUN / "STOP").exists() or aborted() or time.monotonic() >= deadline:
                    state["status"] = "ABORTED" if aborted() else "STOPPED"
                    return
                run_wave(plan, n, arm, state, session, env, oracle, lock_fd, deadline, aborted)
                print(f"COHORT_VERIFIED {named_wave(n, arm)}", flush=True)
            if aborted():
                raise RuntimeError("Emergency abort before final publication")
            state["status"] = "CERN_EOS_CONCURRENT_DATA_VERIFIED"
            state["fresh_workers"] = WORKERS_PER_ARM
            state["replay_workers"] = WORKERS_PER_ARM
            state["concurrency_levels"] = list(LADDER)
            state["physics"] = "PASS"
            print(f"CERN_EOS_CONCURRENT_DATA_VERIFIED fresh_workers={WORKERS_PER_ARM} "
                  f"replay_workers={WORKERS_PER_ARM} concurrency_levels=1,4,8,16 physics=PASS")
        except BaseException as error:
            state["status"] = "ABORTED" if aborted() else "FAILED"
            state["error"] = str(error)
            raise
        finally:
            record["ended_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            write_state(state)


def stop(expected, abort):
    state = run_state(expected)
    if state["status"] != "RUNNING":
        raise ValueError("No active run in the current qualification directory")
    marker = RUN / ("ABORT" if abort else "STOP")
    write_json(marker, {"plan_id": expected})
    if abort:
        for n, arm in ORDER:
            key = named_wave(n, arm)
            entry = state["cohorts"].get(key, {})
            for i, stamp in enumerate(entry.get("active", [])[:n]):
                exact_timeout_signal(stamp, signal.SIGTERM, RUN / key / f"worker-{i + 1:02d}")
    print(marker.name + "_REQUESTED")


def results_markdown(state):
    lines = ["# CERN EOS measured cohorts", "", f"Status {state['status']}", "",
             "| Workers | Arm | Session | Cohort wall | Median wall | p95 wall | Total CPU | XRootD payload | Errors | Physics |",
             "|---:|---|---:|---:|---:|---:|---:|---:|---:|---|"]
    for n, arm in ORDER:
        entry = state["cohorts"].get(named_wave(n, arm))
        if entry and entry["status"] == "PASS":
            lines.append(f"| {n} | {arm} | {entry['session']} | {entry['cohort_wall_s']:.2f} s | "
                         f"{entry['median_wall_s']:.2f} s | {entry['p95_wall_s']:.2f} s | "
                         f"{entry['total_cpu_s']:.2f} s | {entry['xrdcl_payload_bytes']} B | "
                         f"{entry['errors']} | PASS |")
    return "\n".join(lines) + "\n"


def archive(expected):
    with run_lock():
        state = run_state(expected)
        members = [(RUN / "plan.json", True), (RUN / "state.json", True)]
        for n, arm in ORDER:
            key = named_wave(n, arm)
            if key in state["cohorts"]:
                area = RUN / key
                required = state["cohorts"][key]["status"] == "PASS"
                members.append((area / "cohort.json", required))
                for i in range(n):
                    members.extend((area / f"worker-{i + 1:02d}" / name, required) for name in
                                   ("worker.log", "time.txt", "events.txt", "receipt.json"))
        summary = results_markdown(state).encode()
        result = AREA / "cern-eos-concurrency-evidence.tar.gz"
        # Unique for each exported snapshot. Users can keep an interrupted
        # archive and export the completed/extended run under a new name.
        if result.exists():
            result = AREA / f"cern-eos-concurrency-evidence-{time.time_ns()}.tar.gz"
        with result.open("xb") as target, tarfile.open(fileobj=target, mode="w:gz") as bundle:
            for path, required in members:
                if path.resolve() != path:
                    raise ValueError("Unexpected evidence path")
                if not path.exists() and not required:
                    continue  # An aborted wave can lack some receipts.
                if not path.is_file() or path.stat().st_nlink != 1:
                    raise ValueError("Expected a private regular evidence file")
                bundle.add(path, arcname=str(path.relative_to(RUN)))
            info = tarfile.TarInfo("results.md")
            info.size = len(summary)
            bundle.addfile(info, BytesIO(summary))
        print(f"{file_digest(result)}  {result}")


def cleanup(expected, evidence, expected_sha):
    with run_lock():
        state = run_state(expected)
        if state["status"] != "CERN_EOS_CONCURRENT_DATA_VERIFIED":
            raise ValueError("Keep raw outputs until qualification completes")
        if pending_waves(state):
            raise ValueError("Cannot clean an incomplete ladder")
        if (evidence.resolve() != evidence or evidence.parent != AREA or
                not re.fullmatch(r"cern-eos-concurrency-evidence(?:-\d+)?\.tar\.gz", evidence.name) or
                file_digest(evidence) != expected_sha):
            raise ValueError("Use a verified evidence archive from this run")
        outputs = [RUN / named_wave(n, arm) / f"worker-{i+1:02d}" / "output.root"
                   for n, arm in ORDER for i in range(n)]
        if any(output.resolve() != output for output in outputs):
            raise ValueError("Unexpected local cleanup path")
        with tarfile.open(evidence) as bundle:
            if json.load(bundle.extractfile("state.json")) != state:
                raise ValueError("Archive does not contain the completed run receipt")
            for output in outputs:
                key, name = output.parent.parent.name, output.parent.name
                member = str((output.parent / "receipt.json").relative_to(RUN))
                data = bundle.extractfile(member).read()
                receipt = read(output.parent / "receipt.json")
                if (json.loads(data) != receipt or file_digest(output.parent / "receipt.json")
                        != state["cohorts"][key]["receipt_index"][name]):
                    raise ValueError("Archive lacks a committed worker receipt")
                if output.exists() and file_digest(output) != receipt["output_sha256"]:
                    raise ValueError(f"Local output has changed: {output}")
        for output in outputs:
            output.unlink(missing_ok=True)
        print("LOCAL_ROOT_OUTPUTS_CLEANED")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    make = commands.add_parser("prepare")
    make.add_argument("--output", type=Path, required=True)
    for verb in ("show-plan", "preflight", "dry-run", "launch", "status", "stop", "abort", "package", "cleanup"):
        cmd = commands.add_parser(verb)
        cmd.add_argument("--plan", type=Path, required=True)
        cmd.add_argument("--expect", required=True)
        if verb == "launch":
            cmd.add_argument("--approve", required=True)
            cmd.add_argument("--resume", action="store_true")
        elif verb == "cleanup":
            cmd.add_argument("--archive", type=Path, required=True)
            cmd.add_argument("--sha256", required=True)
    args = parser.parse_args()
    try:
        if args.action == "prepare":
            print(prepare(args.output)["plan_id"])
            return
        plan = load_plan(args.plan, args.expect)
        if args.action == "show-plan":
            print(json.dumps(plan, indent=2))
        elif args.action in ("preflight", "dry-run"):
            if args.action == "preflight":
                with run_lock():
                    result, _ = preflight(plan, True)
            else:
                result = preflight(plan, False)
            print(json.dumps(result))
        elif args.action == "launch":
            launch(plan, args.expect, args.approve, args.resume)
        elif args.action == "status":
            print(json.dumps(run_state(args.expect), indent=2))
        elif args.action == "package":
            archive(args.expect)
        elif args.action == "cleanup":
            cleanup(args.expect, args.archive, args.sha256)
        else:
            stop(args.expect, args.action == "abort")
    except (OSError, RuntimeError, KeyError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(2, f"Qualification stopped: {error}\n")


if __name__ == "__main__":
    main()
