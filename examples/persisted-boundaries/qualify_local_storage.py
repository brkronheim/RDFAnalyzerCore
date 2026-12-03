"""Plan or explicitly launch the bounded, node-local Boundary D I/O qualification."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import sys
from threading import Event
import time

from rdfproduction.joint_rows import open_request, read
from run_bundle import content_digest, file_digest, write_json

LADDER = (1, 4, 8)
EDIT = "2,1,1,*,3"
SITE = "hepcms-rubin.umd.edu"
DEVICE = "/dev/mapper/rubin-rubin"
LOCAL_DATA = Path("/data")
DEADLINE = 90


def available_cores():
    groups = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        topology = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        ids = tuple((topology / name).read_text().strip() for name in ("physical_package_id", "core_id"))
        groups.setdefault(ids, cpu)
    return tuple(groups.values())


def plan(args):
    with open_request(args.request) as (request, config, scope, lease):
        if int(config.get("threads", 1)) != 1:
            raise ValueError("The facility baseline requires one native slot")
        product = read(args.product / "product.json")
        if request["scope_id"] != product["scope_id"]:
            raise ValueError("Fresh and persisted arms cover different inputs")
        return {
            "version": 1, "site": SITE, "device": DEVICE, "ladder": LADDER, "deadline_s": DEADLINE,
            "request": str(args.request.resolve()), "request_sha256": file_digest(args.request),
            "product": str(args.product.resolve()), "product_id": product["product_id"],
            "projector": str(args.projector.resolve()), "projector_sha256": file_digest(args.projector),
            "reference": str(args.reference.resolve()), "reference_sha256": file_digest(args.reference),
            "comparator": str(args.comparator.resolve()), "comparator_sha256": file_digest(args.comparator),
            "source": str(lease.path), "source_bytes": scope["bytes"], "scope": request["scope_id"],
            "prepared_store_id": request["store_id"],
            "source_root_bytes_per_worker_pilot": 12952674,
            "rows_bytes": (args.product / "native/rows.root").stat().st_size,
            "product_bytes": sum((args.product / name).stat().st_size for name in product["files"])
                             + (args.product / "product.json").stat().st_size,
            "runtime": read(args.runtime), "edit": EDIT, "slots": 1,
        }


def preflight(spec, base):
    if socket.getfqdn() != SITE:
        raise ValueError(f"Run this node-local qualification on {SITE}")
    for entry in ("source", "product", "reference"):
        if not Path(spec[entry]).resolve(strict=True).is_relative_to(LOCAL_DATA):
            raise ValueError(f"{entry} must reside on /data")
    target = base.resolve()
    if not target.is_relative_to(LOCAL_DATA) or not target.parent.is_dir():
        raise ValueError("Use a fresh output directory directly under a prepared /data directory")
    mount = subprocess.check_output(["/usr/bin/findmnt", "-T", target.parent, "-nro", "SOURCE,FSTYPE"]).decode().split()
    if mount != [DEVICE, "ext4"]:
        raise ValueError(f"Expected local ext4 on {DEVICE}, saw {mount}")
    if shutil.disk_usage(target.parent).free < 2 * 1024**3:
        raise ValueError("Allow at least 2 GiB free space before launch")
    mem = int(re.search(r"^MemAvailable:\s+(\d+)", Path("/proc/meminfo").read_text(), re.M)[1])
    if mem < 10 * 1024**2 or len(available_cores()) < max(LADDER):
        raise ValueError("Need 10 GiB available RAM and eight distinct physical CPU cores")
    if Path(spec["source"]).stat().st_size != spec["source_bytes"]:
        raise ValueError("Prepared input size changed")
    for path in ("request", "projector", "reference", "comparator"):
        key = f"{path}_sha256"
        if file_digest(spec[path]) != spec[key]:
            raise ValueError(f"Changed {path} since the plan was approved")
    current = read(Path(spec["product"]) / "product.json")
    if current["product_id"] != spec["product_id"]:
        raise ValueError("Wrong persisted product")
    with open_request(spec["request"]) as (_, _, _, lease):
        lease.check()
    print(f"preflight=PASS site={SITE} device={DEVICE} max_workers={max(LADDER)} submission=none", flush=True)


def invoke(command, out, cpu, runtime, abort, pass_fds=()):
    time_command = ["/usr/bin/time", "-f", "wall=%e user=%U sys=%S peak_kib=%M", "-o", out / "time.txt"]
    with (out / "worker.log").open("w") as log:
        proc = subprocess.Popen([*time_command, "/usr/bin/taskset", "-c", str(cpu), *command],
                                env=runtime, cwd=out, stdout=log, stderr=subprocess.STDOUT,
                                start_new_session=True, pass_fds=pass_fds)
        until = time.monotonic() + DEADLINE
        while proc.poll() is None:
            if abort.wait(0.2) or time.monotonic() >= until:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.wait()
                raise RuntimeError(f"Stopped worker {out.name} at an abort or timeout")
        if proc.returncode != 0:
            raise RuntimeError(f"Worker failed: {out}/worker.log, exit {proc.returncode}")


def worker(spec, arm, out, cpu, abort):
    out.mkdir()
    runtime = {**spec["runtime"], "HOME": str(out), "TMPDIR": str(out), "PYTHONDONTWRITEBYTECODE": "1"}
    start = time.monotonic()
    if arm == "fresh":
        with open_request(spec["request"]) as (request, config, _, lease):
            config.update(fileList=str(lease.fd_path), saveDirectory=str(out),
                          saveFile=str(out / "unused-skim.root"), metaFile=str(out / "fresh.root"),
                          observationalPlan="disabled", vjetJointIterationEdits=spec["edit"])
            for key in ("observationalPlanFile", "vjetJointIterationRowsFile"):
                config.pop(key, None)
            # The analysis resolves its trigger legs from the bundle cwd.
            original = Path(request["stage"]) / "resources/bundle"
            write_json(out / "worker.yaml", config)
            invoke(["/bin/bash", "-c", 'cd -- "$1" && exec "$2" "$3"', "worker", original,
                    request["worker"], out / "worker.yaml"], out, cpu, runtime, abort, (lease.fd,))
        result = out / "fresh.root"
    else:
        invoke(["python3", "-m", "rdfproduction.joint_rows", "replay", spec["product"],
                out / "projection", "--expect", spec["product_id"], "--projector", spec["projector"],
                "--slots", "1", "--edit", spec["edit"]], out, cpu, runtime, abort)
        result = out / "projection/joint.root"
    log = (out / "worker.log").read_text()
    root_reads = re.findall(r"process_ROOT_bytes_read=(\d+)|\"input_bytes\":(\d+)", log)
    return {"worker": out.name, "cpu": cpu, "wall_s": time.monotonic() - start,
            "usage": (out / "time.txt").read_text().strip(),
            "root_bytes": max((int(a or b) for a, b in root_reads), default=None),
            "output": str(result), "output_bytes": result.stat().st_size}


def verify_outputs(spec, outputs):
    import ROOT
    module_spec = spec_from_file_location("compare_worker_products", spec["comparator"])
    comparator = module_from_spec(module_spec)
    module_spec.loader.exec_module(comparator)

    def signature(path):
        with ROOT.TFile.Open(str(path)) as opened:
            return (json.loads(str(opened.Get("__vjet_joint_schema_v1").GetString())),
                    *(comparator.histogram_signature(opened.Get(key)) for key in ("vjet_joint_count", "vjet_joint_sumw")))

    expected = signature(spec["reference"])
    for item in outputs:
        if signature(item["output"]) != expected:
            raise ValueError(f"Terminal joint bank differs for {item['worker']}")


def launch(spec, out, plan_id):
    from rdfproduction.joint_rows import verify

    preflight(spec, out)
    verify(spec["product"], expected=spec["product_id"], request=spec["request"])
    out.mkdir(exist_ok=False)
    write_json(out / "runner.json", {"pid": os.getpid(), "plan": plan_id, "host": socket.getfqdn()})
    report = {"plan": plan_id, "host": socket.getfqdn(), "cohorts": [], "status": "RUNNING"}
    abort = Event()
    signal.signal(signal.SIGTERM, lambda *_: abort.set())
    signal.signal(signal.SIGINT, lambda *_: abort.set())
    raw = out / "raw"
    raw.mkdir()
    try:
        for index, count in enumerate(LADDER):
            for arm in (("fresh", "replay") if index % 2 == 0 else ("replay", "fresh")):
                if abort.is_set() or (out / "STOP").exists():
                    report["status"] = "STOPPED"
                    return
                start = time.monotonic()
                with ThreadPoolExecutor(count) as pool:
                    jobs = [pool.submit(worker, spec, arm, raw / f"{arm}-{count}-{i}", cpu, abort)
                            for i, cpu in enumerate(available_cores()[:count])]
                    try:
                        results = [job.result() for job in jobs]
                    except BaseException:
                        abort.set()
                        raise
                finished = time.monotonic()
                verify_outputs(spec, results)
                wall = finished - start
                known_reads = [item["root_bytes"] for item in results if item["root_bytes"] is not None]
                root_bytes = sum(known_reads) if len(known_reads) == count else None
                report["cohorts"].append({
                    "arm": arm, "size": count, "validated": True, "cohort_wall_s": wall, "workers": results,
                    "root_bytes": root_bytes, "root_bytes_per_s": None if root_bytes is None else root_bytes / wall,
                    "output_bytes": sum(item["output_bytes"] for item in results),
                })
                write_json(out / "report.json", report)
        report["status"] = "UMD_LOCAL_DATA_VERIFIED"
    except BaseException as failure:
        report.update(status="FAILED", error=str(failure))
        raise
    finally:
        write_json(out / "report.json", report)
        (out / "runner.json").unlink(missing_ok=True)
        print(report["status"], flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    choices = parser.add_subparsers(dest="operation", required=True)
    make = choices.add_parser("prepare")
    for key in ("request", "product", "projector", "reference", "comparator", "runtime", "plan"):
        make.add_argument("--" + key, type=Path, required=True)
    for operation in ("preflight", "launch"):
        run = choices.add_parser(operation)
        run.add_argument("--plan", type=Path, required=True)
        run.add_argument("--work", type=Path, required=True)
        if operation == "launch":
            run.add_argument("--approve", required=True, help="Independent approval token: RUN-LOCAL-UMD/<plan ID>")
    args = parser.parse_args()
    if args.operation == "prepare":
        if args.plan.exists():
            parser.error("Plan exists; choose a fresh plan pathname")
        spec = plan(args)
        pin = content_digest(spec)
        write_json(args.plan, {"plan_id": pin, "plan": spec})
        print(f"plan_id={pin}")
        return
    doc = read(args.plan)
    spec = doc["plan"]
    pin = content_digest(spec)
    if (pin != doc["plan_id"] or tuple(spec["ladder"]) != LADDER or spec["deadline_s"] != DEADLINE
            or spec["site"] != SITE or spec["device"] != DEVICE or spec["edit"] != EDIT or spec["slots"] != 1):
        parser.error("Plan digest or execution limits changed")
    if args.operation == "preflight":
        preflight(spec, args.work)
    elif args.approve == "RUN-LOCAL-UMD/" + pin:
        launch(spec, args.work.resolve(), pin)
    else:
        parser.error("Explicit approval for this exact plan is required")


if __name__ == "__main__":
    main()
