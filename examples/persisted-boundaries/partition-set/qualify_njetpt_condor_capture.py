#!/usr/bin/python3
"""Prepare and explicitly gate a Rubin-local HTCondor Boundary D capture trial."""

import argparse
import contextlib
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import pwd
import re
import resource
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
import uuid

CORE = Path(__file__).resolve().parents[3] / "core/python"
SCHEMA = "rdf-njetpt-condor-capture-qualification-v2"
HOST = "hepcms-rubin.umd.edu"
BASE = Path("/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-target-scale/condor")
POOL = "hepcms-ce2.privnet"
CONDOR_MACHINE = "hepcms-rubin.privnet"
SCHEDD = "hepcms-rubin.privnet"
OPTIONS = ["-pool", POOL, "-name", SCHEDD]
MAX_ACTIVE = 2
MAX_JOBS = 4
MAX_RETRIES = 1
MAX_RUNTIME = 2700
DEADLINE = 14400
PRIVATE_ALIASES = ("rdfseal", "rdfproduct-core")
MEMORY_MB = 3000
DISK_MB = 4096
ATTRS = ("Owner,RDFBoundaryDRun,RDFBoundaryDAttempt,RDFBoundaryDTask,ClusterId,ProcId,GlobalJobId,"
         "JobStatus,QDate,JobStartDate,JobCurrentStartDate,JobCurrentStartExecutingDate,EnteredCurrentStatus,"
         "CompletionDate,RemoteHost,LastRemoteHost,RemoteWallClockTime,RemoteUserCpu,RemoteSysCpu,"
         "NumJobStarts,NumShadowStarts,HoldReason,HoldReasonCode,RemoveReason,ExitCode,ExitBySignal,BytesSent,BytesRecvd")
SUCCESS = "HTCONDOR_BOUNDARY_D_CAPTURE_VERIFIED"
APPROVAL = "RUN-HTCONDOR-BOUNDARY-D-CAPTURE"
FINISHED = {"verified", "failed", "removed", "invalid-product"}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def read(path):
    return json.loads(Path(path).read_bytes())


def write(path, doc):
    path = Path(path)
    fd, tmp = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(doc, f, indent=2, sort_keys=True, allow_nan=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def identity(doc):
    return hashlib.sha256(json.dumps(doc, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def digest(path):
    result = hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            result.update(chunk)
    return result.hexdigest()


def now():
    return int(time.time())


def owner():
    return pwd.getpwuid(os.getuid()).pw_name


def clean_path(path):
    path = Path(path).resolve()
    require(re.fullmatch(r"[/a-zA-Z0-9_.-]+", str(path)), f"Unsafe plan path: {path}")
    return path


def command(args, *, lock=None):
    result = subprocess.run(args, text=True, capture_output=True, timeout=120,
                            pass_fds=() if lock is None else (lock.fileno(),))
    if result.returncode:
        raise RuntimeError(f"{args[0]} failed ({result.returncode}): {result.stderr.strip()}")
    return result.stdout.strip()


def condor(name, *args, lock=None):
    return command(["/usr/bin/" + name, *OPTIONS, *map(str, args)], lock=lock)


def files_size(root):
    return sum(p.stat().st_size for p in Path(root).rglob("*") if p.is_file())


def read_task(path):
    task = read(path)
    require(re.fullmatch("[0-9a-f]{64}", task["task_id"]) and
            task["task_id"] == identity({k: v for k, v in task.items() if k != "task_id"}),
            "Task identity differs from approved scientific recipe")
    return task


def core_manifest():
    # Pin the Python modules eligible for capture imports, independent of caches
    # and documentation changes in the worktree on the shared host.
    files = sorted(path for path in CORE.rglob("*.py") if "__pycache__" not in path.parts)
    require(files and all(path.is_file() and not path.is_symlink() for path in files),
            "Core capture module inventory is missing or ambiguous")
    return {str(path.relative_to(CORE)): digest(path) for path in files}


def verify_core(plan):
    require(core_manifest() == plan["core_python_manifest"], "Pinned Core capture modules changed")


def capture_metrics(path):
    log = Path(path).read_text().splitlines()
    names = ("vjet_capture_timing", "vjet_whole_timing")
    records = [[json.loads(line[len(key)+1:]) for line in log if line.startswith(key + "=")] for key in names]
    require(all(len(rows) == 1 for rows in records), "Expected one measured native timing record per capture")
    return tuple(rows[0] for rows in records)


def mount_id(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        return next(line.split()[1] for line in Path(f"/proc/self/fdinfo/{fd}").read_text().splitlines()
                    if line.startswith("mnt_id:"))
    finally:
        os.close(fd)


def directory_inode(path):
    st = Path(path).stat()
    return [st.st_dev, st.st_ino]


def set_private_aliases(plan):
    """Restore pinned runtime locations inside the starter's private /tmp."""
    current = mount_id("/tmp")
    mounts = (line.partition(" - ")[0].split() for line in Path("/proc/self/mountinfo").read_text().splitlines())
    require(current != plan["submit_tmp_mount_id"] and directory_inode("/tmp") != plan["submit_tmp_inode"] and any(
        row[0] == current and row[4] == "/tmp" for row in mounts),
        "Worker must have a dedicated /tmp mount before activating runtime aliases")
    capsule = Path(plan["capsule"])
    for name in PRIVATE_ALIASES:
        target = capsule / name
        require(target.is_dir() and target.resolve() == target, f"Missing shared runtime directory: {target}")
        (Path("/tmp") / name).symlink_to(target, target_is_directory=True)


def prepare(path, runtime, jobs, dry_fixture, capsule):
    sys.path.insert(0, str(CORE))
    from rdfproduction.prepared_input import local_mount_origin

    shared = Path("/data")
    capsule = clean_path(capsule)
    require(all(p.is_relative_to(shared) for p in (capsule, CORE, Path(__file__).resolve())),
            "Launcher, Core and runtime capsule must be visible on shared Rubin /data")
    require(all((capsule / name).is_dir() for name in PRIVATE_ALIASES), "Runtime capsule layout is incomplete")
    mount_origins = {}
    require(3 <= len(jobs) <= MAX_JOBS, "Prepare three or four capture jobs for at least two waves")
    targets = []
    for i, (task_path, ref_path, useful) in enumerate(jobs):
        task_path, ref_path = map(clean_path, (task_path, ref_path))
        ref = read(ref_path / "product.json")
        task = read_task(task_path)
        recipe = task["recipe"]
        size = files_size(ref_path)
        useful = float(useful)
        log = ref_path / "native/worker.log"
        timing, native = capture_metrics(log)
        require(math.isfinite(useful) and abs(timing["run_cpu_s"] - useful) <= 1,
                "Selected work must match the measured useful CPU in the native capture log")
        useful = timing["run_cpu_s"]
        require((dry_fixture or 480 <= useful <= 1800) and math.isfinite(useful) and useful > 0,
                "A real qualification needs 8–30 minutes measured useful CPU per job")
        require(size > 0 and ref["recipe_id"] == recipe["recipe_id"] and ref["shard_id"] == recipe["shard_id"],
                "Expected a reference capture of the exact shard recipe")
        source_descriptors = recipe["sources"]
        require(len(source_descriptors) <= 64, "Trial cap is 64 files per capture")
        source_paths = [read(row["request"])["source_locator"] for row in task["requests"].values()]
        for source in source_paths:
            origin = local_mount_origin(source)
            mount_origins[origin["mount_id"]] = origin
        targets.append({
            "ordinal": i + 1, "task": str(task_path), "task_sha256": digest(task_path), "task_id": task["task_id"],
            "reference": str(ref_path), "reference_product_id": ref["product_id"], "science_id": ref["science_id"],
            "reference_log_sha256": digest(log),
            "dependency_sha256": ref["dependency_sha256"], "sample": recipe["sample"], "era": recipe["era"],
            "shard_id": recipe["shard_id"], "sources": source_descriptors,
            "source_paths": source_paths,
            "input_bytes": sum(f["bytes"] for f in source_descriptors.values()),
            "admitted_rows": ref["rows"], "output_bytes": size, "expected_useful_cpu_s": useful,
            "expected_native_cpu_s": native["worker_cpu_s"], "expected_native_wall_s": native["worker_wall_s"],
            "expected_root_read_bytes": native["root_bytes"],
        })
    require(len({tuple(sorted(row["sources"])) for row in targets}) == len({row["shard_id"] for row in targets}),
            "Inconsistent membership among trial repetitions")
    runtime = clean_path(runtime)
    plan = {"schema": SCHEMA, "run_tag": uuid.uuid4().hex, "owner": owner(), "uid": os.getuid(),
            "host": HOST, "condor_machine": CONDOR_MACHINE, "pool": POOL, "schedd": SCHEDD,
            "capsule": str(capsule), "submit_tmp_mount_id": mount_id("/tmp"),
            "submit_tmp_inode": directory_inode("/tmp"), "mount_origins": mount_origins,
            "runtime": str(runtime), "runtime_sha256": digest(runtime),
            "tool_sha256": digest(__file__), "core": str(CORE), "core_python_manifest": core_manifest(),
            "core_revision": command(["/usr/bin/git", "-C", str(CORE.parents[1]), "rev-parse", "HEAD"]),
            "created_s": now(), "slots": MAX_ACTIVE, "retry_budget": MAX_RETRIES, "dry_only": bool(dry_fixture),
            "request_memory_mb": MEMORY_MB, "request_disk_mb": DISK_MB, "job_runtime_limit_s": MAX_RUNTIME,
            "run_deadline_s": DEADLINE, "jobs": targets}
    root = clean_path(path)
    require(root.is_relative_to(BASE) and root != BASE, "Use a new named pilot directory under the Boundary D gate")
    root.mkdir(mode=0o700, parents=True)
    plan["path"] = str(root)
    key = identity(plan)
    write(root / "plan.json", plan | {"plan_id": key})
    (root / "plan-id").write_text(key + "\n")
    return key


def load(root, expect):
    root = clean_path(root)
    require(root.is_relative_to(BASE) and root != BASE, "Unexpected pilot directory")
    body = read(root / "plan.json")
    key = body.pop("plan_id")
    require(key == expect == identity(body) and body["schema"] == SCHEMA, "Plan approval pin mismatch")
    require(body["path"] == str(root) and body["tool_sha256"] == digest(__file__) and body["core"] == str(CORE),
            "Plan tool, Core or location changed")
    require(re.fullmatch(r"[0-9a-f]{32}", body["run_tag"]) and re.fullmatch(r"[a-zA-Z0-9_.-]+", body["owner"]),
            "Unsafe scheduler scope")
    require(body["host"] == HOST and body["owner"] == owner() and body["uid"] == os.getuid() and
            body["condor_machine"] == CONDOR_MACHINE and body["pool"] == POOL and body["schedd"] == SCHEDD,
            "Pilot is restricted to the pinned Rubin host, Condor identities and submit owner")
    require(body["slots"] == MAX_ACTIVE and body["retry_budget"] == MAX_RETRIES and
            3 <= len(body["jobs"]) <= MAX_JOBS and [j["ordinal"] for j in body["jobs"]] == list(range(1, len(body["jobs"])+1)),
            "Unsafe logical jobs or retry budget")
    require(body["request_memory_mb"] == MEMORY_MB and body["request_disk_mb"] == DISK_MB and
            body["job_runtime_limit_s"] == MAX_RUNTIME and body["run_deadline_s"] == DEADLINE,
            "Resource request differs from pilot limits")
    return root, body | {"plan_id": key}


def pinned_environment(plan):
    require(digest(plan["runtime"]) == plan["runtime_sha256"], "Pinned Python/native runtime changed")
    env = read(plan["runtime"])
    python = shutil.which("python3", path=env["PATH"])
    require(python and all(isinstance(v, str) for v in env.values()), "Missing pinned Python")
    return python, env


def stable_host(plan):
    require(socket.getfqdn() == plan["host"], "Prepared leases can only run on the pinned Rubin host")
    require(os.getuid() == plan["uid"], "Scheduler did not run as the prepared input owner")


def env_child(root, plan, name, *more):
    python, env = pinned_environment(plan)
    argv = [python, str(Path(__file__).resolve()), name, str(root), "--expect", plan["plan_id"], *map(str, more)]
    return argv, env


def worker_preflight(plan):
    """Verify prior reference and hold all prepared source descriptors without copying them."""
    stable_host(plan)
    verify_core(plan)
    sys.path.insert(0, plan["core"])
    from rdfproduction import joint_rows_whole as whole
    from rdfproduction import joint_rows_capture as native
    from run_bundle import content_digest

    checked = {}
    for job in plan["jobs"]:
        if job["task"] in checked:
            require(checked[job["task"]] == job["science_id"], "Repeated task has a different scientific oracle")
            continue
        reference = whole.verify(job["reference"], job["reference_product_id"])
        require(reference["science_id"] == job["science_id"] and
                digest(Path(job["reference"]) / "native/worker.log") == job["reference_log_sha256"],
                "Reference scientific identity or measured native timings changed")
        require(digest(job["task"]) == job["task_sha256"], "Task file changed")
        task = read_task(job["task"])
        whole._checked_task_recipe(task)
        with whole._open_members(task, task["recipe"], mount_origins=plan["mount_origins"]) as (
                (stage, worker, cfg), leases, proofs):
            first = next(iter(leases.values()))
            runtime = native.locked_runtime()
            lock = native.lock_upstream(Path(stage), Path(worker),
                                        dict(cfg, fileList=first[0].fd_path), runtime, first)
            for proof in proofs:
                per_file = lock | {"input": proof["scope"]["input"]["sha256"]}
                require(content_digest({"lock": per_file, "scope": proof["scope"]}) == proof["request_id"],
                        "Source request/runtime changed before scheduling")
        checked[job["task"]] = job["science_id"]
    print(json.dumps({"verified_distinct_tasks": len(checked), "dry_only": plan["dry_only"],
                      "prepared_sources_reimported": 0, "host": socket.getfqdn(),
                      "uid": os.getuid(), "startup_environment_verified": True,
                      "private_tmp_mount_id": mount_id("/tmp"), "lease_mount_origins": plan["mount_origins"]}))


def preflight(root, plan):
    # Simulate the starter's fresh /tmp with a private mount namespace.
    with tempfile.TemporaryDirectory(prefix="namespace-preflight-", dir=root) as scratch:
        entry = ["/usr/bin/python3", str(Path(__file__).resolve()), "_preflight_entry", str(root),
                 "--expect", plan["plan_id"]]
        argv = ["/usr/bin/unshare", "--user", "--map-current-user", "--mount", "--propagation", "private",
                "/bin/sh", "-c", 'mount --bind "$1" /tmp && shift && exec "$@"', "namespace-preflight",
                scratch, *entry]
        proc = subprocess.run(argv, capture_output=True, text=True, timeout=240)
        require(proc.returncode == 0, f"Private mount namespace preflight failed: {proc.stderr.strip()}")
        report = json.loads(proc.stdout)
    require(shutil.disk_usage(root).free >= (MAX_ACTIVE * DISK_MB + 8192) * 1024**2, "Inadequate local scratch")
    return report | {"submission_commands": 0, "scheduler_queries": 0,
                     "upper_bound_source_bytes_all_attempts":
                         sum(row["input_bytes"] for row in plan["jobs"]) + max(row["input_bytes"] for row in plan["jobs"]),
                     "expected_reference_output_bytes": sum(row["output_bytes"] for row in plan["jobs"])}


def scope(plan):
    return f'Owner =?= "{plan["owner"]}" && RDFBoundaryDRun =?= "{plan["run_tag"]}"'


def attempt_token(plan, job, attempt):
    return f'{plan["run_tag"]}-{job:02d}-{attempt}'


def submit_file(root, plan, job, attempt, created):
    require(type(job) is int and 1 <= job <= len(plan["jobs"]) and attempt in (1, 2),
            "Unexpected work ordinal or retry")
    attempt_id = attempt_token(plan, job, attempt)
    path = root / attempt_id
    return f"""universe = vanilla
executable = /usr/bin/python3
arguments = {Path(__file__).resolve()} _entry {root} --expect {plan["plan_id"]} --job {job} --attempt {attempt}
initialdir = {path}
getenv = False
should_transfer_files = NO
transfer_executable = False
output = {path}/stdout.txt
error = {path}/stderr.txt
log = {path}/events.log
request_cpus = 1
request_memory = {MEMORY_MB}MB
request_disk = {DISK_MB}MB
requirements = (TARGET.Machine =?= "{CONDOR_MACHINE}") && (TARGET.Arch == "X86_64") && (TARGET.OpSys == "LINUX")
+MaxRuntime = {MAX_RUNTIME}
+RDFBoundaryDRun = "{plan["run_tag"]}"
+RDFBoundaryDAttempt = "{attempt_id}"
+RDFBoundaryDTask = "{plan["jobs"][job-1]["task_id"]}"
+JobBatchName = "rdf-boundary-d-{plan["run_tag"]}"
periodic_remove = (time() >= {created + DEADLINE}) || (JobStatus == 2 && time() - JobCurrentStartDate > {MAX_RUNTIME}) || (JobStatus == 5 && time() - EnteredCurrentStatus > 300) || (NumJobStarts > 1)
on_exit_remove = True
queue
"""


def worker(root, plan, job_ordinal, attempt):
    stable_host(plan)
    verify_core(plan)
    require(not plan["dry_only"], "Offline smoke plans cannot execute scheduled work")
    require(type(job_ordinal) is int and 1 <= job_ordinal <= len(plan["jobs"]) and attempt in (1, 2),
            "Unexpected worker attempt")
    token = attempt_token(plan, job_ordinal, attempt)
    d = root / token
    launch = read(root / "run.json")
    require(launch["plan_id"] == plan["plan_id"] and any(a["token"] == token for a in launch["attempts"]),
            "Worker must have a reserved local dispatch intent")
    require(Path.cwd() == d and not (d / "receipt.json").exists(), "Unexpected worker destination")
    # A scheduler restart may revisit this working directory after eviction.
    # Only the first execution is allowed to read prepared inputs.
    with (d / "worker-start.json").open("x") as start:
        json.dump({"time_s": now(), "host": socket.getfqdn(), "pid": os.getpid()}, start)
        start.flush()
        os.fsync(start.fileno())
    job = plan["jobs"][job_ordinal - 1]
    require(digest(job["task"]) == job["task_sha256"], "Task bytes changed")
    sys.path.insert(0, plan["core"])
    from rdfproduction import joint_rows_whole as whole

    started = time.monotonic()
    epoch = now()
    product = d / "product"
    report = whole.capture(job["task"], job["task_id"], product, mount_origins=plan["mount_origins"])
    published = time.monotonic()
    body = whole.verify(product, report["product_id"])
    require(body["science_id"] == job["science_id"] and body["dependency_sha256"] == job["dependency_sha256"] and
            body["rows"] == job["admitted_rows"], "Remote capture disagrees with the exact local science oracle")
    timing, native = capture_metrics(product / "native/worker.log")
    self_usage = resource.getrusage(resource.RUSAGE_SELF)
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    write(d / "receipt.json", {"status": "verified", "token": token, "task_id": job["task_id"],
          "science_id": body["science_id"], "product_id": body["product_id"], "host": socket.getfqdn(),
          "started_s": epoch, "completed_s": now(), "cpu_s": sum(r.ru_utime + r.ru_stime for r in (self_usage, children)),
          "wall_s": time.monotonic() - started, "capture_wall_s": published - started,
          "verification_wall_s": time.monotonic() - published, "useful_cpu_s": timing["run_cpu_s"],
          "native": native, "timing": timing, "rss_kib": max(self_usage.ru_maxrss, children.ru_maxrss),
          "output_bytes": files_size(product), "input_bytes": job["input_bytes"], "rows": body["rows"],
          "scheduler_cpus_allowed": sorted(os.sched_getaffinity(0))})


def dry_run(root, plan):
    for i in range(1, len(plan["jobs"]) + 1):
        with tempfile.TemporaryDirectory(dir=root) as temp:
            temp = Path(temp)
            text = submit_file(root, plan, i, 1, plan["created_s"]).replace(str(root / attempt_token(plan, i, 1)), str(temp))
            (temp / "candidate.sub").write_text(text)
            command(["/usr/bin/condor_submit", "-single-cluster", "-maxjobs", "1", "-dry-run",
                     str(temp / "candidate.ads"), str(temp / "candidate.sub")])
            ads = (temp / "candidate.ads").read_text()
            require(f'TARGET.Machine =?= "{CONDOR_MACHINE}"' in ads and plan["run_tag"] in ads and re.search(r"(?mi)^RequestCpus\s*=\s*1\s*$", ads)
                    and re.search(r'(?mi)^ShouldTransferFiles\s*=\s*"NO"\s*$', ads),
                    "Generated Condor advertisement lacks the host, namespace or one-slot request")
    return {"result": "OFFLINE_SUBMIT_ADS_VERIFIED", "captures": len(plan["jobs"]),
            "slots": MAX_ACTIVE, "maximum_attempts": len(plan["jobs"]) + MAX_RETRIES, "scheduler_queries": 0,
            "submission_commands": 0, "submit_constraints": scope(plan), "data_transfer": "none; Rubin local lease"}


@contextlib.contextmanager
def locked(root, purpose, blocking=True):
    with (root / (purpose + ".lock")).open("a") as f:
        fcntl.flock(f, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        yield f


def scheduler_ads(name, plan):
    opts = ["-limit", str(MAX_JOBS + MAX_RETRIES + 1)]
    if name == "condor_history":
        opts.extend(("-scanlimit", "4096", "-completedsince", str(plan["created_s"])))
    output = condor(name, "-constraint", scope(plan), "-attributes", ATTRS, "-json", *opts)
    rows = json.loads(output or "[]")
    require(len(rows) <= len(plan["jobs"]) + MAX_RETRIES, "Scheduler surfaced more jobs than the approved budget")
    by_token = {}
    for ad in rows:
        token = ad.get("RDFBoundaryDAttempt")
        require(token not in by_token and ad.get("Owner") == plan["owner"] and ad.get("RDFBoundaryDRun") == plan["run_tag"],
                "Conflicting or foreign scheduler observation")
        by_token[token] = ad
    return by_token


def reconcile(root, plan, state):
    if not state["attempts"]:
        return
    queue = scheduler_ads("condor_q", plan)
    outstanding = {a["token"] for a in state["attempts"] if a["status"] not in FINISHED}
    history = scheduler_ads("condor_history", plan) if outstanding - queue.keys() else {}
    require(set(queue) | set(history) <= {a["token"] for a in state["attempts"]}, "Scheduler observed an unreserved attempt")
    ts = now()
    state["peak_sampled_running"] = max(state["peak_sampled_running"], sum(a["JobStatus"] == 2 for a in queue.values()))
    state["polls"].append({"time_s": ts, "queued": {t: a["JobStatus"] for t, a in queue.items()}})
    for attempt in state["attempts"]:
        if attempt["status"] in FINISHED:
            continue
        token = attempt["token"]
        job = plan["jobs"][attempt["job"] - 1]
        if token not in queue and token not in history:
            continue  # Queue absence cannot release a slot or trigger retry.
        ad = queue.get(token, history.get(token))
        jobid = f'{ad["ClusterId"]}.{ad["ProcId"]}'
        require(ad["GlobalJobId"].startswith(f"{SCHEDD}#{jobid}#") and ad["RDFBoundaryDTask"] == job["task_id"] and
                attempt.get("job_id", jobid) == jobid, "Scheduler identity differs from reserved attempt")
        attempt["job_id"] = jobid
        if token in queue or ad["JobStatus"] not in (3, 4):
            attempt["last_queue_ad"] = ad
            continue
        attempt["history_ad"] = ad
        if ad["JobStatus"] == 3:
            attempt["status"] = "removed"
        elif not ad.get("ExitBySignal") and ad.get("ExitCode") == 0:
            receipt_file = root / token / "receipt.json"
            try:
                receipt = read(receipt_file)
                require(receipt["status"] == "verified" and receipt["science_id"] == job["science_id"] and
                        receipt["token"] == token and receipt["task_id"] == job["task_id"],
                        "Worker receipt mismatches reserved task or oracle")
            except (OSError, KeyError, ValueError) as error:
                attempt.update(status="invalid-product", verification_error=str(error))
            else:
                attempt["status"] = "verified"
        else:
            attempt["status"] = "failed"


def submit_one(root, plan, state, job, attempt, lock):
    token = attempt_token(plan, job, attempt)
    d = root / token
    d.mkdir(mode=0o700)
    submitted = d / "trial.sub"
    submitted.write_text(submit_file(root, plan, job, attempt, state["started_s"]))
    record = {"job": job, "attempt": attempt, "token": token, "status": "intent", "intent_s": now()}
    state["attempts"].append(record)
    write(root / "run.json", state)
    response = condor("condor_submit", "-terse", "-single-cluster", "-maxjobs", "1", submitted, lock=lock)
    text = re.fullmatch(r"([1-9]\d*)\.0(?:\s*-\s*\1\.0)?", response)
    require(text, f"Unresolved Condor submission response: {response!r}")
    record.update({"job_id": f"{text[1]}.0", "status": "submitted", "ack_s": now()})
    write(root / "run.json", state)


def action_to_run(plan, state, stopped):
    entries = state["attempts"]
    outstanding = [a for a in entries if a["status"] not in FINISHED]
    if stopped or len(outstanding) >= MAX_ACTIVE:
        return None
    for j in plan["jobs"]:
        if all(a["job"] != j["ordinal"] for a in entries):
            return j["ordinal"], 1
    # Retry only worker failure confirmed by positive nonzero exit history.
    if sum(a["attempt"] == 2 for a in entries) < MAX_RETRIES:
        failed = [a for a in entries if a["status"] == "failed" and a["attempt"] == 1 and
                  all(b["job"] != a["job"] or b["attempt"] == 1 for b in entries)]
        if failed:
            return failed[0]["job"], 2
    return None


def state_complete(plan, state, stopped):
    records = state["attempts"]
    if any(a["status"] not in FINISHED for a in records):
        return False
    if len({a["job"] for a in records if a["status"] == "verified"}) == len(plan["jobs"]):
        return SUCCESS
    if action_to_run(plan, state, stopped) is None:
        return "STOPPED" if stopped else "INCOMPLETE"
    return False


def watch(root, plan, *, permitted_dispatch):
    with locked(root, "watch", blocking=False):
        while True:
            with locked(root, "actions") as lock:
                state = read(root / "run.json")
                require(state["plan_id"] == plan["plan_id"], "Unexpected pilot state")
                reconcile(root, plan, state)
                stopped = (root / "stop.request").exists() or now() >= state["started_s"] + DEADLINE
                outcome = state_complete(plan, state, stopped or not permitted_dispatch)
                if outcome:
                    state.update(status=outcome, completed_s=now())
                    write(root / "run.json", state)
                    return state
                write(root / "run.json", state)
                action = action_to_run(plan, state, stopped or not permitted_dispatch)
                if action is not None:
                    submit_one(root, plan, state, *action, lock)
                    continue  # Fill the approved two slots without artificial sleeps.
            if now() >= state["started_s"] + DEADLINE + 600:
                raise RuntimeError("Deadline reached with unresolved attempts. Use scoped abort and positive terminal reconciliation.")
            time.sleep(20)


def scheduler_preflight(plan):
    # Runs only inside the exact-token launch path. No jobs are created here.
    schedd = command(["/usr/bin/condor_status", "-pool", POOL, "-schedd", "-constraint",
                      f'Name =?= "{SCHEDD}"', "-limit", "1", "-af", "Name"])
    slots = command(["/usr/bin/condor_status", "-pool", POOL, "-constraint",
                     f'Machine =?= "{CONDOR_MACHINE}" && Arch == "X86_64" && OpSys == "LINUX" && Cpus >= 1 && '
                     f'Memory >= {MEMORY_MB} && Disk >= {DISK_MB * 1024}', "-limit", "2", "-af", "Name"])
    require(schedd == SCHEDD, f"Pinned schedd {SCHEDD} is not advertised by {POOL}")
    require(slots, f"No compatible Rubin worker advertises Machine={CONDOR_MACHINE} in {POOL}")
    return {"schedd": schedd, "compatible_slot_ads": slots.splitlines(),
            "owner": plan["owner"], "condor_version": command(["/usr/bin/condor_version"])}


def launch(root, plan, token):
    require(token == f'{APPROVAL}/{plan["plan_id"]}', "Exact approval token required")
    require(not plan["dry_only"], "Offline smoke plans may never contact the scheduler")
    preflight(root, plan)
    with locked(root, "actions"):
        require(not (root / "run.json").exists() and not (root / "stop.request").exists(),
                "Pilot run namespace already reserved or stopped")
        scheduler = scheduler_preflight(plan)
        write(root / "run.json", {"status": "RUNNING", "plan_id": plan["plan_id"], "started_s": now(),
                                  "scheduler_preflight": scheduler, "attempts": [],
                                  "peak_sampled_running": 0, "polls": []})
    return watch(root, plan, permitted_dispatch=True)


def stop_or_abort(root, plan, abort):
    require((root / "run.json").is_file(), "Pilot has no reserved run to stop")
    write(root / "stop.request", {"plan_id": plan["plan_id"], "requested_s": now(), "abort": abort})
    with locked(root, "actions") as lock:
        require(read(root / "run.json")["plan_id"] == plan["plan_id"], "Unexpected pilot state")
        if abort:
            return condor("condor_rm", "-constraint", scope(plan) + " && member(JobStatus, {1,2,5,6,7})", lock=lock)
    return "STOP_REQUESTED: submitted jobs drain and no new capture is dispatched"


def summarize(root, state):
    outcomes, completed_intervals = [], []
    for a in state["attempts"]:
        h = a["history_ad"]
        receipt = root / a["token"] / "receipt.json"
        began = h.get("JobCurrentStartExecutingDate", h.get("JobCurrentStartDate"))
        end = h.get("CompletionDate")
        if a["status"] == "verified" and began and end and end >= began:
            completed_intervals += [(began, 1), (end, -1)]
        outcomes.append({"token": a["token"], "job_id": a["job_id"], "status": a["status"],
                         "submitted_to_start_s": began - h["QDate"] if began and "QDate" in h else None,
                         "history": h, "receipt": read(receipt) if receipt.is_file() else None})
    overlap = peak = 0
    for _, delta in sorted(completed_intervals):
        overlap += delta
        peak = max(peak, overlap)
    return {"status": state["status"], "plan_id": state["plan_id"], "attempts": outcomes,
            "peak_verified_overlap_from_history": peak,
            "peak_sampled_running": state["peak_sampled_running"],
            "wall_from_first_submit_intent_s": state["completed_s"] - state["started_s"]}


def package(root, plan):
    state = read(root / "run.json")
    require(state["plan_id"] == plan["plan_id"] and "completed_s" in state and
            all(a["status"] in FINISHED for a in state["attempts"]), "Need positive terminal observations before packaging")
    write(root / "summary.json", summarize(root, state))
    archive = root / "boundary-d-condor-evidence.tar.gz"
    fd, name = tempfile.mkstemp(dir=root, suffix=".tar.gz")
    os.close(fd)
    try:
        with tarfile.open(name, "w:gz") as tar:
            for p in ("plan.json", "run.json", "stop.request", "summary.json"):
                if (root / p).is_file():
                    tar.add(root / p, arcname=p)
            for a in state["attempts"]:
                d = root / a["token"]
                names = ("trial.sub", "stdout.txt", "stderr.txt", "events.log", "worker-start.json", "receipt.json",
                         "product/product.json", "product/native/capture.json", "product/native/worker.log",
                         "product/attestation/source-execution.json", "product/attestation/recipe.json")
                for p in names:
                    if (d / p).is_file():
                        tar.add(d / p, arcname=f'{a["token"]}/{p}')
        os.replace(name, archive)
    finally:
        if os.path.exists(name):
            os.unlink(name)
    return f"{digest(archive)}  {archive}"


def cleanup(root, plan, archive_sha256):
    state = read(root / "run.json")
    require("completed_s" in state and state["plan_id"] == plan["plan_id"] and
            all(a["status"] in FINISHED for a in state["attempts"]), "Need terminal attempt observations before cleanup")
    require(digest(root / "boundary-d-condor-evidence.tar.gz") == archive_sha256,
            "Preserve the checksummed run evidence before cleaning up local outputs")
    for a in state["attempts"]:
        require(a["token"] == attempt_token(plan, a["job"], a["attempt"]), "Unsafe attempt directory")
        d = root / a["token"]
        require(d.resolve() == d, "Refusing a symbolic attempt directory")
        for product in [d / "product", *d.glob(".product.*")]:
            if product.exists():
                require(product.is_dir() and not product.is_symlink(), "Refusing ambiguous trial output")
                shutil.rmtree(product)
    return "HTCONDOR_BOUNDARY_D_CAPTURE_OUTPUTS_CLEANED"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("prepare")
    p.add_argument("root")
    p.add_argument("--runtime", required=True)
    p.add_argument("--capsule", required=True)
    p.add_argument("--job", action="append", nargs=3, required=True, metavar=("TASK", "REFERENCE", "USEFUL_CPU_SECONDS"))
    p.add_argument("--allow-subtarget-dry-run", action="store_true")
    actions = ("preflight", "dry-run", "launch", "status", "stop", "abort", "drain", "package", "cleanup",
               "_preflight_entry", "_preflight", "_entry", "_worker")
    for name in actions:
        p = sub.add_parser(name)
        p.add_argument("root")
        p.add_argument("--expect", required=True)
        if name == "launch":
            p.add_argument("--approve", required=True)
        elif name == "cleanup":
            p.add_argument("--sha256", required=True)
        elif name in {"_entry", "_worker"}:
            p.add_argument("--job", type=int, required=True)
            p.add_argument("--attempt", type=int, required=True)
    a = parser.parse_args(argv)
    if a.command == "prepare":
        print(prepare(a.root, a.runtime, a.job, a.allow_subtarget_dry_run, a.capsule))
        return
    root, plan = load(a.root, a.expect)
    if a.command == "_preflight":
        worker_preflight(plan)
        return
    if a.command in {"_preflight_entry", "_entry"}:
        stable_host(plan)
        set_private_aliases(plan)
        if a.command == "_preflight_entry":
            argv, env = env_child(root, plan, "_preflight")
        else:
            argv, env = env_child(root, plan, "_worker", "--job", a.job, "--attempt", a.attempt)
        os.execve(argv[0], argv, env)
    if a.command == "_worker":
        worker(root, plan, a.job, a.attempt)
        return
    actions = {
        "preflight": lambda: preflight(root, plan),
        "dry-run": lambda: dry_run(root, plan),
        "launch": lambda: launch(root, plan, a.approve),
        "status": lambda: read(root / "run.json") if (root / "run.json").exists() else "PREPARED_NOT_RUN",
        "stop": lambda: stop_or_abort(root, plan, False),
        "abort": lambda: stop_or_abort(root, plan, True),
        "drain": lambda: watch(root, plan, permitted_dispatch=False),
        "package": lambda: package(root, plan),
        "cleanup": lambda: cleanup(root, plan, a.sha256),
    }
    result = actions[a.command]()
    print(result if isinstance(result, str) else json.dumps(result, indent=2, sort_keys=True))
    if a.command == "launch" and result["status"] != SUCCESS:
        sys.exit(1)


if __name__ == "__main__":
    main()
