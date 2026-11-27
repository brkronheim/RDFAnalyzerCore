"""Verify external releases and run a command in the qualified offline runtime."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import socket
import subprocess
import sys
import tempfile


def read(path):
    return json.loads(path.read_text())


def profile(stage):
    h = hashlib.sha256()
    for file in ("runtime.json", "external.json", "controller-site.json"):
        h.update((stage/"environment"/file).read_bytes())
    return h.hexdigest()


def execute(stage, work, backend, cmd, capture=False):
    env = stage/"environment"
    runtime = read(env/"runtime.json")
    with tempfile.TemporaryDirectory(prefix="rdf-launch-") as home:
        if backend == "bwrap":
            args = [sys.executable, "-I", str(env/"isolate.py"), str(stage), str(work), "--", *cmd]
        else:
            binary = shutil.which(backend, path="/usr/bin:/bin:/usr/local/bin")
            if not binary:
                raise ValueError(f"{backend} is unavailable in the system PATH")
            if any(c in str(stage)+str(work) for c in ",:"):
                raise ValueError("Apptainer mount paths must be free of commas and colons")
            args = [binary, "exec", "--containall", "--cleanenv", "--no-home",
                    "--no-mount", "home,cwd,hostfs,bind-paths", "--net", "--network", "none",
                    "--bind", str(stage)+":/campaign:ro", "--bind", str(work)+":/work:rw",
                    "--pwd", "/work"]
            for path in runtime["prefixes"].values():
                args.extend(["--bind", f"{path}:{path}:ro"])
            args.extend([runtime["image"], "/usr/bin/env", "-i"])
            args.extend(k+"="+v for k,v in runtime["environment"].items())
            args.extend(cmd)
        return subprocess.run(args, cwd="/", env={"PATH": "/usr/bin:/bin", "HOME":home},
                              capture_output=capture, text=True, check=False)


def preflight(stage, work, backend):
    receipt = dict(schema="rdf-site-preflight-v1", status="FAILED", attempts=[],
                   profile_sha256=profile(stage), stage=str(stage),
                   platform=dict(system=platform.system(), machine=platform.machine(),
                                 hostname=socket.gethostname(), kernel=platform.release()))
    target = work/"preflight.json"
    env = stage/"environment"
    try:
        if (platform.system(), platform.machine()) != ("Linux","x86_64"):
            raise ValueError("This release requires Linux x86_64")
        if (work/"environment/python").exists():
            raise ValueError("Runtime preflight requires a fresh output directory")
        subprocess.run([sys.executable, "-I", str(env/"verify.py"), str(stage)], check=True)
        receipt["external"] = read(env/"external.json")
        with tempfile.NamedTemporaryFile(prefix="rdf-deny-", dir="/tmp") as marker:
            for candidate in (("bwrap","apptainer","singularity") if backend=="auto" else (backend,)):
                try:
                    probe = execute(stage, work, candidate,
                                    ["/usr/bin/python3", "/campaign/site/probe.py", "--isolation", marker.name], True)
                    if probe.returncode:
                        raise ValueError(probe.stderr.strip()[-2500:])
                    isolation = json.loads(probe.stdout)
                except (ValueError, OSError) as e:
                    receipt["attempts"].append({"backend":candidate,"error":str(e)})
                    continue
                receipt.update(backend=candidate, isolation=isolation)
                break
            else:
                raise ValueError("No qualified offline runtime: "+json.dumps(receipt["attempts"]))
        cmd = ["python3", "/campaign/environment/unpack_controller.py", "/campaign", "/work"]
        execute(stage, work, candidate, cmd).check_returncode()
        probe = execute(stage, work, candidate, ["python3", "/campaign/site/probe.py"], True)
        if probe.returncode:
            raise ValueError("Runtime import/version probe failed: "+probe.stderr[-3000:])
        receipt.update(status="READY", probe=json.loads(probe.stdout))
    except Exception as e:
        receipt["error"] = str(e)
        raise
    finally:
        target.write_text(json.dumps(receipt,indent=2,sort_keys=True)+"\n")
    print("PREFLIGHT_READY", candidate, receipt["probe"], flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    subs=p.add_subparsers(dest="operation",required=True)
    for op in ("preflight","run"):
        s=subs.add_parser(op)
        s.add_argument("stage",type=Path)
        s.add_argument("work",type=Path)
        if op=="preflight":
            s.add_argument("--backend", choices=["auto","bwrap","apptainer","singularity"],default="auto")
        else:
            s.add_argument("command", nargs=argparse.REMAINDER)
    args=p.parse_args()
    stage=args.stage.resolve(strict=True)
    work=args.work.resolve()
    if stage==work or stage in work.parents or work in stage.parents:
        p.error("The stage and output must be disjoint directories")
    work.mkdir(parents=True,exist_ok=True)
    if args.operation=="preflight":
        preflight(stage,work,args.backend)
        return 0
    cmd=args.command[1:] if args.command[:1]==["--"] else args.command
    if not cmd:
        p.error("Supply a command after --")
    receipt=read(work/"preflight.json")
    if (receipt.get("status")!="READY" or receipt["stage"]!=str(stage) or
        receipt["platform"]["hostname"]!=socket.gethostname() or receipt["profile_sha256"]!=profile(stage) or
        receipt["backend"] not in ("apptainer","bwrap","singularity")):
        raise ValueError("A matching successful preflight is required on this host")
    return execute(stage,work,receipt["backend"],cmd).returncode


if __name__=="__main__":
    try:
        sys.exit(main())
    except (KeyError, OSError, ValueError, subprocess.SubprocessError) as exc:
        sys.exit(f"Site runtime verification failed: {exc}")
