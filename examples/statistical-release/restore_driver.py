"""Run one statistical restoration. Called by the verified campaign bootstrap."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time


def sha(path):
    with Path(path).open("rb") as f:
        h = hashlib.sha256()
        for block in iter(lambda: f.read(1048576), b""):
            h.update(block)
    return h.hexdigest()


def science(mode):
    stage, work = Path("/campaign"), Path("/work")
    out = work/"model"
    out.mkdir()
    timings = {}
    commands = {}
    def run(step, argv):
        start = time.monotonic()
        print(f"Running {step}", flush=True)
        commands[step] = list(map(str, argv))
        with (work/(step+".log")).open("w") as f:
            proc = subprocess.run(argv, cwd=work, stdout=f, stderr=subprocess.STDOUT)
        if proc.returncode:
            tail = (work/(step+".log")).read_text(errors="replace")[-5000:]
            raise RuntimeError(f"{step} failed ({proc.returncode}): {tail}")
        timings[step] = round(time.monotonic()-start, 3)
    writer = stage/"native/write_shapes"
    if mode == "rebuild":
        writer = work/"write_shapes"
        run("build", ["bash", stage/"native/build_writer.sh",stage/"native/write_shapes.cc",writer])
    run("project", ["python3",stage/"model/build_model.py",stage,out])
    run("write", [writer,out/"shapes.tsv",out/"shapes.root"])
    run("anchor", ["python3",stage/"model/check_anchor.py",stage])
    run("verify", ["python3",stage/"model/verify_model.py",stage,out])
    report = json.loads((out/"statistical-verification.json").read_text())
    if report.get("physics_match") is not True:
        raise ValueError("The statistical verifier did not certify the restored inputs")
    build = dict(mode=mode, source_sha256=sha(stage/"native/write_shapes.cc"),
                 build_script_sha256=sha(stage/"native/build_writer.sh"), executable_sha256=sha(writer),
                 root_version=subprocess.check_output(["root-config","--version"],text=True).strip(),
                 compiler=subprocess.check_output(["g++","--version"],text=True).splitlines()[0],
                 phases_seconds=timings, commands=commands)
    (work/"execution.json").write_text(json.dumps(build, indent=2)+"\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage",type=Path)
    parser.add_argument("work",type=Path)
    parser.add_argument("--rebuild",action="store_true")
    args=parser.parse_args()
    stage,work=args.stage.resolve(),args.work.resolve()
    launcher=stage/"site/launch.py"
    mode="rebuild" if args.rebuild else "replay"
    subprocess.run([sys.executable,"-I",launcher,"preflight",stage,work],check=True)
    pre=json.loads((work/"preflight.json").read_text())
    if pre.get("status")!="READY":
        raise ValueError("External runtime preflight did not pass")
    subprocess.run([sys.executable,"-I",launcher,"run",stage,work,"--",
                    "python3","/campaign/site/restore_driver.py","--inside",mode],check=True)
    science_report=json.loads((work/"model/statistical-verification.json").read_text())
    receipt=dict(schema="rdf-statistical-site-run-v1",release_id=os.environ["RDF_CAMPAIGN_ID"],
                 model_id=science_report["model_id"],mode=mode,backend=pre["backend"],
                 verification_sha256=sha(work/"model/statistical-verification.json"),
                 execution_sha256=sha(work/"execution.json"),preflight_sha256=sha(work/"preflight.json"),
                 card_sha256=sha(work/"model/card.txt"),shapes_file_sha256=sha(work/"model/shapes.root"))
    (work/"restoration.json").write_text(json.dumps(receipt,sort_keys=True,indent=2)+"\n")


if __name__=="__main__":
    if len(sys.argv)==3 and sys.argv[1]=="--inside" and sys.argv[2] in {"replay","rebuild"}:
        science(sys.argv[2])
    else:
        main()
