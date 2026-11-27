"""Run the qualified DY recipe in a private mount, process and network namespace."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time


def inside(mode):
    stage, work = Path("/campaign"), Path("/work")
    if any(p.exists() for p in (Path("/home/bkronhei"), Path("/tmp/rdf-contract"),
                                Path("/cvmfs/cms-griddata.cern.ch"))):
        raise RuntimeError("Developer paths or mutable CMS payload repository visible inside restoration")
    if (work/"qualification.json").exists():
        raise ValueError("Restoration requires fresh products")
    phases = {}
    env = os.environ.copy()

    def run(name, command):
        start = time.monotonic()
        with (work/(name+".log")).open("w") as log:
            result = subprocess.run(command, cwd=work, env=env, stdout=log, stderr=subprocess.STDOUT)
        if result.returncode:
            sys.stderr.write((work/(name+".log")).read_text(errors="replace")[-3000:])
            raise RuntimeError(f"{name} exited {result.returncode}; see {name}.log")
        phases[name] = time.monotonic()-start

    run("tooling-source", ["python3",stage/"environment/sources.py",stage/"tooling-source",work/"tooling-src"])
    if mode == "rebuild":
        run("build", ["bash", stage/"environment/rebuild.sh"])
        env.update(RDF_RELEASE_WORKER=str(work/"build/analyses/vjet-njetpt/vjet_njetpt"),
                   RDF_RELEASE_MODEL_WORKER=str(work/"build/analyses/campaign_model/campaign_model"))
        env["LD_LIBRARY_PATH"] = str(work/"build/core/xrd")+":"+env["LD_LIBRARY_PATH"]
        for key in ("RDF_RELEASE_WORKER", "RDF_RELEASE_MODEL_WORKER"):
            if not os.access(env[key],os.X_OK):
                raise ValueError(f"Missing rebuilt executable for {key}")
    else:
        run("sources", ["python3",stage/"environment/sources.py",stage/"source",work/"src"])
    run("controller", ["python3",stage/"environment/unpack_controller.py",stage,work])
    run("workflow", ["python3","-m","snakemake","--snakefile",stage/"workflow/Snakefile","--cores","2",
                     "--config","stage=/campaign","output=/work"])
    run("migration", ["python3",stage/"workflow/migration_replay.py"])
    run("model", ["python3",stage/"workflow/model_replay.py"])
    proofs = {k:json.loads((work/p).read_text()) for k,p in
              (("fit_inputs","qualification.json"),("migration","migration/qualification.json"),
               ("model","model/qualification.json"))}
    return dict(schema="rdf-campaign-restoration-v1", status=mode+"-qualified",
                mode=mode, phases_seconds=phases, evidence=proofs)


def main():
    if sys.argv[1] == "--inside":
        result = inside(sys.argv[2])
        Path("/work/scientific-result.json").write_text(json.dumps(result,indent=2)+"\n")
        return
    stage, work = map(Path,sys.argv[1:3])
    mode = "rebuild" if sys.argv[3:] == ["--rebuild"] else "replay"
    if sys.argv[3:] and mode != "rebuild":
        raise ValueError("Unknown restoration mode")
    start = time.monotonic()
    subprocess.run([sys.executable, "-I", stage/"environment/verify.py",stage],check=True)
    verification_time = time.monotonic()-start
    subprocess.run([sys.executable, "-I", stage/"environment/isolate.py",stage,work,"--",
                    "python3","/campaign/workflow/restore_driver.py","--inside",mode],check=True)
    result = json.loads((work/"scientific-result.json").read_text())
    result.update(campaign_id=os.environ["RDF_CAMPAIGN_ID"], external_verification_seconds=verification_time,
                  restore_seconds=time.monotonic()-start)
    (work/"restoration.json").write_text(json.dumps(result,indent=2,sort_keys=True)+"\n")


if __name__ == "__main__":
    main()
