"""Run the transferred campaign and check compact site-return evidence with the released verifier."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import platform
import re
import shutil
import socket
import subprocess
import sys
import tarfile
import tempfile

FORMAT = "rdf-statistical-site-return-v1"
CHECK = ("model_id","sample_count","process_count","channel_count","shape_count","nuisance_count",
         "per_sample_coverage","card_sha256","shapes_semantic_sha256","shapes_file_sha256","physics_match",
         "schema","observed_data_process","normalized_rates","production_anchor_comparison")


def sha(path):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda:f.read(1024*1024),b""):
            h.update(block)
    return h.hexdigest()


def write(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True, allow_nan=False)+"\n")


def read(path):
    return json.loads(path.read_text())


def run_logged(argv, log):
    with log.open("w") as f:
        print(" ".join(map(str,argv)),file=f,flush=True)
        proc=subprocess.run(list(map(str,argv)),stdout=f,stderr=subprocess.STDOUT,cwd=log.parent,
                            env={"PATH":"/usr/bin:/bin","LANG":"C","HOME":str(log.parent)})
    if proc.returncode:
        tail=log.read_text(errors="replace")[-2600:]
        raise RuntimeError(f"{log.name} (exit {proc.returncode}): {tail}")


def is_lxplus(host):
    return bool(re.fullmatch(r"lxplus[a-zA-Z0-9-]*\.cern\.ch",host))


def bound_release(base, expected, log):
    capsule=base/"campaign"
    manifest=read(capsule/"manifest.json")
    if manifest["campaign_id"]!=expected:
        raise ValueError("Unexpected release identity")
    if sha(capsule/"campaign.pyz")!=manifest["bootstrap_sha256"]:
        raise ValueError("Bootstrap differs from the release manifest")
    # Check the outer manifest before invoking publisher code.
    body={k:v for k,v in manifest.items() if k!="campaign_id"}
    canonical=json.dumps(body,sort_keys=True,separators=(",",":"),allow_nan=False).encode()
    if hashlib.sha256(canonical).hexdigest()!=expected:
        raise ValueError("Resolved statistical release differs from expected ID")
    if sha(Path(__file__))!=manifest["files"]["site/site_test.py"]["sha256"]:
        raise ValueError("Site runner differs from the released copy")
    run_logged([sys.executable,"-I",capsule/"campaign.pyz","verify",capsule,"--expect",expected],log)
    return manifest


def validate_mode(result, mode, manifest, host):
    expected=manifest["release"]["statistics"]
    release_id=manifest["campaign_id"]
    pre=read(result/"preflight.json")
    run=read(result/"restoration.json")
    verification=read(result/"model/statistical-verification.json")
    exe=read(result/"execution.json")
    if (pre["status"]!="READY" or run.get("schema")!="rdf-statistical-site-run-v1" or
        run["release_id"]!=release_id or run["mode"]!=mode or exe["mode"]!=mode or
        run["model_id"]!=expected["model_id"] or run["backend"]!=pre["backend"]):
        raise ValueError(f"{mode}: runtime, model or execution mode is unqualified")
    def canonical_sha(obj):
        return hashlib.sha256(json.dumps(obj,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()
    runtime=manifest["release"]["site_runtime"]
    if (canonical_sha(pre["external"])!=runtime["external_identity"] or
        pre["profile_sha256"]!=runtime["profile_sha256"] or
        pre["platform"]["machine"]!="x86_64" or pre["platform"]["system"]!="Linux" or
        pre["platform"]["hostname"].split(".")[0]!=host.split(".")[0] or
        pre.get("isolation",{}).get("mount_modes")!={"/campaign":"ro","/work":"rw"}):
        raise ValueError(f"{mode}: external software, platform, or mounted input does not match the qualification")
    if (exe["source_sha256"]!=manifest["files"]["native/write_shapes.cc"]["sha256"] or
        exe["build_script_sha256"]!=manifest["files"]["native/build_writer.sh"]["sha256"] or
        (mode=="replay" and exe["executable_sha256"]!=manifest["files"]["native/write_shapes"]["sha256"]) or
        (mode=="rebuild" and "build" not in exe["phases_seconds"])):
        raise ValueError(f"{mode}: incorrect writer or source build evidence")
    for key in CHECK:
        if verification[key]!=expected[key]:
            raise ValueError(f"{mode}: restored statistical contract differs at {key}")
    for field,file in (("preflight_sha256","preflight.json"),("execution_sha256","execution.json"),
                       ("verification_sha256","model/statistical-verification.json"),
                       ("card_sha256","model/card.txt"),("shapes_file_sha256","model/shapes.root")):
        if run[field]!=sha(result/file):
            raise ValueError(f"{mode}: changed {file}")
    if any(verification[k]!=run[k] for k in ("card_sha256","shapes_file_sha256")):
        raise ValueError(f"{mode}: scientific report does not bind the returned card and shapes")
    return verification


def summary(result):
    print(f"release_id={result['release_id']}")
    print(f"statistical_model_id={result['model_id']}")
    print("samples={sample_count} processes={process_count} channels={channel_count} "
          "shapes={shape_count} nuisances={nuisance_count}".format(**result))
    print("coverage="+json.dumps(result["coverage"],sort_keys=True,separators=(",",":")))
    print("modes="+",".join(result["qualified_modes"])+" physics_comparison=PASS")
    print(result["status"],flush=True)


def evidence_files(work,modes):
    for p in sorted(work.glob("*.log")):
        yield p
    for mode in modes:
        d=work/mode
        if not d.is_dir():
            continue
        for p in sorted(d.iterdir()):
            if p.is_file() and not p.is_symlink() and p.suffix in (".log",".json"):
                yield p
        for p in sorted((d/"model").glob("*")):
            if p.is_file() and not p.is_symlink() and p.suffix in (".txt",".json",".root",".tsv",".npz"):
                yield p


def make_results(work,output,result,modes):
    paths=list(evidence_files(work,modes))
    result["files"]={str(p.relative_to(work)):sha(p) for p in paths}
    write(work/"return.json",result)
    with tarfile.open(output,"x:gz") as archive:
        for p in [work/"return.json",*paths]:
            archive.add(p,arcname=str(p.relative_to(work)),recursive=False)


def exercise(args,base):
    work,args.results=args.work.resolve(),args.results.resolve()
    if args.results.exists():
        raise ValueError(f"Move the previous result aside: {args.results}")
    work.mkdir(parents=True,exist_ok=False)
    modes=["replay","rebuild"] if args.mode=="both" else [args.mode]
    result=dict(schema=FORMAT,status="FAILED",release_id=args.expect,site=args.site,
                host=socket.getfqdn(),platform=platform.platform(),requested_modes=modes,qualified_modes=[])
    try:
        if args.site=="lxplus" and not is_lxplus(result["host"]):
            raise ValueError(f"lxplus qualification requested on {result['host']}")
        m=bound_release(base,args.expect,work/"objects.log")
        expected=m["release"]["statistics"]
        stage=work/"materialized"
        run_logged([sys.executable,"-I",base/"campaign/campaign.pyz","restore",base/"campaign",stage,
                    "--expect",args.expect],work/"materialize.log")
        for mode in modes:
            out=work/mode
            out.mkdir()
            driver=stage/m["release"]["restore_driver"]
            with (out/"driver.log").open("w") as log:
                argv=[sys.executable,"-I",str(driver),str(stage),str(out)]
                if mode=="rebuild":
                    argv.append("--rebuild")
                print(" ".join(argv),file=log,flush=True)
                proc=subprocess.run(argv,stdout=log,stderr=subprocess.STDOUT,cwd=out,
                    env={"PATH":"/usr/bin:/bin","HOME":str(work),"LANG":"C","RDF_CAMPAIGN_ID":args.expect})
            if proc.returncode:
                raise RuntimeError(out.joinpath("driver.log").read_text(errors="replace")[-3500:])
            validate_mode(out,mode,m,result["host"])
            result["qualified_modes"].append(mode)
        result.update({k:expected[k] for k in CHECK if k not in {"schema","per_sample_coverage"}})
        states=expected["per_sample_coverage"].values()
        result["coverage"]=dict(Counter(s["status"] if isinstance(s,dict) else s for s in states))
        prefix="SECOND_SITE" if args.site=="lxplus" else "LOCAL"
        result["status"]=prefix+"_RESTORED" if len(modes)==2 else prefix+"_"+modes[0].upper()+"_PASSED"
    except Exception as exc:
        result["failure"]=str(exc)
        print(f"QUALIFICATION_FAILED: {exc}", file=sys.stderr, flush=True)
    finally:
        make_results(work,args.results,result,modes)
        print(f"result_archive={args.results} sha256={sha(args.results)}", flush=True)
    if result["status"]=="FAILED":
        return 1
    summary(result)
    return 0


def unpack_results(archive,dest):
    # The result archive is data. Run only the verifier from the original release.
    total=0
    seen=set()
    with tarfile.open(archive,"r:gz") as a:
        for member in a:
            path=PurePosixPath(member.name)
            total+=member.size
            if (not member.isfile() or path.is_absolute() or ".." in path.parts or
                str(path)!=member.name or member.name in seen or total>128*1024*1024 or len(seen)>500):
                raise ValueError(f"Unexpected result archive member: {member.name}")
            seen.add(member.name)
            target=dest/path
            target.parent.mkdir(parents=True,exist_ok=True)
            with target.open("xb") as out:
                shutil.copyfileobj(a.extractfile(member),out)
    result=read(dest/"return.json")
    if result.get("schema")!=FORMAT or seen!={"return.json",*result["files"]}:
        raise ValueError("Result archive inventory differs")
    for k,v in result["files"].items():
        if sha(dest/k)!=v:
            raise ValueError(f"Returned bytes changed: {k}")
    return result


def verify_return(args,base):
    with tempfile.TemporaryDirectory(dir=args.scratch) as td:
        dest=Path(td)
        evidence=dest/"evidence"
        evidence.mkdir()
        result=unpack_results(args.results,evidence)
        if result["release_id"]!=args.expect:
            raise ValueError("Returned release identity differs")
        if result["status"]=="FAILED":
            print("RETURNED_FAILURE: "+result.get("failure","See returned logs"))
            return 1
        modes=result["qualified_modes"]
        if (len(set(modes))!=len(modes) or modes!=result["requested_modes"] or
            modes not in (["replay","rebuild"],["replay"],["rebuild"])):
            raise ValueError("Returned execution scope is incomplete")
        prefix="SECOND_SITE" if args.site=="lxplus" else "LOCAL"
        status=prefix+"_RESTORED" if len(modes)==2 else prefix+"_"+modes[0].upper()+"_PASSED"
        if result["site"]!=args.site or result["status"]!=status or (args.site=="lxplus" and not is_lxplus(result['host'])):
            raise ValueError("Returned site or qualification level differs")
        manifest=bound_release(base,args.expect,dest/"verify.log")
        expected=manifest["release"]["statistics"]
        stage=dest/"materialized"
        run_logged([sys.executable,"-I",base/"campaign/campaign.pyz","restore",base/"campaign",stage],dest/"restore.log")
        for mode in modes:
            out=evidence/mode
            validation=validate_mode(out,mode,manifest,result["host"])
            # Re-open the received ROOT shapes and card in a fresh local verifier.
            local=dest/mode
            shutil.copytree(out/"model",local/"model")
            launch=stage/"site/launch.py"
            run_logged([sys.executable,"-I",launch,"preflight",stage,local],dest/(mode+"-runtime.log"))
            run_logged([sys.executable,"-I",launch,"run",stage,local,"--","python3","/campaign/model/verify_model.py",
                        "/campaign","/work/model"],dest/(mode+"-physics.log"))
            checked=read(local/"model/statistical-verification.json")
            if checked != validation:
                raise ValueError("Independently recomputed statistical evidence differs")
        coverage=dict(Counter(s["status"] if isinstance(s,dict) else s for s in expected["per_sample_coverage"].values()))
        if result["coverage"]!=coverage or any(result[k]!=expected[k] for k in CHECK if k not in {"schema","per_sample_coverage"}):
            raise ValueError("Returned qualification summary differs")
        summary(result)
        print("RETURNED_FIT_INPUTS_VERIFIED")
        return 0


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest="cmd",required=True)
    for command in ("run","verify-results"):
        p=sub.add_parser(command)
        p.add_argument("--site",choices=["local","lxplus"],required=True)
        p.add_argument("--expect",required=True)
        p.add_argument("--results",type=Path,required=True)
        if command=="run":
            p.add_argument("--work",type=Path,required=True)
            p.add_argument("--mode",choices=["both","replay","rebuild"],default="both")
        else:
            p.add_argument("--scratch",type=Path)
    args=parser.parse_args()
    base=Path(__file__).resolve().parent
    return exercise(args,base) if args.cmd=="run" else verify_return(args,base)


if __name__=="__main__":
    try:
        sys.exit(main())
    except (KeyError,OSError,ValueError,RuntimeError) as exc:
        sys.exit(f"site qualification: {exc}")
