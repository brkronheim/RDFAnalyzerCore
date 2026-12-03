"""One-off serial distinct-file qualification for the pinned real DY release."""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time


PIN = "5fff281b71b9b963b32b6e63a40c82b2cdda2d8c8d001c5481fa2a8a57fd3381"
ENDPOINT = "eoshome-b.cern.ch:1094"
PREFIX = "/eos/user/b/bkronhei/rdf-boundary-d-distinct-20261128-" + PIN[:12]
XRD = "/cvmfs/cms.cern.ch/el9_amd64_gcc11/external/xrootd/5.7.2-bdeecf35946e4279bb4e035d424d9ff2"
PROJECTOR = "5c5b907227f15a1cf33e4a0efa87e70dcaafa92aaa7400d69b96b982d71b6479"
MONITOR = "dedf4fd8035a892e7a5542834547fd0a722f6b7ea1f4105f0635fa001a766b03"
LADDER = (1,4,10)


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def canonical(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()


def read(path):
    return json.loads(path.read_text())


def save(path, value):
    temp=path.with_suffix(".tmp")
    temp.write_text(json.dumps(value,sort_keys=True,indent=2)+"\n")
    temp.replace(path)


def call(args, env, timeout=18):
    return subprocess.check_output(args,env=env,text=True,timeout=timeout).strip()


def stat(lfn, env):
    text=call(["/usr/bin/xrdfs",ENDPOINT,"stat",lfn],env)
    fields=dict((a.strip(),b.strip()) for a,b in (line.split(":",1) for line in text.splitlines() if ":" in line))
    return {k:fields[k] for k in ("Id","CTime","MTime","Size")}


def stage(out, members, env):
    out.mkdir(mode=0o700)
    free=call(["/usr/bin/xrdfs",ENDPOINT,"spaceinfo",PREFIX.rsplit("/",1)[0]],env)
    remaining=int(next(l.split(":",1)[1] for l in free.splitlines() if l.startswith("Free:")))
    require(remaining>=715867,"Insufficient personal EOS quota")
    call(["/usr/bin/xrdfs",ENDPOINT,"mkdir",PREFIX],env)
    start=time.monotonic()
    cp=["/usr/bin/xrdcp","--nopbar","--posc","--retry","0","--cksum","adler32"]
    placement={"index_id":PIN,"namespace":PREFIX,"quota_free_before":remaining,"members":[],"status":"IN_PROGRESS"}
    save(out/"placement.json",placement)
    for row in members:
        lfn=PREFIX+"/"+row["id"][:12]+"-"+row["sha256"][:12]+".root"
        uri=f"root://{ENDPOINT}/{lfn}"
        call([*cp,str(row["source"]),uri],env,40)
        attrs=stat(lfn,env)
        require(int(attrs["Size"])==row["bytes"],"Staged row object size changed")
        with tempfile.TemporaryDirectory(dir=out) as work:
            local=Path(work)/"copy.root"
            call([*cp,uri,str(local)],env,40)
            require(sha(local)==row["sha256"],"EOS readback differs from sealed D member")
        placement["members"].append({k:v for k,v in row.items() if k!="source"}|
                                    {"lfn":lfn,"uri":uri,"stat":attrs})
        save(out/"placement.json",placement)
        print("VERIFIED_PLACEMENT",row["id"][:12],row["bytes"],flush=True)
    placement.update(status="READBACK_VERIFIED",wall_s=time.monotonic()-start)
    save(out/"placement.json",placement)


def measure(base,out,env,members):
    import ROOT

    require(not (out/"serial.json").exists() and not any((out/f"n-{n}").exists() for n in LADDER),
            "A measured prefix already exists. Preserve this one-shot result")
    p=read(out/"placement.json")
    require(p["index_id"]==PIN and p["status"]=="READBACK_VERIFIED" and len(p["members"])==10, "Missing sealed placement")
    projector=base/"native-tools/projector"
    monitor=base.parent/"cern-eos/xrd_monitor-5.so"
    require(sha(projector)==PROJECTOR and sha(monitor)==MONITOR, "Pinned native runtime changed")
    facility=read(base.parent/"facility/plan.json")["plan"]
    comp_path=Path(facility["comparator"])
    require(sha(comp_path)==facility["comparator_sha256"],"Wrong reference comparator")
    spec=importlib.util.spec_from_file_location("physics_comparison",comp_path)
    mod=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    def signature(path):
        with ROOT.TFile.Open(str(path)) as f:
            return (json.loads(str(f.Get("__vjet_joint_schema_v1").GetString())),
                    *(mod.histogram_signature(f.Get(k)) for k in ("vjet_joint_count","vjet_joint_sumw")))
    for r,m in zip(p["members"],members):
        lfn=PREFIX+"/"+m["id"][:12]+"-"+m["sha256"][:12]+".root"
        require((r["id"],r["sha256"],r["bytes"],r["lfn"],r["uri"])==
                (m["id"],m["sha256"],m["bytes"],lfn,f"root://{ENDPOINT}/{lfn}"),"Placement mismatch")
        require(stat(lfn,env)==r["stat"],"Changed EOS file before measurement")
    report={"index_id":PIN,"placement_sha256":sha(out/"placement.json"),"monitor_sha256":MONITOR,
            "projector_sha256":PROJECTOR,"client":XRD,"cpu":27,"slots":1,"trials":[],"status":"RUNNING"}
    witness=base/"bench-local/aggregate-holdout/result"
    known=[json.loads(x) for x in (witness/"partition-witnesses.jsonl").read_text().splitlines()]
    for n in LADDER:
        batch=p["members"][:n]
        work=out/f"n-{n}"
        work.mkdir()
        manifest=work/"inputs.tsv"
        manifest.write_text("".join(f'{r["id"]}\t{r["uri"]}\n' for r in batch))
        (work/".rootrc").write_text(f"NetXNG.ClientMonitor: {monitor}\n")
        child={**env,"LD_LIBRARY_PATH":XRD+"/lib64:"+env["LD_LIBRARY_PATH"],
               "XRD_CLIENTMONITOR":str(monitor),"HOME":str(work),"TMPDIR":str(work),
               "RDF_VJET_EVENT_WITNESS":str(work/"events.txt")}
        cmd=["/usr/bin/taskset","-c","27",projector,"--input-list",manifest,base/"index-v1/labels.txt",
             base/"index-v1/schema.json","1","2,1,1,*,3",work/"joint.root"]
        with (work/"worker.log").open("x") as log:
            start=time.monotonic()
            proc=subprocess.Popen(cmd,env=child,stdout=log,stderr=subprocess.STDOUT,cwd=work)
            try:
                proc.wait(timeout=90)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
            require(proc.returncode==0, f"Projector exited {proc.returncode}; see {log.name}")
        wall=time.monotonic()-start
        lines=(work/"worker.log").read_text().splitlines()
        tagged=lambda tag:[line[len(tag):] for line in lines if line.startswith(tag)]
        opens=[s.split() for s in tagged("xrd_open ")]
        closes=[s.split() for s in tagged("xrd_close ")]
        norm=lambda s:"/"+s.lstrip("/")
        targets=[r["lfn"] for r in batch]
        require([norm(x[0]) for x in opens]==targets and [norm(x[0]) for x in closes]==targets and
                all(int(x[2])==r["bytes"] for x,r in zip(opens,batch)) and not tagged("xrd_error "),
                "XrdCl open/close, byte size, target or errors differ")
        logmetrics=[json.loads(s) for s in tagged("partition_metrics=")]
        require([m["partition_id"] for m in logmetrics]==[r["id"] for r in batch], "Projection order differs")
        ref=base/f"bench-local/native-{n}-0/joint.root"
        require(signature(ref)==signature(work/"joint.root"),"Prefix ROOT bank differs from local oracle")
        for i,r in enumerate(batch):
            require(known[i]["partition_id"]==r["id"] and
                    sha(work/f"events.txt.{i}")==known[i]["sha256"],"Per-shard event witness mismatch")
        total=json.loads(tagged("projection_metrics=")[0])
        result={"members":n,"worker_wall_s":wall,"native":total,"per_member":logmetrics,
                "servers":[s[1] for s in opens],"xrd_opens":len(opens),"xrd_errors":0,
                "xrd_bytes":sum(int(s[1])+int(s[2]) for s in closes),
                "xrd_vector_reads":sum(int(s[4]) for s in closes),
                "reference_sha256":sha(ref),"output_sha256":sha(work/"joint.root"),
                "physics":"EXACT","event_witnesses":n}
        report["trials"].append(result)
        save(out/"serial.json",report)
        print("EOS_PREFIX_EXACT",n,"wall_s",round(wall,3),"payload",result["xrd_bytes"],flush=True)
    for r in p["members"]:
        require(stat(r["lfn"],env)==r["stat"],"Changed EOS file after measurement")
    report["status"]="SERIAL_DISTINCT_EOS_VERIFIED"
    save(out/"serial.json",report)
    print(report["status"],flush=True)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("operation",choices=["stage","measure"])
    p.add_argument("corpus",type=Path)
    a=p.parse_args()
    require(socket.getfqdn()=="hepcms-rubin.umd.edu" and 27 in os.sched_getaffinity(0), "Wrong host or CPU")
    base=a.corpus.resolve(strict=True)
    idx=base/"index-v1"
    manifest=read(idx/"index.json")
    require(canonical({k:v for k,v in manifest.items() if k!="index_id"})==manifest["index_id"]==PIN,"Wrong published corpus")
    require(all(sha(idx/k)==v for k,v in manifest["files"].items()),"Changed index sidecar")
    rows=[json.loads(s) for s in (idx/"members.jsonl").read_text().splitlines()]
    members=[]
    for m in rows:
        path=base/m["locator"]/"native/rows.root"
        require(path.resolve()==path and path.is_relative_to(base) and m["status"]=="accepted" and
                sha(path)==m["rows_sha256"],"Unverified source")
        members.append(dict(id=m["partition"][0],sha256=m["rows_sha256"],source=path,bytes=path.stat().st_size))
    require(len(members)==len({r["sha256"] for r in members})==10 and sum(r["bytes"] for r in members)==715867,
            "Staging exceeds qualified membership/byte budget")
    env=dict(os.environ)
    require(int(call(["/usr/bin/voms-proxy-info","-timeleft"],env))>420,"Insufficient proxy lifetime")
    env["X509_USER_PROXY"]=call(["/usr/bin/voms-proxy-info","-path"],env)
    env.update(XRD_REQUESTTIMEOUT="15",XRD_CONNECTIONWINDOW="5",XRD_CONNECTIONRETRY="1")
    out=base/"serial-eos"
    if a.operation=="stage":
        stage(out,members,env)
    else:
        measure(base,out,env,members)


if __name__=="__main__":
    main()
