#!/usr/bin/env python3
"""Prepare, inspect and explicitly launch a bounded HTCondor control-plane qualification."""
import argparse
import pwd
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
import tarfile
import time
import tempfile
import uuid
import zipapp

REPO = Path(__file__).resolve().parents[2]
LIB = REPO/"core/python"
sys.path.insert(0,str(LIB))
from rdfproduction.condor_window import QualificationDispatcher, command, configuration_digest
from rdfproduction.control_fixture import moments
from rdfproduction.partition_store import PartitionStore

SIZES = {"cohort": (3,3,3), "large": (10000,64,16)}


def source_revision():
    manifest=REPO/"SOURCE.json"
    if manifest.is_file():
        release=json.loads(manifest.read_text())
        for name,expected in release["sha256"].items():
            if hashlib.sha256((REPO/name).read_bytes()).hexdigest()!=expected:
                raise ValueError(f"Packaged source changed: {name}")
        return release["revision"]
    return command(["git","-C",str(REPO),"rev-parse","HEAD"])


def save(path, data):
    target=path.with_suffix(".tmp")
    target.write_text(json.dumps(data,indent=2,sort_keys=True,allow_nan=False)+"\n")
    os.replace(target,path)


def prepare(root, args):
    if not re.fullmatch(r"[/a-zA-Z0-9_.-]+",str(root)):
        raise ValueError("Use a run path containing only letters, numbers, slash, period, dash and underscore")
    if not all(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.:@-]*",name) for name in (args.schedd,args.pool)):
        raise ValueError("Supply a single explicit pool and schedd")
    root.mkdir(parents=True,exist_ok=False)
    (root/"outputs").mkdir()
    src=root/"worker-source"
    src.mkdir()
    shutil.copyfile(Path(__file__).with_name("worker.py"),src/"__main__.py")
    for name in ("control_fixture.py","partition_artifact.py"):
        shutil.copyfile(LIB/"rdfproduction"/name,src/name)
    zipapp.create_archive(src,root/"worker.pyz",interpreter="/usr/bin/python3")
    n,window,batch=SIZES[args.size]
    campaign_id=hashlib.sha256(f"signed-interval-fixture-v1:{n}:width=17".encode()).hexdigest()
    store=PartitionStore.create(root/"state.sqlite",campaign_id,window=window,batch=batch,max_attempts=2)
    store.plan(dict(sample="ScaleFixture",file_id="fixture-v1",start=i*17,stop=(i+1)*17)
               for i in range(n))
    plan=store.seal_plan()
    cfg = dict(schema="rdf-condor-scale-qualification-v1",name=args.size,roots=n,window=window,
               batch=batch,total_attempt_ceiling=2*n,owner=pwd.getpwuid(os.getuid()).pw_name,pool=args.pool,
               schedd=args.schedd,created=int(time.time()),instance=uuid.uuid4().hex,
               worker_sha256=hashlib.sha256((root/"worker.pyz").read_bytes()).hexdigest(),
               core_revision=source_revision(),
               plan_digest=plan,campaign_id=campaign_id)
    with store.transaction():
        store.db.execute("INSERT INTO meta VALUES(?,?)",("condor_qualification",configuration_digest(cfg)))
    store.close()
    save(root/"config.json",cfg)
    print(json.dumps(cfg,indent=2))


from rdfproduction.condor_window import mapped_owner


def preflight(root,cfg):
    if pwd.getpwuid(os.getuid()).pw_name!=cfg["owner"]:
        raise ValueError("Scheduler owner differs from prepared owner")
    if hashlib.sha256((root/"worker.pyz").read_bytes()).hexdigest()!=cfg["worker_sha256"]:
        raise ValueError("Worker transfer bytes changed")
    disk = shutil.disk_usage(root)
    needed=(512 if cfg["name"]=="large" else 16)*1024**2
    if disk.free < needed or os.statvfs(root).f_favail < 5*cfg["roots"]+1024:
        raise ValueError(f"Need {needed} available bytes and five usable inodes per logical partition plus 1,024 spare")
    fs=command(["stat","-f","-c","%T",str(root)])
    if fs not in {"ext2/ext3","xfs","btrfs","zfs"}:
        raise ValueError(f"Use an explicitly supported local SQLite filesystem, found {fs}")
    with tempfile.TemporaryFile(dir=root) as quota_probe:
        os.posix_fallocate(quota_probe.fileno(),0,needed)
    result=command([str(root/"worker.pyz"),"attempt","test","test","test","0","1","0"])
    if json.loads(result)["sumw"]!=2:
        raise ValueError("Executable scratch/Python test failed")
    target=["-pool",cfg["pool"]]
    seen=command(["condor_status",*target,"-schedd","-constraint",f'Name == {json.dumps(cfg["schedd"])}',"-af","Name"])
    if seen!=cfg["schedd"]:
        raise ValueError("Pinned schedd is unavailable in selected pool")
    ping=["condor_ping",*target,"-type","SCHEDD","-name",cfg["schedd"]]
    auth=command(ping+["WRITE"])
    principal=command(ping+["-format","%s","MyRemoteUserName","WRITE"])
    if not mapped_owner(principal,cfg["owner"]):
        raise ValueError(f"Mapped schedd identity {principal!r} differs from pinned Owner {cfg['owner']!r}")
    slots=command(["condor_status",*target,"-constraint",'Arch == "X86_64" && OpSys == "LINUX" && Cpus >= 1 && Memory >= 128 && Disk >= 8192',"-limit","1","-af","Name"])
    if not slots:
        raise ValueError("No compatible advertised slots at preflight")
    version=command(["condor_version"])
    report=dict(status="READY",permission=auth,authenticated_principal=principal,owner=cfg["owner"],version=version,pool=cfg["pool"],
                schedd=seen,slot=slots,filesystem=fs,available_bytes=disk.free,quota_allocation_test_bytes=needed,
                transfer="worker executable and stdout/stderr via schedd",cvmfs_required=False)
    save(root/"preflight.json",report)
    return report


def launch(root,cfg,args):
    if cfg["name"]=="large" and not args.confirm_large_condor_production:
        raise ValueError("Large submission requires --confirm-large-condor-production")
    if cfg["name"]=="cohort" and not args.confirm_small_condor_cohort:
        raise ValueError("Small submission requires --confirm-small-condor-cohort")
    preflight(root,cfg)
    store=PartitionStore(root/"state.sqlite")
    if (cfg["roots"],store.window,store.batch)!=SIZES[cfg["name"]] or store.max_attempts!=2 or \
            cfg["campaign_id"]!=store.campaign_id or store.summary()["root_count"]!=cfg["roots"] or \
            store.summary()["plan_digest"]!=cfg["plan_digest"]:
        raise ValueError("Prepared state differs from qualification scope/limits")
    d=QualificationDispatcher(root,cfg,store)
    with d.locked() as guard:
        if store.db.execute("SELECT 1 FROM meta WHERE key='condor_abort'").fetchone():
            d.reconcile(store.active())
            state = d._drain_abort(guard.fileno())
            if state.startswith("ABORT_PENDING"):
                raise ValueError(state + "; repeat abort or resume after scheduler reconciliation")
        store.pause(False)
    start=time.monotonic()
    previous={}
    store.db.execute("CREATE TABLE IF NOT EXISTS condor_totals(key TEXT PRIMARY KEY,value INTEGER NOT NULL)")
    def sample(label):
        vmhwm = next(line for line in Path("/proc/self/status").read_text().splitlines()
                     if line.startswith("VmHWM:"))
        row=dict(**d.metrics,elapsed_s=round(time.monotonic()-start,3), phase=label,
                 peak_rss_kib=int(vmhwm.split()[1]),observed=int(time.time()))
        with store.transaction():
            for key in ("queue_queries","history_queries","submit_commands","submitted_jobs","recovered_acks"):
                delta=row[key]-previous.get(key,0)
                store.db.execute("INSERT INTO condor_totals VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=value+excluded.value",
                                 (key,delta))
                previous[key]=row[key]
            for key in ("peak_rss_kib","peak_active"):
                store.db.execute("INSERT INTO condor_totals VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=max(value,excluded.value)",
                                 (key,row[key]))
        path=root/"dispatch.jsonl"
        if path.exists() and path.stat().st_size>=1024*1024:
            os.replace(path,root/"dispatch.previous.jsonl")
        with path.open("a") as stream:
            stream.write(json.dumps(row)+"\n")

    try:
        while True:
            active,paused=d.tick(interrupt=args.stop_after_native_submit)
            sample("poll")
            terminal=store.db.execute("SELECT 1 FROM partitions WHERE status='failed' LIMIT 1").fetchone()
            pending=store.db.execute("SELECT 1 FROM partitions WHERE status='pending' LIMIT 1").fetchone()
            if terminal:
                d.stop()
                raise ValueError("Found permanent failure; paused dispatch before further refill")
            if not active and (not pending or paused):
                break
            if paused and all(r["status"]=="reserved" for r in store.active()):
                break
            time.sleep(args.interval)
    finally:
        sample("controller_exit")
        store.close()


def verify(root,cfg,store):
    from rdfproduction.partition_publication import publish_index,verify_publication
    out=root/"publication"
    def read(row):
        return (root/row["artifact_uri"]).read_bytes()
    report=publish_index(store,out,read,fan_in=32)
    checked=verify_publication(out,expected_index_id=report["index_id"])
    reduce=checked["reduction"]
    if tuple(reduce[k] for k in ("events","sumw","sumw2")) != moments(0,17*cfg["roots"]):
        raise ValueError("Campaign reduction differs from analytic signed event oracle")
    state=store.summary()
    if checked["status"]!="complete" or state["partitions"]!={"accepted":cfg["roots"]} or state["retries"]<1:
        raise ValueError("Incomplete deterministic control-plane qualification")
    ledger=root/"lineage.jsonl"
    with ledger.open("w") as f:
        for row in store.db.execute("SELECT * FROM attempts ORDER BY attempt_id"):
            f.write(json.dumps(dict(row))+"\n")
    with (root/"terminal.jsonl").open("w") as f:
        for row in store.db.execute("SELECT evidence FROM condor_history_ads ORDER BY aid"):
            f.write(row[0]+"\n")
    totals=dict(store.db.execute("SELECT key,value FROM condor_totals"))
    save(root/"qualification.json",dict(controller_totals=totals,status="REAL_CONDOR_FIXTURE_VERIFIED",state=state,
                                      publication=checked,instance=cfg["instance"]))
    candidate=root/"return.candidate.tar.gz"
    with tarfile.open(candidate,"w:gz") as archive:
        for name in ("config.json","preflight.json","dispatch.jsonl","qualification.json","lineage.jsonl","terminal.jsonl",
                     "publication/manifest.json","publication/index.sqlite"):
            archive.add(root/name,arcname=name)
        if (root/"dispatch.previous.jsonl").exists():
            archive.add(root/"dispatch.previous.jsonl",arcname="dispatch.previous.jsonl")
    audit_return(candidate,root/"config.json")
    os.replace(candidate,root/"return.tar.gz")
    print("REAL_CONDOR_FIXTURE_VERIFIED",cfg["roots"],report["index_id"],root/"return.tar.gz")


def audit_return(archive, prepared):
    from rdfproduction.partition_publication import verify_publication
    if prepared is None:
        raise ValueError("Supply the independently retained --prepared-config")
    expected=json.loads(prepared.read_text())
    names={"config.json","preflight.json","dispatch.jsonl","qualification.json","lineage.jsonl","terminal.jsonl","dispatch.previous.jsonl",
           "publication/manifest.json","publication/index.sqlite"}
    with tempfile.TemporaryDirectory() as directory, tarfile.open(archive,"r:gz") as tar:
        root=Path(directory)
        total=0
        for member in tar:
            total+=member.size
            if member.name not in names or not member.isfile() or total>256*1024**2:
                raise ValueError("Unexpected return member or oversized transfer")
            names.remove(member.name)
            dest=root/member.name
            dest.parent.mkdir(exist_ok=True)
            with dest.open("xb") as out:
                shutil.copyfileobj(tar.extractfile(member),out)
        names.discard("dispatch.previous.jsonl")
        if names or json.loads((root/"config.json").read_text())!=expected:
            raise ValueError("Run identity or returned inventory differs")
        result=json.loads((root/"qualification.json").read_text())
        checked=verify_publication(root/"publication",expected_index_id=result["publication"]["index_id"])
        coverage,red=checked["coverage"],checked["reduction"]
        if (result["status"]!="REAL_CONDOR_FIXTURE_VERIFIED" or checked!=result["publication"]
                or result["instance"]!=expected["instance"] or checked["campaign_id"]!=expected["campaign_id"]
                or checked["status"]!="complete" or coverage["plan_id"]!=expected["plan_digest"]
                or coverage["accepted"]!=expected["roots"] or red["fan_in"]!=32
                or tuple(red[k] for k in ("events","sumw","sumw2"))!=moments(0,17*expected["roots"])):
            raise ValueError("Returned scientific publication does not qualify the prepared cohort")
        with sqlite3.connect((root/"publication/index.sqlite").as_uri()+"?mode=ro",uri=True) as db:
            db.row_factory=sqlite3.Row
            with (root/"lineage.jsonl").open() as records:
                for row in db.execute("SELECT * FROM attempts ORDER BY attempt_id"):
                    if json.loads(next(records))!=dict(row):
                        raise ValueError("Scheduler lineage export differs from the published attempts")
                if records.readline():
                    raise ValueError("Extra lineage record")
            db.execute("CREATE TEMP TABLE checked_terminals(aid TEXT PRIMARY KEY)")
            special=db.execute("SELECT partition_id FROM partitions WHERE start=0 AND parent_id IS NULL").fetchone()[0]
            injected=False
            with (root/"terminal.jsonl").open() as history:
                last_aid=""
                for line in history:
                    ad=json.loads(line)
                    aid=ad["RDFAttempt"]
                    row=db.execute("SELECT * FROM attempts WHERE attempt_id=?",(aid,)).fetchone()
                    job=f"{ad['ClusterId']}.{ad['ProcId']}"
                    if (aid<=last_aid or row is None or row["scheduler_id"]!=job or row["partition_id"]!=ad["RDFPartition"]
                        or ad["Owner"]!=expected["owner"] or ad["RDFScaleRun"]!=expected["instance"]
                        or not ad["GlobalJobId"].startswith(expected["schedd"]+"#"+job+"#") or ad["JobStatus"] not in (3,4)):
                        raise ValueError("Terminal scheduler evidence differs from pinned attempt and site")
                    if row["status"]=="accepted" and (ad["JobStatus"]!=4 or ad.get("ExitBySignal") or ad.get("ExitCode")!=0):
                        raise ValueError("Successful product bound to unsuccessful scheduler job")
                    if row["partition_id"]==special and row["number"]==1:
                        injected=row["status"]=="failed" and ad["JobStatus"]==4 and ad.get("ExitCode")==42 and ad.get("ExitBySignal") is False
                    db.execute("INSERT INTO temp.checked_terminals VALUES(?)",(aid,))
                    last_aid=aid
            missing=db.execute("SELECT 1 FROM attempts LEFT JOIN temp.checked_terminals c ON c.aid=attempt_id "
                               "WHERE status='accepted' AND c.aid IS NULL LIMIT 1").fetchone()
            if not injected or missing or not db.execute("SELECT 1 FROM accepted a JOIN attempts t USING(attempt_id) "
                    "WHERE a.partition_id=? AND t.number=2",(special,)).fetchone():
                raise ValueError("Missing expected injected exit 42, its successful retry, or terminal receipt")
            for row in db.execute("SELECT start,stop,events,sumw,sumw2 FROM partitions JOIN accepted USING(partition_id)"):
                if tuple(row)[2:]!=moments(row["start"],row["stop"]):
                    raise ValueError("Leaf signed moments differ from intended interval")
            counts=dict(db.execute("SELECT status,COUNT(*) FROM attempts GROUP BY status"))
            if sum(counts.values())>expected["total_attempt_ceiling"] or db.execute(
                    "SELECT 1 FROM attempts WHERE number>2 LIMIT 1").fetchone():
                raise ValueError("Attempt budget exceeded")
            invalid=db.execute("SELECT 1 FROM attempts WHERE scheduler_id IS NULL AND status='accepted' LIMIT 1").fetchone()
            state=result["state"]
            repeats=db.execute("SELECT COALESCE(SUM(attempts-1),0) FROM partitions WHERE attempts>1").fetchone()[0]
            late=db.execute("SELECT count(*) FROM late_outputs").fetchone()[0]
            authoritative=dict(attempts=counts, partitions={"accepted":expected["roots"]},
                               retries=repeats,late_outputs=late,root_count=expected["roots"],
                               campaign_id=expected["campaign_id"],plan_digest=expected["plan_digest"],
                               window=expected["window"],batch=expected["batch"])
            if invalid or counts.get("failed",0)<1 or any(state[k]!=v for k,v in authoritative.items()):
                raise ValueError("Scheduler state summary differs from immutable lineage and prepared limits")
        totals=result["controller_totals"]
        if (not all(isinstance(totals.get(k),int) and totals[k]>=0 for k in
                    ("queue_queries","history_queries","submitted_jobs","submit_commands","peak_active","peak_rss_kib","recovered_acks"))
            or totals["peak_active"]>expected["window"] or totals["submitted_jobs"]>expected["total_attempt_ceiling"]):
            raise ValueError("Controller totals outside configured bounds")
        with (root/"dispatch.jsonl").open() as records:
            samples=0
            for line in records:
                metrics=json.loads(line)
                if not (0<=metrics["peak_active"]<=expected["window"] and
                        0<=metrics["submitted_jobs"]<=expected["total_attempt_ceiling"]):
                    raise ValueError("Reported peak or submissions violate the prepared limits")
                samples+=1
            if not samples:
                raise ValueError("Missing controller observations")
        pre=json.loads((root/"preflight.json").read_text())
        if (pre["status"]!="READY" or any(pre[k]!=expected[k] for k in ("owner","schedd","pool"))
            or not mapped_owner(pre.get("authenticated_principal",""),expected["owner"])):
            raise ValueError("Returned execution site differs from prepared site")
        print("RETURNED_CONDOR_INDEX_VERIFIED",expected["instance"],checked["index_id"])


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("operation",choices=["prepare","show-plan","preflight","dry-run","launch","resume","status","stop","abort","resolve-missing","verify","audit-return"])
    p.add_argument("run",type=Path)
    p.add_argument("--size",choices=list(SIZES),default="cohort")
    p.add_argument("--pool",default="")
    p.add_argument("--schedd",default="")
    p.add_argument("--confirm-large-condor-production",action="store_true")
    p.add_argument("--confirm-small-condor-cohort",action="store_true")
    p.add_argument("--stop-after-native-submit",action="store_true")
    p.add_argument("--interval",type=int,default=15)
    p.add_argument("--prepared-config",type=Path)
    p.add_argument("--fenced-attempt")
    p.add_argument("--fence-evidence")
    args=p.parse_args()
    root=args.run.resolve()
    if args.operation=="audit-return":
        return audit_return(root,args.prepared_config)
    if args.operation=="prepare":
        return prepare(root,args)
    cfg=json.loads((root/"config.json").read_text())
    if (REPO/"SOURCE.json").is_file() and source_revision()!=cfg["core_revision"]:
        raise ValueError("Packaged controller revision differs from prepared run")
    store=PartitionStore(root/"state.sqlite")
    try:
        sealed=store.db.execute("SELECT value FROM meta WHERE key='condor_qualification'").fetchone()
        if not sealed or sealed[0]!=configuration_digest(cfg):
            raise ValueError("Scheduler selectors or prepared launch constraints changed")
    finally:
        store.close()
    if args.operation=="show-plan":
        return print(json.dumps(cfg,indent=2))
    if args.operation=="preflight":
        return print(json.dumps(preflight(root,cfg),indent=2))
    if args.operation=="dry-run":
        store=PartitionStore(root/"state.sqlite")
        try:
            from rdfproduction.partition_store import attempt_id
            rows=[]
            for row in store.db.execute("SELECT * FROM partitions ORDER BY rowid LIMIT ?",(store.batch,)):
                item=dict(row,number=1)
                item["attempt_id"]=attempt_id(item["partition_id"],1)
                rows.append(item)
            dispatcher=QualificationDispatcher(root,cfg,store)
            output=root/"sample-dry-run.ads"
            command(["condor_submit","-dry-run",str(output),"-single-cluster","-maxjobs",str(len(rows)),"-"],
                    data=dispatcher._submit_text(rows))
            print("DRY_RUN_NO_SUBMISSION",len(rows),output)
        finally:
            store.close()
        return
    if args.operation in {"launch","resume"}:
        if not 5<=args.interval<=300:
            raise ValueError("Use a poll interval between 5 and 300 seconds")
        return launch(root,cfg,args)
    store=PartitionStore(root/"state.sqlite")
    try:
        if args.operation=="status":
            data=store.summary()
            if store.db.execute("SELECT 1 FROM sqlite_master WHERE name='condor_missing'").fetchone():
                data["orphan_observations"]=[dict(r) for r in store.db.execute(
                    "SELECT m.attempt_id,m.since FROM condor_missing m JOIN attempts a USING(attempt_id) "
                    "WHERE a.status IN ('running','submitting') LIMIT ?",(store.window,))]
            if (root/"dispatch.jsonl").exists():
                # The indexed ledger remains authoritative; history stays in the metrics file.
                data["metrics_file"]=str(root/"dispatch.jsonl")
            print(json.dumps(data,indent=2))
        elif args.operation=="resolve-missing":
            if not args.fenced_attempt or not args.fence_evidence:
                raise ValueError("Need --fenced-attempt and --fence-evidence")
            QualificationDispatcher(root,cfg,store).resolve_missing(args.fenced_attempt,args.fence_evidence)
        elif args.operation=="verify":
            verify(root,cfg,store)
        else:
            print(QualificationDispatcher(root,cfg,store).stop(abort=args.operation=="abort"))
    finally:
        store.close()


if __name__=="__main__":
    main()
