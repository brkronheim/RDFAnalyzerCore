"""Qualify the production ledger against an independent, persistent mock scheduler.

No HTCondor or Dask client is imported. Each killed subprocess is a real
controller restart. Local SQLite databases model scheduler history and worker
artifacts independently of the scientific acceptance ledger.
"""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import sqlite3
import subprocess
import sys
import time

from rdfproduction.control_fixture import moments
from rdfproduction.partition_store import PartitionStore
from rdfproduction.partition_artifact import artifact_bytes

WINDOW = 128
BATCH = 32
WIDTH = 8
PER_FILE = 256
CRASH_POINTS = ("before_submission", "intent_without_submission", "unacknowledged_submission", "before_poll",
                "recording_completion", "retry_creation", "split_creation",
                "publishing_output", "index_generation", "reduction_planning")


def roots(n):
    for index in range(n):
        file_no, offset = divmod(index, PER_FILE)
        yield dict(sample=f"sample{file_no % 4}", file_id=f"fixture-v1/{file_no:08d}#Events",
                   start=WIDTH*offset, stop=WIDTH*(offset+1),
                   resource_class="heavy" if index % 37 == 0 else "standard")


def root_number(r):
    return int(r["file_id"].split("/")[1].split("#")[0])*PER_FILE + r["start"]//WIDTH


def save(path, obj):
    tmp = path.with_suffix(".new")
    tmp.write_text(json.dumps(obj, indent=2, sort_keys=True, allow_nan=False)+"\n")
    tmp.replace(path)


def metric(base, **values):
    with (base/"metrics.jsonl").open("a") as f:
        f.write(json.dumps(values)+"\n")


def crash(base, point):
    if point not in CRASH_POINTS:
        raise ValueError(f"Unexpected crash hook {point}")
    marker = base/("killed-"+point)
    if not marker.exists():
        marker.write_text(point+"\n")
        os.kill(os.getpid(), signal.SIGKILL)


class Scheduler:
    def __init__(self, base, n):
        self.n = n
        self.db = sqlite3.connect(base/"scheduler.db")
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS jobs(
              id TEXT PRIMARY KEY, descriptor TEXT NOT NULL, due INTEGER, submitted INTEGER, result TEXT,
              body BLOB, receipt TEXT);
            CREATE INDEX IF NOT EXISTS due_jobs ON jobs(due) WHERE result IS NULL;
            CREATE TABLE IF NOT EXISTS submissions(tick INTEGER,size INTEGER);
            CREATE TABLE IF NOT EXISTS clock(tick INTEGER);
            INSERT INTO clock SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM clock);
        """)

    def submit(self, requests, tick, n):
        with self.db:
            self.db.execute("INSERT INTO submissions VALUES(?,?)",(tick,len(requests)))
            for r in requests:
                k = root_number(r)
                lag = 18 if k == n-1 else (6 if k % 37 == 0 else 2)
                self.db.execute("INSERT INTO jobs(id,descriptor,due,submitted) VALUES(?,?,?,?)",
                                (r["attempt_id"],json.dumps(r),tick+lag,tick))

    def advance(self, base=None):
        with self.db:
            self.db.execute("UPDATE clock SET tick=tick+1")
            tick = self.db.execute("SELECT tick FROM clock").fetchone()[0]
            ready = list(self.db.execute("SELECT id,descriptor FROM jobs WHERE result IS NULL AND due<=?", (tick,)))
            for aid, raw in ready:
                r = json.loads(raw)
                k, number = root_number(r), r["number"]
                width = r["stop"]-r["start"]
                if k == self.n-1 and width == WIDTH:
                    self.db.execute("UPDATE jobs SET result='missing' WHERE id=?", (aid,))
                    continue
                if k % 2053 == 6 and (width == WIDTH or (width == 4 and r["start"] % WIDTH == 0)):
                    state = "oversize"
                elif (k % 1009 == 3 and number == 1) or (k % 2039 == 4 and number < 3):
                    state = "held"
                elif k % 1237 == 2 and number == 1:
                    state = "lost_then_late"
                else:
                    state = "done"
                count, sw, sw2 = moments(r["start"],r["stop"])
                data = artifact_bytes(r["partition_id"],r["sample"],r["file_id"],r["start"],r["stop"],count,sw,sw2,attempt_id=aid)
                receipt = {key:r[key] for key in ("partition_id","attempt_id","sample","file_id","start","stop")}
                receipt.update(events=count, sumw=sw,sumw2=sw2,artifact_uri="mock:"+aid,
                               artifact_digest=hashlib.sha256(data).hexdigest())
                if k % 337 == 5 and number == 1 and state == "done":
                    data = data+b"damaged"
                self.db.execute("UPDATE jobs SET result=?,body=?,receipt=? WHERE id=?",
                                (state,data,json.dumps(receipt),aid))
            if ready and base:
                crash(base,"publishing_output")
            return tick, len(ready)

    def read(self, row):
        return self.db.execute("SELECT body FROM jobs WHERE id=?", (row["artifact_uri"][5:],)).fetchone()[0]


def prepare(base, n):
    start = time.monotonic()
    campaign = hashlib.sha256(f"rdf-control-fixture/v1/roots={n}".encode()).hexdigest()
    s = PartitionStore.create(base/"controller.db",campaign,window=WINDOW,batch=BATCH,max_attempts=3)
    s.plan(roots(n))
    digest = s.seal_plan()
    s.close()
    save(base/"plan.json", dict(campaign=campaign, roots=n, plan_digest=digest,
                               plan_seconds=time.monotonic()-start))


def dispatch(base,n):
    start = time.monotonic()
    s = PartitionStore(base/"controller.db")
    q = Scheduler(base,n)
    active = s.active()
    metric(base,restart_s=time.monotonic()-start,recovered=len(active))
    high = len(active)
    outcomes = Counter()
    since = time.monotonic()
    while True:
        tick, _ = q.advance(base)
        reserve_start = time.monotonic()
        with s.transaction():
            reserved = s.reserve()
            if any(r["number"]>1 for r in reserved):
                crash(base,"retry_creation")
        active = s.active()
        outcomes["reserve_and_lookup_s"] += time.monotonic()-reserve_start
        high = max(high,len(active))
        if len(active)>WINDOW:
            raise ValueError("Controller exceeded active limit")
        if not active:
            failed = list(s.db.execute("SELECT partition_id,start,stop FROM partitions WHERE status='failed' LIMIT 2"))
            if not failed:
                break
            if len(failed)!=1:
                raise ValueError("Unexpected residual failure")
            partial_check(base,s,q,n)
            pid, start, stop=failed[0]
            mid=(start+stop)//2
            s.split(pid,[(start,mid),(mid,stop)])
            continue
        new = [r for r in active if r["status"]=="reserved"]
        if new:
            crash(base,"before_submission")
            with s.transaction():
                for r in new:
                    if not s.submitting(r["attempt_id"]):
                        raise RuntimeError("Lost submission ownership")
            crash(base,"intent_without_submission")
        # This mock owns a complete durable scheduler history with attempt as a
        # UNIQUE key. Absence in it is conclusive; live adapters need their own policy.
        absent = [r for r in s.active() if r["status"]=="submitting" and
                  not q.db.execute("SELECT 1 FROM jobs WHERE id=?", (r["attempt_id"],)).fetchone()]
        for start in range(0,len(absent),BATCH):
            q.submit(absent[start:start+BATCH],tick,n)
            outcomes["submission_batches"] += 1
            crash(base,"unacknowledged_submission")
        # Model a failed scheduler query without interpreting absence as failure.
        if not (base/"query-failure").exists():
            (base/"query-failure").touch()
            continue
        poll_start = time.monotonic()
        with s.transaction():
            for r in active:
                aid = r["attempt_id"]
                job = q.db.execute("SELECT rowid FROM jobs WHERE id=?",(aid,)).fetchone()
                if job is None:
                    raise RuntimeError("Ambiguous submission; reconcile before issuing a replacement")
                if not r["scheduler_id"]:
                    s.ack(aid,"mock."+str(job["rowid"]))
            outcomes["query_batches"] += 1
        outcomes["query_and_ack_s"] += time.monotonic()-poll_start
        crash(base,"before_poll")
        receipt_start = time.monotonic()
        with s.transaction():
            for r in active:
                aid = r["attempt_id"]
                job = q.db.execute("SELECT result,body,receipt FROM jobs WHERE id=?",(aid,)).fetchone()
                state = job["result"]
                if state is None:
                    continue
                if state == "missing":
                    s.fail(aid,"fixture: missing terminal artifact",retry=False)
                    continue
                rec = json.loads(job["receipt"])
                if state == "oversize":
                    s.fail(aid,state,retry=False)
                    mid = (r["start"]+r["stop"])//2
                    s.split(r["partition_id"],[(r["start"],mid),(mid,r["stop"])])
                    crash(base,"split_creation")
                elif state in ("held","lost_then_late"):
                    s.fail(aid,state)
                elif hashlib.sha256(job["body"]).hexdigest() != rec["artifact_digest"]:
                    s.fail(aid,"invalid artifact digest")
                else:
                    physical = json.loads(job["body"])
                    if any(physical[key]!=rec[key] for key in ("attempt_id","partition_id","sample","file_id","start","stop","events","sumw","sumw2")):
                        raise ValueError("Returned worker product differs from delivery envelope")
                    result = s.accept(rec)
                    if result != "accepted":
                        raise ValueError(f"Unexpected current delivery: {result}")
                    if root_number(r)%67 == 7:
                        if s.accept(rec)!="duplicate":
                            raise ValueError("Replay affected scientific state")
                        outcomes["duplicates"] += 1
                    if r["number"]>1:
                        for old, in s.db.execute("SELECT attempt_id FROM attempts WHERE partition_id=? AND reason='lost_then_late'", (r["partition_id"],)):
                            late = json.loads(q.db.execute("SELECT receipt FROM jobs WHERE id=?",(old,)).fetchone()[0])
                            if s.accept(late)!="stale":
                                raise ValueError("Stale worker superseded accepted product")
                    crash(base,"recording_completion")
        outcomes["delivery_and_write_s"] += time.monotonic()-receipt_start
        if tick%128==0:
            metric(base,poll_block_s=time.monotonic()-since, tick=tick,active=len(active),
                   rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,**outcomes)
            outcomes.clear()
            since=time.monotonic()
    metric(base,active_high_water=high,**outcomes)
    summary=s.summary()
    summary["scheduler_jobs"]=q.db.execute("SELECT count(*) FROM jobs").fetchone()[0]
    summary["last_tick"]=q.db.execute("SELECT tick FROM clock").fetchone()[0]
    summary["failures_by_reason"]=dict(s.db.execute("SELECT reason,count(*) FROM attempts WHERE status='failed' GROUP BY reason"))
    if summary["scheduler_jobs"]!=sum(summary["attempts"].values()) or high>WINDOW:
        raise ValueError("Missing or extra physical scheduler submission")
    if s.db.execute("SELECT count(*) FROM attempts WHERE scheduler_id IS NULL").fetchone()[0]:
        raise ValueError("Unreconciled scheduler attempt")
    from scheduler_audit import audit
    audit(s,q)
    summary["scheduler_batches"], summary["max_submit_batch"] = q.db.execute("SELECT count(*),max(size) FROM submissions").fetchone()
    summary["latency_ticks_histogram"]=dict(q.db.execute("SELECT due-submitted,count(*) FROM jobs GROUP BY due-submitted"))
    save(base/"dispatch.json",summary)
    s.close()
    q.db.close()


def check_cover(s,n):
    # Independent oracle reconstructs the intended source intervals from the
    # input family. Walk leaves in file order, including every split descendant.
    cursor=s.db.execute("""SELECT file_id,sample,start,stop,e.events,e.sumw,e.sumw2
       FROM partitions p JOIN accepted e USING(partition_id) ORDER BY file_id,start""")
    total=[0,0.,0.]
    leaves=0
    for spec in roots(n):
        edge=spec["start"]
        while edge<spec["stop"]:
            row=next(cursor)
            if (row["file_id"],row["sample"],row["start"])!=(spec["file_id"],spec["sample"],edge) or row["stop"]>spec["stop"]:
                raise ValueError("Accepted leaves disagree with the independent prepared range oracle")
            weights = [2 if entry%2==0 else -1 for entry in range(row["start"],row["stop"])]
            if (row["events"],row["sumw"],row["sumw2"]) != (len(weights),sum(weights),sum(w*w for w in weights)):
                raise ValueError(f"Worker artifact disagrees with enumerated event oracle: {row['file_id']}:{edge}")
            for i,field in enumerate(("events","sumw","sumw2")):
                total[i]+=row[field]
            edge=row["stop"]
            leaves+=1
    if next(cursor,None) is not None or total!=[n*8,n*4,n*20]:
        raise ValueError("Independent full integral or coverage oracle disagrees")
    return {"accepted_leaves":leaves, "events":total[0],"sumw":total[1],"sumw2":total[2]}


def partial_check(base,s,q,n):
    from rdfproduction.partition_publication import coverage_summary, publish_index, verify_publication
    then=time.monotonic()
    cov=coverage_summary(s)
    if cov["failed"]!=1 or cov["unresolved"]!=0:
        raise ValueError("Fixture must isolate exactly one failed range")
    for approval in (None, {"reason":"stale decision","missing_id":"0"*64}):
        try:
            publish_index(s,base/"partial-index",q.read,approval=approval)
        except ValueError as exc:
            if "approval" not in str(exc):
                raise
        else:
            raise ValueError("Unacknowledged partial publication succeeded")
    approval={"missing_id":cov["missing_id"],"reason":"scale-fixture explicitly excludes the failed eight-entry range"}
    result=publish_index(s,base/"partial-index",q.read,approval=approval)
    checked=verify_publication(base/"partial-index",result["index_id"])
    reduced=checked["reduction"]
    if checked["status"]!="partial-approved" or [reduced[k] for k in ("events","sumw","sumw2")]!=[(n-1)*i for i in (8,4,20)]:
        raise ValueError("Incorrect partial coverage or implicit renormalization")
    save(base/"partial.json",dict(summary=checked,seconds=time.monotonic()-then))


def publish(base,n):
    from rdfproduction.partition_publication import publish_index, verify_publication
    s=PartitionStore(base/"controller.db")
    q=Scheduler(base,n)
    start=time.monotonic()
    oracle=check_cover(s,n)
    oracle["coverage_check_s"]=time.monotonic()-start
    start=time.monotonic()
    phases={}
    published=publish_index(s,base/"index",q.read,metrics=phases,fan_in=32,crash=lambda point:crash(base,point))
    elapsed=time.monotonic()-start
    checked=verify_publication(base/"index",expected_index_id=published["index_id"])
    save(base/"published.json",dict(summary=published,checked=checked,oracle=oracle,phases=phases,
                                   publish_seconds=elapsed,verify_seconds=time.monotonic()-start-elapsed))
    s.close()
    q.db.close()


def supervise(base,n):
    base.mkdir(parents=True,exist_ok=False)
    start=time.monotonic()
    stage_times={}
    for step in ("prepare","dispatch","publish"):
        then=time.monotonic()
        for _ in range(len(CRASH_POINTS)+1):
            proc=subprocess.run([sys.executable,__file__,str(base),str(n),"--step",step])
            if proc.returncode==0:
                break
            if step=="dispatch" and (base/"killed-unacknowledged_submission").exists() and not (base/"offline.json").exists():
                scheduler=Scheduler(base,n)
                done=0
                for i in range(3):
                    tick, ready=scheduler.advance()
                    done+=ready
                scheduler.db.close()
                save(base/"offline.json",dict(jobs_finished_while_controller_down=done))
                if done==0:
                    raise ValueError("Offline scheduler did not finish a worker")
            if proc.returncode!=-signal.SIGKILL:
                raise RuntimeError(f"{step} exited {proc.returncode}")
        else:
            raise RuntimeError("Restart budget exhausted")
        stage_times[step]=time.monotonic()-then
    points=sorted(p.name[7:] for p in base.glob("killed-*"))
    if points!=sorted(CRASH_POINTS):
        raise ValueError(f"Incomplete crash coverage: {points}")
    usage=resource.getrusage(resource.RUSAGE_CHILDREN)
    report=dict(n=n,seconds=time.monotonic()-start,cpu_s=usage.ru_utime+usage.ru_stime,
                peak_child_rss_kib=usage.ru_maxrss,stages=stage_times,crashes=points,
                state_bytes=(base/"controller.db").stat().st_size,
                scheduler_bytes=(base/"scheduler.db").stat().st_size,
                dispatch=json.loads((base/"dispatch.json").read_text()),
                offline=json.loads((base/"offline.json").read_text()),
                partial=json.loads((base/"partial.json").read_text()),
                publication=json.loads((base/"published.json").read_text()),
                plan=json.loads((base/"plan.json").read_text()))
    save(base/"result.json",report)
    print(json.dumps(report,sort_keys=True),flush=True)


if __name__=="__main__":
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("directory",type=Path)
    ap.add_argument("roots",type=int,choices=[1000,10000,100000])
    ap.add_argument("--step",choices=["prepare","dispatch","publish"])
    args=ap.parse_args()
    if args.step:
        {"prepare":prepare,"dispatch":dispatch,"publish":publish}[args.step](args.directory,args.roots)
    else:
        supervise(args.directory,args.roots)
