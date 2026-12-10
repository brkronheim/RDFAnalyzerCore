"""Indexed, restartable publication of the partition ledger and single-bin qualification products.

The manifest is the commit point. A standalone index.sqlite keeps the immutable
partition/attempt history, worker product bytes and the ordered reduction DAG.
The moment reducer exercises a specific product protocol; a ROOT histogram or
skim merge needs its own schema-aware reducer.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
import fcntl
import hashlib
from itertools import islice
import json
import math
import os
from pathlib import Path
import sqlite3
import sys
import time

from .partition_artifact import artifact_bytes
from .partition_store import DDL, ROOT_SELECT, attempt_id, partition_id

SCHEMA = "rdf-partition-publication-v1"
TABLES = {
    "meta": ("key,value", "key"),
    "partitions": ("partition_id,parent_id,sample,file_id,start,stop,resource_class,status,attempts", "partition_id"),
    "attempts": ("attempt_id,partition_id,number,status,scheduler_id,reason", "attempt_id"),
    "accepted": ("partition_id,attempt_id,artifact_digest,artifact_uri,events,sumw,sumw2", "partition_id"),
    "late_outputs": ("attempt_id,artifact_digest,artifact_uri,events,sumw,sumw2", "attempt_id,artifact_digest"),
}
EXTRA = """
CREATE TABLE products(partition_id TEXT PRIMARY KEY REFERENCES accepted, data BLOB NOT NULL);
CREATE TABLE nodes(level INTEGER, ordinal INTEGER, node_id TEXT, children TEXT NOT NULL,
                   count INTEGER, events INTEGER, sumw REAL, sumw2 REAL, PRIMARY KEY(level,ordinal));
CREATE TABLE levels(level INTEGER PRIMARY KEY, nodes INTEGER NOT NULL);
CREATE TABLE checkpoint(key TEXT PRIMARY KEY,value TEXT NOT NULL);
"""
ACCEPTED = """SELECT p.partition_id,p.sample,p.file_id,p.start,p.stop,a.attempt_id,a.artifact_digest,
 a.artifact_uri,a.events,a.sumw,a.sumw2 FROM partitions p JOIN accepted a USING(partition_id)
 WHERE p.status!='split' ORDER BY p.sample,p.file_id,p.start"""
FIELDS = ("partition_id", "sample", "file_id", "start", "stop", "events", "sumw", "sumw2")


def _encode(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()


def _id(value):
    return hashlib.sha256(_encode(value)).hexdigest()


def _require(condition, message):
    if not condition:
        raise ValueError(message)


def _meta(db, key):
    row = db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
    _require(row is not None, f"Missing sealed ledger metadata: {key}")
    return row[0]


@contextmanager
def _snapshot(db):
    if db.in_transaction:
        raise ValueError("Publish from a committed ledger")
    db.execute("BEGIN")
    try:
        yield
    finally:
        db.rollback()


def _coverage(db):
    campaign = _meta(db, "campaign_id")
    plan = _meta(db, "plan_digest")
    missing = hashlib.sha256(_encode([campaign, plan]) + b"\n")
    for row in db.execute("""SELECT partition_id,sample,file_id,start,stop FROM partitions
                             WHERE status='failed' ORDER BY partition_id"""):
        missing.update(_encode(list(row)) + b"\n")
    counts = dict(db.execute("SELECT status,count(*) FROM partitions GROUP BY status"))
    unresolved = counts.get("active", 0) + counts.get("pending", 0)
    failed = counts.get("failed", 0)
    return {"scope":"prepared intervals", "plan_id":plan, "roots":int(_meta(db, "root_count")),
            "accepted":counts.get("accepted", 0), "split":counts.get("split", 0),
            "failed":failed, "unresolved":unresolved, "missing_id":missing.hexdigest(),
            "status":"unresolved" if unresolved else ("partial-unapproved" if failed else "complete")}


def coverage_summary(store):
    """Identify exactly the terminal omissions an operator may choose to approve."""
    with _snapshot(store.db):
        return _coverage(store.db)


def _approved(db, approval):
    cov = _coverage(db)
    _require(not cov["unresolved"], "Unresolved partitions cannot enter a release")
    _require(cov["accepted"] > 0, "No verified successful products")
    if cov["failed"]:
        _require(isinstance(approval, dict) and set(approval) == {"missing_id", "reason"} and
                 isinstance(approval["reason"], str) and approval["reason"].strip() and
                 approval["missing_id"] == cov["missing_id"], "Missing ranges require matching explicit approval")
        cov.update(status="partial-approved", approval=approval)
    else:
        _require(approval is None, "Unexpected partial approval for a complete campaign")
    return cov


def _copy_or_hash(source, target=None):
    """Fingerprint every published evidence record in one consistent ordered pass."""
    h = hashlib.sha256()
    for table, (fields, order) in TABLES.items():
        h.update(_encode([table, fields]) + b"\n")
        def records():
            where = " WHERE key IN ('campaign_id','plan_digest','root_count')" if table == "meta" else ""
            for row in source.execute(f"SELECT {fields} FROM {table}{where} ORDER BY {order}"):
                data = tuple(row)
                h.update(_encode(data) + b"\n")
                yield data
        if target is None:
            for _ in records():
                pass
        else:
            marks = ",".join("?" for _ in fields.split(","))
            target.executemany(f"INSERT INTO {table} ({fields}) VALUES ({marks})", records())
    return h.hexdigest()


def _geometry(db):
    """Validate original plan authority, split tiling, leaf identity and attempt ownership."""
    campaign = _meta(db, "campaign_id")
    h = hashlib.sha256()
    count = 0
    previous = None
    for row in db.execute(ROOT_SELECT):
        _, sample, file_id, start, stop, _ = row
        _require(previous is None or previous[:2] != (sample,file_id) or start >= previous[2],
                 f"Overlapping planned ranges in {sample}/{file_id}")
        previous = (sample, file_id, stop)
        h.update(_encode(list(row)) + b"\n")
        count += 1
    _require(h.hexdigest() == _meta(db,"plan_digest") and count == int(_meta(db,"root_count")) and count > 0,
             "Prepared plan digest or original membership differs")
    _require(db.execute("PRAGMA foreign_key_check").fetchone() is None, "Dangling partition, attempt or product")
    for p in db.execute("SELECT partition_id,sample,file_id,start,stop FROM partitions"):
        _require(partition_id(campaign, *tuple(p)[1:]) == p[0], "Physical partition ID differs")
    # Each direct replacement must tile its parent. Strict containment prevents cycles.
    prev, cursor, end = None, None, None
    for row in db.execute("""SELECT p.partition_id,p.start,p.stop,p.sample,p.file_id,p.status,
                  c.start,c.stop,c.sample,c.file_id FROM partitions p LEFT JOIN partitions c
                  ON c.parent_id=p.partition_id WHERE p.status='split' OR c.partition_id IS NOT NULL
                  ORDER BY p.partition_id,c.start"""):
        pid, lo, hi, sample, file_id, status, a, b, cs, cf = row
        if prev != pid:
            _require(prev is None or cursor == end, "Gap at end of split parent")
            prev,cursor,end = pid,lo,hi
        _require(status=="split" and a == cursor and b is not None and a < b <= hi and
                 b-a < hi-lo and (sample,file_id)==(cs,cf), f"Invalid child coverage for {pid}")
        cursor = b
    _require(prev is None or cursor == end, "Gap at end of split parent")
    bad = db.execute("""SELECT p.partition_id FROM partitions p
        LEFT JOIN accepted w USING(partition_id) LEFT JOIN attempts a ON a.attempt_id=w.attempt_id
        WHERE p.attempts<1 OR (p.status='accepted') != (w.partition_id IS NOT NULL)
        OR (w.attempt_id IS NOT NULL AND (a.partition_id!=p.partition_id OR a.status!='accepted' OR a.number!=p.attempts))
        OR p.attempts!=(SELECT count(*) FROM attempts t WHERE t.partition_id=p.partition_id)
        OR p.attempts!=COALESCE((SELECT max(t.number) FROM attempts t WHERE t.partition_id=p.partition_id),0)
        LIMIT 1""").fetchone()
    _require(bad is None, "Accepted leaf or attempt count differs from durable lineage")
    for aid, pid, n, status, reason, winner in db.execute("""SELECT t.attempt_id,t.partition_id,t.number,t.status,
                  t.reason,a.attempt_id FROM attempts t LEFT JOIN accepted a USING(attempt_id)"""):
        _require(aid == attempt_id(pid,n) and status in ("failed","accepted") and
                 (status == "accepted") == bool(winner), "Attempt identity or winning status differs")
        _require((status=="failed" and isinstance(reason,str) and reason.strip()) or
                 (status=="accepted" and reason is None), "Attempt disposition disagrees with failure reason")
    for row in db.execute("""SELECT p.partition_id,p.sample,p.file_id,p.start,p.stop,a.status,l.*
                             FROM late_outputs l JOIN attempts a USING(attempt_id)
                             JOIN partitions p USING(partition_id)"""):
        _require(row["status"]=="failed" and isinstance(row["artifact_uri"],str) and
                 row["artifact_uri"] and "\x00" not in row["artifact_uri"], "Invalid late attempt evidence")
        # Late bodies never enter the scientific index. Check that the recorded
        # digest could identify the reported moments for this physical attempt.
        expected = artifact_bytes(*(row[k] for k in FIELDS),attempt_id=row["attempt_id"])
        _require(hashlib.sha256(expected).hexdigest()==row["artifact_digest"],
                 "Late evidence disagrees with its partition, physical attempt or signed moments")



def _product(row, data):
    expected = artifact_bytes(*(row[k] for k in FIELDS), attempt_id=row["attempt_id"])
    _require(data == expected and hashlib.sha256(data).hexdigest() == row["artifact_digest"],
             f"Changed product bytes, coverage or signed moments: {row['partition_id']}")


def _leaves(db):
    for row in db.execute(ACCEPTED):
        yield (row["artifact_digest"],1,row["events"],row["sumw"],row["sumw2"])


def _level_inputs(db, level):
    if level == 0:
        yield from _leaves(db)
    else:
        yield from db.execute("""SELECT node_id,count,events,sumw,sumw2 FROM nodes
                                 WHERE level=? ORDER BY ordinal""", (level-1,))


def _finite_sum(values):
    try:
        value = math.fsum(values)
    except (OverflowError, ValueError) as error:
        raise ValueError("Unrepresentable float64 reduction moment") from error
    _require(math.isfinite(value), "Non-finite reduction moment")
    return value


def _node_rows(db, level, fan_in):
    inputs = iter(_level_inputs(db,level))
    ordinal = 0
    while True:
        group = list(islice(inputs,fan_in))
        if not group:
            return
        ids = [r[0] for r in group]
        count = sum(r[1] for r in group)
        events = sum(r[2] for r in group)
        _require(events < 2**63,"Event count exceeds release integer range")
        w = _finite_sum(r[3] for r in group)
        w2 = _finite_sum(r[4] for r in group)
        key = _id(["rdf-moment-node-v1",level,ids,count,events,w,w2])
        yield level,ordinal,key,_encode(ids).decode(),count,events,w,w2
        ordinal += 1


def _reduce(db, fan_in, *, verify=False, crash=None):
    level = 0
    while True:
        marker = db.execute("SELECT nodes FROM levels WHERE level=?", (level,)).fetchone()
        if verify:
            _require(marker is not None, f"Missing reduction level {level}")
            stored = iter(db.execute("SELECT * FROM nodes WHERE level=? ORDER BY ordinal",(level,)))
            n = 0
            for row in _node_rows(db,level,fan_in):
                actual = next(stored,None)
                _require(actual is not None and tuple(actual)==row, f"Wrong inputs or moments in reduction node {level}/{n}")
                n += 1
            _require(next(stored,None) is None and n==marker[0], "Missing or extra reduction nodes")
        elif marker:
            n = marker[0]
        else:
            with db:
                n = 0
                for row in _node_rows(db,level,fan_in):
                    db.execute("INSERT INTO nodes VALUES (?,?,?,?,?,?,?,?)",row)
                    n += 1
                    if crash and n == 1:
                        crash("reduction_planning")
                db.execute("INSERT INTO levels VALUES (?,?)",(level,n))
        _require(n>0, "Empty reduction")
        if n == 1:
            break
        level += 1
    _require(not db.execute("SELECT 1 FROM nodes WHERE level>? LIMIT 1",(level,)).fetchone() and
             not db.execute("SELECT 1 FROM levels WHERE level>? LIMIT 1",(level,)).fetchone(),
             "Extra levels beyond reduction root")
    root = db.execute("SELECT node_id,count,events,sumw,sumw2 FROM nodes WHERE level=?",(level,)).fetchone()
    return dict(root_id=root[0],leaves=root[1],events=root[2],sumw=root[3],sumw2=root[4],
                levels=level+1,fan_in=fan_in,nodes=db.execute("SELECT count(*) FROM nodes").fetchone()[0])


def _qualified(db, summary):
    _geometry(db)
    coverage = _approved(db, summary["coverage"].get("approval"))
    _require(coverage == summary["coverage"] and summary["status"] == coverage["status"],
             "Coverage summary differs")
    _require(_copy_or_hash(db) == summary["ledger_digest"], "Partition and attempt ledger digest differs")
    for row in db.execute(ACCEPTED):
        payload = db.execute("SELECT data FROM products WHERE partition_id=?", (row["partition_id"],)).fetchone()
        _require(payload is not None,"Missing archived product")
        _product(row,payload[0])
    actual = _reduce(db,summary["reduction"]["fan_in"],verify=True)
    _require(actual == summary["reduction"] and actual["leaves"]==coverage["accepted"],
             "Reduction root differs from accepted set")
    _require(actual["events"]==db.execute("SELECT sum(events) FROM accepted").fetchone()[0],
             "Reduction event count differs")
    # Independent flat sums bound regrouping error even with strong signed cancellation.
    for field in ("sumw","sumw2"):
        flat = _finite_sum(r[0] for r in db.execute(f"SELECT {field} FROM accepted"))
        absolute = _finite_sum(abs(r[0]) for r in db.execute(f"SELECT {field} FROM accepted"))
        tolerance = actual["levels"] * max(math.ulp(absolute), sys.float_info.epsilon*absolute)
        _require(abs(actual[field]-flat) <= tolerance, f"Numerical reduction differs at {field}")


def _open(path, readonly=False):
    db = sqlite3.connect(path.resolve().as_uri()+("?mode=ro" if readonly else "?mode=rwc"),uri=True)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA cache_size=-8192")
    db.execute("PRAGMA temp_store=FILE")
    return db


def _read_summary(directory, expected_index_id):
    summary = json.loads((directory/"manifest.json").read_bytes())
    unsigned = {k:v for k,v in summary.items() if k!="index_id"}
    _require(summary["schema"]==SCHEMA and summary["index_id"]==_id(unsigned), "Changed publication manifest")
    if expected_index_id is not None:
        _require(summary["index_id"]==expected_index_id,"Unexpected published index identity")
    return summary


def verify_publication(destination, expected_index_id=None):
    """Independently qualify the published evidence without the source controller or workers."""
    directory = Path(destination)
    summary = _read_summary(directory,expected_index_id)
    with closing(_open(directory/"index.sqlite",readonly=True)) as db, _snapshot(db):
        _require(_meta(db,"campaign_id")==summary["campaign_id"],"Wrong campaign for published index")
        _qualified(db,summary)
    return summary


def publish_index(store, destination, read_artifact, *, fan_in=32, approval=None, crash=None, metrics=None):
    """Resume publication into this directory. A manifest appears only after qualification.

    Index rows describe one common ledger snapshot, including late completions.
    Existing committed reduction levels can be reused after a process death.
    A changed ledger or reduction policy requires a fresh destination.
    """
    _require(type(fan_in) is int and 2 <= fan_in <= 1024, "fan_in must be in [2,1024]")
    directory = Path(destination)
    directory.mkdir(parents=True,exist_ok=True)
    with (directory/".publish.lock").open("ab") as lock, closing(_open(directory/"index.sqlite")) as db:
        fcntl.flock(lock,fcntl.LOCK_EX)
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='checkpoint'").fetchone():
            db.executescript("BEGIN;"+DDL+EXTRA+"COMMIT;")
        start = time.perf_counter()
        ready = dict(db.execute("SELECT key,value FROM checkpoint"))
        with _snapshot(store.db):
            cov = _approved(store.db,approval)
            if ready:
                digest = _copy_or_hash(store.db)
                _require(ready == {"source":digest,"fan_in":str(fan_in),"coverage":_id(cov)},
                         "Publication source or requested policy changed")
            else:
                with db:
                    digest = _copy_or_hash(store.db,db)
                    for i,row in enumerate(db.execute(ACCEPTED)):
                        data = read_artifact(row)
                        _product(row,data)
                        db.execute("INSERT INTO products VALUES (?,?)",(row["partition_id"], data))
                        if crash and i==0:
                            crash("index_generation")
                    db.executemany("INSERT INTO checkpoint VALUES (?,?)",
                                   [("source",digest),("fan_in",str(fan_in)),("coverage",_id(cov))])
        if (directory/"manifest.json").exists():
            existing = verify_publication(directory)
            _require(existing["ledger_digest"] == digest and existing["coverage"] == cov and
                     existing["reduction"]["fan_in"] == fan_in, "Existing index differs from source")
            return existing
        indexed = time.perf_counter()
        result = dict(schema=SCHEMA,campaign_id=store.campaign_id,ledger_digest=digest,
                      coverage=cov,status=cov["status"],reduction=_reduce(db,fan_in,crash=crash))
        reduced = time.perf_counter()
        _qualified(db,result)
        if metrics is not None:
            metrics.update(index_write_seconds=indexed-start, reduction_seconds=reduced-indexed,
                           verify_seconds=time.perf_counter()-reduced,
                           index_bytes=(directory/"index.sqlite").stat().st_size)
        result["index_id"] = _id(result)
        temporary = directory/"manifest.json.tmp"
        with temporary.open("wb") as out:
            out.write(_encode(result)+b"\n")
            out.flush()
            os.fsync(out.fileno())
        os.replace(temporary,directory/"manifest.json")
        directory_fd = os.open(directory,os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
        return result
