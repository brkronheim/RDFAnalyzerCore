"""Durable dispatch ledger for sealed, single-file entry intervals.

Run on a controller-local filesystem with SQLite locking and WAL support. Each
campaign_id identifies an immutable scientific execution specification. file_id
must identify immutable input bytes and their tree, independent of the replica.
Adapters verify product contents before submitting a receipt to accept().
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import math
from pathlib import Path
import re
import sqlite3


VERSION = 1
DDL = """
CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE partitions(
 partition_id TEXT PRIMARY KEY, parent_id TEXT REFERENCES partitions,
 sample TEXT NOT NULL, file_id TEXT NOT NULL,
 start INTEGER NOT NULL, stop INTEGER NOT NULL CHECK(start>=0 AND stop>start),
 resource_class TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending'
 CHECK(status IN ('pending','active','failed','split','accepted')),
 attempts INTEGER NOT NULL DEFAULT 0);
CREATE UNIQUE INDEX root_position ON partitions(sample,file_id,start) WHERE parent_id IS NULL;
CREATE INDEX leaf_order ON partitions(sample,file_id,start) WHERE status!='split';
CREATE INDEX partition_status ON partitions(status);
CREATE INDEX children ON partitions(parent_id) WHERE parent_id IS NOT NULL;
CREATE TABLE attempts(
 attempt_id TEXT PRIMARY KEY, partition_id TEXT NOT NULL REFERENCES partitions,
 number INTEGER NOT NULL CHECK(number>0),
 status TEXT NOT NULL CHECK(status IN ('reserved','submitting','running','failed','accepted')),
 scheduler_id TEXT UNIQUE, reason TEXT, UNIQUE(partition_id,number));
CREATE INDEX unfinished ON attempts(status) WHERE status IN ('reserved','submitting','running');
CREATE TABLE accepted(
 partition_id TEXT PRIMARY KEY REFERENCES partitions, attempt_id TEXT UNIQUE NOT NULL REFERENCES attempts,
 artifact_digest TEXT NOT NULL, artifact_uri TEXT UNIQUE NOT NULL,
 events INTEGER NOT NULL, sumw REAL NOT NULL, sumw2 REAL NOT NULL);
CREATE TABLE late_outputs(
 attempt_id TEXT NOT NULL REFERENCES attempts, artifact_digest TEXT NOT NULL,
 artifact_uri TEXT NOT NULL, events INTEGER NOT NULL, sumw REAL NOT NULL, sumw2 REAL NOT NULL,
 PRIMARY KEY(attempt_id,artifact_digest));
"""
ACTIVE_SQL = """SELECT a.attempt_id,a.partition_id,a.number,a.status,a.scheduler_id,
 p.sample,p.file_id,p.start,p.stop,p.resource_class
 FROM attempts a JOIN partitions p ON p.partition_id=a.partition_id
 WHERE a.status IN ('reserved','submitting','running')"""
ROOT_SELECT = """SELECT partition_id,sample,file_id,start,stop,resource_class
 FROM partitions WHERE parent_id IS NULL ORDER BY sample,file_id,start"""

# Preserve the original on-disk name so pre-release withdrawal records still
# fence their digests when reopened by the release controller.
_WITHDRAWALS = "joint_row_withdrawals"


def _encode(items):
    return json.dumps(items, separators=(",", ":"), allow_nan=False).encode()


def partition_id(campaign_id, sample, file_id, start, stop):
    return hashlib.sha256(_encode(["rdf-logical-partition-v1", campaign_id, sample, file_id, start, stop])).hexdigest()


def attempt_id(partition, number):
    return hashlib.sha256(_encode(["rdf-partition-attempt-v1", partition, number])).hexdigest()


def _text(value, field):
    if not isinstance(value, str) or not value or '\0' in value:
        raise ValueError(f"Invalid {field}: expected non-empty text")
    return value


def _int(value, field, minimum=0):
    if type(value) is not int or not minimum <= value < 2**63:
        raise ValueError(f"Invalid {field}: expected integer >= {minimum}")
    return value


class PartitionStore:
    @classmethod
    def create(cls, path, campaign_id, *, window=128, batch=32, max_attempts=3):
        _text(campaign_id, "campaign_id")
        for name, value in (("window", window), ("batch", batch), ("max_attempts", max_attempts)):
            _int(value, name, 1)
        path = Path(path)
        # Never adopt or truncate an unrelated SQLite file.
        with path.open("xb"):
            pass
        db = sqlite3.connect(path, isolation_level=None)
        try:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=FULL")
            db.executescript("BEGIN IMMEDIATE;\n" + DDL)
            db.executemany("INSERT INTO meta VALUES (?,?)", [
                ("campaign_id", campaign_id), ("window", str(window)), ("batch", str(batch)),
                ("max_attempts", str(max_attempts)), ("paused", "0")])
            db.execute(f"PRAGMA user_version={VERSION}")
            db.commit()
        finally:
            db.close()
        return cls(path)

    def __init__(self, path):
        self.path = Path(path)
        self.db = sqlite3.connect(self.path.resolve().as_uri()+"?mode=rw",
                                  uri=True, timeout=30, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        try:
            if self.db.execute("PRAGMA user_version").fetchone()[0] != VERSION:
                raise ValueError("Unknown or incomplete partition store schema")
            self.db.execute("PRAGMA foreign_keys=ON")
            self.db.execute("PRAGMA synchronous=FULL")
            self.db.execute("PRAGMA cache_size=-8192")
            self.db.execute("PRAGMA temp_store=FILE")
            meta = dict(self.db.execute("SELECT key,value FROM meta"))
            self.campaign_id = meta["campaign_id"]
            self.window, self.batch, self.max_attempts = (int(meta[k]) for k in ("window","batch","max_attempts"))
        except BaseException:
            self.db.close()
            raise

    def close(self):
        self.db.close()

    @contextmanager
    def transaction(self):
        """Batch transitions atomically. Propagate errors out of the transaction."""
        if self.db.in_transaction:
            # A caller may catch a rejected transition inside a batch. Discard
            # that operation's writes without disturbing its accepted siblings.
            self.db.execute("SAVEPOINT partition_operation")
            try:
                yield
            except BaseException:
                self.db.execute("ROLLBACK TO partition_operation")
                raise
            finally:
                self.db.execute("RELEASE partition_operation")
            return
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def _meta(self, key):
        row = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row[0] if row else None

    def plan(self, iterable):
        """Import streaming root ranges atomically. Re-import of identical roots is idempotent."""
        with self.transaction():
            if self._meta("plan_digest") is not None:
                raise ValueError("Partition plan is sealed")
            for spec in iterable:
                sample = _text(spec["sample"], "sample")
                file_id = _text(spec["file_id"], "file_id")
                start = _int(spec["start"], "start")
                stop = _int(spec["stop"], "stop", start+1)
                band = _text(spec.get("resource_class","default"), "resource_class")
                pid = partition_id(self.campaign_id, sample, file_id, start, stop)
                args = (sample,file_id,start)
                prev = self.db.execute("""SELECT * FROM partitions WHERE parent_id IS NULL
                    AND sample=? AND file_id=? AND start<=? ORDER BY start DESC LIMIT 1""",args).fetchone()
                if prev and prev["partition_id"] == pid and prev["resource_class"] == band:
                    continue
                if prev and prev["stop"] > start:
                    raise ValueError(f"Overlapping prepared range in {sample}/{file_id} at {start}")
                following = self.db.execute("""SELECT start FROM partitions WHERE parent_id IS NULL
                    AND sample=? AND file_id=? AND start>? ORDER BY start LIMIT 1""",args).fetchone()
                if following and following[0] < stop:
                    raise ValueError(f"Overlapping prepared range in {sample}/{file_id} before {stop}")
                self.db.execute("""INSERT INTO partitions(partition_id,sample,file_id,start,stop,resource_class)
                                 VALUES (?,?,?,?,?,?)""",(pid,sample,file_id,start,stop,band))

    def seal_plan(self):
        with self.transaction():
            digest = self._meta("plan_digest")
            if digest is not None:
                return digest
            h = hashlib.sha256()
            count = 0
            for row in self.db.execute(ROOT_SELECT):
                h.update(_encode(list(row)) + b"\n")
                count += 1
            if not count:
                raise ValueError("Empty partition plan")
            self.db.executemany("INSERT INTO meta VALUES(?,?)",
                                [("plan_digest",h.hexdigest()),("root_count",str(count))])
            return h.hexdigest()

    def pause(self, paused=True):
        with self.transaction():
            self.db.execute("UPDATE meta SET value=? WHERE key='paused'", ("1" if paused else "0",))

    def reserve(self):
        """Commit a bounded, ordered outbox before the adapter may send anything."""
        with self.transaction():
            if self._meta("plan_digest") is None:
                raise ValueError("Seal the partition plan before dispatch")
            if self._meta("paused") == "1":
                return []
            active = self.db.execute("SELECT count(*) FROM partitions WHERE status='active'").fetchone()[0]
            size = min(self.batch,self.window-active)
            if size <= 0:
                return []
            picks = self.db.execute("""SELECT partition_id,sample,file_id,start,stop,resource_class,attempts
                FROM partitions WHERE status='pending' ORDER BY rowid LIMIT ?""",(size,)).fetchall()
            requests = []
            for p in picks:
                row = dict(p)
                pid = row["partition_id"]
                number = row.pop("attempts") + 1
                aid = attempt_id(pid, number)
                self.db.execute("INSERT INTO attempts(attempt_id,partition_id,number,status) VALUES(?,?,?,'reserved')",
                                (aid,pid,number))
                self.db.execute("UPDATE partitions SET attempts=?, status='active' WHERE partition_id=?", (number,pid))
                requests.append(dict(row, number=number, attempt_id=aid, scheduler_id=None, status="reserved"))
            return requests

    def active(self):
        return [dict(r) for r in self.db.execute(ACTIVE_SQL+" ORDER BY a.rowid")]

    def submitting(self, aid):
        """Only the caller winning this transition may submit the external job."""
        with self.transaction():
            return bool(self.db.execute("""UPDATE attempts SET status='submitting'
                                       WHERE attempt_id=? AND status='reserved'""",(aid,)).rowcount)

    def _attempt(self, aid):
        row = self.db.execute("SELECT * FROM attempts WHERE attempt_id=?", (aid,)).fetchone()
        if row is None:
            raise ValueError(f"Unknown attempt: {aid}")
        return row

    def ack(self, aid, scheduler_id):
        scheduler_id = _text(scheduler_id, "scheduler_id")
        with self.transaction():
            a = self._attempt(aid)
            if a["scheduler_id"] is not None:
                if a["scheduler_id"] != scheduler_id:
                    raise ValueError(f"Conflicting scheduler binding for {aid}")
                return False
            status = "running" if a["status"] in ("reserved","submitting") else a["status"]
            self.db.execute("UPDATE attempts SET status=?, scheduler_id=? WHERE attempt_id=?", (status,scheduler_id,aid))
            return True

    def fail(self, aid, reason, retry=True):
        with self.transaction():
            a = self._attempt(aid)
            if a["status"] in ("accepted","failed"):
                return False
            _text(reason,"failure reason")
            state = "pending" if retry and a["number"] < self.max_attempts else "failed"
            self.db.execute("UPDATE attempts SET status='failed', reason=? WHERE attempt_id=?", (reason,aid))
            self.db.execute("UPDATE partitions SET status=? WHERE partition_id=?", (state,a["partition_id"]))
            return True

    def split(self, pid, intervals):
        """Replace a terminally failed range with a contiguous, strictly finer cover."""
        with self.transaction():
            p = self.db.execute("SELECT * FROM partitions WHERE partition_id=?", (pid,)).fetchone()
            if not p or p["status"] not in ("failed","split"):
                raise ValueError("Only a terminally failed partition can split")
            children = []
            edge = p["start"]
            for start, stop in intervals:
                _int(start,"child start")
                _int(stop,"child stop",start+1)
                if start != edge or stop>p["stop"]:
                    raise ValueError("Gap or overlap in split coverage")
                child = partition_id(self.campaign_id,p["sample"],p["file_id"],start,stop)
                children.append((child,pid,p["sample"],p["file_id"],start,stop,p["resource_class"]))
                edge = stop
            if len(children)<2 or edge!=p["stop"]:
                raise ValueError("Split must cover the entire parent with at least two children")
            ids = [c[0] for c in children]
            if p["status"] == "split":
                actual=[r[0] for r in self.db.execute("SELECT partition_id FROM partitions WHERE parent_id=? ORDER BY start",(pid,))]
                if ids != actual:
                    raise ValueError("Conflicting replay of partition split")
                return ids
            self.db.execute("UPDATE partitions SET status='split' WHERE partition_id=?",(pid,))
            self.db.executemany("""INSERT INTO partitions(partition_id,parent_id,sample,file_id,start,stop,resource_class)
                                VALUES(?,?,?,?,?,?,?)""",children)
            return ids

    def withdraw(self, pid, artifact_digest, reason, *, expected_plan):
        """Archive the named accepted receipt and reopen its partition for capture."""
        if not _text(reason, "withdrawal reason").strip():
            raise ValueError("Record a reason for recapture")
        with self.transaction():
            if self._meta("plan_digest") != _text(expected_plan, "plan digest"):
                raise ValueError("Partition plan differs from the expected plan")
            row = self.db.execute("SELECT * FROM accepted WHERE partition_id=?", (pid,)).fetchone()
            if row is None or row["artifact_digest"] != artifact_digest:
                raise ValueError("Withdrawal must name the current accepted product")
            self.db.execute(f"""CREATE TABLE IF NOT EXISTS {_WITHDRAWALS} (
                attempt_id TEXT PRIMARY KEY, partition_id TEXT NOT NULL, artifact_digest TEXT NOT NULL,
                receipt TEXT NOT NULL, reason TEXT NOT NULL, UNIQUE(partition_id,artifact_digest))""")
            receipt = json.dumps(dict(row), sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
            self.db.execute(f"INSERT INTO {_WITHDRAWALS} VALUES (?,?,?,?,?)",
                            (row["attempt_id"], pid, artifact_digest, receipt, reason))
            self.db.execute("DELETE FROM accepted WHERE partition_id=?", (pid,))
            # The accepted attempt remains historical scheduler evidence. Its
            # receipt cannot be returned as a winner for the new generation.
            self.db.execute("UPDATE partitions SET status='pending' WHERE partition_id=?", (pid,))

    def accept(self, receipt):
        """Accept once for the current live attempt; retain late physical deliveries.

        The adapter must verify actual bytes and product semantics first. Receipt
        events counts may be selected entries. Inclusive coverage comes from the
        verified input interval, never from that count.
        """
        with self.transaction():
            aid = receipt["attempt_id"]
            a = self._attempt(aid)
            pid = a["partition_id"]
            p = self.db.execute("SELECT * FROM partitions WHERE partition_id=?",(pid,)).fetchone()
            for key in ("partition_id","sample","file_id","start","stop"):
                if type(receipt[key])!=type(p[key]) or receipt[key]!=p[key]:
                    raise ValueError(f"Receipt disagrees with planned {key}")
            digest = receipt["artifact_digest"]
            if not isinstance(digest,str) or not re.fullmatch(r"[0-9a-f]{64}",digest):
                raise ValueError("Expected verified SHA-256 artifact digest")
            fields = (digest,_text(receipt["artifact_uri"],"artifact_uri"),_int(receipt["events"],"events"),
                      receipt["sumw"],receipt["sumw2"])
            for value in fields[3:]:
                if type(value) not in (int,float) or not math.isfinite(value):
                    raise ValueError("Expected finite weight sums")
            if fields[2] > p["stop"] - p["start"]:
                raise ValueError("Selected event count exceeds processed interval")
            if fields[4] < 0:
                raise ValueError("Negative sum of squared weights")
            if a["status"] == "accepted":
                old=self.db.execute("""SELECT artifact_digest,artifact_uri,events,sumw,sumw2 FROM accepted
                                       WHERE partition_id=? AND attempt_id=?""", (pid, aid)).fetchone()
                if old is None:
                    raise ValueError("Attempt belongs to a superseded accepted generation")
                if tuple(old)!=fields:
                    raise ValueError("Conflicting receipt for accepted attempt")
                return "duplicate"
            if a["status"] == "failed":
                recorded = self.db.execute(
                    "SELECT artifact_uri,events,sumw,sumw2 FROM late_outputs WHERE attempt_id=? AND artifact_digest=?",
                    (aid,digest)).fetchone()
                if recorded is None:
                    self.db.execute("INSERT INTO late_outputs VALUES(?,?,?,?,?,?)",(aid,*fields))
                elif tuple(recorded) != fields[1:]:
                    raise ValueError("Conflicting receipt for stale artifact")
                return "stale"
            if a["status"] == "reserved":
                raise ValueError("Attempt has not been dispatched")
            if self.db.execute(
                    "SELECT 1 FROM sqlite_master WHERE name=? AND type='table'", (_WITHDRAWALS,)).fetchone():
                withdrawn = self.db.execute(f"""SELECT 1 FROM {_WITHDRAWALS}
                                                WHERE partition_id=? AND artifact_digest=?""", (pid, digest)).fetchone()
                if withdrawn:
                    raise ValueError("A withdrawn product cannot be accepted again")
            self.db.execute("INSERT INTO accepted VALUES(?,?,?,?,?,?,?)",(pid,aid,*fields))
            self.db.execute("UPDATE attempts SET status='accepted' WHERE attempt_id=?",(aid,))
            self.db.execute("UPDATE partitions SET status='accepted' WHERE partition_id=?",(pid,))
            return "accepted"

    def summary(self):
        def counts(table):
            return {r[0]:r[1] for r in self.db.execute(f"SELECT status,count(*) FROM {table} GROUP BY status")}
        parts = counts("partitions")
        return dict(campaign_id=self.campaign_id,plan_digest=self._meta("plan_digest"),partitions=parts,
                    attempts=counts("attempts"),root_count=int(self._meta("root_count") or 0),
                    retries=self.db.execute("SELECT coalesce(sum(attempts-1),0) FROM partitions WHERE attempts>1").fetchone()[0],
                    late_outputs=self.db.execute("SELECT count(*) FROM late_outputs").fetchone()[0],
                    paused=self._meta("paused")=="1",window=self.window,batch=self.batch)
