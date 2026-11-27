"""Bounded Condor dispatch for ledger attempts. Scheduler selectors are pinned by the caller."""
import fcntl
import hashlib
import json
from pathlib import Path
import re
import subprocess
import time

from .control_fixture import moments
from .partition_artifact import artifact_bytes


def command(argv, *, data=None, lock_fd=None):
    result = subprocess.run(argv, input=data, text=True, capture_output=True,
                            pass_fds=() if lock_fd is None else (lock_fd,), timeout=120)
    if result.returncode:
        raise RuntimeError(f"{argv[0]} failed ({result.returncode}): {result.stderr.strip()}")
    return result.stdout.strip()


def mapped_owner(principal, owner):
    return bool(re.fullmatch(re.escape(owner) + r"@[^@\s]+", principal))


def configuration_digest(config):
    return hashlib.sha256(json.dumps(config,sort_keys=True,separators=(",",":")).encode()).hexdigest()


HISTORY_FIELDS = ("RDFScaleRun,RDFAttempt,RDFPartition,Owner,ClusterId,ProcId,GlobalJobId,JobStatus,"
                  "ExitCode,ExitBySignal,RemoteWallClockTime,RemoteUserCpu,RemoteSysCpu,BytesSent,BytesRecvd")


class QualificationDispatcher:
    """One controller on a local durable volume, running the transferred signed-weight fixture."""

    def __init__(self, root, config, store):
        binding = store.db.execute("SELECT value FROM meta WHERE key='condor_qualification'").fetchone()
        if not binding or binding[0]!=configuration_digest(config):
            raise ValueError("Scheduler campaign configuration differs from the prepared binding")
        self.root = Path(root)
        self.config = config
        self.store = store
        self.target = ["-pool", config["pool"], "-name", config["schedd"]]
        self.scope = (f'Owner =?= {json.dumps(config["owner"])} && '
                      f'RDFScaleRun =?= {json.dumps(config["instance"])}')
        self.metrics = dict(queue_queries=0, history_queries=0, submit_commands=0,
                            submitted_jobs=0, recovered_acks=0, peak_active=0)
        self.store.db.execute("CREATE TABLE IF NOT EXISTS condor_history_ads(aid TEXT PRIMARY KEY, evidence TEXT NOT NULL)")
        self.store.db.execute("""CREATE TABLE IF NOT EXISTS condor_missing(
            attempt_id TEXT PRIMARY KEY, since INTEGER NOT NULL)""")

    def locked(self):
        stream = (self.root/"dispatch.lock").open("a")
        try:
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            stream.close()
            raise
        return stream

    def ads(self, tool, rows):
        if not rows:
            return {}
        wanted = {row["attempt_id"] for row in rows}
        tokens = ",".join(json.dumps(aid) for aid in sorted(wanted))
        # Find a schedd-side Owner rewrite and fail before refilling. Removal still requires the pinned Owner.
        constraint = f'RDFScaleRun =?= {json.dumps(self.config["instance"])} && member(RDFAttempt, {{{tokens}}})'
        fields = HISTORY_FIELDS
        opts = (["-scanlimit","4096","-since", f'CompletionDate > 0 && CompletionDate < {self.config["created"]-86400}']
                if tool == "condor_history" else ["-allusers"])
        # Request one extra row so duplicate attempts cannot be hidden by the result cap.
        args = [tool, *self.target, "-constraint", constraint, "-attributes", fields,
                "-limit", str(len(wanted)+1), *opts, "-json"]
        self.metrics["queue_queries" if tool=="condor_q" else "history_queries"] += 1
        by_id = {}
        for ad in json.loads(command(args) or "[]"):
            aid = ad.get("RDFAttempt")
            if (aid not in wanted or aid in by_id or ad.get("RDFScaleRun")!=self.config["instance"]
                    or ad.get("Owner")!=self.config["owner"]):
                raise RuntimeError("Conflicting or foreign scheduler evidence; no retries dispatched")
            by_id[aid] = ad
        return by_id

    def _submit_text(self, rows):
        # Only generated safe tokens enter submit-language expansion.
        items = []
        for row in rows:
            tokens = [row["attempt_id"], row["partition_id"], row["sample"], row["file_id"],
                      str(row["start"]), str(row["stop"]),
                      str(int(row["start"]==0 and row["number"]==1))]
            if not all(re.fullmatch(r"[a-zA-Z0-9_.-]+", t) for t in tokens):
                raise ValueError("Unsupported fixture item token")
            items.append(" ".join(tokens))
        return f"""universe = vanilla
executable = {self.root}/worker.pyz
arguments = $(aid) $(pid) $(sample) $(fileid) $(first) $(end) $(inject)
initialdir = {self.root}
should_transfer_files = YES
when_to_transfer_output = ON_EXIT
transfer_executable = True
transfer_output_files = ""
getenv = False
output = outputs/$(aid).$(ClusterId).$(ProcId)
error = outputs/$(aid).$(ClusterId).$(ProcId).err
log = events.log
request_cpus = 1
request_memory = 128MB
request_disk = 8MB
requirements = (TARGET.Arch == "X86_64") && (TARGET.OpSys == "LINUX")
+MaxRuntime = 120
periodic_remove = (JobStatus == 2 && time()-JobCurrentStartDate > 120) || (JobStatus == 5 && time()-EnteredCurrentStatus > 300)
+RDFScaleRun = "{self.config["instance"]}"
+RDFAttempt = "$(aid)"
+RDFPartition = "$(pid)"
queue aid,pid,sample,fileid,first,end,inject from (
""" + "\n".join(items) + "\n)\n"

    def submit(self, rows, lock_fd, interrupt):
        if not rows:
            return False
        text = self._submit_text(rows)
        with self.store.transaction():
            if self.store.db.execute("SELECT value FROM meta WHERE key='paused'").fetchone()[0]=="1":
                return False
            for row in rows:
                if not self.store.submitting(row["attempt_id"]):
                    raise RuntimeError("Concurrent submission intent")
        # The command inherits the controller lock if the parent dies mid-submit.
        out = command(["condor_submit", *self.target, "-terse", "-single-cluster",
                       "-maxjobs", str(len(rows)), "-"], data=text, lock_fd=lock_fd)
        self.metrics["submit_commands"] += 1
        self.metrics["submitted_jobs"] += len(rows)
        if interrupt:
            raise InterruptedError("Controlled stop after actual condor_submit and before durable acknowledgement")
        match = re.fullmatch(r"([1-9]\d*)\.0(?:\s*-\s*\1\.(\d+))?", out)
        if not match or int(match[2] or 0)!=len(rows)-1:
            raise RuntimeError(f"Unresolved Condor submit response: {out!r}")
        with self.store.transaction():
            for i,row in enumerate(rows):
                self.store.ack(row["attempt_id"], f"{match[1]}.{i}")
        return True

    def _finish(self, row, ad, jobid):
        aid = row["attempt_id"]
        self.store.db.execute("INSERT OR IGNORE INTO condor_history_ads VALUES(?,?)",
                              (aid,json.dumps(ad,sort_keys=True,separators=(",",":"))))
        if ad["JobStatus"] == 3:
            self.store.fail(aid,"removed from scheduler")
            return
        if ad.get("ExitBySignal") or ad.get("ExitCode") != 0:
            self.store.fail(aid, f"worker exit {ad.get('ExitCode')}, by signal={ad.get('ExitBySignal')}")
            return
        p = self.root/"outputs"/f"{aid}.{jobid}"
        e,w,v = moments(row["start"], row["stop"])
        expected = artifact_bytes(row["partition_id"],row["sample"],row["file_id"],row["start"],row["stop"],e,w,v,attempt_id=aid)
        if not p.is_file() or p.stat().st_size!=len(expected) or p.read_bytes()!=expected:
            self.store.fail(aid,"wrong or missing signed-weight output")
            return
        self.store.accept({**row, "artifact_digest":hashlib.sha256(expected).hexdigest(),
                           "artifact_uri":str(p.relative_to(self.root)), "events":e, "sumw":w, "sumw2":v})

    def reconcile(self, active):
        sent = [r for r in active if r["status"]!="reserved"]
        queue = self.ads("condor_q",sent)
        missing = [r for r in sent if r["attempt_id"] not in queue]
        history = self.ads("condor_history",missing)
        now = int(time.time())
        with self.store.transaction():
            for row in sent:
                aid = row["attempt_id"]
                ad = queue.get(aid) or history.get(aid)
                if ad is None:
                    # Absence is weaker than a terminal record. This attempt keeps
                    # its active slot until a positive observation or explicit fence.
                    self.store.db.execute("INSERT OR IGNORE INTO condor_missing VALUES(?,?)",(aid,now))
                    continue
                self.store.db.execute("DELETE FROM condor_missing WHERE attempt_id=?",(aid,))
                if ad["RDFPartition"]!=row["partition_id"]:
                    raise RuntimeError("Scheduler attempt points to wrong logical partition")
                jobid=f"{int(ad['ClusterId'])}.{int(ad['ProcId'])}"
                prefix = f"{self.config['schedd']}#{jobid}#"
                if not ad.get("GlobalJobId", "").startswith(prefix):
                    raise ValueError("Scheduler GlobalJobId disagrees with pinned schedd and job ID")
                if self.store.ack(aid,jobid):
                    self.metrics["recovered_acks"] += 1
                # A completed job in the live queue can still be returning files.
                if aid in history and ad["JobStatus"] in (3,4):
                    self._finish(row,ad,jobid)

    def tick(self, *, interrupt=False):
        with self.locked() as guard:
            active = self.store.active()
            self.metrics["peak_active"] = max(self.metrics["peak_active"],len(active))
            self.reconcile(active)
            self._drain_abort(guard.fileno())
            failed = self.store.db.execute("SELECT 1 FROM partitions WHERE status='failed' LIMIT 1").fetchone()
            if failed:
                self.store.pause()
            paused = self.store.db.execute("SELECT value FROM meta WHERE key='paused'").fetchone()[0]=="1"
            if not paused:
                reserved = [r for r in active if r["status"]=="reserved"]
                while True:
                    rows, reserved = reserved[:self.store.batch], reserved[self.store.batch:]
                    rows = rows or self.store.reserve()
                    if not rows:
                        break
                    self.metrics["peak_active"] = max(self.metrics["peak_active"], len(self.store.active()))
                    if not self.submit(rows,guard.fileno(),interrupt):
                        break
            active = self.store.active()
            return len(active), paused

    def resolve_missing(self, aid, reason):
        """Operator has fenced this attempt at the pinned schedd; retain that decision."""
        with self.locked():
            rows = [r for r in self.store.active() if r["attempt_id"]==aid and r["status"]!="reserved"]
            since = self.store.db.execute("SELECT since FROM condor_missing WHERE attempt_id=?",(aid,)).fetchone()
            if not rows or not since or time.time()-since[0]<120 or not reason.strip():
                raise ValueError("Require an active attempt absent for 120 seconds and a documented fence")
            if self.ads("condor_q",rows) or self.ads("condor_history",rows):
                raise ValueError("Scheduler reports this attempt; reconcile normally")
            self.store.fail(aid,"operator confirmed scheduler fence: "+reason.strip())

    def _drain_abort(self, lock_fd):
        if not self.store.db.execute("SELECT 1 FROM meta WHERE key='condor_abort'").fetchone():
            return
        live_scope = self.scope + " && JobStatus != 3 && JobStatus != 4"
        job = command(["condor_q", *self.target, "-constraint", live_scope, "-limit","1","-af","ClusterId"])
        if job:
            command(["condor_rm", *self.target, "-constraint", live_scope],lock_fd=lock_fd)
            return "ABORT_PENDING: scoped removal requested; awaiting terminal reconciliation"
        if any(a["status"]!="reserved" for a in self.store.active()):
            return "ABORT_PENDING: awaiting terminal evidence for every sent attempt"
        self.store.db.execute("DELETE FROM meta WHERE key='condor_abort'")
        return "ABORT_RECONCILED: no in-flight sent attempts or visible scoped jobs"

    def stop(self, abort=False):
        # Persist the operator's decision even if a controller is inside condor_submit.
        with self.store.transaction():
            self.store.pause()
            if abort:
                self.store.db.execute("INSERT OR REPLACE INTO meta VALUES('condor_abort','1')")
        if not abort:
            return "PAUSED: submitted work drains, new submission intents are disabled"
        try:
            guard = self.locked()
        except BlockingIOError:
            return "ABORT_PENDING: dispatch paused; next controller tick or repeat abort drains the request"
        with guard:
            self.reconcile(self.store.active())
            return self._drain_abort(guard.fileno())
