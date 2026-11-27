"""Cross-check the terminal mock scheduler history against the controller ledger."""
import hashlib
from itertools import zip_longest
import json


DESCRIPTOR = ("attempt_id", "partition_id", "number", "sample", "file_id", "start", "stop", "resource_class")
RECEIPT = ("attempt_id", "partition_id", "sample", "file_id", "start", "stop")
PRODUCT = ("artifact_digest", "artifact_uri", "events", "sumw", "sumw2")


def _matches(record, row, keys):
    return all(key in record and type(record[key]) is type(row[key]) and record[key] == row[key]
               for key in keys)


def audit(store, scheduler):
    """Require a 1:1 terminal binding, streaming in attempt-ID order on both sides."""
    attempts = store.db.execute("""
        SELECT a.attempt_id,a.partition_id,a.number,a.status,a.reason,a.scheduler_id,
               p.sample,p.file_id,p.start,p.stop,p.resource_class,
               coalesce(w.artifact_digest,l.artifact_digest) AS artifact_digest,
               coalesce(w.artifact_uri,l.artifact_uri) AS artifact_uri,
               coalesce(w.events,l.events) AS events,
               coalesce(w.sumw,l.sumw) AS sumw,coalesce(w.sumw2,l.sumw2) AS sumw2
        FROM attempts a JOIN partitions p USING(partition_id)
        LEFT JOIN accepted w ON w.attempt_id=a.attempt_id
        LEFT JOIN late_outputs l ON l.attempt_id=a.attempt_id
        ORDER BY a.attempt_id""")
    jobs = scheduler.db.execute("SELECT rowid,id,descriptor,result,body,receipt FROM jobs ORDER BY id")
    count = 0
    for attempt, job in zip_longest(attempts, jobs):
        if attempt is None or job is None or attempt["attempt_id"] != job["id"]:
            raise ValueError("External scheduler job membership differs from durable attempt membership")
        aid = attempt["attempt_id"]
        descriptor = json.loads(job["descriptor"])
        if attempt["scheduler_id"] != f"mock.{job['rowid']}" or not _matches(descriptor, attempt, DESCRIPTOR):
            raise ValueError(f"Scheduler binding or submitted descriptor differs for {aid}")
        result = job["result"]
        status, reason = attempt["status"], attempt["reason"]
        if result == "missing":
            if (status != "failed" or reason != "fixture: missing terminal artifact" or
                    job["body"] is not None or job["receipt"] is not None or attempt["artifact_uri"] is not None):
                raise ValueError(f"Missing terminal artifact disagrees with its recorded outcome for {aid}")
        else:
            if result not in ("done", "held", "lost_then_late", "oversize") or job["receipt"] is None or job["body"] is None:
                raise ValueError(f"External worker has no valid terminal result for {aid}")
            receipt = json.loads(job["receipt"])
            if not _matches(receipt, attempt, RECEIPT) or receipt["artifact_uri"] != "mock:" + aid:
                raise ValueError(f"External receipt identifies the wrong worker or interval for {aid}")
            intact = hashlib.sha256(job["body"]).hexdigest() == receipt["artifact_digest"]
            if result == "done":
                expected = ("accepted", None) if intact else ("failed", "invalid artifact digest")
            else:
                expected = ("failed", result)
            if (status, reason) != expected:
                raise ValueError(f"External worker result disagrees with controller disposition for {aid}")
            has_product = result == "lost_then_late" or status == "accepted"
            if has_product and (not intact or not _matches(receipt, attempt, PRODUCT)):
                raise ValueError(f"Archived receipt differs from external worker delivery for {aid}")
            if not has_product and attempt["artifact_uri"] is not None:
                raise ValueError(f"Unexpected archived product for {aid}")
        count += 1
    return count
