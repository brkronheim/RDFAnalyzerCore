"""Adversarial coverage and crash tests for the persistent interval dispatch ledger."""
import hashlib
import json
import os
from pathlib import Path
import signal
import sqlite3
import tempfile
import unittest

from rdfproduction.partition_store import PartitionStore


def region(start=0, stop=4, **kwargs):
    return dict(sample="DY", file_id="dataset-v1/checksum:fixture:Events", start=start, stop=stop, **kwargs)


def result(a, value=b"data"):
    return dict({k:a[k] for k in ("partition_id","attempt_id","sample","file_id","start","stop")},
                artifact_digest=hashlib.sha256(value).hexdigest(), artifact_uri="returns/"+a["attempt_id"],
                events=a["stop"]-a["start"], sumw=0.0,sumw2=2.0)


class TestPartitionStore(unittest.TestCase):
    def setUp(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.path = Path(td.name)/"controller.sqlite"
        self.s = PartitionStore.create(self.path, "DY/recipe-v1", window=2, batch=2, max_attempts=2)
        self.addCleanup(lambda: self.s.close())

    def plan(self, ranges):
        self.s.plan(ranges)
        return self.s.seal_plan()

    def test_planned_overlap_and_stable_restart(self):
        self.s.plan([region(4,8),region(0,4),region(0,4)])
        for bad in (region(3,5), region(1,4), region(4,8,resource_class="unknown"),region(7,9)):
            with self.assertRaisesRegex(ValueError, "Overlapping"):
                self.s.plan([bad])
        digest = self.s.seal_plan()
        with self.assertRaisesRegex(ValueError, "sealed"):
            self.s.plan([region(9,20)])
        self.s.close()
        self.s=PartitionStore(self.path)
        self.assertEqual(digest,self.s.seal_plan())
        rows=self.s.reserve()
        self.assertEqual(2,len(rows))
        self.assertEqual([],self.s.reserve())
        self.assertEqual(set(r["attempt_id"] for r in rows),set(r["attempt_id"] for r in self.s.active()))
        with self.assertRaises(FileExistsError):
            PartitionStore.create(self.path, "other")
        self.assertEqual("DY/recipe-v1",self.s.campaign_id)

    def test_invalid_operation_rolled_back_inside_committed_batch(self):
        with self.s.transaction():
            self.s.plan([region(0,4)])
            with self.assertRaises(ValueError):
                self.s.plan([region(8,12), region(1,5)])
            self.s.plan([region(4,8)])
        self.s.seal_plan()
        self.assertEqual(2,self.s.summary()["root_count"])

    def test_submit_ack_retry_cas(self):
        self.plan([region()])
        a,=self.s.reserve()
        second=PartitionStore(self.path)
        self.addCleanup(second.close)
        self.assertTrue(second.submitting(a["attempt_id"]))
        self.assertFalse(self.s.submitting(a["attempt_id"]))
        self.assertEqual("submitting",self.s.active()[0]["status"])
        self.assertTrue(second.ack(a["attempt_id"],"pool-a:0102.1"))
        self.assertFalse(self.s.ack(a["attempt_id"],"pool-a:0102.1"))
        with self.assertRaisesRegex(ValueError, "Conflicting scheduler"):
            self.s.ack(a["attempt_id"],"pool-a:0102.2")
        self.assertTrue(self.s.fail(a["attempt_id"],"hold"))
        self.assertFalse(second.fail(a["attempt_id"],"replayed failure"))
        second.pause(True)
        self.assertEqual([],self.s.reserve())
        second.pause(False)
        b,=self.s.reserve()
        self.assertEqual(a["partition_id"],b["partition_id"])
        self.assertNotEqual(a["attempt_id"],b["attempt_id"])
        with self.assertRaises(sqlite3.IntegrityError):
            self.s.ack(b["attempt_id"],"pool-a:0102.1")
        self.s.ack(b["attempt_id"],"pool-a:0200.1")
        # No scheduler ordering or timestamp chooses the winning attempt.
        self.assertEqual("stale",self.s.accept(result(a)))
        self.assertEqual("accepted",second.accept(result(b)))
        self.assertEqual("duplicate",self.s.accept(result(b)))
        self.assertEqual("stale",self.s.accept(result(a)))
        with self.assertRaisesRegex(ValueError,"Conflicting receipt"):
            self.s.accept(result(b,b"replaced"))
        self.assertFalse(self.s.fail(b["attempt_id"],"out-of-order hold"))
        self.assertEqual(1,self.s.summary()["late_outputs"])
        self.assertEqual("hold",self.s.db.execute("select reason from attempts where attempt_id=?",(a["attempt_id"],)).fetchone()[0])

    def test_multilevel_split_missing_interval_and_stale_parent(self):
        self.plan([region(0,8)])
        parent,=self.s.reserve()
        with self.assertRaises(ValueError):
            self.s.split(parent["partition_id"],[(0,4),(4,8)])
        self.s.fail(parent["attempt_id"],"exhausted",retry=False)
        for intervals in ([(0,3),(4,8)],[(0,5),(4,8)],[(0,8)],[(1,4),(4,8)]):
            with self.assertRaises(ValueError):
                self.s.split(parent["partition_id"],intervals)
        halves=[(0,4),(4,8)]
        self.assertEqual(self.s.split(parent["partition_id"],halves),self.s.split(parent["partition_id"],halves))
        with self.assertRaises(ValueError):
            self.s.split(parent["partition_id"],[(0,1),(1,8)])
        a,b=self.s.reserve()
        self.s.ack(a["attempt_id"],"a")
        for key,value in (("sample","data"),("file_id","other"),("start",1),("sumw2",-1),("sumw",float("nan")),("events",5)):
            bad=dict(result(a),**{key:value})
            with self.assertRaises(ValueError):
                self.s.accept(bad)
        self.assertEqual("accepted",self.s.accept(result(a)))
        self.s.fail(b["attempt_id"],"split again",retry=False)
        self.s.split(b["partition_id"],[(4,5),(5,8)])
        self.assertEqual("stale",self.s.accept(result(parent)))
        for child in self.s.reserve():
            self.s.ack(child["attempt_id"],child["attempt_id"])
            self.s.accept(result(child))
        leaves=list(map(tuple,self.s.db.execute("""select p.start,p.stop from partitions p join accepted x
                                             on x.partition_id=p.partition_id order by p.start""")))
        self.assertEqual([(0,4),(4,5),(5,8)],leaves)

    def test_withdraw_preserves_ledger_history_and_fences_previous_bytes(self):
        plan = self.plan([region()])
        old, = self.s.reserve()
        self.s.ack(old["attempt_id"], "original")
        old_result = result(old)
        self.assertEqual("accepted", self.s.accept(old_result))

        with self.assertRaisesRegex(ValueError, "expected plan"):
            self.s.withdraw(old["partition_id"], old_result["artifact_digest"],
                            "corrected upstream input", expected_plan="another plan")
        with self.assertRaisesRegex(ValueError, "current accepted product"):
            self.s.withdraw(old["partition_id"], "0" * 64,
                            "corrected upstream input", expected_plan=plan)
        self.assertEqual("duplicate", self.s.accept(old_result))
        self.s.withdraw(old["partition_id"], old_result["artifact_digest"],
                        "corrected upstream input", expected_plan=plan)

        # A controller restart uses the same on-disk withdrawal contract as
        # existing range captures. The accepted attempt remains scheduler history.
        self.s.close()
        self.s = PartitionStore(self.path)
        archive = self.s.db.execute("SELECT receipt,reason FROM joint_row_withdrawals").fetchone()
        self.assertEqual(old_result["artifact_digest"], json.loads(archive["receipt"])["artifact_digest"])
        self.assertEqual("corrected upstream input", archive["reason"])
        with self.assertRaisesRegex(ValueError, "superseded"):
            self.s.accept(old_result)
        new, = self.s.reserve()
        self.assertEqual(old["partition_id"], new["partition_id"])
        self.s.ack(new["attempt_id"], "recapture")
        with self.assertRaisesRegex(ValueError, "withdrawn"):
            self.s.accept(result(new))
        self.assertEqual("accepted", self.s.accept(result(new, b"replacement")))

    def test_real_process_death_rolls_back_uncommitted_state(self):
        self.plan([region(),region(4,8)])
        a,b=self.s.reserve()
        self.s.ack(a["attempt_id"],"durable")
        self.s.fail(b["attempt_id"],"split",retry=False)
        # Kill a separate process after its writes, before COMMIT. The OS closes
        # its DB handles, so recovery exercises actual SQLite crash semantics.
        for method,args in (("accept",(result(a),)), ("fail",(a["attempt_id"],"hold")),
                            ("split",(b["partition_id"],[(4,5),(5,8)]))):
            self.s.close()
            pid=os.fork()
            if pid==0:
                try:
                    child=PartitionStore(self.path)
                    with child.transaction():
                        getattr(child,method)(*args)
                        os.kill(os.getpid(), signal.SIGKILL)
                finally:
                    os._exit(99)
            _,status=os.waitpid(pid,0)
            self.s=PartitionStore(self.path)
            self.assertEqual(signal.SIGKILL,os.WTERMSIG(status))
            self.assertEqual({"active":1,"failed":1},self.s.summary()["partitions"])
            self.assertEqual(0,self.s.db.execute("select count(*) from accepted").fetchone()[0])

    def test_truncated_db_and_wrong_schema(self):
        bad=self.path.parent/"bad.db"
        bad.write_bytes(b"x"*4096)
        with self.assertRaises(sqlite3.DatabaseError):
            PartitionStore(bad)
        absent=self.path.parent/"absent"
        with self.assertRaises(sqlite3.OperationalError):
            PartitionStore(absent)
        with sqlite3.connect(self.path.parent/"other.db") as other:
            other.execute("pragma user_version=42")
        with self.assertRaisesRegex(ValueError,"Unknown"):
            PartitionStore(self.path.parent/"other.db")

if __name__=="__main__":
    unittest.main()
