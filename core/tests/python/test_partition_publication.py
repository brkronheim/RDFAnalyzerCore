"""Scientific checks on the portable interval index and signed-moment reducer."""
import hashlib
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from rdfproduction.partition_artifact import artifact_bytes
from rdfproduction.partition_publication import coverage_summary, publish_index, verify_publication
from rdfproduction.partition_store import PartitionStore, attempt_id


class PublicationTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = PartitionStore.create(self.root/"state", "execution-hash")
        self.addCleanup(self.store.close)
        self.store.plan(dict(sample="signed", file_id="sample-file-Events", start=i, stop=i+2)
                        for i in range(0,14,2))
        self.store.seal_plan()
        self.payloads = {}

    def finish(self, split=True, missing=False):
        while True:
            batch = self.store.reserve()
            if not batch:
                break
            for p in batch:
                aid = p["attempt_id"]
                self.store.submitting(aid)
                self.store.ack(aid, aid)
                if split and p["start"]==0 and p["stop"]==2:
                    self.store.fail(aid,"straggler",retry=False)
                    self.store.split(p["partition_id"],[(0,1),(1,2)])
                    continue
                if missing and p["start"]==2:
                    self.store.fail(aid,"lost",retry=False)
                    continue
                w = sum((-1.)**i for i in range(p["start"],p["stop"]))
                n = p["stop"]-p["start"]
                raw = artifact_bytes(*(p[k] for k in ("partition_id","sample","file_id","start","stop")),n,w,float(n),attempt_id=aid)
                digest = hashlib.sha256(raw).hexdigest()
                self.payloads[digest] = raw
                self.store.accept(dict(p,artifact_digest=digest,artifact_uri=digest,events=n,sumw=w,sumw2=float(n)))

    def publish(self, dest="release", **kwargs):
        return publish_index(self.store,self.root/dest,lambda row:self.payloads[row["artifact_digest"]],
                             fan_in=2,**kwargs)

    def test_index_reduce_restart_and_relocate(self):
        self.finish()
        def fail(point):
            if point == self.crash:
                raise RuntimeError(point)
        for self.crash in ("index_generation","reduction_planning"):
            with self.assertRaisesRegex(RuntimeError,self.crash):
                self.publish(crash=fail)
            self.assertFalse((self.root/"release/manifest.json").exists())
        report = self.publish()
        result = report["reduction"]
        self.assertEqual((result["events"],result["sumw"],result["sumw2"],result["levels"]), (14,0,14,3))
        self.assertEqual(report["coverage"]["split"],1)
        (self.root/"release").rename(self.root/"moved")
        self.assertEqual(verify_publication(self.root/"moved",report["index_id"]),report)

    def test_resume_reuses_only_verified_snapshot_and_intermediate_levels(self):
        self.finish()
        calls = []
        def stop_after_level(point):
            if point == "reduction_planning":
                calls.append(point)
                if len(calls)==2:
                    raise RuntimeError("interrupted after first committed level")
        with self.assertRaises(RuntimeError):
            self.publish(crash=stop_after_level)
        db = sqlite3.connect(self.root/"release/index.sqlite")
        try:
            self.assertEqual(db.execute("SELECT level FROM levels").fetchall(), [(0,)])
            db.execute("UPDATE nodes SET events=999 WHERE level=0 AND ordinal=0")
            db.commit()
        finally:
            db.close()
        with self.assertRaisesRegex(ValueError,"reduction node"):
            self.publish()
        self.assertFalse((self.root/"release/manifest.json").exists())

    def test_resume_binds_to_source_receipt_and_preserves_archived_bytes(self):
        self.finish()
        report = self.publish()
        self.payloads.clear()
        self.assertEqual(self.publish(), report)
        self.store.db.execute("UPDATE attempts SET reason='different failure' WHERE status='failed'")
        with self.assertRaisesRegex(ValueError,"source"):
            self.publish()

    def test_approval_binds_exact_omission(self):
        self.finish(missing=True)
        with self.assertRaisesRegex(ValueError,"approval"):
            self.publish()
        with self.assertRaisesRegex(ValueError,"approval"):
            self.publish(approval={"missing_id":"a"*64,"reason":"incorrect"})
        cov = coverage_summary(self.store)
        approved = self.publish(approval={"missing_id":cov["missing_id"], "reason":"deliberate fixture omission"})
        self.assertEqual(approved["status"],"partial-approved")
        self.assertEqual(approved["coverage"]["failed"],1)
        self.assertEqual(approved["reduction"]["events"],12)

    def test_corrupt_worker_or_intermediate_rejected(self):
        self.finish()
        key = next(iter(self.payloads))
        data = self.payloads[key]
        self.payloads[key] = data+b" "
        with self.assertRaisesRegex(ValueError,"product bytes"):
            self.publish()
        self.payloads[key] = data
        self.publish()
        db = sqlite3.connect(self.root/"release/index.sqlite")
        try:
            db.execute("UPDATE nodes SET sumw=123 WHERE level=0 AND ordinal=0")
            db.commit()
        finally:
            db.close()
        with self.assertRaisesRegex(ValueError,"reduction node"):
            verify_publication(self.root/"release")

    def test_gap_hidden_by_terminal_status_rejected(self):
        self.finish()
        with self.store.transaction():
            self.store.db.execute("DELETE FROM accepted WHERE partition_id IN (SELECT partition_id FROM partitions WHERE stop=1)")
            self.store.db.execute("DELETE FROM attempts WHERE partition_id IN (SELECT partition_id FROM partitions WHERE stop=1)")
            self.store.db.execute("DELETE FROM partitions WHERE stop=1")
        with self.assertRaisesRegex(ValueError,"child coverage"):
            self.publish()

    def test_artifact_event_count_cannot_exceed_sealed_input_width(self):
        with self.assertRaisesRegex(ValueError,"worker count"):
            artifact_bytes("p","sample","file",0,1,10,0.,0.,attempt_id="a")
        self.finish()
        self.store.db.execute("UPDATE accepted SET events=10")
        with self.assertRaisesRegex(ValueError,"worker count"):
            self.publish()

    def test_relabelled_retried_artifact_cannot_win(self):
        self.finish()
        row = self.store.db.execute("SELECT * FROM accepted LIMIT 1").fetchone()
        payload = json.loads(self.payloads[row["artifact_digest"]])
        payload["attempt_id"] = "wrong physical attempt"
        data = json.dumps(payload,sort_keys=True,separators=(",", ":")).encode()
        digest = hashlib.sha256(data).hexdigest()
        self.payloads[digest] = data
        self.store.db.execute("UPDATE accepted SET artifact_digest=? WHERE partition_id=?",
                              (digest,row["partition_id"]))
        with self.assertRaisesRegex(ValueError,"product bytes"):
            self.publish()

    def test_old_winner_cannot_supersede_a_later_attempt(self):
        self.finish()
        pid = self.store.db.execute("SELECT partition_id FROM accepted LIMIT 1").fetchone()[0]
        self.store.db.execute("UPDATE partitions SET attempts=2 WHERE partition_id=?",(pid,))
        self.store.db.execute("""INSERT INTO attempts(attempt_id,partition_id,number,status,reason)
                                 VALUES (?,?,2,'failed','receipt failed')""",(attempt_id(pid,2),pid))
        with self.assertRaisesRegex(ValueError,"attempt count"):
            self.publish()

    def test_false_complete_summary_rejected_even_if_rehashed(self):
        self.finish(missing=True)
        cov = coverage_summary(self.store)
        report = self.publish(approval={"missing_id":cov["missing_id"],"reason":"omit known interval"})
        report["status"] = "complete"
        del report["index_id"]
        report["index_id"] = hashlib.sha256(json.dumps(report,sort_keys=True,
                                              separators=(",", ":")).encode()).hexdigest()
        (self.root/"release/manifest.json").write_text(json.dumps(report))
        with self.assertRaisesRegex(ValueError,"Coverage summary differs"):
            verify_publication(self.root/"release")

    def test_winning_attempt_cannot_appear_as_late(self):
        self.finish()
        self.store.db.execute("""INSERT INTO late_outputs
            SELECT attempt_id,artifact_digest,artifact_uri,events,sumw,sumw2 FROM accepted LIMIT 1""")
        with self.assertRaisesRegex(ValueError,"late attempt evidence"):
            self.publish()

    def test_pending_is_distinct_from_approved_missing(self):
        with self.assertRaisesRegex(ValueError,"Unresolved"):
            self.publish(approval={"missing_id":coverage_summary(self.store)["missing_id"],"reason":"premature"})


if __name__=="__main__":
    unittest.main()
