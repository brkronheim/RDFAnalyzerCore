import importlib.util
import json
import tempfile
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from rdfproduction.condor_window import QualificationDispatcher, configuration_digest
from rdfproduction.partition_store import PartitionStore


class CondorWindow(TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = PartitionStore.create(self.root/"db", "test", window=1, batch=1,max_attempts=2)
        self.addCleanup(self.store.close)
        self.store.plan([dict(sample="s",file_id="f",start=i,stop=i+1) for i in range(2)])
        self.store.seal_plan()
        self.cfg = dict(instance="cohort",owner="user",pool="cm",schedd="submit",created=100000)
        self.store.db.execute("INSERT INTO meta VALUES(?,?)",("condor_qualification",configuration_digest(self.cfg)))
        self.dispatch=QualificationDispatcher(self.root,self.cfg,self.store)

    def test_ambiguous_submission_retains_slot_across_restart_and_history_outage(self):
        with patch("rdfproduction.condor_window.command",return_value="123.0"):
            with self.assertRaises(InterruptedError):
                self.dispatch.tick(interrupt=True)
        r,=self.store.active()
        with patch("rdfproduction.condor_window.command",side_effect=RuntimeError("schedd offline")):
            with self.assertRaises(RuntimeError):
                self.dispatch.tick()
        with patch("rdfproduction.condor_window.command",return_value="[]"):
            self.dispatch.tick()
            self.store.db.execute("UPDATE condor_missing SET since=0")
            self.dispatch.tick()
        self.assertEqual(self.store.active()[0]["attempt_id"],r["attempt_id"])
        self.assertEqual(self.store.reserve(),[])
        ad=dict(RDFScaleRun="cohort",RDFAttempt=r["attempt_id"],RDFPartition=r["partition_id"],
                Owner="user",ClusterId=123,ProcId=0,GlobalJobId="submit#123.0#17",JobStatus=2)
        with patch("rdfproduction.condor_window.command",return_value=json.dumps([ad])):
            self.dispatch.tick()
        self.assertEqual(self.store.active()[0]["scheduler_id"],"123.0")

    def test_abort_request_persists_during_locked_submit(self):
        with self.dispatch.locked():
            self.assertIn("ABORT_PENDING",self.dispatch.stop(abort=True))
        self.assertTrue(self.store.summary()["paused"])
        calls=[]
        def cmd(argv,**kwargs):
            calls.append(argv)
            return "124" if argv[0]=="condor_q" else ""
        with patch("rdfproduction.condor_window.command",cmd):
            self.dispatch.tick()
        self.assertEqual([c[0] for c in calls],["condor_q","condor_rm"])
        self.assertIn('RDFScaleRun =?= "cohort"',calls[-1][-1])
        self.assertIn('Owner =?= "user"',calls[-1][-1])
        self.assertEqual(self.store.active(),[])

    def test_foreign_or_edited_context_cannot_mutate_scheduler(self):
        for change in (dict(instance="other"),dict(pool="other"),dict(schedd="other"),dict(owner="other")):
            with self.assertRaisesRegex(ValueError,"prepared binding"):
                QualificationDispatcher(self.root,dict(self.cfg,**change),self.store)

    def test_abort_persists_across_transient_absence(self):
        a,=self.store.reserve()
        self.store.submitting(a["attempt_id"])
        with patch("rdfproduction.condor_window.command",
                   side_effect=lambda argv,**kw: "[]" if "-json" in argv else ""):
            self.assertIn("ABORT_PENDING", self.dispatch.stop(abort=True))
        ad=dict(RDFScaleRun="cohort",RDFAttempt=a["attempt_id"],RDFPartition=a["partition_id"],
                Owner="user",ClusterId=123,ProcId=0,GlobalJobId="submit#123.0#17",JobStatus=2)
        calls=[]
        def cmd(argv,**kw):
            calls.append(argv)
            return json.dumps([ad]) if "-json" in argv else "123"
        with patch("rdfproduction.condor_window.command",cmd):
            self.dispatch.tick()
        self.assertTrue(any(c[0]=="condor_rm" for c in calls))
        self.assertTrue(self.store.summary()["paused"])

    def test_effective_schedd_owner_and_closed_launch_gate(self):
        from rdfproduction.condor_window import mapped_owner
        from types import SimpleNamespace
        self.assertTrue(mapped_owner("physicist@site","physicist"))
        for identity in ("", "other@site", "physicist", "physicist@site@other"):
            self.assertFalse(mapped_owner(identity,"physicist"))
        path=Path(__file__).resolve().parents[3]/"examples/condor-scale/qualify.py"
        spec=importlib.util.spec_from_file_location("condor_fixture_cli",path)
        cli=importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cli)
        with patch.object(cli,"preflight",side_effect=AssertionError("must stop before scheduler")):
            with self.assertRaisesRegex(ValueError,"confirm-large"):
                cli.launch(self.root,{"name":"large"},SimpleNamespace(confirm_large_condor_production=False))

    def test_terminal_failure_stops_refill(self):
        a,=self.store.reserve()
        self.store.fail(a["attempt_id"],"permanent",retry=False)
        with patch("rdfproduction.condor_window.command",side_effect=AssertionError("unexpected submission")):
            self.dispatch.tick()
        self.assertTrue(self.store.summary()["paused"])
        self.assertEqual(self.store.summary()["partitions"],{"failed":1,"pending":1})
