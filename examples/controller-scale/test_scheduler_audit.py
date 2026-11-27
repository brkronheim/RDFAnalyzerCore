"""Exercise independent scheduler evidence under identity-preserving row-count changes."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import exercise
from scheduler_audit import audit


class SchedulerAuditTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        base = Path(tmp.name)
        exercise.prepare(base, 32)
        with patch.object(exercise, "crash"):
            exercise.dispatch(base, 32)
        cls.store = exercise.PartitionStore(base / "controller.db")
        cls.addClassCleanup(cls.store.close)
        cls.scheduler = exercise.Scheduler(base, 32)
        cls.addClassCleanup(cls.scheduler.db.close)

    def setUp(self):
        self.db = self.scheduler.db
        self.db.execute("SAVEPOINT fixture_change")
        self.addCleanup(self.db.execute, "RELEASE fixture_change")
        self.addCleanup(self.db.execute, "ROLLBACK TO fixture_change")

    def test_full_terminal_history(self):
        expected = self.db.execute("SELECT count(*) FROM jobs").fetchone()[0]
        self.assertEqual(audit(self.store, self.scheduler), expected)

    def test_orphan_replacing_missing_failed_attempt(self):
        self.db.execute("UPDATE jobs SET id='foreign' WHERE id=(SELECT id FROM jobs WHERE result='held' LIMIT 1)")
        with self.assertRaisesRegex(ValueError, "membership"):
            audit(self.store, self.scheduler)

    def test_submitted_descriptor_from_another_range(self):
        job = self.db.execute("SELECT id,descriptor FROM jobs WHERE result='held' LIMIT 1").fetchone()
        descriptor = json.loads(job["descriptor"])
        descriptor["stop"] += 1
        self.db.execute("UPDATE jobs SET descriptor=? WHERE id=?", (json.dumps(descriptor), job["id"]))
        with self.assertRaisesRegex(ValueError, "descriptor"):
            audit(self.store, self.scheduler)

    def test_scheduler_id_binding(self):
        self.db.execute("UPDATE jobs SET rowid=rowid+1000 WHERE result='oversize'")
        with self.assertRaisesRegex(ValueError, "binding"):
            audit(self.store, self.scheduler)

    def test_nonterminal_and_wrong_terminal_worker_phase(self):
        for phase in (None, "oversize"):
            with self.subTest(phase=phase):
                self.db.execute("SAVEPOINT worker_phase")
                self.db.execute("UPDATE jobs SET result=? WHERE result='held'", (phase,))
                with self.assertRaises(ValueError):
                    audit(self.store, self.scheduler)
                self.db.execute("ROLLBACK TO worker_phase")
                self.db.execute("RELEASE worker_phase")

    def test_missing_artifact_with_physical_delivery(self):
        self.db.execute("UPDATE jobs SET body=X'00' WHERE result='missing'")
        with self.assertRaisesRegex(ValueError, "Missing terminal artifact"):
            audit(self.store, self.scheduler)


if __name__ == "__main__":
    unittest.main()
