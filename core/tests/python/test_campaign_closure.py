import json
from pathlib import Path
import tempfile
import unittest

import campaign_closure as cc
from run_bundle import content_digest

class CampaignClosure(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.tree = self.root / "tree"
        self.tree.mkdir()
        self.description = dict(name="DY", boundary="two disjoint ranges of one identified file",
            evidence={s: [s] for s in cc.SECTIONS}, external_requirements=[], restore_driver="driver.py")
        for name in cc.SECTIONS:
            (self.tree / name).write_text(name)
        (self.tree / "driver.py").write_text("raise SystemExit(0)")
        self.bundle = self.root / "release"

    def seal(self):
        return cc.seal(self.tree, self.description, self.bundle)

    def test_relocation_dedup_mode_and_release_identity(self):
        (self.tree / "also-sources").write_text("sources")
        (self.tree / "also-sources").chmod(0o755)
        d = self.seal()
        self.assertEqual(d["files"]["sources"]["sha256"], d["files"]["also-sources"]["sha256"])
        moved = self.bundle.rename(self.root / "moved")
        clone = self.root / "fresh"
        cc.restore(moved, clone, expected=d["campaign_id"], run=self.root/"run")
        self.assertTrue((clone/"also-sources").stat().st_mode & 0o111)
        (clone/"also-sources").write_text("changed restored copy")
        cc.verify(moved)
        with self.assertRaisesRegex(ValueError, "expected campaign ID"):
            cc.verify(moved, "0"*64)

    def test_required_resource_missing_or_corrupt(self):
        d = self.seal()
        for role in ("dataset", "physics_resources", "sources"):
            path = cc._object(self.bundle, d["files"][role]["sha256"])
            data = path.read_bytes()
            path.write_bytes(b"wrong role or version")
            with self.assertRaisesRegex(ValueError, "Changed archived member "+role):
                cc.verify(self.bundle)
            path.unlink()
            with self.assertRaisesRegex(ValueError, "Missing archived member "+role):
                cc.verify(self.bundle)
            path.write_bytes(data)

    def test_missing_evidence_and_path_escape(self):
        self.description["evidence"]["coverage"] = ["absent"]
        with self.assertRaisesRegex(ValueError, "Missing coverage"):
            self.seal()
        self.assertFalse(self.bundle.exists())
        self.description["evidence"]["coverage"] = ["../file"]
        with self.assertRaisesRegex(ValueError, "Invalid campaign member"):
            self.seal()

    def test_no_unresolved_execution(self):
        self.description["external_requirements"] = [
            dict(name="input", evidence="dataset", **{"class":"unresolved"})]
        self.seal()
        with self.assertRaisesRegex(ValueError, "unresolved"):
            cc.restore(self.bundle, self.root/"fresh", run=self.root/"run")

    def test_manifest_changes_or_dangling_links(self):
        d = self.seal()
        d["release"]["boundary"] = "all CMS data"
        (self.bundle / "manifest.json").write_text(json.dumps(d))
        with self.assertRaisesRegex(ValueError, "campaign_id"):
            cc.verify(self.bundle)
        d["campaign_id"] = content_digest({k:v for k,v in d.items() if k!="campaign_id"})
        (self.bundle / "manifest.json").write_text(json.dumps(d))
        obj = cc._object(self.bundle, d["files"]["dataset"]["sha256"])
        obj.unlink()
        obj.symlink_to(self.tree/"dataset")
        with self.assertRaisesRegex(ValueError, "Missing archived member dataset"):
            cc.verify(self.bundle)
