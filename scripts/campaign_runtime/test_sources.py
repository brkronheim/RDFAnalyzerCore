import json
import tempfile
import unittest
from pathlib import Path

from sources import capture, git, restore
from verify import tree_identity


class SourceTests(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.work = Path(work.name)
        self.store = self.work / "archive"
        self.repo = self.work / "original"
        self.store.mkdir()
        self.repo.mkdir()
        git(self.repo, "init", "--quiet")
        (self.repo / "header.h").write_text("original\n")
        git(self.repo, "add", "header.h")
        git(self.repo, "-c", "user.name=fixture", "-c", "user.email=test@example.org",
            "commit", "--quiet", "-m", "source")

    def seal(self, **kwargs):
        rows = []
        capture(self.store, self.repo, "src", rows, **kwargs)
        self.manifest = {"schema": "rdf-git-source-snapshots-v1", "repositories": rows}
        self.publish()
        return rows[0]

    def publish(self):
        (self.store / "sources.json").write_text(json.dumps(self.manifest))

    def test_patch_and_revision(self):
        (self.repo / "header.h").write_text("required patch\n")
        with self.assertRaisesRegex(ValueError, "explicit"):
            self.seal()
        row = self.seal(allow_patch=True)
        restore(self.store, self.work / "clean")
        dst = self.work / "clean/src"
        self.assertEqual((dst / "header.h").read_text(), "required patch\n")
        self.assertEqual(git(dst, "rev-parse", "HEAD").decode().strip(), row["commit"])
        self.assertEqual(git(dst, "write-tree").decode().strip(), row["materialized_tree"])
        (self.store / row["patch"]["file"]).unlink()
        with self.assertRaisesRegex(ValueError, "Missing source artifact"):
            restore(self.store, self.work / "missing")

    def test_wrong_revision(self):
        row = self.seal()
        row["commit"] = row["tree"]
        self.publish()
        with self.assertRaisesRegex(ValueError, "revision/tree mismatch"):
            restore(self.store, self.work / "wrong")

    def test_changed_pack(self):
        row = self.seal()
        (self.store / row["pack"]).write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "wrong source pack digest"):
            restore(self.store, self.work / "wrong")

    def test_external_directory_byte_and_link_identity(self):
        data = self.work / "pkg"
        data.mkdir()
        (data / "a").write_bytes(b"same length")
        (data / "alias").symlink_to("a")
        first = tree_identity(data)
        (data / "a").write_bytes(b"wrong bytes")
        self.assertNotEqual(tree_identity(data), first)
        (data / "a").write_bytes(b"same length")
        (data / "alias").unlink()
        (data / "alias").symlink_to("other")
        self.assertNotEqual(tree_identity(data), first)


if __name__ == "__main__":
    unittest.main()
