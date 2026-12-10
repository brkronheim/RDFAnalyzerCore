"""Exercise the public skim paths across interrupted publication and retry."""
import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from output_schema import OutputManifest, SkimSchema
from rdfproduction.manifest_merge import DEFAULT_MANIFEST_GLOB, _MergeRequest


class SkimPublication(unittest.TestCase):
    def test_failure_and_retry_at_each_commit_boundary(self):
        import uproot

        for boundary in ("stage manifest", "b.root", "merge_skims.perf.json", "merged_skim_groups.json",
                         "output_manifest.yaml"):
            with self.subTest(boundary=boundary), tempfile.TemporaryDirectory() as directory:
                inputs = Path(directory, "inputs")
                task = _MergeRequest(str(inputs), directory, DEFAULT_MANIFEST_GLOB, False, "", "")
                manifest = Path(task._manifest_path("skim"))
                names = ("a.root", "b.root")
                for name in names:
                    (inputs / name).mkdir(parents=True)
                    OutputManifest(skim=SkimSchema(output_file=name, tree_name="Events")).save_yaml(
                        str(inputs / name / "output_manifest.yaml"))

                def write_inputs(generation):
                    for name in names:
                        with uproot.recreate(inputs / name / name) as root:
                            root.mktree("Events", {"generation": "int32"})
                            root["Events"].extend({"generation": [generation]})

                def generations():
                    result = []
                    for name in names:
                        with uproot.open(manifest.parent / name,
                                         handler=uproot.source.file.MemmapSource) as root:
                            result.extend(root["Events"]["generation"].array(library="np"))
                    return result

                replace = os.replace

                def inject(source, destination):
                    if Path(destination).parent == manifest.parent:
                        self.assertFalse(task._skim_merge_complete(str(manifest)))
                        if Path(destination).name == boundary:
                            raise OSError("injected publication failure")
                    return replace(source, destination)

                def copy_group(destination, sources):
                    shutil.copyfile(sources[0], destination)

                with patch("rdfproduction.manifest_merge._run_hadd", side_effect=copy_group):
                    write_inputs(1)
                    task.merge_skims()
                    self.assertTrue(task._skim_merge_complete(str(manifest)))
                    write_inputs(2)
                    if boundary == "stage manifest":
                        with patch.object(OutputManifest, "save_yaml", side_effect=OSError("stage")):
                            with self.assertRaisesRegex(OSError, "stage"):
                                task.merge_skims()
                        self.assertTrue(task._skim_merge_complete(str(manifest)))
                        self.assertEqual(generations(), [1, 1])
                    else:
                        with patch("rdfproduction.manifest_merge.os.replace", side_effect=inject):
                            with self.assertRaisesRegex(OSError, "injected publication"):
                                task.merge_skims()
                        self.assertFalse(manifest.exists())
                        self.assertFalse(task._skim_merge_complete(str(manifest)))
                        expected = [2, 1] if boundary == "b.root" else [2, 2]
                        self.assertEqual(generations(), expected)
                    task.merge_skims()
                    self.assertTrue(task._skim_merge_complete(str(manifest)))
                    self.assertEqual(generations(), [2, 2])
                    index = manifest.with_name("merged_skim_groups.json")
                    self.assertEqual(json.loads(index.read_text()),
                                     {name: str(manifest.parent / name) for name in names})
