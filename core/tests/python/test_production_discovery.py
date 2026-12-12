"""Behavior of scheduler-neutral input inventory materialization."""

import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from rdfproduction.discovery import discover_inputs


class TestProductionDiscovery(unittest.TestCase):
    def setUp(self):
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.manifest = self.root / "datasets.yaml"

    def test_named_inventory_reuses_other_filename_and_preserves_other_datasets(self):
        self.manifest.write_text("datasets:\n  - name: selected\n")
        directory = self.root / "rucioFileList_prior"
        directory.mkdir()
        saved = directory / "arbitrary.json"
        saved.write_text('{"sample":"selected","files":["root://eos//selected.root"]}')
        extra = directory / "extra.json"
        extra.write_text('{"sample":"extra","files":["root://eos//extra.root"]}')
        with patch("rdfproduction.discovery.load_extension_service") as load:
            result = discover_inputs(self.root, "current", "rucio", self.manifest, file_source_name="prior")
            self.assertEqual(result, directory)
            with self.assertRaisesRegex(ValueError, "named discovery.*missing dataset"):
                discover_inputs(self.root, "current", "rucio", self.manifest, file_source_name="absent")
            load.assert_not_called()
        self.assertEqual({path.name for path in directory.iterdir()}, {"arbitrary.json", "extra.json"})

    def test_explicit_files_require_no_catalogue_provider(self):
        self.manifest.write_text("datasets:\n  - name: local\n    files: [/tmp/local.root]\n")
        with patch("rdfproduction.discovery.load_extension_service") as load:
            directory = discover_inputs(self.root, "test", "rucio", self.manifest)
            load.assert_not_called()
        self.assertEqual(json.loads((directory / "local.json").read_text()),
                         {"sample": "local", "files": ["/tmp/local.root"]})

    def test_rucio_queries_use_provider_and_preserve_groups_and_redirectors(self):
        self.manifest.write_text(
            "blacklist: [second-site]\n"
            "datasets:\n"
            "  - name: sample\n"
            "    das: /A/first/NANOAOD,/A/second/NANOAOD\n"
        )
        calls = {}
        url = "root://xrootd.example//store/"
        client = object()

        def query(path, size, *, blacklist, client, max_files_per_group):
            calls[path] = (size, blacklist, client, max_files_per_group)
            groups = {0: url + "shared.root"}
            if path == "/A/second/NANOAOD":
                groups[1] = url + "other.root"
            return {"groups": groups,
                    "site_redirectors": {"/store/shared.root": ["root://preferred/"]}}

        provider = SimpleNamespace(get_rucio_client=lambda: client, query_rucio=query)
        with patch("rdfproduction.discovery.load_extension_service", return_value=provider) as load:
            directory = discover_inputs(self.root, "test", "rucio", self.manifest, files_per_job=2,
                                        rucio_group_size_gb=1.5)
            load.assert_called_once_with("rucio_discovery")
        self.assertEqual(list(calls.values()), [
            (1.5, ["second-site"], client, 2),
        ] * 2)
        self.assertEqual(json.loads((directory / "sample.json").read_text()), {
            "sample": "sample", "files": [url + "shared.root", url + "other.root"],
            "groups": [url + "shared.root", url + "other.root"],
            "site_redirectors": {"/store/shared.root": ["root://preferred/"]},
        })

    def test_catalogue_query_requires_registered_service(self):
        self.manifest.write_text("datasets:\n  - name: sample\n    das: /A/sample/NANOAOD\n")
        with patch("rdfproduction.discovery.load_extension_service", return_value=None):
            with self.assertRaisesRegex(ImportError, "matching CMS extension"):
                discover_inputs(self.root, "test", "rucio", self.manifest)

    def test_rucio_failure_leaves_no_partial_inventory(self):
        self.manifest.write_text("datasets:\n  - name: sample\n    das: /A/ok/NANOAOD,/A/fail/NANOAOD\n")

        def query(path, size, **options):
            if path == "/A/fail/NANOAOD":
                raise RuntimeError("catalogue unavailable")
            return {"groups": {0: "root://example//store/ok.root"}, "site_redirectors": {}}

        provider = SimpleNamespace(get_rucio_client=object, query_rucio=query)
        with patch("rdfproduction.discovery.load_extension_service", return_value=provider):
            with self.assertRaisesRegex(RuntimeError, "catalogue unavailable"):
                discover_inputs(self.root, "test", "rucio", self.manifest)
        self.assertFalse((self.root / "rucioFileList_test" / "sample.json").exists())

    def test_xrdfs_fails_without_publishing_incomplete_tree(self):
        self.manifest.write_text("datasets:\n  - name: sample\n    xrdfs_path: /dataset\n")
        calls = []

        def list_dir(command, **options):
            directory = command[-1]
            calls.append(directory)
            if directory == "/dataset/child":
                raise subprocess.CalledProcessError(9, command, stderr="permission denied")
            return SimpleNamespace(stdout="- /dataset/parent.root\nd /dataset/child\n")

        with patch("rdfproduction.discovery.subprocess.run", side_effect=list_dir):
            with self.assertRaisesRegex(RuntimeError, "/dataset/child.*permission denied"):
                discover_inputs(self.root, "test", "xrdfs", self.manifest,
                                xrdfs_server="root://redirector.example/")
        self.assertEqual(calls, ["/dataset", "/dataset/child"])
        self.assertFalse((self.root / "xrdfsFileList_test" / "sample.json").exists())

    def test_named_mixed_inventory_reuses_matching_inputs_only(self):
        self.manifest.write_text("datasets:\n  - name: private\n    xrdfs_path: /private\n")
        server = "root://private.example"
        with patch("rdfproduction.discovery.xrdfs_list_files",
                   return_value=[server + "//private/one.root"]) as xrdfs, \
             patch("rdfproduction.discovery.load_extension_service") as load:
            prior = discover_inputs(self.root, "prior", "mixed", self.manifest, xrdfs_server=server)
            self.assertEqual(
                discover_inputs(self.root, "fresh", "mixed", self.manifest, xrdfs_server=server,
                                file_source_name="prior"), prior
            )
            with self.assertRaisesRegex(ValueError, "mixed inventory for private differs"):
                discover_inputs(self.root, "fresh", "mixed", self.manifest,
                                xrdfs_server="root://different.example", file_source_name="prior")
            load.assert_not_called()
            xrdfs.assert_called_once()

    def test_mixed_discovery_stops_before_publishing_on_backend_failure(self):
        self.manifest.write_text(
            "datasets:\n  - name: local\n    files: [/tmp/known.root]\n"
            "  - name: private\n    xrdfs_path: /private\n    xrdfs_server: root://private.example\n"
        )
        with patch("rdfproduction.discovery.xrdfs_list_files", return_value=[]):
            with self.assertRaisesRegex(ValueError, r"returned no files for: private \(xrdfs\)"):
                discover_inputs(self.root, "test", "mixed", self.manifest)
        self.assertFalse((self.root / "mixedFileList_test").exists())

    def test_opendata_uses_record_ids_and_filters_shared_records_by_sample_key(self):
        self.manifest.write_text(
            "datasets:\n"
            "  - name: first\n"
            "    das: '42'\n"
            "  - name: second\n"
            "    das: '42'\n"
            "    opendata_key: alias\n"
            "  - name: independent\n"
            "    das: '43'\n"
        )
        records = {
            "42": [{"files": [{"key": "first_file_index", "uri": "/eos/first.root"},
                               {"key": "alias_file_index", "uri": "/eos/second.root"}]}],
            "43": [{"files": [{"key": "other_file_index", "uri": "/eos/other.root"}]}],
        }
        with patch("opendata_discovery.load_file_indices", side_effect=records.__getitem__) as load:
            directory = discover_inputs(self.root, "test", "opendata", self.manifest)
            self.assertEqual(load.call_count, 2)
        for sample, filename in {"first": "first", "second": "second", "independent": "other"}.items():
            payload = json.loads((directory / f"{sample}.json").read_text())
            self.assertEqual(payload["files"], [f"root://eospublic.cern.ch//eos/{filename}.root"])


if __name__ == "__main__":
    unittest.main()
