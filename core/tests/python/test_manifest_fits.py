"""Manifest fit input, shape coverage, normalization and RooFit contracts."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import yaml

from statistical_inference import manifest_fits


class TestFindCombine(unittest.TestCase):
    """Unit tests for the _find_combine helper."""

    def test_explicit_path_ok(self):
        """_find_combine returns the explicit path when it is executable."""
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            tmp_path = tmp.name
        os.chmod(tmp_path, 0o755)
        try:
            result = manifest_fits._find_combine(tmp_path)
            self.assertEqual(result, tmp_path)
        finally:
            os.unlink(tmp_path)

    def test_relative_executable_survives_fit_working_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            binary = Path(directory) / "combine"
            binary.write_text("#!/bin/sh\nexit 0\n")
            binary.chmod(0o755)
            resolved = manifest_fits._find_combine(os.path.relpath(binary))
            result_directory = Path(directory) / "fit"
            result_directory.mkdir()
            subprocess.run([resolved], cwd=result_directory, check=True)

    def test_explicit_path_missing_raises(self):
        """_find_combine raises RuntimeError for a non-existent path."""
        with self.assertRaises(RuntimeError):
            manifest_fits._find_combine("/nonexistent/path/to/combine")

    def test_system_path_found(self):
        """_find_combine finds `combine` via system PATH when a mock is available."""
        with tempfile.TemporaryDirectory() as tmpdir:
            fake_combine = os.path.join(tmpdir, "combine")
            Path(fake_combine).write_text("#!/bin/sh\n")
            os.chmod(fake_combine, 0o755)
            with patch.object(manifest_fits, "_COMBINE_SEARCH_PATHS", ["combine"]), patch.dict(os.environ, PATH=tmpdir):
                self.assertEqual(manifest_fits._find_combine(""), fake_combine)

    def test_not_found_raises(self):
        """_find_combine raises RuntimeError when combine cannot be located."""
        with tempfile.TemporaryDirectory() as tmpdir:
            # Use an empty directory so shutil.which finds nothing
            with patch.object(manifest_fits, "_COMBINE_SEARCH_PATHS", ["combine"]), patch.dict(os.environ, PATH=tmpdir):
                with self.assertRaisesRegex(RuntimeError, "Combine binary not found"):
                    manifest_fits._find_combine("")


class TestDeriveAvailableVariations(unittest.TestCase):
    """Tests for _derive_available_variations helper."""

    def test_empty_manifest_returns_empty(self):
        from output_schema import OutputManifest
        m = OutputManifest()
        result = manifest_fits._derive_available_variations(m)
        self.assertEqual(result, {})

    def test_no_histograms_returns_empty(self):
        from output_schema import OutputManifest
        m = OutputManifest()
        m.histograms = None
        result = manifest_fits._derive_available_variations(m)
        self.assertEqual(result, {})

    def test_extracts_up_down_pairs(self):
        from output_schema import OutputManifest, HistogramSchema
        import dataclasses
        m = OutputManifest()
        hs = HistogramSchema(
            output_file="merged.root",
            histogram_names=["h_nominal", "h_jesUp", "h_jesDown", "h_btagUp", "h_btagDown"],
        )
        m.histograms = hs
        result = manifest_fits._derive_available_variations(m)
        self.assertIn("h_jes", result)
        self.assertIn("h_btag", result)
        self.assertIn("h_jesUp", result["h_jes"])
        self.assertIn("h_jesDown", result["h_jes"])

    def test_sparse_histogram_schema_uses_systematic_axis_labels(self):
        from output_schema import OutputManifest, HistogramSchema
        manifest = OutputManifest()
        manifest.histograms = HistogramSchema(
            output_file="merged.root",
            histogram_names=["nd_histograms_v1/pt__nominal"],
            axis_labels={"systematic": ["Nominal", "jesUp", "jesDown"]},
        )

        result = manifest_fits._derive_available_variations(manifest)
        self.assertEqual(result, {"jes": ["jesUp", "jesDown"]})

    def test_case_insensitive_suffix_detection(self):
        from output_schema import OutputManifest, HistogramSchema
        m = OutputManifest()
        m.histograms = HistogramSchema(
            output_file="merged.root",
            histogram_names=["myvar_UP", "myvar_DOWN"],
        )
        result = manifest_fits._derive_available_variations(m)
        # The base should be detected for both up and down
        self.assertTrue(len(result) >= 1)

    def test_nominal_histograms_not_included(self):
        """Histograms without Up/Down suffixes are not included."""
        from output_schema import OutputManifest, HistogramSchema
        m = OutputManifest()
        m.histograms = HistogramSchema(
            output_file="merged.root",
            histogram_names=["h_pt", "h_eta", "h_mass"],
        )
        result = manifest_fits._derive_available_variations(m)
        self.assertEqual(result, {})


class TestLoadManifest(unittest.TestCase):
    """Tests for _load_manifest helper."""

    def test_missing_file_raises(self):
        with self.assertRaises(RuntimeError) as ctx:
            manifest_fits._load_manifest("/nonexistent/manifest.yaml")
        self.assertIn("not found", str(ctx.exception).lower())

    def test_loads_valid_manifest(self):
        import yaml
        with tempfile.TemporaryDirectory() as tmpdir:
            mpath = os.path.join(tmpdir, "output_manifest.yaml")
            manifest_data = {
                "manifest_version": 1,
                "skim": None,
                "histograms": {"output_file": "merged.root"},
                "metadata": None,
                "cutflow": None,
                "law_artifacts": [],
                "framework_hash": "abc123",
                "user_repo_hash": None,
                "config_mtime": None,
                "dataset_manifest_provenance": None,
            }
            with open(mpath, "w") as fh:
                yaml.dump(manifest_data, fh)
            result = manifest_fits._load_manifest(mpath)
            self.assertEqual(result.framework_hash, "abc123")


class TestPrepareManifestDatacardConfig(unittest.TestCase):
    """Tests for manifest-aware datacard config synthesis."""

    def test_synthesizes_input_files_from_manifest(self):
        from output_schema import OutputManifest, HistogramSchema

        with tempfile.TemporaryDirectory() as tmpdir:
            hist_path = os.path.join(tmpdir, "merged.root")
            Path(hist_path).write_text("")
            config_path = os.path.join(tmpdir, "datacard.yaml")
            with open(config_path, "w") as fh:
                yaml.safe_dump(
                    {
                        "processes": {
                            "signal": {"samples": ["wh_301", "wh_302"]},
                            "background": {"samples": ["inclusive"]},
                        },
                        "control_regions": {
                            "Zll/Zee_BB": {
                                "observable": "analysis_score_stxs",
                                "processes": ["signal", "background"],
                            }
                        },
                    },
                    fh,
                )

            manifest = OutputManifest()
            manifest.histograms = HistogramSchema(output_file="merged.root")
            manifest_path = os.path.join(tmpdir, "output_manifest.yaml")
            with open(manifest_path, "w") as fh:
                yaml.safe_dump(manifest.to_dict(), fh)

            prepared = manifest_fits._prepare_manifest_datacard_config(
                config_path, manifest, manifest_path, target_region="Zll/Zee_BB"
            )
            try:
                with open(prepared, "r") as fh:
                    prepared_cfg = yaml.safe_load(fh)
                self.assertIn("input_files", prepared_cfg)
                self.assertEqual(
                    sorted(prepared_cfg["input_files"].keys()),
                    ["inclusive", "wh_301", "wh_302"],
                )
                self.assertEqual(
                    prepared_cfg["input_files"]["wh_301"]["path"],
                    hist_path,
                )
                self.assertEqual(
                    list(prepared_cfg["control_regions"].keys()),
                    ["Zll/Zee_BB"],
                )
            finally:
                os.unlink(prepared)

    def test_manifest_nuisance_groups_scope_datacard_systematics(self):
        from output_schema import (
            HistogramSchema, NuisanceGroupDefinition, OutputManifest,
        )
        from create_datacards import DatacardGenerator

        with tempfile.TemporaryDirectory() as tmpdir:
            config_path = os.path.join(tmpdir, "datacard.yaml")
            with open(config_path, "w") as fh:
                yaml.safe_dump(
                    {
                        "output_dir": os.path.join(tmpdir, "out"),
                        "input_files": {
                            "signal_sample": {"path": "unused.root"},
                            "background_sample": {"path": "unused.root"},
                        },
                        "processes": {
                            "signal": {"samples": ["signal_sample"]},
                            "background": {"samples": ["background_sample"]},
                        },
                        "systematics": {"JES": {"type": "shape"}},
                        "control_regions": {
                            "SR": {"observable": "mass", "processes": ["signal", "background"]}
                        },
                    },
                    fh,
                )
            manifest = OutputManifest(
                histograms=HistogramSchema(output_file="merged.root"),
                nuisance_groups=[
                    NuisanceGroupDefinition(
                        name="signal_jes", systematics=["JES"],
                        processes=["signal"], regions=["SR"],
                        output_usage=["datacard"],
                    )
                ],
            )
            manifest_path = os.path.join(tmpdir, "output_manifest.yaml")
            manifest.save_yaml(manifest_path)

            prepared = manifest_fits._prepare_manifest_datacard_config(
                config_path, manifest, manifest_path, target_region="SR"
            )
            try:
                generator = DatacardGenerator(prepared)
                self.assertEqual(
                    list(generator._get_systematics_for_process("signal", "SR")),
                    ["JES"],
                )
                self.assertEqual(
                    generator._get_systematics_for_process("background", "SR"),
                    {},
                )
            finally:
                os.unlink(prepared)

    def test_synthesizes_regions_from_manifest_defaults(self):
        from output_schema import OutputManifest, HistogramSchema, RegionDefinition

        with tempfile.TemporaryDirectory() as tmpdir:
            hist_path = os.path.join(tmpdir, "merged.root")
            Path(hist_path).write_text("")
            config_path = os.path.join(tmpdir, "datacard.yaml")
            with open(config_path, "w") as fh:
                yaml.safe_dump(
                    {
                        "processes": {"signal": {"samples": ["wh_301"]}},
                        "manifest_defaults": {
                            "observable": "analysis_score_stxs",
                            "processes": ["signal"],
                            "rebin": 2,
                        },
                    },
                    fh,
                )

            manifest = OutputManifest(
                histograms=HistogramSchema(output_file="merged.root"),
                regions=[RegionDefinition(name="Zll/Zee_BB")],
            )
            manifest_path = os.path.join(tmpdir, "output_manifest.yaml")
            with open(manifest_path, "w") as fh:
                yaml.safe_dump(manifest.to_dict(), fh)

            prepared = manifest_fits._prepare_manifest_datacard_config(
                config_path, manifest, manifest_path, target_region="Zll/Zee_BB"
            )
            try:
                with open(prepared, "r") as fh:
                    prepared_cfg = yaml.safe_load(fh)
                region_cfg = prepared_cfg["control_regions"]["Zll/Zee_BB"]
                self.assertEqual(region_cfg["observable"], "analysis_score_stxs")
                self.assertEqual(region_cfg["processes"], ["signal"])
                self.assertEqual(region_cfg["rebin"], 2)
            finally:
                os.unlink(prepared)

    def test_uses_manifest_sample_metadata_for_input_files(self):
        from output_schema import OutputManifest, HistogramSchema

        with tempfile.TemporaryDirectory() as tmpdir:
            hist_path = os.path.join(tmpdir, "merged.root")
            Path(hist_path).write_text("")
            config_path = os.path.join(tmpdir, "datacard.yaml")
            with open(config_path, "w") as fh:
                yaml.safe_dump({}, fh)

            manifest = OutputManifest(
                histograms=HistogramSchema(
                    output_file="merged.root",
                    sample_metadata={
                        "inclusive": {"alias_type": "histogram_category"},
                        "wh_301": {"alias_type": "histogram_category", "process": "wh"},
                    },
                )
            )
            manifest_path = os.path.join(tmpdir, "output_manifest.yaml")
            with open(manifest_path, "w") as fh:
                yaml.safe_dump(manifest.to_dict(), fh)

            prepared = manifest_fits._prepare_manifest_datacard_config(
                config_path, manifest, manifest_path
            )
            try:
                with open(prepared, "r") as fh:
                    prepared_cfg = yaml.safe_load(fh)
                self.assertEqual(
                    sorted(prepared_cfg["input_files"].keys()),
                    ["inclusive", "wh_301"],
                )
            finally:
                os.unlink(prepared)

    def test_copies_processes_and_sample_combinations_from_manifest(self):
        from output_schema import OutputManifest, HistogramSchema

        with tempfile.TemporaryDirectory() as tmpdir:
            hist_path = os.path.join(tmpdir, "merged.root")
            Path(hist_path).write_text("")
            config_path = os.path.join(tmpdir, "datacard.yaml")
            with open(config_path, "w") as fh:
                yaml.safe_dump({}, fh)

            manifest = OutputManifest(
                histograms=HistogramSchema(
                    output_file="merged.root",
                    sample_metadata={
                        "VJets_stitched": {"alias_type": "dataset", "group": "vjets"},
                        "wh_301": {"alias_type": "histogram_category", "process": "wh"},
                    },
                    sample_combinations={
                        "VJets": {"samples": ["VJets_stitched"], "method": "sum"}
                    },
                    processes={
                        "signal": {"samples": ["wh_301"], "signal": True},
                        "background": {"samples": ["VJets"]},
                    },
                )
            )
            manifest_path = os.path.join(tmpdir, "output_manifest.yaml")
            with open(manifest_path, "w") as fh:
                yaml.safe_dump(manifest.to_dict(), fh)

            prepared = manifest_fits._prepare_manifest_datacard_config(
                config_path, manifest, manifest_path
            )
            try:
                with open(prepared, "r") as fh:
                    prepared_cfg = yaml.safe_load(fh)
                self.assertEqual(
                    prepared_cfg["sample_combinations"]["VJets"]["samples"],
                    ["VJets_stitched"],
                )
                self.assertTrue(prepared_cfg["processes"]["signal"]["signal"])
                self.assertEqual(
                    prepared_cfg["processes"]["background"]["samples"],
                    ["VJets"],
                )
            finally:
                os.unlink(prepared)


class TestParseDatacardShapes(unittest.TestCase):
    """Tests for the _parse_datacard_shapes helper."""

    def test_empty_file_returns_none(self):
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
            f.write("# empty datacard\n")
            fname = f.name
        try:
            shapes_file, data_hist, bkg_hists = manifest_fits._parse_datacard_shapes(fname)
            self.assertIsNone(shapes_file)
        finally:
            os.unlink(fname)

    def test_parses_shapes_line(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            shapes_root = os.path.join(tmpdir, "shapes.root")
            Path(shapes_root).write_text("stub\n")
            dc_path = os.path.join(tmpdir, "datacard.txt")
            Path(dc_path).write_text(
                f"shapes data_obs * {shapes_root} $PROCESS\n"
                f"shapes signal * {shapes_root} $PROCESS\n"
            )
            shapes_file, data_hist, bkg_hists = manifest_fits._parse_datacard_shapes(dc_path)
            self.assertEqual(shapes_file, shapes_root)

    def test_missing_file_returns_none(self):
        shapes_file, data_hist, bkg_hists = manifest_fits._parse_datacard_shapes(
            "/nonexistent/datacard.txt"
        )
        self.assertIsNone(shapes_file)
        self.assertEqual(bkg_hists, [])

    def test_generated_wildcard_card_resolves_data_and_named_process_shapes(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            card = Path(tmpdir) / "datacard_SR.txt"
            card.write_text("shapes * SR shapes_SR.root $PROCESS $PROCESS_$SYSTEMATIC\n"
                            "process signal background\nprocess 0 1\n")
            self.assertEqual(manifest_fits._parse_datacard_shapes(str(card)),
                             (str(card.parent / "shapes_SR.root"), "data_obs", ["signal", "background"]))


class TestWriteAnalyticDatacard(unittest.TestCase):
    """Tests for _write_analytic_datacard."""

    def test_writes_file(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            ws_path = os.path.join(tmpdir, "ws_0j.root")
            card = manifest_fits._write_analytic_datacard("0j", 12345.0, ws_path, tmpdir)
            self.assertTrue(os.path.exists(card))
            content = Path(card).read_text()
            self.assertIn("imax 1", content)
            self.assertIn("jmax 1", content)
            self.assertIn("shapes sig", content)
            self.assertIn("shapes bkg", content)
            self.assertIn("shapes data_obs", content)
            self.assertIn("rate         -1", content)
            self.assertIn("12345", content)

    def test_channel_name_in_shapes(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            ws_path = os.path.join(tmpdir, "ws_ge3j.root")
            card = manifest_fits._write_analytic_datacard("ge3j", 500.0, ws_path, tmpdir)
            content = Path(card).read_text()
            self.assertIn("sig_ge3j", content)
            self.assertIn("bkg_ge3j", content)
            self.assertIn("data_obs_ge3j", content)


class TestWriteAnalyticCombinedDatacard(unittest.TestCase):
    """Tests for _write_analytic_combined_datacard."""

    def test_writes_combined_card(self):
        channels = ["0j", "1j", "ge3j"]
        with tempfile.TemporaryDirectory() as tmpdir:
            card = manifest_fits._write_analytic_combined_datacard(channels, tmpdir)
            self.assertTrue(os.path.exists(card))
            content = Path(card).read_text()
            self.assertIn("imax 3", content)
            for ch in channels:
                self.assertIn(f"sig_{ch}", content)
                self.assertIn(f"bkg_{ch}", content)

    def test_all_channels_listed(self):
        channels = ["ch_a", "ch_b"]
        with tempfile.TemporaryDirectory() as tmpdir:
            card = manifest_fits._write_analytic_combined_datacard(channels, tmpdir)
            content = Path(card).read_text()
            self.assertIn("ch_a", content)
            self.assertIn("ch_b", content)


class TestExplicitAnalyticRates(unittest.TestCase):
    def test_common_signal_and_independent_background_card(self):
        from analytic_datacards import configured_rates, write_rate_card

        config = {
            "channels": [{"name": "0j"}, {"name": "ge3j"}],
            "combine_rates": {
                "0j": {"signal": 120, "background": 10},
                "ge3j": {"signal": 25, "background": 4},
            },
        }
        rates = configured_rates(config)
        with tempfile.TemporaryDirectory() as tmpdir:
            card = write_rate_card(["0j", "ge3j"], rates, tmpdir, tag="combined")
            lines = Path(card).read_text().splitlines()
        self.assertIn("bin ch_0j ch_ge3j", lines)
        self.assertIn("shapes data_obs ch_0j ws_0j.root ws_0j:data_obs_0j", lines)
        self.assertIn("process 0 1 0 1", lines)
        self.assertIn("rate 120 10 25 4", lines)
        self.assertEqual([line.split()[:4] for line in lines if "rateParam" in line], [
            ["bkg_scale_0j", "rateParam", "ch_0j", "bkg"],
            ["bkg_scale_ge3j", "rateParam", "ch_ge3j", "bkg"],
        ])

    def test_reference_rates_must_cover_every_channel_and_be_positive(self):
        from analytic_datacards import configured_rates

        config = {"channels": [{"name": "0j"}], "combine_rates": {}}
        with self.assertRaisesRegex(ValueError, "each configured channel"):
            configured_rates(config)
        config["combine_rates"]["0j"] = {"signal": 0, "background": 10}
        with self.assertRaisesRegex(ValueError, "finite positive"):
            configured_rates(config)


class TestMakeRooVar(unittest.TestCase):
    """Tests for _make_roo_var parameter helper."""

    def test_shared_parameter_has_no_suffix(self):
        try:
            import ROOT
        except ImportError:
            self.skipTest("ROOT not available")
        var = manifest_fits._make_roo_var("mean", {"init": 91.2, "min": 88.0, "max": 94.0, "shared": True}, "0j")
        self.assertEqual(var.GetName(), "mean")

    def test_per_channel_parameter_has_suffix(self):
        try:
            import ROOT
        except ImportError:
            self.skipTest("ROOT not available")
        var = manifest_fits._make_roo_var("decay", {"init": -0.05, "min": -0.5, "max": -0.001, "shared": False}, "1j")
        self.assertEqual(var.GetName(), "decay_1j")

    def test_fixed_parameter_is_constant(self):
        try:
            import ROOT
        except ImportError:
            self.skipTest("ROOT not available")
        var = manifest_fits._make_roo_var("width", {"init": 2.495, "fixed": True}, "0j")
        self.assertTrue(var.isConstant())

    def test_floating_parameter_is_not_constant(self):
        try:
            import ROOT
        except ImportError:
            self.skipTest("ROOT not available")
        var = manifest_fits._make_roo_var("sigma", {"init": 2.0, "min": 0.3, "max": 6.0}, "0j")
        self.assertFalse(var.isConstant())
