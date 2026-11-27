"""Numerical contracts for the production stitching derivation."""
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from rdfproduction import stitching_derivation

np = pytest.importorskip("numpy")

class TestReadIntweightSignHist(unittest.TestCase):
    """Tests for the _read_intweight_sign_hist helper."""

    def test_uproot_success(self):
        """Returns bin values via uproot when the histogram is present."""
        mod = stitching_derivation

        fake_values = [1.0, 5.0, -2.0, 3.0]
        mock_hist = MagicMock()
        mock_hist.values.return_value = __import__("numpy").array(fake_values)

        mock_file = MagicMock()
        mock_file.keys.return_value = ["counter_intWeightSignSum_sampleA;1"]
        mock_file.__getitem__ = MagicMock(return_value=mock_hist)
        mock_file.__enter__ = MagicMock(return_value=mock_file)
        mock_file.__exit__ = MagicMock(return_value=False)

        mock_uproot = MagicMock()
        mock_uproot.open.return_value = mock_file

        with patch.dict(sys.modules, {"uproot": mock_uproot}):
            result = mod._read_intweight_sign_hist("/fake/meta.root", "sampleA")

        self.assertEqual(result, fake_values)

    def test_weight_sign_sum_uproot_success(self):
        """Returns the all-event signed total from the scalar counter."""
        mod = stitching_derivation

        mock_hist = MagicMock()
        mock_hist.values.return_value = __import__("numpy").array([7.0])

        mock_file = MagicMock()
        mock_file.keys.return_value = ["counter_weightSignSum_sampleA;1"]
        mock_file.__getitem__ = MagicMock(return_value=mock_hist)
        mock_file.__enter__ = MagicMock(return_value=mock_file)
        mock_file.__exit__ = MagicMock(return_value=False)

        mock_uproot = MagicMock()
        mock_uproot.open.return_value = mock_file

        with patch.dict(sys.modules, {"uproot": mock_uproot}):
            result = mod._read_weight_sign_sum("/fake/meta.root", "sampleA")

        self.assertEqual(result, 7.0)

    def test_histogram_not_found_raises(self):
        """RuntimeError is raised when the expected histogram is absent."""
        mod = stitching_derivation

        mock_file = MagicMock()
        mock_file.keys.return_value = ["counter_weightSum_sampleA;1"]
        mock_file.__enter__ = MagicMock(return_value=mock_file)
        mock_file.__exit__ = MagicMock(return_value=False)

        mock_uproot = MagicMock()
        mock_uproot.open.return_value = mock_file

        with patch.dict(sys.modules, {"uproot": mock_uproot}):
            with self.assertRaises(RuntimeError) as ctx:
                mod._read_intweight_sign_hist("/fake/meta.root", "sampleA")
        self.assertIn("counter_intWeightSignSum_sampleA", str(ctx.exception))

    def test_no_uproot_no_root_raises(self):
        """RuntimeError is raised when neither uproot nor ROOT is importable."""
        mod = stitching_derivation

        import builtins
        real_import = builtins.__import__

        def mock_import(name, *args, **kwargs):
            if name in ("uproot", "ROOT"):
                raise ImportError(f"Mocked unavailable: {name}")
            return real_import(name, *args, **kwargs)

        with patch("builtins.__import__", side_effect=mock_import):
            with self.assertRaises(RuntimeError) as ctx:
                mod._read_intweight_sign_hist("/fake/meta.root", "s")
        self.assertIn("uproot", str(ctx.exception).lower())


class TestDeriveStitchWeights(unittest.TestCase):
    """Tests for the binwise stitching formula _derive_stitch_weights."""

    # ---- helper: mock _read_intweight_sign_hist per sample -----------------

    def _mock_read(self, sample_values: dict):
        """Return a side-effect function mapping meta_file→values."""
        def _read(meta_file, sample_name):
            return sample_values[sample_name]
        return _read

    # ---- tests -------------------------------------------------------------

    def test_formula_two_samples(self):
        """b_n(k) = C_n(k) / Σ_m C_m(k) for a two-sample group."""
        mod = stitching_derivation

        # C_0 = [30, 10, 60], C_1 = [70, 90, 40]
        # total  = [100, 100, 100]
        # b_0    = [0.3, 0.1, 0.6]
        # b_1    = [0.7, 0.9, 0.4]
        sample_values = {
            "s0": [30.0, 10.0, 60.0],
            "s1": [70.0, 90.0, 40.0],
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            # Build meta_files separately to avoid dict modification during iteration
            meta_files = {
                name: os.path.join(tmpdir, f"{name}.root")
                for name in sample_values
            }
            for p in meta_files.values():
                Path(p).write_text("")

            with patch.object(stitching_derivation, "_read_intweight_sign_hist",
                              side_effect=self._mock_read(sample_values)):
                result = mod._derive_stitch_weights("grp", meta_files)

        import numpy as np
        np.testing.assert_allclose(result["s0"], [0.3, 0.1, 0.6], atol=1e-10)
        np.testing.assert_allclose(result["s1"], [0.7, 0.9, 0.4], atol=1e-10)

    def test_formula_aggregates_partitioned_meta_files(self):
        """Signed counters are summed when one sample has multiple jobs."""
        mod = stitching_derivation

        with tempfile.TemporaryDirectory() as tmpdir:
            files = {
                "s0_job0": os.path.join(tmpdir, "s0_job0.root"),
                "s0_job1": os.path.join(tmpdir, "s0_job1.root"),
                "s1_job0": os.path.join(tmpdir, "s1_job0.root"),
            }
            for path in files.values():
                Path(path).write_text("")

            values = {
                files["s0_job0"]: [10.0, 20.0],
                files["s0_job1"]: [20.0, 30.0],
                files["s1_job0"]: [70.0, 50.0],
            }
            with patch.object(
                stitching_derivation,
                "_read_intweight_sign_hist",
                side_effect=lambda path, sample: values[path],
            ):
                result = mod._derive_stitch_weights(
                    "grp",
                    {
                        "s0": [files["s0_job0"], files["s0_job1"]],
                        "s1": files["s1_job0"],
                    },
                )

        import numpy as np
        np.testing.assert_allclose(result["s0"], [0.3, 0.5], atol=1e-10)
        np.testing.assert_allclose(result["s1"], [0.7, 0.5], atol=1e-10)

    def test_formula_accepts_remote_meta_files(self):
        """Remote metadata paths are passed to the histogram reader."""
        mod = stitching_derivation
        sample_values = {
            "s0": [30.0, 10.0],
            "s1": [70.0, 90.0],
        }
        meta_files = {
            name: f"root://eosuser.cern.ch//eos/test/{name}.root"
            for name in sample_values
        }

        with patch.object(
            stitching_derivation,
            "_read_intweight_sign_hist",
            side_effect=self._mock_read(sample_values),
        ):
            result = mod._derive_stitch_weights("grp", meta_files)

        import numpy as np
        np.testing.assert_allclose(result["s0"], [0.3, 0.1], atol=1e-10)
        np.testing.assert_allclose(result["s1"], [0.7, 0.9], atol=1e-10)

    def test_formula_sum_to_one(self):
        """Scale factors in each bin sum to 1 (or 0 when total = 0)."""
        mod = stitching_derivation

        sample_values = {
            "a": [10.0, 0.0, 5.0],
            "b": [20.0, 0.0, 5.0],
            "c": [70.0, 0.0, 90.0],
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            meta_files = {}
            for name in sample_values:
                p = os.path.join(tmpdir, f"{name}.root")
                Path(p).write_text("")
                meta_files[name] = p

            with patch.object(stitching_derivation, "_read_intweight_sign_hist",
                              side_effect=self._mock_read(sample_values)):
                result = mod._derive_stitch_weights("grp", meta_files)

        import numpy as np
        factors = np.array([result["a"], result["b"], result["c"]])
        col_sums = factors.sum(axis=0)
        # bin 0 and bin 2 must sum to 1; bin 1 has total=0 so factors are 0
        self.assertAlmostEqual(col_sums[0], 1.0, places=10)
        self.assertAlmostEqual(col_sums[1], 0.0, places=10)
        self.assertAlmostEqual(col_sums[2], 1.0, places=10)

    def test_negative_signed_bins_are_zeroed(self):
        """Negative net signed bins contribute zero to fractions."""
        mod = stitching_derivation

        sample_values = {
            "s0": [-10.0, 30.0],
            "s1": [20.0, -5.0],
        }
        with tempfile.TemporaryDirectory() as tmpdir:
            meta_files = {}
            for name in sample_values:
                path = os.path.join(tmpdir, f"{name}.root")
                Path(path).write_text("")
                meta_files[name] = path

            with patch.object(stitching_derivation, "_read_intweight_sign_hist",
                              side_effect=self._mock_read(sample_values)):
                result = mod._derive_stitch_weights("grp", meta_files)

        import numpy as np
        np.testing.assert_allclose(result["s0"], [0.0, 1.0])
        np.testing.assert_allclose(result["s1"], [1.0, 0.0])

    def test_cross_sections_use_inclusive_signed_bin_fractions(self):
        """Inclusive cross sections are split by the inclusive counter."""
        mod = stitching_derivation

        with tempfile.TemporaryDirectory() as tmpdir:
            meta_file = os.path.join(tmpdir, "inclusive.root")
            Path(meta_file).write_text("")
            with patch.object(
                stitching_derivation,
                "_read_intweight_sign_hist",
                return_value=[1.0, 3.0, 6.0],
            ):
                result = mod._derive_stitch_cross_sections(
                    "wjets",
                    {"inclusive": meta_file},
                    "inclusive",
                    1000.0,
                )

        import numpy as np
        np.testing.assert_allclose(result, [100.0, 300.0, 600.0])

    def test_resolver_combines_flavor_inclusive_samples(self):
        """Run 3 2024 DY uses its three flavor-inclusive samples together."""
        mod = stitching_derivation

        result = mod._resolve_stitch_inclusive_sample(
            "DYto2L",
            {
                "inclusive_samples": {
                    "run3_24": [
                        "DYto2E-2Jets_FxFx",
                        "DYto2Mu-2Jets_FxFx",
                        "DYto2Tau-2Jets_FxFx",
                    ]
                }
            },
            [
                "DYto2E-2Jets_FxFx",
                "DYto2Mu-2Jets_FxFx",
                "DYto2Tau-2Jets_FxFx",
            ],
            "run3_24",
        )

        w_result = mod._resolve_stitch_inclusive_sample(
            "WtoLNu",
            {
                "inclusive_samples": {
                    "run3_24": [
                        "WtoENu-2Jets_FxFx",
                        "WtoMuNu-2Jets_FxFx",
                        "WtoTauNu-2Jets_FxFx",
                    ]
                }
            },
            [
                "WtoENu-2Jets_FxFx",
                "WtoMuNu-2Jets_FxFx",
                "WtoTauNu-2Jets_FxFx",
            ],
            "run3_24",
        )

        self.assertEqual(
            result,
            [
                "DYto2E-2Jets_FxFx",
                "DYto2Mu-2Jets_FxFx",
                "DYto2Tau-2Jets_FxFx",
            ],
        )
        self.assertEqual(
            w_result,
            [
                "WtoENu-2Jets_FxFx",
                "WtoMuNu-2Jets_FxFx",
                "WtoTauNu-2Jets_FxFx",
            ],
        )

    def test_resolver_combines_nested_orthogonal_inclusive_samples(self):
        """Inclusive anchors can be split across more than one axis."""
        mod = stitching_derivation
        samples = [
            "inclusive_e_0j",
            "inclusive_e_1j",
            "inclusive_mu_0j",
            "inclusive_mu_1j",
        ]

        result = mod._resolve_stitch_inclusive_sample(
            "generic_group",
            {
                "inclusive_samples": {
                    "run3_24": [
                        ["inclusive_e_0j", "inclusive_e_1j"],
                        ["inclusive_mu_0j", "inclusive_mu_1j"],
                    ]
                }
            },
            samples,
            "run3_24",
        )

        self.assertEqual(result, samples)

    def test_cross_sections_combine_flavor_inclusive_counters(self):
        """Cross sections aggregate the three flavor-inclusive counters."""
        mod = stitching_derivation

        with tempfile.TemporaryDirectory() as tmpdir:
            meta_files = {}
            values = {}
            for index, sample_name in enumerate(
                (
                    "DYto2E-2Jets_FxFx",
                    "DYto2Mu-2Jets_FxFx",
                    "DYto2Tau-2Jets_FxFx",
                )
            ):
                meta_file = os.path.join(tmpdir, f"{index}.root")
                Path(meta_file).write_text("")
                meta_files[sample_name] = meta_file
                values[sample_name] = [float(index == 0), float(index != 0)]

            with patch.object(
                stitching_derivation,
                "_read_intweight_sign_hist",
                side_effect=lambda path, sample: values[sample],
            ):
                result = mod._derive_stitch_cross_sections(
                    "DYto2L",
                    meta_files,
                    [
                        ["DYto2E-2Jets_FxFx"],
                        ["DYto2Mu-2Jets_FxFx", "DYto2Tau-2Jets_FxFx"],
                    ],
                    300.0,
                )

        import numpy as np
        np.testing.assert_allclose(result, [100.0, 200.0])

    def test_cross_sections_zero_negative_inclusive_bins(self):
        """Negative net inclusive bins receive zero physical cross section."""
        mod = stitching_derivation

        with tempfile.TemporaryDirectory() as tmpdir:
            meta_file = os.path.join(tmpdir, "inclusive.root")
            Path(meta_file).write_text("")
            with patch.object(
                stitching_derivation,
                "_read_intweight_sign_hist",
                return_value=[-1.0, 3.0, 6.0],
            ):
                result = mod._derive_stitch_cross_sections(
                    "wjets",
                    {"inclusive": meta_file},
                    "inclusive",
                    1000.0,
                )

        import numpy as np
        np.testing.assert_allclose(result, [0.0, 333.3333333333333, 666.6666666666666])

    def test_cross_sections_aggregate_partitioned_inclusive_meta_files(self):
        """Inclusive counters are summed across all source jobs."""
        mod = stitching_derivation

        with tempfile.TemporaryDirectory() as tmpdir:
            first = os.path.join(tmpdir, "inclusive_job0.root")
            second = os.path.join(tmpdir, "inclusive_job1.root")
            Path(first).write_text("")
            Path(second).write_text("")
            values = {
                first: [1.0, 2.0],
                second: [3.0, 4.0],
            }
            with patch.object(
                stitching_derivation,
                "_read_intweight_sign_hist",
                side_effect=lambda path, sample: values[path],
            ):
                result = mod._derive_stitch_cross_sections(
                    "dy",
                    {"inclusive": [first, second]},
                    "inclusive",
                    1000.0,
                )

        import numpy as np
        np.testing.assert_allclose(result, [400.0, 600.0])

    def test_cross_sections_accept_remote_meta_files(self):
        """Remote inclusive metadata paths are passed to the histogram reader."""
        mod = stitching_derivation
        meta_file = "root://eosuser.cern.ch//eos/test/inclusive.root"
        with patch.object(
            stitching_derivation,
            "_read_intweight_sign_hist",
            return_value=[1.0, 3.0],
        ):
            result = mod._derive_stitch_cross_sections(
                "wjets",
                {"inclusive": meta_file},
                "inclusive",
                1000.0,
            )

        import numpy as np
        np.testing.assert_allclose(result, [250.0, 750.0])

    def test_cross_sections_require_explicit_group_configuration(self):
        """Core does not provide process-specific cross-section defaults."""
        mod = stitching_derivation

        self.assertEqual(
            mod._resolve_stitch_inclusive_cross_section(
                "DYto2L", {}, {}, "run2"
            ),
            None,
        )
        self.assertEqual(
            mod._resolve_stitch_inclusive_cross_section(
                "WtoLNu", {}, {}, "run2"
            ),
            None,
        )
        self.assertEqual(
            mod._resolve_stitch_inclusive_cross_section(
                "generic_group",
                {},
                {"inclusive_cross_sections": {
                    "generic_group": {"run3_22_23": 123.0}
                }},
                "run3_22_23",
            ),
            123.0,
        )

    def test_cross_section_era_aliases_are_normalized(self):
        """Human-readable era aliases map to independent derivation eras."""
        mod = stitching_derivation

        self.assertEqual(
            mod._resolve_stitch_cross_section_era(
                {"cross_section_era": "22/23"}, []
            ),
            "run3_22_23",
        )
        self.assertEqual(
            mod._resolve_stitch_cross_section_era(
                {"cross_section_era": "24"}, []
            ),
            "run3_24",
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            manifest_path = os.path.join(tmpdir, "samples.yaml")
            Path(manifest_path).write_text(
                "datasets:\n  - name: sample24\n    year: 24\n"
            )
            self.assertEqual(
                mod._resolve_stitch_cross_section_era(
                    {},
                    ["sample24"],
                    source_dataset_manifest=manifest_path,
                ),
                "run3_24",
            )

        with tempfile.TemporaryDirectory() as tmpdir:
            manifest_path = os.path.join(tmpdir, "mixed_samples.yaml")
            Path(manifest_path).write_text(
                "datasets:\n"
                "  - name: sample18\n"
                "    year: 18\n"
                "  - name: sample22\n"
                "    year: 22\n"
            )
            with self.assertRaises(RuntimeError):
                mod._resolve_stitch_cross_section_era(
                    {},
                    ["sample18", "sample22"],
                    source_dataset_manifest=manifest_path,
                )

    def test_division_by_zero_guard(self):
        """Bins where all C_m(k) = 0 receive scale factor 0.0."""
        mod = stitching_derivation

        sample_values = {"s0": [0.0, 5.0], "s1": [0.0, 5.0]}

        with tempfile.TemporaryDirectory() as tmpdir:
            meta_files = {}
            for name in sample_values:
                p = os.path.join(tmpdir, f"{name}.root")
                Path(p).write_text("")
                meta_files[name] = p

            with patch.object(stitching_derivation, "_read_intweight_sign_hist",
                              side_effect=self._mock_read(sample_values)):
                result = mod._derive_stitch_weights("grp", meta_files)

        self.assertEqual(result["s0"][0], 0.0)
        self.assertEqual(result["s1"][0], 0.0)

    def test_histogram_length_mismatch_raises(self):
        """RuntimeError is raised when two samples have different histogram lengths."""
        mod = stitching_derivation

        sample_values = {"s0": [1.0, 2.0, 3.0], "s1": [1.0, 2.0]}

        with tempfile.TemporaryDirectory() as tmpdir:
            meta_files = {}
            for name in sample_values:
                p = os.path.join(tmpdir, f"{name}.root")
                Path(p).write_text("")
                meta_files[name] = p

            with patch.object(stitching_derivation, "_read_intweight_sign_hist",
                              side_effect=self._mock_read(sample_values)):
                with self.assertRaises(RuntimeError) as ctx:
                    mod._derive_stitch_weights("grp", meta_files)
        self.assertIn("mismatch", str(ctx.exception).lower())

    def test_missing_meta_file_raises(self):
        """RuntimeError is raised when a meta file path does not exist."""
        mod = stitching_derivation
        meta_files = {"s0": "/nonexistent/path/meta.root"}
        with self.assertRaises(RuntimeError) as ctx:
            mod._derive_stitch_weights("grp", meta_files)
        self.assertIn("not found", str(ctx.exception).lower())

    def test_trailing_zero_bins_trimmed(self):
        """Trailing all-zero bins are removed from the result arrays."""
        mod = stitching_derivation

        # bins 4 and 5 are zero for all samples
        sample_values = {
            "s0": [10.0, 5.0, 0.0, 8.0, 0.0, 0.0],
            "s1": [90.0, 95.0, 0.0, 92.0, 0.0, 0.0],
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            meta_files = {}
            for name in sample_values:
                p = os.path.join(tmpdir, f"{name}.root")
                Path(p).write_text("")
                meta_files[name] = p

            with patch.object(stitching_derivation, "_read_intweight_sign_hist",
                              side_effect=self._mock_read(sample_values)):
                result = mod._derive_stitch_weights("grp", meta_files)

        # Only 4 bins should remain (last non-zero bin is at index 3)
        self.assertEqual(len(result["s0"]), 4)
        self.assertEqual(len(result["s1"]), 4)


@unittest.skipUnless(__import__("importlib").util.find_spec("correctionlib"), "requires correctionlib")
class TestBuildCorrectionlibCset(unittest.TestCase):
    """Tests for _build_correctionlib_cset."""

    def test_one_correction_per_group(self):
        """CorrectionSet contains exactly one Correction per group."""
        mod = stitching_derivation
        all_sf = {
            "grpA": {"s0": [0.3, 0.7], "s1": [0.7, 0.3]},
            "grpB": {"t0": [1.0]},
        }
        cset = mod._build_correctionlib_cset(all_sf)
        names = [c.name for c in cset.corrections]
        self.assertIn("grpA", names)
        self.assertIn("grpB", names)
        self.assertEqual(len(cset.corrections), 2)

    def test_correction_inputs_and_output(self):
        """Each Correction has sample_name + stitch_id inputs and weight output."""
        mod = stitching_derivation
        cset = mod._build_correctionlib_cset(
            {"grp": {"s0": [0.4, 0.6], "s1": [0.6, 0.4]}}
        )
        corr = cset.corrections[0]
        input_names = [v.name for v in corr.inputs]
        self.assertIn("sample_name", input_names)
        self.assertIn("stitch_id", input_names)
        self.assertEqual(corr.output.name, "weight")

    def test_evaluation_correct(self):
        """Evaluating the CorrectionSet returns the expected scale factor."""
        mod = stitching_derivation
        import correctionlib

        all_sf = {"wjets_ht": {"s0": [0.3, 0.1, 0.6], "s1": [0.7, 0.9, 0.4]}}
        cset_schema = mod._build_correctionlib_cset(all_sf)
        # Serialize and reload to ensure the JSON round-trip works
        cset = correctionlib.CorrectionSet.from_string(
            cset_schema.model_dump_json()
        )
        self.assertAlmostEqual(cset["wjets_ht"].evaluate("s0", 0), 0.3, places=10)
        self.assertAlmostEqual(cset["wjets_ht"].evaluate("s1", 2), 0.4, places=10)

    def test_schema_version(self):
        """CorrectionSet schema_version is 2."""
        mod = stitching_derivation
        cset = mod._build_correctionlib_cset({"g": {"s": [1.0]}})
        self.assertEqual(cset.schema_version, 2)

    def test_json_is_valid(self):
        """The serialised JSON is valid and parseable."""
        mod = stitching_derivation
        all_sf = {"grp": {"a": [0.5, 0.5], "b": [0.5, 0.5]}}
        cset = mod._build_correctionlib_cset(all_sf)
        raw = cset.model_dump_json()
        parsed = json.loads(raw)
        self.assertIn("corrections", parsed)
        self.assertEqual(parsed["schema_version"], 2)

    def test_missing_correctionlib_raises(self):
        """RuntimeError is raised when correctionlib is not installed."""
        mod = stitching_derivation

        import builtins
        real_import = builtins.__import__

        def mock_import(name, *args, **kwargs):
            if name == "correctionlib.schemav2":
                raise ImportError("Mocked unavailable")
            return real_import(name, *args, **kwargs)

        with patch("builtins.__import__", side_effect=mock_import):
            with self.assertRaises(RuntimeError) as ctx:
                mod._build_correctionlib_cset({"g": {"s": [1.0]}})
        self.assertIn("correctionlib", str(ctx.exception).lower())
