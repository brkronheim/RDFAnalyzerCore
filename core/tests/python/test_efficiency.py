"""Tests for the native efficiency-measurement export contract."""
import numpy as np
import pytest

from efficiency import export_pass_fail


def test_export_rejects_mismatched_pass_fail_edges(tmp_path):
    uproot = pytest.importorskip("uproot")
    source = tmp_path / "counts.root"
    with uproot.recreate(source) as root_file:
        root_file["taggerEfficiencies/toy_5_M_pass"] = (
            np.array([[60.]]), np.array([25., 100.]), np.array([0., 2.5])
        )
        root_file["taggerEfficiencies/toy_5_M_fail"] = (
            np.array([[40.]]), np.array([30., 100.]), np.array([0., 2.5])
        )
    with pytest.raises(ValueError, match="incompatible pass/fail efficiency axes for toy_5_M"):
        export_pass_fail([{"path": source}], tmp_path / "maps", groups=["toy"],
                         flavors=[5], working_points=["M"], correction_name="toy_eff")
