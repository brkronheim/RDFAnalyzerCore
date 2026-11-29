"""A rate refresh keeps measured units pinned and rejects sample reuse as independent data."""

from pathlib import Path
import sys

import pytest

EXAMPLES = Path(__file__).resolve().parents[3] / "examples/persisted-boundaries/partition-set"
sys.path.insert(0, str(EXAMPLES))

from model_njetpt_capture_waves import Source
from refresh_njetpt_class_calibration import calibrate, vary_rates


def evidence(file_name, entries, useful_cpu, startup):
    return {"files": [file_name], "entries": entries, "useful_cpu_s": useful_cpu,
            "rows": entries // 10, "artifact_bytes": entries * 2,
            "fixed_s_by_shard": [startup]}


def test_weight_useful_cpu_by_disjoint_file_coverage():
    small = evidence("a.root", 100, 1.0, 2.0)
    large = evidence("b.root", 900, 3.0, 4.0)
    profile = calibrate([small, large])
    assert profile["capture_ms_per_entry"] == pytest.approx(4.0)
    assert profile["startup_seconds"] == 3
    assert profile["admitted_fraction"] == 0.1
    assert profile["retained_bytes_per_entry"] == 2
    with pytest.raises(ValueError, match="Overlapping measurements"):
        calibrate([small, small])


def test_rate_sensitivity_keeps_measured_units_and_payload_fixed():
    sources = [Source(1000, 20, 5, 10)]
    catalogue = {"known": ("WJets", 14, sources), "unknown": ("WJets", 14, sources),
                 "other": ("DY", 14, sources)}
    result = vary_rates(catalogue, {"known"}, {"WJets": 1.20})
    assert result["known"] == catalogue["known"]
    assert result["other"] == catalogue["other"]
    assert result["unknown"] == ("WJets", 14, [Source(1000, 20, 6, 10)])
