"""Check elapsed occupancy, whole-file sizing, and failed-shard accounting."""
from pathlib import Path
import sys

import pytest


sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "examples/persisted-boundaries/partition-set"))
from model_njetpt_capture_waves import Shard, Source, pack, schedule, summarize


def test_slot_turnover_and_rematch_are_elapsed_not_cpu():
    job = Shard(1, 100, 4096, 30, 800, 10)
    result = schedule([job] * 5, 2, rematch=15, initial=5, wall_over_cpu=1.1)
    assert result["nominal_waves"] == 3
    assert result["wall_s"] == pytest.approx(167)
    assert result["cpu_s"] == 200
    assert result["slot_utilization"] == pytest.approx(220 / 334)
    assert result["idle_tail_s"] == pytest.approx(29.5)
    assert result["isolated_rematch_free_lower_bound_s"] == pytest.approx(110)


def test_shard_cap_input_limit_and_indivisible_file():
    sources = [Source(10, 4096, work, 100) for work in (8, 4, 2, 21, 3)]
    jobs = pack(sources, 5, 12, 64, input_ceiling=4096 * 2)
    assert [j.work for j in jobs] == [12, 2, 21, 3]
    assert [j.cpu for j in jobs] == [17, 7, 26, 8]
    assert sum(j.sources for j in jobs) == 5
    assert pack(sources, 5, 12, 1) == pack(sources, 5, 12, 64, input_ceiling=4096)


def test_independent_source_repair_and_full_capture_retries():
    two = Shard(2, 4, 50, 100, 300, 10)
    one = Shard(1, 6, 40, 200, 400, 10)
    _, report = summarize({"DY": [two, one]})
    assert report["one_replacement_per_sample_cpu_s"] == pytest.approx((2 * 110 + 210) / 3)
    assert report["repair_sample_fraction_source_weighted"]["p50"] == pytest.approx(.4)
    assert report["expected_cpu_s_for_full_job_retries"]["0.01"] == pytest.approx(320 * .01 / .99)
    assert report["independent_source_replacement"]["0.01"]["cpu_s"] == pytest.approx(
        110 * (1 - .99**2) + 210 * .01)


def test_retry_starts_after_failed_attempt(monkeypatch):
    import model_njetpt_capture_waves as model

    outcomes = iter([0.0, 1.0])
    monkeypatch.setattr(model.random, "Random", lambda seed: type("Sequence", (), {"random": staticmethod(lambda: next(outcomes))})())
    job = Shard(1, 100, 4096, 90, 800, 10)
    result = schedule([job], 2, rematch=0, wall_over_cpu=1, retry_probability=.01)
    assert result["starts"] == 2
    assert result["wall_s"] == 200
