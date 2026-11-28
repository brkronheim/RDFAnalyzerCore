"""Check fixed and variable slot dispatch and actual source breaker counts."""

from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "examples/persisted-boundaries/partition-set"))
from audit_njetpt_capture_dispatch import audit_dispatch, available_time, constraint_counts, dispatch_wall
from model_njetpt_capture_waves import Shard, Source, schedule


def test_fixed_schedule_matches_previous_startup_and_rematch():
    jobs = [Shard(2, 6, 8, work, 9, 2.5) for work in (17, 1, 24, 12, 15, 7)]
    durations = [job.cpu * 1.05 for job in jobs]
    assert dispatch_wall(durations, 2) == schedule(jobs, 2)["wall_s"]
    assert dispatch_wall(durations, 10) == max(durations)
    assert dispatch_wall([5, 4, 9, 11, 14], 1, rematch=2) == 51


def test_variable_extra_slots_drain_and_wait_to_start():
    assert [available_time(t, True, 10, False) for t in (0, 9, 10, 19, 20, 29)] == [10, 10, 10, 19, 30, 30]
    assert dispatch_wall([14, 14, 14], 1, 2, window=10, high_first=True, rematch=0) == 28
    assert dispatch_wall([14, 14, 14], 1, 2, window=10, high_first=False, rematch=0) == 28
    assert dispatch_wall([25, 25, 25], 1, 2, window=10, high_first=False, rematch=0) == 50
    assert dispatch_wall([25, 25, 25], 1, 2, window=10, high_first=True, rematch=0) == 50
    assert dispatch_wall([17, 18, 13], 1, 2, window=10, high_first=True, rematch=0) == 30


def test_seeded_distribution_reproducible_and_reported_bounds():
    jobs = [Shard(1, 1, 1, work, 1, 1) for work in (5, 100, 1, 100, 50)]
    x = audit_dispatch(jobs, 2, 2, seeds=24)
    assert x == audit_dispatch(jobs, 2, 2, seeds=24)
    ran = x["random"]
    assert ran["trials"] == 24
    assert ran["min_s"] <= ran["p05_s"] <= ran["median_s"] <= ran["p95_s"] <= ran["max_s"]
    assert ran["mean_s"] == pytest.approx(sum(x["random_wall_seconds_by_seed"]) / 24)
    assert ran["range_s"] == ran["max_s"] - ran["min_s"]
    assert 0 <= ran["catalogue_percentile"] <= 100


def test_constraint_count_includes_actual_overlaps_and_oversized_source():
    sources = [Source(10, 4096, work, 100) for work in (8, 4, 2, 21, 3)]
    n, margins, masks = constraint_counts(sources, 12, 2, input_bytes=8192)
    assert n == 4
    assert masks == {"work+size+file_cap": 1, "work": 2, "end_of_sample": 1}
    assert margins == {"work": 3, "size": 1, "file_cap": 1, "oversized_source": 1, "end_of_sample": 1}
    assert constraint_counts(sources, 12, None, d_bytes=100)[0] == 5


def test_slot_time_hazard_uses_elapsed_worker_duration_and_bounds_loss():
    from audit_njetpt_capture_dispatch import interruption_exposure

    short = Shard(1, 1, 1, 900, 1, 0)
    long = Shard(1, 1, 1, 1800, 1, 0)
    first = interruption_exposure([short, short], .05)
    second = interruption_exposure([long], .05)
    assert 0 < first["extra_cpu_s_immediate_detection"] < first["extra_cpu_s_full_attempt_lost"]
    assert first["extra_cpu_s_immediate_detection"] < second["extra_cpu_s_immediate_detection"]
    assert first["extra_cpu_s_full_attempt_lost"] < second["extra_cpu_s_full_attempt_lost"]
    assert second["extra_cpu_s_full_attempt_lost"] == pytest.approx(1800 * (.95 ** (-.525) - 1))


def test_current_profile_population_is_independent_of_catalogue_order():
    from model_njetpt_capture_waves import campaign_inputs

    names = ("DY-first", "DY-second", "DY-inferred")
    catalogue = [{"sample": name, "category": "DY", "era": "preEE", "files": 1,
                 "sources": [{"lfn": "/" + name, "entries": 1000, "bytes": 4096}]}
                 for name in names]
    previous = {"samples": [
        {"sample": names[0], "profile": {"capture_ms_per_entry": 2, "startup_seconds": 10,
                                        "admitted_fraction": .5, "retained_bytes_per_entry": .5}},
        {"sample": names[1], "profile": {"capture_ms_per_entry": 4, "startup_seconds": 12,
                                        "admitted_fraction": .5, "retained_bytes_per_entry": 1.5}},
    ]}
    archives = {name: {"catalogue_entries": "1000", "strongest_lane_lower_bound_on_union": "100",
                       "lane_fill_upper_bound_on_union": "200", "nominal_selected_historical_snapshot": "100"}
                for name in names}
    timings = {("class-era", "DY", "preEE"): (.001, 25)}
    samples, summary = campaign_inputs(catalogue, previous, timings, archives)
    assert campaign_inputs(catalogue[::-1], previous, timings, archives) == (samples, summary)
    job = samples["local-scaled"][names[2]][2][0]
    assert job.work == pytest.approx(3)
    assert job.output == pytest.approx(200)


def test_uncapped_lane_ranking_is_separately_bound(tmp_path):
    from audit_njetpt_capture_dispatch import read_replay_work

    path = tmp_path / "fills.tsv"
    headers = "sample\tinput_entries\tsource_files\tactual_fill_count_all_lanes\n"
    path.write_text(headers + "DY\t30\t3\t220\n")
    catalogue = {"DY": {"entries": 30, "files": 3}}
    admission = {"DY": {"lane_fill_upper_bound_on_union": "30"}}
    assert read_replay_work(path, catalogue, admission) == {"DY": 220}
    path.write_text(headers + "DY\t30\t3\t22\n")
    with pytest.raises(ValueError, match="coverage differs"):
        read_replay_work(path, catalogue, admission)
