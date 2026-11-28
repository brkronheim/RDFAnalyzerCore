"""Failure isolation for the native sequential capture protocol."""
import json

import pytest

from rdfproduction.joint_rows_batch import execution_results


def run_log(tmp_path, messages):
    path = tmp_path / "sequence.log"
    path.write_text("".join(message + "\n" for message in messages))
    runs = [tmp_path / f"run-{i}" for i in range(3)]
    for run in runs:
        run.mkdir()
    return path, runs


def result(index, status):
    return "vjet_capture_result=" + json.dumps({"index": index, "status": status})


def test_keeps_completed_prefix_and_failed_member(tmp_path):
    path, runs = run_log(tmp_path, [
        "startup", "vjet_capture_begin=0", 'vjet_capture_timing={"source_opens": 1}',
        "first stdout", result(0, 0), "vjet_capture_begin=1", "second stdout", result(1, 2),
    ])
    report = execution_results(path, runs)
    assert report == {0: {"index": 0, "status": 0, "phases": {"source_opens": 1}},
                      1: {"index": 1, "status": 2, "phases": None}}
    assert "first stdout" in (runs[0] / "worker.log").read_text()
    assert not (runs[2] / "worker.log").exists()


def test_never_counts_a_started_but_unmarked_capture(tmp_path):
    path, runs = run_log(tmp_path, ["vjet_capture_begin=0", "finished histogram write"])
    assert execution_results(path, runs) == {}


def test_rejects_wrong_range_result_marker(tmp_path):
    path, runs = run_log(tmp_path, ["vjet_capture_begin=0", result(1, 0)])
    with pytest.raises(ValueError, match="result marker"):
        execution_results(path, runs)
