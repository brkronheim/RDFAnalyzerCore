import os
from pathlib import Path
import signal
import subprocess
import time

import pytest


@pytest.fixture
def gate(monkeypatch):
    directory = Path(__file__).resolve().parents[3] / "examples/persisted-boundaries/cern-eos"
    monkeypatch.syspath_prepend(str(directory))
    import qualify_concurrency

    return qualify_concurrency


def test_unapproved_launch_stops_before_lock_or_io(gate, monkeypatch):
    def no_work():
        pytest.fail("Invalid approval reached the launch lock")

    monkeypatch.setattr(gate, "run_lock", no_work)
    with pytest.raises(ValueError, match="Explicit approval"):
        gate.launch({}, "expected", "RUN-CERN-EOS/another-plan", False)


def test_resume_only_accepts_a_committed_prefix(gate):
    first = gate.named_wave(*gate.ORDER[0])
    second = gate.named_wave(*gate.ORDER[1])
    state = {"cohorts": {first: {"status": "PASS"}}}
    assert gate.pending_waves(state) == gate.ORDER[1:]
    state["cohorts"][second] = {"status": "RUNNING"}
    with pytest.raises(ValueError, match="consumed its reservation"):
        gate.pending_waves(state)
    del state["cohorts"][second]
    del state["cohorts"][first]
    state["cohorts"][second] = {"status": "PASS"}
    with pytest.raises(ValueError, match="consumed its reservation"):
        gate.pending_waves(state)


def test_cohort_metrics_and_publication_tables(gate):
    worker = dict(wall_s=2.0, cpu_s=1.0, peak_kib=100, root_read_bytes=1000,
                  xrdcl_payload_bytes=900, xrdcl_errors=0)
    result = gate.cohort_metrics([worker, {**worker, "wall_s": 4.0}], 4.0)
    assert result["median_wall_s"] == 3 and result["p95_wall_s"] == 4
    assert result["total_cpu_s"] == 2 and result["xrdcl_payload_bytes"] == 1800
    failed = {"status": "FAILED", "cohorts": {"01-fresh": {"status": "FAILED", **result}}}
    assert "| 1 | fresh" not in gate.results_markdown(failed)
    passed = {"status": "STOPPED", "cohorts": {"01-fresh": {"status": "PASS", "session": 1, **result}}}
    assert "| 1 | fresh | 1 | 4.00 s |" in gate.results_markdown(passed)


@pytest.mark.parametrize("mode", ["abort", "deadline"])
def test_timeout_directly_supervises_term_ignoring_local_child(gate, tmp_path, monkeypatch, mode):
    # This uses a local disposable sleep, never the benchmark or the network.
    if not hasattr(os, "pidfd_open"):
        pytest.skip("Linux pidfds required")
    monkeypatch.setattr(gate, "AREA", tmp_path)
    out = tmp_path / "job"
    out.mkdir()
    expected = out / "output.root"  # Harmless literal used for abort scope matching.
    script = 'trap "" TERM; printf ready; exec /usr/bin/sleep 30'
    unrelated = subprocess.Popen(["/usr/bin/sleep", "30"])
    try:
        with gate.run_lock() as lock:
            job = gate.Worker(["/bin/bash", "-c", script, "owned-worker", str(expected)],
                              out, out, os.environ.copy(), lock, 1 if mode == "deadline" else 20)
            deadline = time.monotonic() + 2
            while "ready" not in (out / "worker.log").read_text() and time.monotonic() < deadline:
                time.sleep(.01)
            assert "ready" in (out / "worker.log").read_text()
        with pytest.raises(BlockingIOError), gate.run_lock():
            pytest.fail("The active worker lost its inherited run lock")
        if mode == "abort":
            assert not gate.exact_timeout_signal(job.stamp, signal.SIGTERM, tmp_path / "wrong")
            assert gate.exact_timeout_signal(job.stamp, signal.SIGTERM, out)
        until = time.monotonic() + 8
        while job.poll() is None and time.monotonic() < until:
            time.sleep(.05)
        assert job.poll() is not None and job.poll() != 0
        assert unrelated.poll() is None
        with gate.run_lock():
            assert "peak_kib=" in (out / "time.txt").read_text()
    finally:
        if "job" in locals() and job.poll() is None:
            gate.end_workers([job])
        unrelated.terminate()
        unrelated.wait(timeout=2)


def test_duplicate_event_keys_fail_closed(gate, tmp_path):
    from concurrency_workload import event_keys

    witness = tmp_path / "events.txt"
    witness.write_text("admitted 1 2 3\nadmitted 1 2 3\nholdout 1 2 3\n")
    with pytest.raises(ValueError, match="Duplicated admitted"):
        event_keys(witness)


def test_offline_wave_reserves_and_pins_all_results(gate, tmp_path, monkeypatch):
    cpus = gate.available_cores()[:2]
    if len(cpus) < 2:
        pytest.skip("Two physical cores required for the local dispatch smoke test")
    root = tmp_path / "run"
    root.mkdir()
    monkeypatch.setattr(gate, "AREA", tmp_path)
    monkeypatch.setattr(gate, "RUN", root)
    area = root / "02-fresh"
    area.mkdir()
    items = []
    for i, cpu in enumerate(cpus, 1):
        out = area / f"worker-{i:02d}"
        out.mkdir()
        items.append((cpu, out, ["/usr/bin/sleep", ".4"], out))
    monkeypatch.setattr(gate, "prepare_wave", lambda *args: (area, {}, items))
    monkeypatch.setattr(gate, "eos_stats", lambda *args: 0)
    state = {"cohorts": {}}

    class LocalOracle:
        def verify(self, out):
            assert state["cohorts"]["02-fresh"]["status"] == "RUNNING"
            for name in ("events.txt", "output.root"):
                (out / name).write_text("offline smoke")

    def receipt(arm, obj, out, cpu):
        assert "peak_kib=" in (out / "time.txt").read_text()
        return dict(wall_s=.4, cpu_s=.01, peak_kib=10000, root_read_bytes=0,
                    xrdcl_payload_bytes=0, xrdcl_errors=0, output_sha256=gate.file_digest(out / "output.root"),
                    witness_sha256=gate.file_digest(out / "events.txt"))

    monkeypatch.setattr(gate, "parse_receipt", receipt)
    with gate.run_lock() as fd:
        gate.run_wave({"product": "offline", "pins": {"monitor": {"path": ""}}}, 2, "fresh", state, 1,
                      {"LD_LIBRARY_PATH": ""}, LocalOracle(), fd, time.monotonic() + 5, lambda: False)
    assert state["cohorts"]["02-fresh"]["status"] == "PASS"
    gate.verify_completed(state)
    (items[0][1] / "output.root").write_text("changed")
    with pytest.raises(ValueError, match="Changed output.root"):
        gate.verify_completed(state)
