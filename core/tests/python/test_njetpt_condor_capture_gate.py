"""Exercise the approval and retry boundaries without querying HTCondor."""

import importlib.util
from pathlib import Path

import pytest


SCRIPT = (Path(__file__).resolve().parents[3] /
          "examples/persisted-boundaries/partition-set/qualify_njetpt_condor_capture.py")
SPEC = importlib.util.spec_from_file_location("boundary_d_condor", SCRIPT)
GATE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(GATE)


def plan():
    return {"plan_id": "a" * 64, "run_tag": "b" * 32, "owner": "analyst",
            "jobs": [{"ordinal": i, "task_id": str(i) * 64, "science_id": "c" * 64}
                     for i in range(1, 5)], "dry_only": False}


def attempt_for(p, job, status, seq=1):
    return {"job": job, "attempt": seq, "status": status,
            "token": GATE.attempt_token(p, job, seq)}


def test_approval_is_checked_before_any_preflight_or_condor(tmp_path, monkeypatch):
    def unexpected(*args):
        pytest.fail("A rejected or dry-only launch must not run a command")

    monkeypatch.setattr(GATE, "preflight", unexpected)
    monkeypatch.setattr(GATE, "condor", unexpected)
    p = plan()
    with pytest.raises(ValueError, match="Exact approval"):
        GATE.launch(tmp_path, p, "wrong")
    with pytest.raises(ValueError, match="smoke plans"):
        GATE.launch(tmp_path, p | {"dry_only": True}, f'{GATE.APPROVAL}/{p["plan_id"]}')
    assert not list(tmp_path.iterdir())


def test_at_most_two_reservations_and_one_positive_retry():
    p = plan()
    records = [attempt_for(p, 1, "intent"), attempt_for(p, 2, "submitted")]
    s = {"attempts": records}
    assert GATE.action_to_run(p, s, stopped=False) is None
    records[0]["status"] = "failed"
    assert GATE.action_to_run(p, s, stopped=False) == (3, 1)
    records[1]["status"] = "failed"
    records.extend([attempt_for(p, 3, "verified"), attempt_for(p, 4, "verified")])
    assert GATE.action_to_run(p, s, stopped=True) is None
    assert GATE.action_to_run(p, s, stopped=False) == (1, 2)
    records.append(attempt_for(p, 1, "verified", seq=2))
    assert GATE.action_to_run(p, s, stopped=False) is None
    assert GATE.state_complete(p, s, stopped=False) == "INCOMPLETE"


def test_empty_snapshots_do_not_release_an_attempt(tmp_path, monkeypatch):
    p = plan()
    r = attempt_for(p, 1, "intent")
    s = {"attempts": [r], "peak_sampled_running": 0, "polls": []}
    monkeypatch.setattr(GATE, "scheduler_ads", lambda *_: {})
    GATE.reconcile(tmp_path, p, s)
    assert r["status"] == "intent"
    assert not GATE.state_complete(p, s, stopped=True)


def test_wrong_science_receipt_never_counts_as_success(tmp_path, monkeypatch):
    p = plan()
    r = attempt_for(p, 1, "submitted")
    s = {"attempts": [r], "peak_sampled_running": 0, "polls": []}
    h = {"GlobalJobId": f"{GATE.SCHEDD}#7.0#1", "ClusterId": 7, "ProcId": 0,
         "JobStatus": 4, "ExitCode": 0, "RDFBoundaryDTask": p["jobs"][0]["task_id"]}
    d = tmp_path / r["token"]
    d.mkdir()
    GATE.write(d / "receipt.json", {"status": "verified", "science_id": "wrong"})
    monkeypatch.setattr(GATE, "scheduler_ads", lambda name, _: {r["token"]: h} if name == "condor_history" else {})
    GATE.reconcile(tmp_path, p, s)
    assert r["status"] == "invalid-product"
    assert "verification_error" in r


def test_submit_and_abort_are_host_owner_and_run_scoped(tmp_path, monkeypatch):
    p = plan()
    text = GATE.submit_file(tmp_path, p, 1, 1, 6000)
    assert f'TARGET.Machine =?= "{GATE.HOST}"' in text
    assert "should_transfer_files = NO" in text
    assert "request_cpus = 1" in text
    assert f'+RDFBoundaryDRun = "{p["run_tag"]}"' in text
    calls = []
    monkeypatch.setattr(GATE, "condor", lambda *parts, **_: calls.append(parts))
    GATE.write(tmp_path / "run.json", {"plan_id": p["plan_id"], "attempts": []})
    GATE.stop_or_abort(tmp_path, p, False)
    assert calls == []
    GATE.stop_or_abort(tmp_path, p, True)
    assert calls == [("condor_rm", "-constraint",
                      f'Owner =?= "analyst" && RDFBoundaryDRun =?= "{p["run_tag"]}" && member(JobStatus, {{1,2,5,6,7}})')]
