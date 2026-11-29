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
    assert f'TARGET.Machine =?= "{GATE.CONDOR_MACHINE}"' in text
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


def test_two_waves_one_positive_retry_and_evidence_package(tmp_path, monkeypatch):
    p = plan()
    active, history = {}, {}
    peak = 0
    scheduler_clock = 100
    attempts = 0
    GATE.write(tmp_path / "run.json", {"status": "RUNNING", "plan_id": p["plan_id"], "started_s": 100,
                                     "attempts": [], "peak_sampled_running": 0, "polls": []})

    def fake_condor(name, *args, **kwargs):
        nonlocal attempts, peak
        assert name == "condor_submit"
        assert args[:4] == ("-terse", "-single-cluster", "-maxjobs", "1")
        record = GATE.read(tmp_path / "run.json")["attempts"][-1]
        assert record["status"] == "intent"
        token = record["token"]
        attempts += 1
        active[token] = {
            "ClusterId": attempts, "ProcId": 0, "GlobalJobId": f"{GATE.SCHEDD}#{attempts}.0#1",
            "JobStatus": 2, "RDFBoundaryDTask": p["jobs"][record["job"]-1]["task_id"],
            "QDate": scheduler_clock, "JobCurrentStartExecutingDate": scheduler_clock + 1,
            "ExitCode": 1 if record["job"] == 1 and record["attempt"] == 1 else 0,
        }
        peak = max(peak, len(active))
        return f"{attempts}.0 - {attempts}.0"

    def tick(_):
        nonlocal scheduler_clock
        scheduler_clock += 20
        for token, ad in active.items():
            if ad["ExitCode"] == 0:
                out = tmp_path / token
                (out / "product").mkdir()
                (out / "product/rows.root").write_bytes(b"trial-only")
                GATE.write(out / "receipt.json", {"status": "verified", "science_id": "c" * 64,
                                                  "token": token, "task_id": ad["RDFBoundaryDTask"]})
            history[token] = dict(ad, JobStatus=4, CompletionDate=scheduler_clock)
        active.clear()

    monkeypatch.setattr(GATE, "now", lambda: scheduler_clock)
    monkeypatch.setattr(GATE.time, "sleep", tick)
    monkeypatch.setattr(GATE, "condor", fake_condor)
    monkeypatch.setattr(GATE, "scheduler_ads", lambda name, _: dict(active if name == "condor_q" else history))
    state = GATE.watch(tmp_path, p, permitted_dispatch=True)
    assert state["status"] == GATE.SUCCESS
    assert peak == 2 and attempts == 5
    assert sum(a["status"] == "verified" for a in state["attempts"]) == 4
    stamp, archive = GATE.package(tmp_path, p).split()
    assert GATE.digest(archive) == stamp
    with GATE.tarfile.open(archive) as bundle:
        assert "summary.json" in bundle.getnames()
        assert not any(name.endswith(".root") for name in bundle.getnames())
    assert GATE.cleanup(tmp_path, p, stamp) == "HTCONDOR_BOUNDARY_D_CAPTURE_OUTPUTS_CLEANED"
    assert not list(tmp_path.glob("*/product"))


def test_core_python_inventory_pins_live_worker_imports(tmp_path, monkeypatch):
    monkeypatch.setattr(GATE, "CORE", tmp_path)
    module = tmp_path / "example.py"
    module.write_text("VALUE = 1\n")
    p = {"core_python_manifest": GATE.core_manifest()}
    GATE.verify_core(p)
    module.write_text("VALUE = 2\n")
    with pytest.raises(ValueError, match="Core capture modules changed"):
        GATE.verify_core(p)


def test_scheduler_ad_names_are_separate_from_worker_hostname(monkeypatch):
    calls = []

    def fake_command(args):
        calls.append(args)
        if "-schedd" in args:
            return GATE.SCHEDD
        if args[0].endswith("/condor_status"):
            return f"slot1@{GATE.CONDOR_MACHINE}"
        return "Condor fixture"

    monkeypatch.setattr(GATE, "command", fake_command)
    assert GATE.scheduler_preflight(plan())["compatible_slot_ads"] == [f"slot1@{GATE.CONDOR_MACHINE}"]
    assert f'Name =?= "{GATE.SCHEDD}"' in calls[0]
    assert calls[1][calls[1].index("-constraint") + 1].startswith(f'Machine =?= "{GATE.CONDOR_MACHINE}"')
    assert GATE.HOST != GATE.CONDOR_MACHINE
