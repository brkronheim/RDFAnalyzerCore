"""Regression checks for the whole-file production records observed on UMD."""

from base64 import urlsafe_b64encode
import json

from run_bundle import content_digest
from rdfproduction.observability import Production, blocking_stages, partition_view, source_view, timing
from rdfproduction.runtime_observation import runtime_report


def write(path, record):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(record))
    return path


def production(tmp_path, *, split=True):
    locator = write(tmp_path / "production.json", {
        "schema": "rdf-production-locator-v1", "production_id": "test",
        "stages": {
            "counters": {"kind": "batch", "run_dir": "run", "record": "index.json",
                         "snakemake_state": ".snakemake"},
            "merge": {"kind": "merge", "index_stage": "counters", "requires": ["counters"],
                      "record": "merge.json"},
            "validation": {"kind": "validation", "requires": ["merge"], "record": "validation.json"},
            "publication": {"kind": "publication", "requires": ["validation"], "record": "release.json"},
        },
        "source": {"admission": "manifest.json", "availability": "probes.json", "catalogue": "catalogue.json",
                   "digest_fields": ["schema", "era", "samples"]},
    })
    files = ["/store/a.root", "/store/b.root"]
    partition = {"tree": "Events", "files": files, "range": None}
    original = "/eos/result/meta_6.root"
    base = {"dataset_name": "DY", "job_count": 1, "jobs": [{"job_index": 6, "global_index": 0}]}
    write(tmp_path / "run/submission_manifest.json", {"datasets": [base]})
    write(tmp_path / "run/submitted.json", {"datasets": [dict(base, cluster_id="4157")]})
    jobs = {}
    state = {}
    if split:
        for slot, cluster, branch in (("6", "4212", 0), ("33", "4213", 1)):
            path = f"/eos/result/meta_6_part{branch}.root"
            jobs[slot] = {"original": original, "partition": dict(partition, files=[files[branch]]),
                          "attempt": [cluster, 0, 1], "outputs": {"meta": path},
                          "signatures": {path: {"size": 10}}}
            state[slot] = {"cluster": cluster, "proc": 0, "status": "done", "retries": 1, "meta": path}
        index = {
            "schema": "rdf-verified-outputs-v1", "validation": "integrity", "partition_count": 1,
            "execution_id": "execution-1", "datasets": {"DY": {"jobs": jobs, "originals": {
                original: {"partition": partition, "global_index": 0, "outputs": {"meta": original}}
            }}},
        }
        index["index_id"] = content_digest(index)
        output = write(tmp_path / "index.json", index)
        write(tmp_path / "run/published_output_index.json", {
            "index_id": index["index_id"], "path": str(output), "accepted_at_epoch": 200,
        })
    else:
        state["6"] = {"cluster": "4157", "proc": 6, "status": "submitted", "retries": 0, "meta": original}
    write(tmp_path / "run/monitor_state.json", {"datasets": {"DY": {"jobs": state}}})
    return locator


def test_split_coverage_and_condor_proc_zero(tmp_path):
    locator = production(tmp_path)
    log = tmp_path / "run/condor_submissions/DY/condor_logs/log_4157_6.stderr"
    log.parent.mkdir(parents=True)
    log.write_text("XrdCl could not open '/store/a.root': Operation expired\n")
    ads = write(tmp_path / "classads.json", [
        {"ClusterId": 4157, "ProcId": 6, "JobStatus": 3, "ExitCode": 134, "QDate": 100,
         "JobCurrentStartDate": 150, "CompletionDate": 160},
        {"ClusterId": 4212, "ProcId": 0, "JobStatus": 4, "ExitCode": 0},
        {"ClusterId": 4213, "ProcId": 0, "JobStatus": 4, "ExitCode": 0},
    ])
    view = Production(locator)
    result = partition_view(view, "counters", "DY", "33", supplied=ads)
    assert result["original_slot"] == "6"
    assert result["coverage"] == "VERIFIED_EXACT_TILING"
    assert [(leaf["slot"], leaf["attempt"][1]) for leaf in result["accepted_leaves"]] == [("6", 0), ("33", 0)]
    assert result["attempts"][0]["fault"] == "XROOTD_TIMEOUT"
    assert result["attempts"][0]["source_files_in_diagnostics"] == ["/store/a.root"]
    stage = view.view(supplied=ads)["counters"]
    assert stage["expected_original_partitions"] == 1
    assert stage["accepted_leaves"] == 2
    assert stage["timestamps"]["accepted"] == {"epoch": 200, "source": "explicit_event"}


def test_hold_and_publication_are_distinct(tmp_path):
    locator = production(tmp_path, split=False)
    ads = write(tmp_path / "classads.json", [
        {"ClusterId": 4157, "ProcId": 6, "JobStatus": 5, "HoldReason": "OnExitHold",
         "QDate": 10, "JobCurrentStartDate": 40, "CompletionDate": 50},
    ])
    view = Production(locator)
    stages = view.view(supplied=ads)
    assert stages["counters"]["reason"] == "ATTEMPT_AWAITING_CONTROLLER_DECISION"
    assert stages["publication"]["status"] == "BLOCKED"
    assert set(blocking_stages(stages, "publication")) == {"counters", "merge", "validation"}
    assert timing(stages, 300)["counters"]["queue_median_seconds"] == 30
    detail = partition_view(Production(locator), "counters", "DY", "6", supplied=ads)
    assert detail["attempts"][0]["fault"] == "SCHEDULER_HOLD"
    assert detail["attempts"][0]["hold_reason"] == "OnExitHold"
    assert detail["coverage"] == "NOT_VERIFIED"


def test_stale_index_is_not_accepted(tmp_path):
    locator = production(tmp_path)
    write(tmp_path / "run/execution_identity.json", {"execution_id": "another-execution"})
    view = Production(locator)
    assert view.view()["counters"]["accepted_leaves"] == 0
    assert "different execution" in view.issues[0]["reason"]


def test_snakemake_metadata_time_is_labeled(tmp_path):
    locator = production(tmp_path)
    encoded = urlsafe_b64encode(str(tmp_path / "index.json").encode()).decode()
    write(tmp_path / ".snakemake/metadata" / encoded, {
        "rule": "batch", "input": ["stage.spec.json"], "starttime": 70, "endtime": 199,
    })
    result = Production(locator).view()["counters"]
    assert result["snakemake"]["inputs"] == ["stage.spec.json"]
    assert result["timestamps"]["stage_finished"]["source"] == "snakemake_output_mtime"


def test_probe_and_scientific_exclusion_are_independent(tmp_path):
    locator = production(tmp_path)
    unsigned = {"schema": "sample-admission", "era": "2024", "samples": {
        "donor": {"status": "INVALID", "expected": ["/store/a.root", "/store/b.root"], "accepted": [],
                  "quarantined": ["/store/a.root"], "invalidated": ["/store/b.root"]},
    }}
    write(tmp_path / "manifest.json", dict(unsigned, source_id=content_digest(unsigned)))
    write(tmp_path / "catalogue.json", [{"matches": {"/store/a.root": {"is_file_valid": 1}}}])
    write(tmp_path / "probes.json", {"files": {"/store/a.root": {
        "rucio": {"rses": {"disk": "replica"}}, "attempts": [{"ok": False}],
    }}})
    blocked = source_view(Production(locator), file="/store/a.root")
    assert blocked["source_digest_matches"]
    assert blocked["catalogue_valid_entries"] == blocked["with_advertised_replicas"] == 1
    assert blocked["readable_probed_files"] == 0
    assert blocked["matches"][0]["manifest_membership"] == "quarantined"
    sibling = source_view(Production(locator), file="/store/b.root")["matches"][0]
    assert sibling["manifest_membership"] == "invalidated" and sibling["accessibility_and_replica_evidence"] is None


def test_runtime_mismatch_is_an_error(monkeypatch):
    from types import SimpleNamespace
    import sys

    monkeypatch.setitem(sys.modules, "ROOT", SimpleNamespace(
        __file__="fixture", gROOT=SimpleNamespace(GetVersion=lambda: "6.38/00")))
    report = runtime_report("merge", require_root="6.40.04")
    assert report["root"]["pyroot_version"] == "6.38.00"
    assert report["errors"] == ["PyROOT 6.38.00 does not match required 6.40.04"]


def test_relative_snakemake_target_with_incomplete_second_output(tmp_path):
    locator = production(tmp_path)
    spec = json.loads(locator.read_bytes())
    spec["stages"]["multi_output"] = {
        "kind": "rule", "outputs_are_gate": True, "outputs": ["one", "two"], "snakemake_state": ".snakemake",
    }
    write(locator, spec)
    for path in ("one", "two"):
        (tmp_path / path).touch()
    encoded = urlsafe_b64encode(b"two").decode()
    write(tmp_path / ".snakemake/incomplete" / encoded, {"external_jobid": None})
    result = Production(locator).view()["multi_output"]
    assert result["status"] == "INCOMPLETE"
    assert result["snakemake"]["incomplete_outputs"] == ["two"]


def test_scheduler_can_precede_monitor_slots(tmp_path):
    locator = production(tmp_path, split=False)
    (tmp_path / "run/monitor_state.json").unlink()
    ads = write(tmp_path / "classads.json", [{"ClusterId": 4157, "ProcId": 6, "JobStatus": 2}])
    stage = Production(locator).view(supplied=ads)["counters"]
    assert stage["status"] == "RUNNING"
    assert stage["partition_states"] == {"RUNNING": 1}


def test_offline_running_is_only_controller_recorded(tmp_path):
    locator = production(tmp_path, split=False)
    write(tmp_path / "run/monitor_state.json", {"datasets": {"DY": {"jobs": {
        "6": {"cluster": "4157", "proc": 6, "status": "running", "retries": 0},
    }}}})
    assert Production(locator).view()["counters"]["status"] == "RUNNING_RECORDED"


def test_stage_runtime_rejects_before_command_launch(tmp_path):
    import sys

    from rdfproduction.cli import main

    receipt = tmp_path / "stage.json"
    sentinel = tmp_path / "ran"
    child = [sys.executable, "-c", f"open({str(sentinel)!r}, 'w').close()"]
    assert main(["stage-run", "fit", "--record", str(receipt), "--module", "unavailable_rdf_fixture", "--", *child]) == 1
    assert not sentinel.exists()
    failure = json.loads(receipt.read_text())
    assert [event["kind"] for event in failure["events"]] == ["LAUNCHED", "RUNTIME_REJECTED"]
    assert failure["runtime"]["errors"]

    assert main(["stage-run", "fit", "--record", str(receipt), "--runnable-at", "1", "--", *child]) == 0
    assert sentinel.exists()
    complete = json.loads(receipt.read_text())
    assert [event["kind"] for event in complete["events"]] == ["RUNNABLE", "LAUNCHED", "STARTED", "EXITED"]
    assert complete["events"][-1]["exit_code"] == 0


def test_lifecycle_is_used_for_intervals_not_scientific_acceptance(tmp_path):
    locator = production(tmp_path, split=False)
    spec = json.loads(locator.read_text())
    spec["stages"]["future"] = {"kind": "rule", "outputs": ["expected"], "outputs_are_gate": True,
                                "lifecycle_record": "lifecycle.json"}
    write(locator, spec)
    from rdfproduction.stage_lifecycle import SCHEMA, event

    write(tmp_path / "lifecycle.json", {"schema": SCHEMA, "stage": "future", "events": [
        event("RUNNABLE", "workflow_dispatcher", epoch=10),
        event("LAUNCHED", "workflow_rule", epoch=20),
        event("STARTED", "stage_launcher", epoch=21),
        event("EXITED", "stage_launcher", epoch=33, exit_code=0),
    ]})
    view = Production(locator)
    stages = view.view()
    assert stages["future"]["status"] != "ACCEPTED"
    assert stages["future"]["timestamps"]["runnable"]["source"] == "explicit_event"
    assert timing(stages, view.observed)["future"]["runnable_to_launch"]["seconds"] == 10
    assert timing(stages, view.observed)["future"]["measured_stage_execution"]["seconds"] == 12


def test_partition_statistics_uses_bound_retry_stdout(tmp_path):
    from rdfproduction.partition_statistics import partition_stats

    locator = production(tmp_path)
    log = tmp_path / "run/condor_submissions/DY/condor_logs/resub_6_retry1_part0_4212_0.stdout"
    log.parent.mkdir(parents=True)
    log.write_text(
        "[InputCache] reading statistics tree=Events file=/store/a.root tree_entries=25 last_loaded_entry=24\n"
        "[XrdAdaptor] read-traffic winning_bytes=500 foreground_read_us=2000000 stall_hedges=2 hedge_wins=1\n"
        "[XrdAdaptor] read-audit-summary windows=5 stalled_windows=2 stalls_without_eligible_standby=1\n"
        "[XrdAdaptor] read-audit-site site=fixture requests=3 response_mb_s=1.25\n"
    )
    ads = write(tmp_path / "classads.json", [
        {"ClusterId": 4212, "ProcId": 0, "JobStatus": 4, "ExitCode": 0, "Out": str(log),
         "RemoteWallClockTime": 100, "QDate": 10, "JobCurrentStartDate": 30},
    ])
    data = partition_stats(Production(locator), "counters", "DY", 60, True, supplied=ads)
    summary = data["samples"]["DY"]
    assert summary["timed_successes"] == summary["above_target"] == 1
    assert summary["median_input_entries"] == 25
    accepted = next(row for row in data["attempts"] if row["cluster"] == "4212")
    assert accepted["accepted"] and accepted["remote_winning_bytes"] == 500
    assert accepted["foreground_read_seconds"] == 2 and accepted["queue_wait_seconds"] == 20
    assert accepted["xrd_response_counts"] == {"stall_hedges": 2, "hedge_wins": 1}
    assert accepted["xrd_audit"]["stalls_without_eligible_standby"] == 1
    assert accepted["xrd_audit_sites"]["fixture"]["response_mb_s"] == 1.25
    assert accepted["xrd_foreground_fraction"] == 0.02


def test_successful_child_is_not_retried_for_missing_observation(tmp_path, monkeypatch):
    import sys
    import pytest

    from rdfproduction import stage_lifecycle

    write_json = stage_lifecycle.write_json

    def lose_exit_evidence(path, record):
        if record["events"][-1]["kind"] == "EXITED":
            raise OSError("operational filesystem unavailable")
        write_json(path, record)

    monkeypatch.setattr(stage_lifecycle, "write_json", lose_exit_evidence)
    with pytest.warns(RuntimeWarning, match="could not record child exit"):
        assert stage_lifecycle.run_checked_stage("validate", tmp_path / "runtime.json",
                                                 [sys.executable, "-c", "pass"], runtime_options={}) == 0


def test_deferred_retry_is_not_inferred_from_condor(tmp_path):
    locator = production(tmp_path, split=False)
    write(tmp_path / "run/monitor_state.json", {"datasets": {"DY": {"jobs": {
        "6": {"cluster": "4157", "proc": 6, "status": "retry_deferred", "retries": 0},
    }}}})
    ads = write(tmp_path / "ads.json", [{"ClusterId": 4157, "ProcId": 6, "JobStatus": 3}])
    stage = Production(locator).view(supplied=ads)["counters"]
    assert stage["status"] == "RETRYING" and stage["reason"] == "WAITING_QUEUE_ADMISSION"


def test_preflight_uses_configured_combine_executable(tmp_path):
    executable = tmp_path / "test-combine"
    executable.write_text('#!/bin/sh\n[ "$1" = --version ] && echo "Combine fixture"\n')
    executable.chmod(0o700)
    good = runtime_report("fit", combine_executable=str(executable))
    assert good["errors"] == []
    assert good["combine"]["version"] == ["Combine fixture"]
    bad = runtime_report("fit", combine_executable=str(tmp_path / "missing"))
    assert bad["errors"] and bad["combine"] is None
