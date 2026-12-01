import json
import re
from pathlib import Path
import shutil
import subprocess

import pytest

from rdfproduction import condor_site
from rdfproduction.condor_submission import submit_skim_batches


def test_site_selection_and_explicit_override(tmp_path):
    assert condor_site.select_backend("auto", tmp_path, "hepcms-rubin.umd.edu") == "standard"
    assert condor_site.select_backend("auto", tmp_path, "lxplus123.cern.ch") == "standard"
    assert condor_site.select_backend("auto", "/eos/user/a/analyst", "hepcms-rubin.umd.edu") == "standard"
    assert condor_site.select_backend("auto", "/eos/user/a/analyst", "lxplus123.cern.ch") == "eossubmit"
    assert condor_site.select_backend("eossubmit", "/eos/user/a/analyst", "controller") == "eossubmit"
    with pytest.raises(ValueError, match="requires an EOS"):
        condor_site.select_backend("eossubmit", tmp_path, "lxplus123.cern.ch")
    with pytest.raises(ValueError, match="standard schedds reject EOS"):
        condor_site.select_backend("standard", "/eos/user/a/analyst", "lxplus123.cern.ch")


@pytest.fixture
def fixture(monkeypatch, tmp_path):
    eos = tmp_path / "eos"
    eos.mkdir()
    job_area = eos / "production"
    job_area.mkdir()
    monkeypatch.setattr(condor_site, "is_eos", lambda path: Path(path).is_relative_to(eos))
    worker = job_area / "run.sh"
    worker.write_text("#!/bin/sh\nexit 0\n")
    worker.chmod(0o755)
    for index in range(2):
        directory = job_area / f"job_{index}"
        directory.mkdir()
        (directory / "submit.yaml").write_text("fixture: true\n")
    (job_area / "worker.tar.gz").touch()
    (job_area / "logs").mkdir()
    (job_area / "out").mkdir()
    submit = """executable = run.sh
log = logs/event.$(ClusterId)
output = logs/stdout.$(Process)
error = logs/stderr.$(Process)
should_transfer_files = yes
when_to_transfer_output = on_exit
transfer_input_files = job_$(Process)/submit.yaml,worker.tar.gz
transfer_output_files = result.txt,nested/result.txt
transfer_output_remaps = "result.txt=out/flat_$(Process).txt;nested/result.txt=out/nested_$(Process).txt"
queue 2
"""
    return job_area, submit


def test_generated_eos_classad_from_non_eos_directory(fixture, tmp_path):
    if not shutil.which("condor_submit"):
        pytest.skip("HTCondor executable not installed")
    area, raw = fixture
    raw = raw.replace("out/nested_$(Process).txt", str(area / "out/nested_$(Process).txt"))
    path = area / "job.sub"
    path.write_text(condor_site.validate_eos_submit(raw, area, indices=range(2)))
    result = subprocess.run(["condor_submit", "-dry-run", "ads.txt", str(path)],
                            cwd=tmp_path, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    ads = (tmp_path / "ads.txt").read_text()

    def values(key):
        return re.findall(rf"^{key}\s*=\s*(.+)$", ads, re.MULTILINE)

    assert values("Iwd") == [json.dumps(str(area))]
    assert values("Cmd") == [json.dumps(str(area / "run.sh"))]
    assert values("PreserveRelativePaths") == ["true"]
    assert f"{area}/out/nested_0.txt" in ads
    assert f"{area}/job_1/submit.yaml" in ads
    assert values("UserLog") and len(set(values("UserLog"))) == 1
    assert "stderr.0" in ads and "stderr.1" in ads


@pytest.mark.parametrize("replace, replacement, reason", [
    ("worker.tar.gz", "/afs/cern.ch/example", "/afs"),
    ("worker.tar.gz", "logs", "requires a regular file"),
    ("event.$(ClusterId)", "event.$(Process)", "shared by the entire cluster"),
    ("worker.tar.gz", "job_$(Process)/missing.yaml", "missing path"),
    ("out/nested_$(Process).txt", "/tmp/result.txt", "must resolve to EOS"),
])
def test_invalid_eos_paths_fail_before_submission(fixture, replace, replacement, reason, monkeypatch):
    area, raw = fixture
    path = area / "job.sub"
    path.write_text(raw.replace(replace, replacement))
    manifest = area / "submission_manifest.json"
    manifest.write_text(json.dumps({"datasets": [{"dataset_name": "fixture", "job_count": 2,
        "submission_dir": str(area), "submit_path": str(path)}]}))
    calls = []
    monkeypatch.setattr(subprocess, "run", lambda *args, **kwargs: calls.append(args))
    with pytest.raises(ValueError, match=reason):
        submit_skim_batches(manifest, area / "submitted.json", mode="eossubmit", validate=lambda: None, publish=print)
    assert not calls
    assert not (area / "submission_journal.json").exists()


def test_eos_submit_receipt_binds_actual_schedd(fixture, monkeypatch):
    import os
    import pwd

    area, raw = fixture
    path = area / "job.sub"
    (area / "condor_logs").mkdir()
    raw = re.sub(r"(?m)^transfer_output_files = .*$", "transfer_output_files = submit_config.yaml", raw)
    raw = re.sub(r"(?m)^transfer_output_remaps = .*$",
                 'transfer_output_remaps = "submit_config.yaml=condor_logs/returned_$(Cluster)_$(Process)_submit_config.yaml"', raw)
    raw += 'environment = "CONDOR_PROC=$(Process) CONDOR_CLUSTER=$(Cluster)"\n'
    path.write_text(raw)
    manifest = area / "submission_manifest.json"
    manifest.write_text(json.dumps({"datasets": [{"dataset_name": "fixture", "job_count": 2,
        "submission_dir": str(area), "submit_path": str(path)}]}))
    owner = pwd.getpwuid(os.getuid()).pw_name
    messages = []
    calls = []

    def run(command, **kwargs):
        calls.append(command)
        executable = command[0]
        if executable == "bash":
            return subprocess.CompletedProcess(command, 0, stdout=b"login output\0TEST_CONDOR_ROUTE=eos\0")
        assert kwargs["env"] == {"TEST_CONDOR_ROUTE": "eos"}
        if executable == "condor_config_val":
            stdout = "alias.cern.ch\n"
        elif executable == "condor_status":
            stdout = '[{"Name":"actual.cern.ch"}]'
        elif executable == "condor_submit":
            assert command[1:3] == ["-name", "actual.cern.ch"]
            submit = Path(command[-1]).read_text()
            assert submit.startswith(f"initialdir = {area}\n")
            assert "transfer_output_remaps" not in submit
            assert "transfer_output_files = condor_logs/returned_$(Cluster)_$(Process)_submit_config.yaml" in submit
            stdout = "42.0 - 42.1"
        else:
            journal = json.loads((area / "submission_journal.json").read_text())
            batch_id = journal["batches"]["fixture"]["id"]
            assert command[1:3] == ["-name", "actual.cern.ch"]
            stdout = json.dumps([{"RDFSubmissionId": batch_id, "Owner": owner, "ClusterId": 42,
                                  "ProcId": proc, "GlobalJobId": f"actual.cern.ch#42.{proc}#1"}
                                 for proc in (0, 1)])
        return subprocess.CompletedProcess(command, 0, stdout=stdout)

    monkeypatch.setattr(subprocess, "run", run)
    receipt = area / "submitted.json"
    submit_skim_batches(manifest, receipt, mode="eossubmit", validate=lambda: None, publish=messages.append)
    data = json.loads(receipt.read_text())
    assert data["scheduler"]["schedd"] == "actual.cern.ch"
    assert data["datasets"][0]["cluster_id"] == "42"
    assert "condor_q -name actual.cern.ch 42" in " ".join(messages)
    assert "TEST_CONDOR_ROUTE" not in os.environ
    assert condor_site.current_scheduler() is None
    assert [row[0] for row in calls] == [
        "bash", "condor_config_val", "condor_status", "condor_submit", "condor_q"]
