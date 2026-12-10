"""Exercise the installed capture preflight without launching event processing."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from rdfproduction import execute_preflight, joint_rows_capture as native, joint_rows_whole as whole
from rdfproduction import joint_rows_shard_plan as planner, prepared_input as prepared
from run_bundle import content_digest, file_digest, write_json
from test_joint_rows_shard_plan import build


def fixture(root):
    stage = root / "stage"
    (stage / "resources/bundle/assets").mkdir(parents=True)
    resource = stage / "resources/bundle/assets/input.txt"
    resource.write_text("Pinned payload")
    worker = shutil.copy2("/usr/bin/true", root / "worker")
    files, inputs = [], {}
    for number in (1, 2):
        source = root / f"source-{number}.root"
        source.write_bytes(f"A prepared source fixture {number}".encode())
        fid = file_digest(source)
        files.append(dict(sha256=fid, tree="Events", entries=11, bytes=source.stat().st_size, era="preEE"))
        inputs[fid] = source

    plan = build(root, "preflight", files, {"max_files": 2})
    plan_path = root / "plan.json"
    planner.write_plan(plan_path, plan)
    requests, stores = {}, []
    for number, member in enumerate(plan["shards"][0]["members"]):
        sha = member["file_id"].partition("#")[0]
        pid = member["partition_id"]
        source = inputs[sha]
        scope = prepared.ledger_input(root / "preflight.sqlite", plan["controller_plan_digest"], pid, era="preEE",
                                      entries=11, size=source.stat().st_size)
        store = root / f"store-{number}"
        stores.append(store)
        pin = prepared.prepare_source(source, store, scope, tree_entries=lambda *_: 11)
        lease = prepared.create_range_lease(store, pin, scope)
        lease_id = content_digest(lease)
        scope_path, lease_path = root / f"scope-{number}.json", root / f"lease-{number}.json"
        write_json(scope_path, scope)
        write_json(lease_path, lease)
        config = dict(sample="dy", era="preEE", treeList="Events", enableSkim="false", vjetJointHistogramCampaign="true",
                      normalizationMode="post_job", threads="1")
        config_path, request_path = root / f"config-{number}.json", root / f"request-{number}.json"
        write_json(config_path, config)
        write_json(request_path, dict(schema="rdf-vjet-joint-request-v2", stage=str(stage), worker=str(worker),
                                      template=str(config_path), source_locator=str(source), scope=str(scope_path),
                                      scope_id=content_digest(scope), store=str(store), lease=str(lease_path),
                                      lease_id=lease_id))
        with prepared.open_range_lease(store, lease, lease_id, scope) as held:
            lock = native.lock_upstream(stage, worker, config | {"fileList": held.fd_path},
                                        native.locked_runtime(), (held, scope))
        requests[pid] = {"request": str(request_path), "request_id": content_digest({"scope": scope, "lock": lock})}
    path = root / "requests.json"
    write_json(path, requests)
    whole.recipes(plan_path, plan["plan_id"], path, content_digest(requests), root / "tasks")
    task_file = root / "tasks" / f"{plan['shards'][0]['shard_id']}.json"
    return task_file, whole.leaf.read(task_file)["task_id"], stores, resource


def test_preflight_checks_exact_live_inputs_without_capture(tmp_path, monkeypatch):
    task, task_id, stores, resource = fixture(tmp_path)
    destination = tmp_path / "future" / "product"
    run = native.subprocess.run

    def inspect_dependencies(args, **kwargs):
        assert args[0] == "/usr/bin/ldd", "A preflight launched a capture executable"
        return run(args, **kwargs)

    monkeypatch.setattr(native.subprocess, "run", inspect_dependencies)
    report = whole.preflight(task, task_id, destination)
    assert report["sources"] == 2
    assert report["full_source_hashes"] == 0
    assert not destination.parent.exists()

    old = resource.read_text()
    resource.write_text("Changed payload")
    with pytest.raises(ValueError, match="upstream request differs"):
        whole.preflight(task, task_id, destination)
    resource.write_text(old)

    def deny_source(path, flags, *args, **kwargs):
        if Path(path) == stores[0] / "input.root":
            raise PermissionError("inaccessible prepared fixture")
        return original_open(path, flags, *args, **kwargs)

    original_open = prepared.os.open
    with monkeypatch.context() as access:
        access.setattr(prepared.os, "open", deny_source)
        with pytest.raises(ValueError, match="Prepared source is unavailable.*inaccessible prepared fixture"):
            whole.preflight(task, task_id, destination)
    (stores[0] / "input.root").unlink()
    with pytest.raises(ValueError, match="Prepared source is unavailable"):
        whole.preflight(task, task_id, destination)


def test_execute_paths_reject_private_launch_material_and_unavailable_publication(tmp_path, monkeypatch):
    roots = (Path("/"),)
    for private in ("/tmp/launcher", "/var/tmp/launcher"):
        with pytest.raises(ValueError, match="private scratch"):
            execute_preflight.visible_path(private, "Runtime", roots)
    with pytest.raises(ValueError, match="outside the declared"):
        execute_preflight.visible_path("/usr/bin/true", "Launcher", (Path("/home"),))
    target = tmp_path / "product"
    target.mkdir()
    with pytest.raises(ValueError, match="already exists"):
        execute_preflight.check_destination(target, ())
    def denied(**kwargs):
        raise PermissionError("read-only filesystem")
    monkeypatch.setattr(execute_preflight, "TemporaryDirectory", denied)
    with pytest.raises(ValueError, match="staging/publication is unavailable"):
        execute_preflight.check_destination(tmp_path / "new-product", ())


def test_failed_capture_reports_the_native_exit_and_last_log(tmp_path):
    (tmp_path / "resources/bundle").mkdir(parents=True)
    log = tmp_path / "worker.log"
    command = ["/usr/bin/false"]
    with pytest.raises(ValueError, match="Native Boundary D capture exited with status 1"):
        native.run_worker(command, stage=tmp_path, log=log, runtime={}, pass_fds=())
    command = ["/bin/sh", "-c", "echo 'missing worker lane'; exit 9"]
    with pytest.raises(ValueError, match="missing worker lane"):
        native.run_worker(command, stage=tmp_path, log=log, runtime={}, pass_fds=())


def test_worker_command_requires_explicit_roots_and_runs_preflight_first(monkeypatch, capsys):
    calls = []
    inputs = ("task", "a" * 64, "product")

    def check(*args, **kwargs):
        calls.append(("preflight", args, kwargs))
        raise ValueError("prepared store missing")

    def save(*args, **kwargs):
        calls.append(("capture", args, kwargs))
        return {"result": "captured"}

    monkeypatch.setattr(whole, "preflight", check)
    monkeypatch.setattr(whole, "capture", save)
    for mode in ("preflight", "capture-shared"):
        with pytest.raises(SystemExit) as error:
            whole.main([mode, *inputs])
        assert error.value.code == 2
        assert "--shared-root" in capsys.readouterr().err
    assert calls == []

    with pytest.raises(SystemExit) as error:
        whole.main(["capture-shared", *inputs, "--shared-root", "/data"])
    assert error.value.code == 1
    assert "prepared store missing" in capsys.readouterr().err
    assert [entry[0] for entry in calls] == ["preflight"]
    calls.clear()

    def proceed(*args, **kwargs):
        calls.append(("preflight", args, kwargs))
        return {"sources": 2}

    monkeypatch.setattr(whole, "preflight", proceed)
    whole.main(["capture-shared", *inputs, "--shared-root", "/data"])
    assert json.loads(capsys.readouterr().out) == {"result": "captured", "execute_preflight": {"sources": 2}}
    assert calls == [(mode, inputs, {"mount_origins": None, "execute_roots": ["/data"]})
                     for mode in ("preflight", "capture")]

    calls.clear()
    whole.main(["capture", *inputs])
    assert calls == [("capture", inputs, {})]


def test_installed_preflight_in_private_scratch(tmp_path, monkeypatch):
    install = os.environ.get("RDF_INSTALLED_EXECUTE_PREFLIGHT")
    if not install or not shutil.which("bwrap") or tmp_path.is_relative_to("/tmp"):
        pytest.skip("Needs an execute-visible install and fixture root to test a private mount namespace")
    python = str(Path(sys.executable).resolve())
    monkeypatch.setenv("PYTHONPATH", str(Path(install) / "python"))
    task, task_id, stores, _ = fixture(tmp_path)
    origins = prepared.mount_origins(stores)
    origin_path = tmp_path / "mounts.json"
    write_json(origin_path, origins)
    argv = [shutil.which("bwrap"), "--unshare-user", "--uid", str(os.getuid()), "--gid", str(os.getgid()),
            "--bind", "/", "/", "--tmpfs", "/tmp", "--chdir", str(tmp_path), "--", python,
            "-m", "rdfproduction.joint_rows_whole", "preflight", str(task), task_id, str(tmp_path / "product"),
            "--shared-root", str(install), "--shared-root", str(tmp_path), "--shared-root", "/usr",
            "--shared-root", str(Path(python).parent)]
    rejected = subprocess.run(argv, capture_output=True, text=True)
    assert rejected.returncode == 1 and "filesystem or boot changed" in rejected.stderr
    options = ["--mount-origins", str(origin_path), "--mount-origins-id", content_digest(origins)]
    report = json.loads(subprocess.check_output(argv + options, text=True))
    assert report["schema"] == "rdf-persisted-capture-preflight-v1"
    assert report["sources"] == 2
    assert report["full_source_hashes"] == 0
    assert not (tmp_path / "product").exists()
    rejected = subprocess.run(argv + options[:-1] + ["a" * 64], capture_output=True, text=True)
    assert rejected.returncode == 1 and "mount origins differ from their pin" in rejected.stderr
