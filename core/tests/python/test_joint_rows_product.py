"""Fail closed on current-request drift and on non-archived row dependencies."""
import json
from pathlib import Path

import pytest

from rdfplan_boundary import identity
from rdfproduction import joint_rows
from rdfproduction.joint_rows_capture import trigger_resources
from run_bundle import file_digest


def test_trigger_recipe_tracks_worker_relative_assets(tmp_path):
    resources = tmp_path / "resources"
    bundle = resources / "bundle"
    subfolder = bundle / "other"
    subfolder.mkdir(parents=True)
    consumed = subfolder / "correction.json"
    consumed.write_text("old")
    recipe = bundle / "trigger.yaml"
    recipe.write_text("- channel: Zee\n  file: other/correction.json\n")
    (actual,) = trigger_resources(recipe, bundle, resources)
    assert actual == consumed
    before = file_digest(actual)
    consumed.write_text("new")
    assert file_digest(next(trigger_resources(recipe, bundle, resources))) != before
    recipe.write_text("- channel: Zee\n  file: ../../external.json\n")
    (tmp_path / "external.json").write_text("wrong")
    with pytest.raises(ValueError, match="Unknown or missing staged trigger"):
        list(trigger_resources(recipe, bundle, resources))


def test_capture_checks_staged_request_before_worker(monkeypatch, tmp_path):
    from rdfproduction import joint_rows_capture

    scope = {"sample": "foreign"}
    lease = type("Lease", (), {"fd_path": Path("/proc/self/fd/99")})()
    monkeypatch.setattr(joint_rows_capture, "lock_upstream", lambda *args, **kwargs: {"settings": {"mode": "sign"}})
    monkeypatch.setattr(joint_rows_capture.subprocess, "run",
                        lambda *args, **kwargs: pytest.fail("Worker launched for stale request"))
    planned = identity({"scope": scope, "lock": {"settings": {"mode": "full"}}})
    with pytest.raises(ValueError, match="since workflow planning"):
        joint_rows_capture.capture(tmp_path / "stale", tmp_path, tmp_path / "worker",
                                   {}, (lease, scope), expected_request=planned)


def test_replay_rejects_live_resource_and_workflow_pin_drift(monkeypatch, tmp_path):
    native = tmp_path / "native"
    native.mkdir()
    saved = {"settings": {}, "resources": {"other/trigger.json": "old"}, "components": {}}
    (native / "capture.json").write_text(json.dumps({"lock": saved}))
    scope = {"sample": "DY"}
    request = {"scope": scope, "lock": saved}
    monkeypatch.setattr(joint_rows, "request_dependencies", lambda _: request)
    joint_rows._verify_current_request(tmp_path, "request.json", scope, identity(request))
    with pytest.raises(ValueError, match="since workflow planning"):
        joint_rows._verify_current_request(tmp_path, "request.json", scope, "f" * 64)
    request["lock"] = {**saved, "resources": {"other/trigger.json": "new"}}
    with pytest.raises(ValueError, match="resources changed: other/trigger.json"):
        joint_rows._verify_current_request(tmp_path, "request.json", scope, None)


def test_product_bytes_and_escaping_symlink_rejected(tmp_path):
    rows = tmp_path / "rows.root"
    rows.write_text("good")
    record = {"files": {"rows.root": file_digest(rows)}}
    joint_rows._verify_members(tmp_path, record)
    rows.write_text("bad")
    with pytest.raises(ValueError, match="member changed: rows.root"):
        joint_rows._verify_members(tmp_path, record)
    rows.unlink()
    sibling = tmp_path / "substitute.root"
    sibling.write_text("good")
    rows.symlink_to(sibling)
    with pytest.raises(ValueError, match="member changed: rows.root"):
        joint_rows._verify_members(tmp_path, record)


@pytest.mark.parametrize("schema", ["rdf-vjet-joint-rows-v1", "rdf-vjet-joint-rows-v3"])
def test_release_rejects_experimental_range_products(tmp_path, schema):
    manifest = {"schema": schema, "format": "root-ttree", "coverage": {}, "lanes": [], "rows": 0,
                "scope_id": "a" * 64, "dependency_sha256": "b" * 64, "files": {}}
    (tmp_path / "product.json").write_text(json.dumps(manifest | {"product_id": identity(manifest)}))
    with pytest.raises(ValueError, match="Unsupported range product schema; recapture"):
        joint_rows.verify_files(tmp_path)


def test_release_rejects_old_copy_per_range_requests(tmp_path):
    path = tmp_path / "request.json"
    path.write_text('{"schema": "rdf-vjet-joint-request-v1"}')
    with pytest.raises(ValueError, match="prepare a source lease"):
        with joint_rows.open_request(path):
            pytest.fail("Legacy range request bypassed the release schema")
