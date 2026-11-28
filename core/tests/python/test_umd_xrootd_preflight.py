import hashlib
import importlib.util
import json
from pathlib import Path
import tarfile
from unittest.mock import Mock

import pytest

from run_bundle import content_digest


example = Path(__file__).resolve().parents[3] / "examples/persisted-boundaries/preflight_umd_xrootd.py"
loader = importlib.util.spec_from_file_location("preflight_umd_xrootd", example)
preflight = importlib.util.module_from_spec(loader)
loader.loader.exec_module(preflight)


def test_dav_metadata_cannot_override_native_access_denial(monkeypatch):
    probe = Mock(side_effect=[{"exit": 54, "output": "[3010] permission denied"},
                              {"exit": 0, "output": "Size: 100663296"}])
    monkeypatch.setattr(preflight, "command", probe)
    status, checks = preflight.metadata({"objects": Mock()}, {})
    assert status == "BLOCKED_XROOTD_ACCESS"
    assert checks["webdav_control"]["exit"] == 0
    assert [call.args[0][0] for call in probe.call_args_list] == ["/usr/bin/xrdfs", "/usr/bin/gfal-stat"]
    assert probe.call_args_list[0].args[0][2:] == ["stat", preflight.CONTROL]


@pytest.mark.parametrize("rows_size,expected", [(21, "REMOTE_BYTE_IDENTITY_REQUIRED"), (20, "BLOCKED_REMOTE_OBJECTS")])
def test_metadata_is_not_content_proof(monkeypatch, rows_size, expected):
    objects = {name: {"lfn": f"/{name}", "bytes": 21} for name in ("source", "rows", "evidence")}
    probe = Mock(side_effect=[{"exit": 0, "output": f"Size: {size}"} for size in (1, 21, rows_size, 21)])
    monkeypatch.setattr(preflight, "command", probe)
    status, checks = preflight.metadata({"objects": objects}, {})
    assert status == expected
    assert checks["rows"]["size_matches"] is (rows_size == 21)
    assert all(call.args[0][2] == "stat" for call in probe.call_args_list)


def test_staged_checks_authorized_objects_independently_of_the_control_file(monkeypatch):
    objects = {name: {"lfn": f"/{name}", "bytes": 21} for name in ("source", "rows", "evidence")}
    probe = Mock(return_value={"exit": 0, "output": "Size: 21"})
    monkeypatch.setattr(preflight, "command", probe)
    status, checks = preflight.metadata({"objects": objects}, {}, staged=True)
    assert status == "REMOTE_BYTE_IDENTITY_REQUIRED"
    assert set(checks) == set(objects)
    assert {call.args[0][-1] for call in probe.call_args_list} == {f"/{name}" for name in objects}


def test_plan_rejects_diverting_url_even_with_a_new_digest(tmp_path):
    objects = {}
    for role in ("source", "rows", "evidence"):
        lfn = f"{preflight.USER_AREA}/rdf-boundary-d-20261128-01234567-89abcdef/{role}"
        objects[role] = {"lfn": lfn, "read": f"root://{preflight.ENDPOINT}/{lfn}",
                         "stage": f"davs://{preflight.ENDPOINT}{lfn}", "bytes": 21, "sha256": "a" * 64}
    doc = {"schema": preflight.SCHEMA, "site": preflight.SITE, "endpoint": preflight.ENDPOINT,
           "edit": preflight.EDIT, "slots": 1, "entries": [[0, 20000]], "objects": objects}
    path = tmp_path / "plan.json"
    pin = content_digest(doc)
    path.write_text(json.dumps({"plan_id": pin, "plan": doc}))
    assert preflight.read_plan(path, pin) == doc
    objects["rows"]["read"] = "file:///data/rows.root"
    changed = content_digest(doc)
    path.write_text(json.dumps({"plan_id": changed, "plan": doc}))
    with pytest.raises(ValueError, match="external pin"):
        preflight.read_plan(path, pin)
    with pytest.raises(ValueError, match="Object route"):
        preflight.read_plan(path, changed)


def test_attestation_archive_excludes_rows_and_binds_sidecars(tmp_path):
    (tmp_path / "attestation").mkdir()
    member = tmp_path / "attestation/labels.txt"
    member.write_bytes(b"Nominal\n")
    release = {"files": {preflight.ROW: "unused", "attestation/labels.txt": hashlib.sha256(member.read_bytes()).hexdigest()}}
    (tmp_path / "product.json").write_text(json.dumps(release))
    destination = tmp_path / "evidence.tar.gz"
    preflight.archive_attestation(tmp_path, release, destination)
    with tarfile.open(destination) as archive:
        assert set(archive.getnames()) == {"product.json", "attestation/labels.txt"}
        assert archive.extractfile("attestation/labels.txt").read() == b"Nominal\n"
    member.write_bytes(b"wrong lane\n")
    with pytest.raises(ValueError, match="changed while archiving"):
        preflight.archive_attestation(tmp_path, release, tmp_path / "invalid.tar.gz")
