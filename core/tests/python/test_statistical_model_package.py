import shutil

import pytest

from statistical_inference.model_package import ModelPackage, write_manifest


def test_relative_authentication_and_selective_access(tmp_path):
    original = tmp_path / "original"
    original.mkdir()
    (original / "contract.json").write_text("{}")
    (original / "large.root").write_bytes(b"original ROOT result")
    pin = write_manifest(original, model="test", artifacts={
        "contract": "contract.json", "result": "large.root",
    }, backends={"rabbit": {"status": "recorded"}})
    relocated = tmp_path / "relocated"
    shutil.copytree(original, relocated)
    (relocated / "large.root").write_bytes(b"changed ROOT result")
    package = ModelPackage(relocated, pin)
    assert package.describe()["model"] == "test"
    with package.open("contract") as stream:
        assert stream.read() == b"{}"
    with pytest.raises(ValueError, match="Changed statistical artifact result"):
        with package.open("result"):
            pass
    with pytest.raises(ValueError, match="pinned identity"):
        ModelPackage(relocated, "unknown")


def test_paths_must_resolve_inside_package(tmp_path):
    directory = tmp_path / "package"
    directory.mkdir()
    outside = tmp_path / "outside"
    outside.write_bytes(b"unqualified")
    (directory / "link").symlink_to(outside)
    for name in ("../outside", str(outside), "link"):
        with pytest.raises(ValueError, match="package"):
            write_manifest(directory, model="test", artifacts={"contract": name}, backends={})
