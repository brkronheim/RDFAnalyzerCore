import hashlib
import json
import shutil
import sys

import pytest

from statistical_inference.portable_model import PortableModel, write_manifest


def test_scientific_identity_survives_relocation_and_hint_change(tmp_path):
    root = tmp_path / "one"
    root.mkdir()
    (root / "reader.py").write_text(
        "import json, pathlib, sys\n"
        "paths = json.loads(pathlib.Path(sys.argv[1]).read_text())\n"
        "pathlib.Path('result.txt').write_bytes(pathlib.Path(paths['bank']).read_bytes())\n"
    )
    bank = tmp_path / "external.raw"
    bank.write_bytes(b"science")
    pin_data = {"size": 7, "sha256": hashlib.sha256(b"science").hexdigest(),
                "schema": "raw-test", "needed_for": ["fit"], "hint": "Archive A"}
    options = dict(model="test", level="referenced", artifacts={"reader": "reader.py"},
                   scientific_roles=["bank"], backends={},
                   entrypoints={"evaluate": {"script": "reader", "requires": ["bank"], "args": ["{resolution}"]}},
                   external={"bank": pin_data})
    pin = write_manifest(root, **options)
    relocated = tmp_path / "unrelated"
    shutil.copytree(root, relocated)
    model = PortableModel(relocated, pin)
    assert model.describe()["artifacts"]["bank"]["hint"] == "Archive A"
    assert not (relocated / "result.txt").exists()
    with pytest.raises(ValueError, match="Missing artifact bank.*Archive A"):
        model.verify(["bank"])
    receipt = model.run("evaluate", tmp_path / "out", python=sys.executable, external={"bank": bank})
    assert receipt["exit_code"] == 0
    assert receipt["outputs"]["result.txt"] == pin_data["sha256"]
    assert json.loads((tmp_path / "out/reproduction-receipt.json").read_text()) == receipt
    pin_data["hint"] = "Archive B"
    repinned = PortableModel(relocated, write_manifest(relocated, **options))
    assert repinned.package_id != model.package_id
    assert repinned.science_id == model.science_id
    bank.write_bytes(b"touched")
    with pytest.raises(ValueError, match="Changed artifact bank"):
        model.run("evaluate", tmp_path / "rejected", python=sys.executable, external={"bank": bank})
    assert not (tmp_path / "rejected").exists()


def test_manifest_rejects_escape_and_undeclared_roles(tmp_path):
    outside = tmp_path / "outside.py"
    outside.write_text("print('unsafe')")
    root = tmp_path / "package"
    root.mkdir()
    (root / "link.py").symlink_to(outside)
    options = dict(model="test", level="self-contained",
                   scientific_roles=["script"], backends={},
                   entrypoints={"run": {"script": "script", "requires": [], "args": ["{artifact:missing}"]}})
    with pytest.raises(ValueError, match="outside the package"):
        write_manifest(root, artifacts={"script": "link.py"}, **options)
    with pytest.raises(ValueError, match="package-relative"):
        write_manifest(root, artifacts={"script": "../outside.py"}, **options)
    (root / "script.py").write_text("raise AssertionError('must be opt-in')")
    with pytest.raises(ValueError, match="Undeclared argument"):
        write_manifest(root, artifacts={"script": "script.py"}, **options)


def test_likelihood_code_changes_identity_and_reproduction_flags_package_edits(tmp_path):
    root = tmp_path / "package"
    root.mkdir()
    recipe = root / "recipe.py"
    recipe.write_text("pass\n")
    (root / "data.txt").write_text("fixed data")
    options = dict(model="local", level="self-contained",
                   artifacts={"recipe": "recipe.py", "data": "data.txt"},
                   scientific_roles=["recipe", "data"], backends={},
                   entrypoints={"evaluate": {"script": "recipe", "requires": []}})
    first = PortableModel(root, write_manifest(root, **options))
    recipe.write_text("from pathlib import Path\nPath(__file__).with_name('data.txt').write_text('changed')\n")
    second = PortableModel(root, write_manifest(root, **options))
    assert first.science_id != second.science_id
    with pytest.raises(ValueError, match="package inventory changed"):
        second.run("evaluate", tmp_path / "out", python=sys.executable)
    receipt = json.loads((tmp_path / "out/reproduction-receipt.json").read_text())
    assert receipt["package_changed"] is True
