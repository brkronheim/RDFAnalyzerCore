import hashlib

import pytest

from rdfplan_resources import verify_model_in_bundle
from run_bundle import BundleError, seal_bundle


def test_model_recovery_rehashes_materialized_bytes(tmp_path):
    root = tmp_path / "archived"
    root.mkdir()
    model = root / "renamed.txt"
    model.write_bytes(b"the consumed model")
    digest = hashlib.sha256(model.read_bytes()).hexdigest()
    manifest = seal_bundle(root)
    assert verify_model_in_bundle(digest, root) == {
        "state": "verified-in-bundle", "sha256": digest,
        "bundle_id": manifest["bundle_id"], "paths": ["renamed.txt"],
    }
    assert verify_model_in_bundle("0" * 64, root)["state"] == "not-in-bundle"
    model.write_bytes(b"different model")
    with pytest.raises(BundleError):
        verify_model_in_bundle(digest, root)


def test_model_in_symlinked_subdirectory_cannot_claim_bundle_ownership(tmp_path):
    root = tmp_path / "bundle"
    model = root / "assets" / "forest"
    model.parent.mkdir(parents=True)
    model.write_bytes(b"same bytes")
    digest = hashlib.sha256(model.read_bytes()).hexdigest()
    seal_bundle(root)
    outside = tmp_path / "outside"
    model.parent.rename(outside)
    model.parent.symlink_to(outside, target_is_directory=True)
    with pytest.raises(BundleError):
        verify_model_in_bundle(digest, root)
