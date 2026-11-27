"""Check whether the exact observed model bytes are recoverable in a supplied run bundle."""
from pathlib import Path
import re

from run_bundle import BundleError, verify_bundle


def verify_model_in_bundle(sha256, bundle_dir):
    """Return current bounded-bundle evidence, or raise on any failed integrity check."""
    if not isinstance(sha256, str) or not re.fullmatch("[0-9a-f]{64}", sha256):
        raise ValueError("Expected a lowercase SHA-256 model digest")
    root = Path(bundle_dir).resolve()
    manifest = verify_bundle(root)
    paths = sorted(path for path, digest in manifest["files"].items() if digest == sha256)
    for path in paths:
        candidate = root / path
        if candidate.resolve() != candidate:
            raise BundleError(f"Model must be materialized inside the bundle: {path}")
    return {"state": "verified-in-bundle" if paths else "not-in-bundle",
            "sha256": sha256, "bundle_id": manifest["bundle_id"], "paths": paths}
