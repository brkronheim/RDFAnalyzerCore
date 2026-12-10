#!/usr/bin/env python3
"""Materialize or verify the CMS revision selected for this Core release."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import tempfile


def main(argv=None):
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", help="Git URL, local repository, or Git bundle for a new checkout")
    parser.add_argument("--revision", help="Request a specific commit, tag, or Git revision")
    parser.add_argument("--destination", type=Path, default=root / "extensions/cms")
    args = parser.parse_args(argv)
    lock = json.loads((root / "extensions/cms.lock.json").read_text())
    repository = args.repository or lock["repository"]
    revision = args.revision or lock["revision"]

    def resolve_revision(git):
        result = subprocess.run(
            [*git, "rev-parse", "--verify", "--end-of-options", f"{revision}^{{commit}}"],
            capture_output=True, text=True,
        )
        if result.returncode:
            parser.error(f"CMS revision {revision!r} is unavailable in this repository")
        return result.stdout.strip()

    def require_compatible(checkout):
        manifest = json.loads((checkout / "rdf-extension.json").read_text())
        if manifest["core_api_version"] != lock["core_api_version"]:
            parser.error("CMS extension has an incompatible framework API")

    destination = args.destination.resolve()
    if destination.exists():
        git = ["git", "-C", str(destination)]
        result = subprocess.run([*git, "rev-parse", "--show-toplevel"],
                                text=True, capture_output=True)
        if result.returncode or Path(result.stdout.strip()).resolve() != destination:
            parser.error(f"Destination exists and is not a separate repository: {destination}")
        expected = resolve_revision(git)
        head = subprocess.check_output([*git, "rev-parse", "HEAD"], text=True).strip()
        if head != expected:
            parser.error(f"Existing checkout is at {head}, expected {revision}; leaving it untouched")
        require_compatible(destination)
        print(f"CMS checkout ready at {destination} ({head})")
        return
    destination.parent.mkdir(parents=True, exist_ok=True)
    # Failed downloads cannot leave a partial extension in the final location.
    with tempfile.TemporaryDirectory(prefix=".cms-download-", dir=destination.parent) as temporary:
        checkout = Path(temporary) / "cms"
        subprocess.run(["git", "clone", "--no-checkout", "--", repository, str(checkout)], check=True)
        git = ["git", "-C", str(checkout)]
        subprocess.run([*git, "checkout", "--detach", resolve_revision(git)], check=True)
        require_compatible(checkout)
        checkout.rename(destination)
    print(f"CMS checkout ready at {destination}")


if __name__ == "__main__":
    main()
