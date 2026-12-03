"""Create and restore self-contained Git snapshots, including explicit tracked patches."""
import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import subprocess


def git(repo, *args, data=None):
    return subprocess.check_output(["git", "-C", str(repo), *args], input=data)


def safe(base, name):
    p = PurePosixPath(name)
    if p.is_absolute() or ".." in p.parts or not p.parts or str(p) != name:
        raise ValueError(f"Invalid relative source path: {name}")
    target = base / p
    if base.resolve() not in target.resolve().parents:
        raise ValueError(f"Source path escapes target: {name}")
    return target


def digest_file(path):
    if not path.is_file():
        raise ValueError(f"Missing source artifact: {path}")
    h = hashlib.sha256()
    with path.open("rb") as inp:
        for block in iter(lambda: inp.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def capture(root, repo, dest, records, *, allow_patch=False, gitlink=None):
    rev = git(repo, "rev-parse", "HEAD").decode().strip()
    tree = git(repo, "rev-parse", "HEAD^{tree}").decode().strip()
    if gitlink and rev != gitlink:
        raise ValueError(f"Checkout {dest} is at {rev}, parent requires {gitlink}")
    rows = git(repo, "ls-tree", "-r", "-t", "-z", rev).rstrip(b"\0").split(b"\0")
    ids = {rev, tree}
    children = []
    for row in rows:
        desc, name = row.split(b"\t", 1)
        mode, kind, obj = desc.decode().split()
        if mode == "160000":
            children.append((name.decode(), obj))
        else:
            ids.add(obj)
    pack = root / (rev + ".pack")
    with pack.open("wb") as out:
        subprocess.run(["git", "-C", str(repo), "pack-objects", "--stdout"],
                       input=("\n".join(sorted(ids)) + "\n").encode(), stdout=out, check=True)
    item = dict(destination=dest, commit=rev, tree=tree, pack=pack.name, sha256=digest_file(pack),
                materialized_tree=tree, patch=None, omitted_gitlinks=[])
    patch = git(repo, "diff", "--binary", "--full-index", "--no-ext-diff", "--ignore-submodules=all", "HEAD", "--")
    if patch:
        if not allow_patch:
            raise ValueError(f"{repo}: tracked changes require explicit allow_patch")
        import tempfile
        with tempfile.TemporaryDirectory() as td:
            scratch = Path(td)
            checkout(root, scratch, item)
            git(scratch, "apply", "--index", "--binary", "-", data=patch)
            item["materialized_tree"] = git(scratch, "write-tree").decode().strip()
        name = hashlib.sha256(patch).hexdigest()
        (root / (name + ".patch")).write_bytes(patch)
        item["patch"] = {"file": name + ".patch", "sha256": name}
    records.append(item)
    for path, expected in children:
        child = repo / path
        if (child / ".git").exists():
            capture(root, child, dest + "/" + path, records, allow_patch=allow_patch, gitlink=expected)
        else:
            item["omitted_gitlinks"].append(dict(path=path, commit=expected))


def checkout(root, dest, row):
    pack = safe(root, row["pack"])
    if digest_file(pack) != row["sha256"]:
        raise ValueError(f"{row['destination']}: wrong source pack digest")
    if (dest / ".git").exists() or (dest.is_dir() and any(dest.iterdir())):
        raise ValueError(f"Source destination must be empty: {dest}")
    dest.mkdir(parents=True, exist_ok=True)
    git(dest, "init", "--quiet")
    with pack.open("rb") as inp:
        subprocess.run(["git", "-C", str(dest), "index-pack", "--stdin"], stdin=inp,
                       stdout=subprocess.DEVNULL, check=True)
    rev = row["commit"]
    if git(dest, "cat-file", "-t", rev).strip() != b"commit" or git(dest, "rev-parse", rev + "^{tree}").decode().strip() != row["tree"]:
        raise ValueError(f"{row['destination']}: source revision/tree mismatch")
    # Preserve commit identity without requiring parent history from a remote.
    (dest / ".git/shallow").write_text(rev + "\n")
    git(dest, "-c", "advice.detachedHead=false", "checkout", "--quiet", "--detach", rev)
    if row["patch"]:
        patch = safe(root, row["patch"]["file"])
        if digest_file(patch) != row["patch"]["sha256"]:
            raise ValueError(f"{row['destination']}: required patch failed verification")
        git(dest, "apply", "--binary", "--index", str(patch.resolve()))
    if git(dest, "write-tree").decode().strip() != row["materialized_tree"]:
        raise ValueError(f"{row['destination']}: restored source content differs")


def restore(root, output):
    doc = json.loads((root / "sources.json").read_text())
    if doc.get("schema") != "rdf-git-source-snapshots-v1":
        raise ValueError("Unknown Git source snapshot format")
    for row in doc["repositories"]:
        checkout(root, safe(output, row["destination"]), row)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path, nargs="?", help="Fresh output directory when restoring")
    parser.add_argument("--repo", action="append", metavar="DEST=CHECKOUT",
                        help="Archive the exact checkout HEAD and its initialized submodules")
    parser.add_argument("--allow-tracked-patches", action="store_true",
                        help="Archive tracked changes as separately required binary patches")

    a = parser.parse_args()
    if a.repo:
        if a.output:
            parser.error("Supply either an output to restore or --repo to seal")
        a.source.mkdir(parents=True, exist_ok=False)
        rows = []
        for expression in a.repo:
            dest, sep, checkout_path = expression.partition("=")
            if not sep or not checkout_path:
                parser.error("Expected --repo DEST=CHECKOUT")
            safe(a.source, dest)
            capture(a.source, Path(checkout_path).resolve(), dest, rows, allow_patch=a.allow_tracked_patches)
        (a.source / "sources.json").write_text(json.dumps({
            "schema": "rdf-git-source-snapshots-v1", "repositories": rows}, indent=2) + "\n")
    elif a.output and not a.allow_tracked_patches:
        restore(a.source, a.output)
    else:
        parser.error("Supply an output directory to restore, or --repo to seal")
