"""Verify the release-specific external runtime before starting an isolated recipe."""
import hashlib
import json
import os
import stat
import sys
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def tree_identity(root):
    """Digest names, modes, links and file bytes in lexical order, without following links."""
    root = Path(root)
    tree = hashlib.sha256()
    files = size = 0

    def walk(directory):
        for path in sorted(directory.iterdir(), key=lambda p: os.fsencode(p.name)):
            mode = path.lstat().st_mode
            yield path, mode
            if stat.S_ISDIR(mode):
                yield from walk(path)

    def read_item(path, mode):
        length = 0
        if stat.S_ISLNK(mode):
            value = os.readlink(path)
        elif stat.S_ISDIR(mode):
            value = None
        elif stat.S_ISREG(mode):
            digest = hashlib.sha256()
            with path.open("rb") as fp:
                for block in iter(lambda: fp.read(1024 * 1024), b""):
                    digest.update(block)
                    length += len(block)
            value = digest.hexdigest()
        else:
            raise ValueError(f"Unsupported object in software release: {path}")
        fields = [str(path.relative_to(root)), mode, value]
        return json.dumps(fields, ensure_ascii=True, separators=(",", ":")).encode() + b"\n", stat.S_ISREG(mode), length

    # Bound outstanding I/O and preserve lexical tree order across thread counts.
    with ThreadPoolExecutor(max_workers=8) as pool:
        pending = deque()
        def collect():
            nonlocal files, size
            record, is_file, length = pending.popleft().result()
            tree.update(record)
            files += int(is_file)
            size += length
        for path, mode in walk(root):
            pending.append(pool.submit(read_item, path, mode))
            if len(pending) == 32:
                collect()
        while pending:
            collect()
    return {"sha256": tree.hexdigest(), "regular_files": files, "bytes": size}


def verify(stage):
    doc = json.loads((stage / "environment/runtime.json").read_text())
    image = Path(doc["image"])
    receipts = json.loads((stage / "environment/external.json").read_text())
    if receipts["image"]["object"] != image.name or image.resolve() != image:
        raise ValueError("Wrong or missing immutable operating-system image")
    for name, expected in receipts["image"]["file_checks"].items():
        if hashlib.sha256((image / name).read_bytes()).hexdigest() != expected:
            raise ValueError(f"Operating-system image content differs: {name}")
    if set(doc["prefixes"]) != set(receipts["packages"]):
        raise ValueError("Software release package inventory differs")
    for name, path in doc["prefixes"].items():
        rec = receipts["packages"][name]
        if rec["location"] != path or tree_identity(path) != rec["tree"]:
            raise ValueError(f"External software tree differs for {name}: {path}")
    print(f"Verified operating-system image and {len(doc['prefixes'])} complete software package trees.")


if __name__ == "__main__":
    verify(Path(sys.argv[1]).resolve())
