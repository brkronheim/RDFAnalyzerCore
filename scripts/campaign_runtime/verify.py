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


def image_file(image, name):
    """Resolve an anchor as it is opened inside the immutable image namespace."""
    member = Path(name)
    if member.is_absolute() or ".." in member.parts or not member.parts:
        raise ValueError(f"Invalid image anchor: {name}")
    pending = deque(member.parts)
    current = image
    links = 0
    while pending:
        part = pending.popleft()
        if part == "..":
            if current != image:
                current = current.parent
            continue
        entry = current / part
        mode = entry.lstat().st_mode
        if stat.S_ISLNK(mode):
            links += 1
            if links > 40:
                raise ValueError(f"Too many symlinks resolving image anchor: {name}")
            target = Path(os.readlink(entry))
            if target.is_absolute():
                current = image
                target = target.relative_to(target.anchor)
            pending.extendleft(reversed(target.parts))
        else:
            if pending and not stat.S_ISDIR(mode):
                raise NotADirectoryError(entry)
            current = entry
    if not stat.S_ISREG(current.lstat().st_mode):
        raise ValueError(f"Image anchor is not a regular file: {name}")
    return current


def verify(stage):
    doc = json.loads((stage / "environment/runtime.json").read_text())
    image = Path(doc["image"])
    receipts = json.loads((stage / "environment/external.json").read_text())
    if receipts["image"]["object"] != image.name or image.resolve() != image:
        raise ValueError("Wrong or missing immutable operating-system image")
    for name, expected in receipts["image"]["file_checks"].items():
        try:
            anchor = image_file(image, name)
            observed = hashlib.sha256(anchor.read_bytes()).hexdigest()
        except (OSError, ValueError) as exc:
            raise ValueError(f"Unable to read operating-system image anchor {name}: {exc}") from exc
        if observed != expected:
            raise ValueError(f"Operating-system image content differs: {name} -> "
                             f"{anchor.relative_to(image)}; expected {expected}, observed {observed}")
    if set(doc["prefixes"]) != set(receipts["packages"]):
        raise ValueError("Software release package inventory differs")
    for name, path in doc["prefixes"].items():
        rec = receipts["packages"][name]
        if rec["location"] != path or tree_identity(path) != rec["tree"]:
            raise ValueError(f"External software tree differs for {name}: {path}")
    print(f"Verified operating-system image and {len(doc['prefixes'])} complete software package trees.")


if __name__ == "__main__":
    verify(Path(sys.argv[1]).resolve())
