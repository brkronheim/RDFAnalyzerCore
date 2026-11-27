"""Publish a controller ledger from a pinned stream of single-file tree intervals."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile

from .partition_store import PartitionStore


def prepare_interval_store(source, destination, campaign, expected_sha256, *, window, batch, max_attempts):
    """Install atomically on a controller-owned local filesystem. Never replace an existing ledger."""
    if not re.fullmatch("[0-9a-f]{64}", expected_sha256):
        raise ValueError("Expected the SHA-256 of the exact ordered JSONL partition input")
    source, destination = Path(source), Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    rows = 0
    def intervals():
        nonlocal rows
        h = hashlib.sha256()
        with source.open("rb") as stream:
            for line_no, line in enumerate(stream, 1):
                h.update(line)
                try:
                    r = json.loads(line)
                    sha = r["file_sha256"]
                    tree = r["tree"]
                    if not re.fullmatch("[0-9a-f]{64}", sha) or not isinstance(tree,str) or not tree:
                        raise ValueError("Invalid file hash or tree")
                    if set(r)-{"sample","start","stop","file_sha256","tree","resource_class"}:
                        raise ValueError("Unknown interval field")
                    rows += 1
                    yield dict(sample=r["sample"],start=r["start"],stop=r["stop"],file_id=sha+"#"+tree,
                               resource_class=r.get("resource_class","default"))
                except (ValueError, KeyError, TypeError) as exc:
                    raise ValueError(f"Malformed partition on line {line_no}: {exc}") from exc
        if h.hexdigest()!=expected_sha256:
            raise ValueError("Prepared interval stream differs from the pinned input")
    with tempfile.TemporaryDirectory(dir=destination.parent) as work:
        pending = Path(work) / "state.sqlite"
        with closing(PartitionStore.create(pending,campaign,window=window,batch=batch,max_attempts=max_attempts)) as store:
            store.plan(intervals())
            store.seal_plan()
            summary = store.summary()
            if summary["root_count"]!=rows:
                raise ValueError("Duplicate prepared logical interval")
            with store.transaction():
                store.db.execute("INSERT INTO meta VALUES('prepared_input_sha256',?)",(expected_sha256,))
        os.link(pending,destination)
        fd=os.open(destination.parent,os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    return summary
