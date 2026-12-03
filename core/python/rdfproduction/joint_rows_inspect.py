"""Read a bounded column window from an independently pinned Boundary D index."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import stat
import tempfile
from typing import TYPE_CHECKING

from run_bundle import file_digest

from . import joint_rows_capture as range_capture
from . import joint_rows_dataset as dataset
from . import joint_rows_whole as whole
from . import joint_rows_whole_dataset as accepted
from .joint_rows_replay_batches import _verify_member

if TYPE_CHECKING:
    import awkward as ak
    import numpy as np


@dataclass(frozen=True)
class RowSpan:
    """Half-open shard-local bounds and the row offset in the returned window."""

    shard_id: str
    product_id: str
    entry_start: int
    entry_stop: int
    result_offset: int


@dataclass(frozen=True)
class ColumnInspection:
    index_id: str
    dataset_id: str
    coverage: dict
    bank_schema: dict
    labels: tuple[str, ...]
    entry_start: int
    total_rows: int
    spans: tuple[RowSpan, ...]
    columns: dict[str, np.ndarray | ak.Array]


def _index_bytes(root, meta, name):
    data = (root / name).read_bytes()
    dataset.require(hashlib.sha256(data).hexdigest() == meta["files"][name],
                    f"Changed inspection index member: {name}")
    return data


def _file_identity(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _read_member(base, member, bank_files, columns, library, start, stop, uproot):
    product = dataset.folder(base, member["locator"])
    path = _verify_member(product, member | {"size": member["rows_size"]})
    dataset.require(all(file_digest(product / "attestation" / name) == bank_files[name]
                        for name in ("schema.json", "labels.txt")), "Shard bank schema or ordered lane labels differ")
    expected_types = whole.ROW_TYPES if member["artifact_schema"] == whole.SCHEMA else range_capture.ROW_TYPES
    dataset.require(all(name in expected_types for name in columns),
                    "Selected columns are absent from an accepted range shard")
    # Hash the descriptor that Uproot will read as well as verifying the
    # product inventory. A path replacement cannot switch bytes mid-read.
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(stream.fileno())
        dataset.require(stat.S_ISREG(before.st_mode) and before.st_size == member["rows_size"] and
                        hashlib.file_digest(stream, "sha256").hexdigest() == member["rows_sha256"],
                        "Changed inspected row payload")
        stream.seek(0)
        with os.fdopen(os.dup(stream.fileno()), "rb") as reader, uproot.open(reader) as root:
            tree = root.get("JointIterationRows")
            dataset.require(tree is not None and tree.classname == "TTree" and tree.typenames() == expected_types and
                            tree.num_entries == member["rows"], "Wrong accepted TTree schema or row count")
            result = tree.arrays(columns, library=library, how=dict, entry_start=start, entry_stop=stop)
        dataset.require(_file_identity(os.fstat(stream.fileno())) == _file_identity(before),
                        "Inspected row payload changed during the read")
    dataset.require(all(len(result[name]) == stop - start for name in columns), "Wrong decoded row count")
    return result


def inspect_columns(
    index: str | Path,
    expected_index: str,
    products_root: str | Path,
    columns: tuple[str, ...] | list[str],
    *,
    entry_start: int = 0,
    max_rows: int = 1000,
    library: str = "np",
) -> ColumnInspection:
    """Return selected native columns in accepted shard and stored row order.

    The half-open window starts at an accepted dataset row offset and contains
    at most max_rows rows. Use library="ak" for the jagged native fill column.
    An externally pinned whole-dataset index is required, including for range
    shards admitted to that index.
    """
    dataset.require(isinstance(columns, (tuple, list)) and columns and
                    all(isinstance(name, str) and name in whole.ROW_TYPES for name in columns) and
                    len(set(columns)) == len(columns), "Select unique native row columns")
    dataset.require(type(entry_start) is int and entry_start >= 0 and
                    type(max_rows) is int and max_rows > 0, "Expected a nonnegative entry_start and positive max_rows")
    dataset.require(library in ("np", "ak"), "Expected library='np' or library='ak'")
    dataset.require(library != "np" or "joint_hist_fills" not in columns,
                    "Use library='ak' for the jagged joint_hist_fills column")
    columns = tuple(columns)

    root, base, meta = accepted.open_dataset(index, expected_index, products_root)
    labels = tuple(_index_bytes(root, meta, "labels.txt").decode().splitlines())
    schema = json.loads(_index_bytes(root, meta, "schema.json"))
    dataset.require(tuple(schema["labels"]) == labels, "Bank schema and ordered lane labels differ")

    import numpy as np
    import uproot
    if library == "ak":
        import awkward as ak

    pieces = {name: [] for name in columns}
    spans = []
    offset = 0
    window_stop = entry_start + max_rows
    with dataset.pinned_rows(root / "members.jsonl", meta["files"]["members.jsonl"], scratch=tempfile.gettempdir()) as records:
        for member in records:
            if member["status"] != "accepted":
                continue
            count = member["rows"]
            dataset.require(type(count) is int and count >= 0, "Invalid accepted row count")
            start = max(entry_start - offset, 0)
            stop = min(window_stop - offset, count)
            if start < stop:
                arrays = _read_member(base, member, meta["files"], columns, library, start, stop, uproot)
                spans.append(RowSpan(member["shard_id"], member["product_id"], start, stop, offset + start - entry_start))
                for name in columns:
                    pieces[name].append(arrays[name])
            offset += count

    dataset.require(entry_start <= offset, "entry_start exceeds the accepted row count")
    out = {}
    for name, parts in pieces.items():
        if len(parts) == 1:
            out[name] = parts[0]
        elif parts:
            out[name] = np.concatenate(parts) if library == "np" else ak.concatenate(parts)
        elif name == "joint_hist_fills":
            out[name] = ak.unflatten(np.empty(0, dtype=np.float64), np.empty(0, dtype=np.int64))
        else:
            empty = np.empty(0, dtype=whole.ROW_TYPES[name].removesuffix("_t"))
            out[name] = empty if library == "np" else ak.Array(empty)
    return ColumnInspection(meta["index_id"], meta["dataset_id"], meta["coverage"], schema, labels,
                            entry_start, offset, tuple(spans), out)
