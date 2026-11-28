"""Verify immutable task pins, exact coverage, and scoped retry orchestration."""
from pathlib import Path

import pytest

from rdfproduction import joint_rows_replay_batches as replay
from run_bundle import file_digest


def test_ordered_dual_limit():
    items = [{"size": n} for n in (2, 3, 8, 1, 1, 1)]
    assert [[m["size"] for m in g] for g in replay.greedy(items, 2, 5)] == [[2, 3], [8], [1, 1], [1]]
    with pytest.raises(ValueError, match="positive shard"):
        list(replay.greedy(items, 0))


@pytest.fixture
def sample(tmp_path, monkeypatch):
    index, products = tmp_path / "index", tmp_path / "products"
    index.mkdir()
    (index / "index.json").write_text('{"schema":"rdf-vjet-joint-dataset-v1"}')
    products.mkdir()
    executable = tmp_path / "projector"
    executable.write_bytes(b"locked binary")
    for name in ("labels.txt", "schema.json", "members.jsonl"):
        (index / name).write_bytes(name.encode())
    records = []
    for n, pid in enumerate(("a" * 64, "c" * 64, "b" * 64)):
        directory = products / pid / "native"
        directory.mkdir(parents=True)
        path = directory / "rows.root"
        path.write_bytes(bytes([65 + n]))
        records.append({"partition_id": pid, "locator": pid, "product_id": pid, "rows_sha256": file_digest(path),
                        "dependency_sha256": pid, "rows": 1, "size": 1})
    meta = {"index_id": "1" * 64, "dataset_id": "2" * 64, "science_sha256": "3" * 64,
            "coverage": {"accepted": len(records)}, "reduction": "canonical-ordered",
            "files": {name: file_digest(index / name) for name in ("labels.txt", "schema.json", "members.jsonl")}}
    monkeypatch.setattr(replay.dataset, "open_dataset", lambda *a, **k: (index, products, meta))
    monkeypatch.setattr(replay, "accept_specs", lambda *_: iter(records))

    def check(path, *, expected, dependency):
        assert expected == dependency == path.name
        return {"rows": 1, "files": {"native/rows.root": file_digest(path / "native/rows.root")}}

    monkeypatch.setattr(replay.joint_rows, "verify_files", check)

    def project(binary, flag, table, root, edit, output, log, *, batch_id=None):
        assert binary == executable and root == index and edit == "holdout"
        mapping = [line.split("\t") for line in table.read_text().splitlines()]
        if flag == "--emit-partial":
            assert batch_id is not None
            lines = [pid + Path(path).read_bytes().decode() for pid, path in mapping]
            output.write_text("\n".join(lines))
        else:
            assert flag == "--reduce-partials"
            entries = []
            for pid, path, pin in mapping:
                assert Path(path).parent.name == pin
                entries.append(next(line[-1] for line in Path(path).read_text().splitlines() if line[:-1] == pid))
            output.write_text("".join(entries))

    monkeypatch.setattr(replay, "_run_projector", project)
    return index, products, executable, meta


def test_regrouping_retry_and_mutated_partial(tmp_path, sample):
    index, products, executable, meta = sample
    plans = []
    for n in (1, 2, 4):
        planned = tmp_path / f"plan-{n}"
        spec = replay.plan(index, meta["index_id"], products, executable, "holdout", planned,
                           expected_projector=file_digest(executable), max_shards=n)
        plans.append(spec)
        root = tmp_path / f"partials-{n}"
        root.mkdir()
        bids = [b["batch_id"] for b in spec["batches"]]
        fills = {}
        for bid in reversed(bids[1:]):
            replay.task(planned / "batches" / f"{bid}.json", bid, index, products, executable, root / bid)
            fills[bid] = file_digest(root / bid / "partial.root")
        with pytest.raises(FileNotFoundError):
            replay.reduce(planned, spec["plan_id"], index, executable, root, tmp_path / f"pending-{n}")
        assert not (tmp_path / f"pending-{n}").exists()
        bid = bids[0]
        replay.task(planned / "batches" / f"{bid}.json", bid, index, products, executable, root / bid)
        reduced = tmp_path / f"reduced-{n}"
        final = replay.reduce(planned, spec["plan_id"], index, executable, root, reduced)
        assert final["dataset_id"] == meta["dataset_id"]
        assert final["science_id"] == spec["science_id"]
        assert (reduced / "joint.root").read_text() == "ABC"
        assert {bid: file_digest(root / bid / "partial.root") for bid in fills} == fills
        (root / bid / "partial.root").write_bytes(b"substituted")
        with pytest.raises(ValueError, match="partial bytes"):
            replay.reduce(planned, spec["plan_id"], index, executable, root, tmp_path / f"bad-{n}")
    assert len({spec["plan_id"] for spec in plans}) == 3
    assert len({spec["science_id"] for spec in plans}) == 1


def test_native_failure_surfaces_diagnostic_before_atomic_cleanup(tmp_path):
    projector = tmp_path / "failing-projector"
    projector.write_text("#!/bin/sh\nprintf 'native projector failure\\n' >&2\nexit 2\n")
    projector.chmod(0o700)
    with pytest.raises(ValueError, match="Projector --reduce-partials exited 2: native projector failure"):
        replay._run_projector(projector, "--reduce-partials", tmp_path / "input", tmp_path,
                              "", tmp_path / "output", tmp_path / "worker.log")
