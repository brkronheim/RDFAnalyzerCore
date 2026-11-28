"""Aggregate D publication and generation checks with a real controller ledger."""
import hashlib

import pytest

from rdfproduction import joint_rows_dataset as dataset
from rdfproduction.partition_publication import coverage_summary
from rdfproduction.partition_store import PartitionStore, partition_id
from run_bundle import file_digest


FILE = "a" * 64 + "#Events"
CAMPAIGN = "execution"


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


@pytest.fixture
def prepared(tmp_path, monkeypatch):
    ledger = tmp_path / "ledger.sqlite"
    store = PartitionStore.create(ledger, CAMPAIGN)
    try:
        store.plan(dict(sample="DY", file_id=FILE, start=i, stop=i + 5) for i in (0, 5, 10))
        plan = store.seal_plan()
        attempts = store.reserve()
        requests = tmp_path / "requests.jsonl"
        requests.write_bytes(b"".join(dataset.encoded({
            "partition_id": row["partition_id"], "request_id": digest(row["partition_id"]),
            "request": str(tmp_path / "example-request.json"),
        }) for row in attempts))
        products = tmp_path / "products"
        records = {}
        for attempt in attempts:
            pid = attempt["partition_id"]
            directory = products / str(attempt["start"])
            (directory / "attestation").mkdir(parents=True)
            (directory / "attestation/labels.txt").write_text("nominal\n")
            (directory / "attestation/schema.json").write_text("{}\n")
            record = dict(attempt, artifact_digest=digest(str(directory)), artifact_uri=str(directory),
                          events=1, sumw=-2, sumw2=4)
            assert store.ack(attempt["attempt_id"], attempt["attempt_id"])
            assert store.accept(record) == "accepted"
            records[directory] = record

        def product(path, expected, root, campaign, controller_plan, current=None):
            record = records[path]
            assert expected == record["artifact_digest"]
            assert campaign == CAMPAIGN and controller_plan == plan
            assert root[:5] == [record[k] for k in ("partition_id", "sample", "file_id", "start", "stop")]
            return dict(product_id=expected, request_id=digest(root[0]), rows=record["events"],
                        contract={"normalization_mode": "post_job",
                                  "bank_schema": file_digest(path / "attestation/schema.json"),
                                  "ordered_labels": file_digest(path / "attestation/labels.txt")})
        monkeypatch.setattr(dataset, "product_info", product)
        yield ledger, store, plan, requests, products, records
    finally:
        store.close()


def publish(prepared, name, *, approval=None):
    ledger, _, plan, requests, products, _ = prepared
    target = ledger.parent / name
    meta = dataset.publish(ledger, plan, requests, dataset.request_set_digest(requests), products,
                           target, approval=approval)
    return target, meta


def test_real_ledger_and_relocatable_index(prepared):
    _, _, _, _, products, _ = prepared
    target, meta = publish(prepared, "index")
    moved = products.with_name("replica")
    products.rename(moved)
    assert dataset.open_dataset(target, meta["index_id"], moved)[2] == meta
    assert meta["coverage"]["accepted"] == 3
    assert meta["coverage"]["sample_complete"] is None
    with pytest.raises(ValueError, match="index"):
        dataset.open_dataset(target, meta["index_id"], moved, destination=target / "result")
    with pytest.raises(ValueError, match="input products"):
        dataset.open_dataset(target, meta["index_id"], moved, destination=moved / "0/result")
    with (target / "members.jsonl").open("ab") as stream:
        stream.write(b"\n")
    with pytest.raises(ValueError, match="member"):
        dataset.open_dataset(target, meta["index_id"], moved)


def test_rejects_wrong_request_order_or_pin(prepared):
    ledger, _, plan, requests, products, _ = prepared
    with pytest.raises(ValueError, match="external pin"):
        dataset.publish(ledger, plan, requests, "b" * 64, products, ledger.parent / "wrong")
    first, *rest = requests.read_bytes().splitlines(keepends=True)
    requests.write_bytes(b"".join([*rest, first]))
    with pytest.raises(ValueError, match="controller order"):
        publish(prepared, "wrong")
    assert not (ledger.parent / "wrong").exists()


def test_withdrawal_and_exact_partial_approval(prepared):
    ledger, store, plan, _, _, records = prepared
    old = next(iter(records.values()))
    dataset.withdraw(ledger, plan, old["partition_id"], old["artifact_digest"], "damaged replica")
    with pytest.raises(ValueError, match="Unresolved"):
        publish(prepared, "pending")
    with pytest.raises(ValueError, match="superseded"):
        store.accept(old)
    new, = store.reserve()
    assert new["partition_id"] == old["partition_id"]
    assert store.ack(new["attempt_id"], new["attempt_id"])
    with pytest.raises(ValueError, match="withdrawn"):
        store.accept({**old, "attempt_id": new["attempt_id"]})
    store.fail(new["attempt_id"], "could not recover", retry=False)
    with pytest.raises(ValueError, match="matching explicit approval"):
        publish(prepared, "missing")
    with pytest.raises(ValueError, match="matching explicit approval"):
        publish(prepared, "missing", approval={"missing_id": "1" * 64, "reason": "wrong range"})
    partial_path, partial = publish(prepared, "partial", approval={
        "missing_id": coverage_summary(store)["missing_id"], "reason": "fixture omits exact failed range",
    })
    assert partial["coverage"]["status"] == "partial-approved"
    assert partial["coverage"]["accepted"] == 2
    assert dataset.open_dataset(partial_path, partial["index_id"], prepared[4])[2] == partial


@pytest.mark.parametrize("start,stop", [(0, 1), (2, 6)])
def test_duplicate_and_overlap(start, stop):
    def root(start, stop):
        return [partition_id(CAMPAIGN, "DY", FILE, start, stop), "DY", FILE, start, stop, "default"]
    with pytest.raises(ValueError, match="Duplicate|Overlapping"):
        dataset.check_root(root(start, stop), CAMPAIGN, root(0, 5))


def test_hidden_gap_with_unchanged_range_count(prepared):
    ledger, store, plan, _, _, _ = prepared
    old = partition_id(CAMPAIGN, "DY", FILE, 5, 10)
    new = partition_id(CAMPAIGN, "DY", FILE, 6, 10)
    # Simulate a coherently edited interval row and attempt foreign keys. It
    # may be a valid new plan, but this is not the independently pinned plan.
    store.db.execute("PRAGMA foreign_keys=OFF")
    store.db.execute("UPDATE partitions SET start=6,partition_id=? WHERE partition_id=?", (new, old))
    store.db.execute("UPDATE accepted SET partition_id=? WHERE partition_id=?", (new, old))
    store.db.execute("UPDATE attempts SET partition_id=? WHERE partition_id=?", (new, old))
    with dataset.snapshot(ledger) as db, pytest.raises(ValueError, match="pinned plan"):
        dataset.check_plan(db, plan)


def test_split_child_rejected_even_with_correct_root_pin(prepared):
    ledger, store, plan, _, _, records = prepared
    old = next(iter(records.values()))
    pid = old["partition_id"]
    dataset.withdraw(ledger, plan, pid, old["artifact_digest"], "split requested")
    selected, = store.reserve()
    store.fail(selected["attempt_id"], "stalled", retry=False)
    store.split(pid, [(0, 2), (2, 5)])
    with pytest.raises(ValueError, match="Split descendants"):
        publish(prepared, "split")


@pytest.mark.parametrize("change", ["sample", "source", "range", "authority", "threads"])
def test_products_must_bind_exact_scope(tmp_path, monkeypatch, change):
    pid = partition_id(CAMPAIGN, "DY", FILE, 0, 5)
    plan = digest("plan")
    manifest = {"rows": 2}
    scope = {"sample": "DY", "input": {"sha256": FILE[:64], "tree": "Events", "ranges": [[0, 5]]},
             "authority": {"kind": "sealed-partition-plan", "partition": pid, "id": plan, "campaign": CAMPAIGN}}
    worker = {"threads": 1}
    if change == "sample":
        scope["sample"] = "TTbar"
    elif change == "source":
        scope["input"]["sha256"] = "f" * 64
    elif change == "range":
        scope["input"]["ranges"] = [[0, 4]]
    elif change == "authority":
        scope["authority"]["partition"] = digest("other range")
    else:
        worker["threads"] = 4
    monkeypatch.setattr(dataset.joint_rows, "verify", lambda *args, **kwargs: manifest)
    monkeypatch.setattr(dataset.joint_rows, "read", lambda path: {"prepared.json": scope, "worker.yaml": worker,
                                                                 "capture.json": {}}[path.name])
    with pytest.raises(ValueError, match="prepared partition|Product authority|single-slot"):
        dataset.product_info(tmp_path, digest("product"), [pid, "DY", FILE, 0, 5, "default"], CAMPAIGN, plan)


def test_mixed_schema_and_file_normalization_guard():
    first = ["", "DY", FILE]
    other = ["", "DY", "f" * 64 + "#Events"]
    with pytest.raises(ValueError, match="Incompatible"):
        dataset.width_ok({"lane": 2}, FILE, first, {"lane": 1})
    with pytest.raises(ValueError, match="post-job normalization"):
        dataset.width_ok(None, FILE, other, {"normalization_mode": "worker-default"})
    dataset.width_ok(None, FILE, other, {"normalization_mode": "post_job"})
