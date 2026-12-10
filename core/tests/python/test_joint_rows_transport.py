"""Transport pins are checked against scientific pins and exact stored bytes."""
from hashlib import sha256
from contextlib import closing
import json
import zipfile

import pytest

from rdfproduction import joint_rows_dataset as dataset
from rdfproduction import joint_rows_transport as transport
from rdfproduction.partition_store import PartitionStore
from run_bundle import content_digest, file_digest, write_json


@pytest.fixture
def index_fixture(tmp_path, monkeypatch):
    products = tmp_path / "products"
    products.mkdir()
    plan_db = tmp_path / "ledger.sqlite"
    current = tmp_path / "requests"
    attempts = PartitionStore.create(plan_db, "transport-test")
    with closing(attempts), current.open("wb") as rows:
        attempts.plan(dict(sample="DY", file_id="a" * 64 + "#Events", start=i, stop=i+1) for i in range(3))
        plan = attempts.seal_plan()
        for seq, attempt in enumerate(attempts.reserve()):
            pin = sha256(str(seq).encode()).hexdigest()
            product = products / str(seq)
            (product / "attestation").mkdir(parents=True)
            (product / "native").mkdir()
            (product / "attestation/labels.txt").write_text("nominal\n")
            (product / "attestation/schema.json").write_text("{}\n")
            (product / "native/rows.root").write_bytes(f"row {seq}".encode())
            attempts.ack(attempt["attempt_id"], attempt["attempt_id"])
            attempts.accept(dict(attempt, artifact_digest=pin, artifact_uri=str(product), events=1, sumw=2, sumw2=4))
            rows.write(dataset.encoded(dict(partition_id=attempt["partition_id"], request_id=pin)))

        def product_info(path, product_id, *_):
            return dict(product_id=product_id, rows=1, rows_sha256=file_digest(path / "native/rows.root"),
                        contract={"normalization_mode": "post_job",
                                  "bank_schema": file_digest(path / "attestation/schema.json"),
                                  "ordered_labels": file_digest(path / "attestation/labels.txt")})

        monkeypatch.setattr(dataset, "product_info", product_info)
        # Flush writer before the independent snapshot.
        rows.flush()
        index = tmp_path / "index"
        meta = dataset.publish(plan_db, plan, current, dataset.request_set_digest(current), products, index)
    return index, meta["index_id"], products


def _pins(index_fixture):
    return index_fixture[:2]


def _repin(path, manifest):
    manifest.pop("transport_id")
    pin = content_digest(manifest)
    write_json(path / transport.MANIFEST, dict(manifest, transport_id=pin))
    return pin


def test_pack_extract_detached_and_reuse(index_fixture, tmp_path):
    mk = tmp_path / "packed"
    first = transport.pack(*index_fixture, mk, members_per_group=2)
    second_dir = tmp_path / "replica"
    second = transport.pack(*index_fixture, second_dir, members_per_group=2, reuse=mk, reuse_id=first["transport_id"])
    assert first == second
    for group in second["groups"]:
        name = group["sha256"] + ".zip"
        assert (second_dir / name).samefile(mk / name)

    # Transport consumes the pinned index and archives after source products leave.
    index_fixture[-1].rename(tmp_path / "elsewhere")
    result = transport.extract(*_pins(index_fixture), second_dir, second["transport_id"], tmp_path / "rows")
    assert [path.read_bytes() for path in result] == [b"row 0", b"row 1", b"row 2"]


@pytest.mark.parametrize("change", ["duplicate", "missing", "swap", "copied-generation", "wrong-index"])
def test_reject_consistently_rehashed_wrong_membership(index_fixture, tmp_path, change):
    directory = tmp_path / "archives"
    manifest = transport.pack(*index_fixture, directory, members_per_group=5)
    members = manifest["groups"][0]["members"]
    if change == "duplicate":
        members[1] = members[0]
    elif change == "missing":
        members.pop()
    elif change == "swap":
        members[1], members[2] = members[2], members[1]
    elif change == "copied-generation":
        members[1]["product_id"] = members[0]["product_id"]
    else:
        manifest["index_id"] = "c" * 64
    pin = _repin(directory, manifest)
    output = tmp_path / "rows"
    with pytest.raises(ValueError, match="Duplicate|missing|pinned scientific|scientific generation"):
        transport.extract(*_pins(index_fixture), directory, pin, output)
    assert not output.exists()


@pytest.mark.parametrize("change", ["wrong-digest", "stale-row", "path"])
def test_verify_outer_and_inner_content(index_fixture, tmp_path, change):
    directory = tmp_path / "archives"
    manifest = transport.pack(*index_fixture, directory, members_per_group=5)
    group = manifest["groups"][0]
    archive = directory / (group["sha256"] + ".zip")
    if change == "wrong-digest":
        archive.write_bytes(archive.read_bytes() + b"more")
        pin = manifest["transport_id"]
    else:
        stale = tmp_path / "stale.zip"
        with zipfile.ZipFile(archive) as old, zipfile.ZipFile(stale, "w") as new:
            for seq, info in enumerate(old.infolist()):
                data = old.read(info)
                if seq == 1:
                    if change == "path":
                        info.filename = "../outside.root"
                    else:
                        data = b"stale"  # Same length as row 1.
                new.writestr(info, data)
        group["sha256"] = file_digest(stale)
        group["bytes"] = stale.stat().st_size
        stale.rename(directory / (group["sha256"] + ".zip"))
        pin = _repin(directory, manifest)
    output = tmp_path / "rows"
    with pytest.raises(ValueError, match="[Cc]hanged|Wrong transport entry"):
        transport.extract(*_pins(index_fixture), directory, pin, output)
    assert not output.exists()
    assert not (tmp_path / "outside.root").exists()


def test_unchanged_archives_update_product_and_index_pins(index_fixture, tmp_path):
    index, pin, products = index_fixture
    first_path = tmp_path / "archives"
    first = transport.pack(index, pin, products, first_path, members_per_group=2)
    current = tmp_path / "requests"
    ledger = tmp_path / "ledger.sqlite"
    partition = first["groups"][0]["members"][0]["partition_id"]
    replacement = "d" * 64
    with closing(PartitionStore(ledger)) as store:
        store.db.execute("UPDATE accepted SET artifact_digest=? WHERE partition_id=?", (replacement, partition))
        plan = store.db.execute("SELECT value FROM meta WHERE key='plan_digest'").fetchone()[0]
    second_index = tmp_path / "second-index"
    second_pin = dataset.publish(ledger, plan, current, dataset.request_set_digest(current), products,
                                 second_index)["index_id"]
    second_path = tmp_path / "updates"
    new = transport.pack(second_index, second_pin, products, second_path, members_per_group=2,
                         reuse=first_path, reuse_id=first["transport_id"])
    assert new["transport_id"] != first["transport_id"]
    assert new["groups"][0]["members"][0]["product_id"] == replacement
    for group in new["groups"]:
        name = group["sha256"] + ".zip"
        assert (first_path / name).samefile(second_path / name)
    with pytest.raises(ValueError, match="scientific generation"):
        transport.extract(second_index, second_pin, first_path, first["transport_id"], tmp_path / "restored")
    assert transport.extract(second_index, second_pin, second_path, new["transport_id"], tmp_path / "restored")
