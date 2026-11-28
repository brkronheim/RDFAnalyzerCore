"""Test selection coverage and generation pins for a whole-source dataset."""
import pytest

from rdfproduction import joint_rows_shard_plan as planner
from rdfproduction import joint_rows_whole as whole
from rdfproduction import joint_rows_whole_dataset as dataset
from run_bundle import content_digest, file_digest, write_json
from test_joint_rows_shard_plan import build, source


@pytest.fixture
def accepted(tmp_path, monkeypatch):
    plan = build(tmp_path, "plan", [source(n) for n in (1, 2, 3)], {"max_files": 2})
    planner.write_plan(tmp_path / "shard-plan.json", plan)
    base = tmp_path / "products"
    base.mkdir()
    entries = []
    manifests = {}
    for n, shard in enumerate(plan["shards"]):
        sid = shard["shard_id"]
        product = base / sid
        (product / "native").mkdir(parents=True)
        (product / "attestation").mkdir()
        rows = product / "native/rows.root"
        rows.write_text(f"selected test rows {n}")
        for k in ("labels.txt", "schema.json"):
            (product / "attestation" / k).write_text(k)
        pid = file_digest(rows)
        entries.append({"shard_id": sid, "locator": sid, "product_id": pid})
        manifests[sid] = {"product_id": pid, "science_id": "c" * 64, "artifact_schema": whole.SCHEMA,
                          "dependency_sha256": "b" * 64, "upstream_id": "a" * 64,
                          "rows": 1, "rows_size": rows.stat().st_size, "rows_sha256": pid,
                          "files": {f"attestation/{k}": file_digest(product / "attestation" / k)
                                    for k in ("labels.txt", "schema.json")}}

    monkeypatch.setattr(dataset, "_generation", lambda path, *_: manifests[path.name])

    def publish(entries, name, approval=None, upstream="a" * 64):
        selection = {"schema": "rdf-vjet-joint-generation-selection-v1", "plan_id": plan["plan_id"],
                     "upstream_id": upstream, "products": entries}
        selection["selection_id"] = content_digest(selection)
        chosen = tmp_path / f"accept-{name}.json"
        write_json(chosen, selection)
        return dataset.publish(tmp_path / "shard-plan.json", plan["plan_id"], chosen, selection["selection_id"],
                               base, tmp_path / name, approval=approval)

    return base, plan, entries, publish


def test_exact_pinned_whole_index(accepted, tmp_path):
    base, plan, entries, publish = accepted
    report = publish(list(reversed(entries)), "index")
    root, base, actual = dataset.open_dataset(tmp_path / "index", report["index_id"], base)
    assert actual["coverage"]["status"] == "complete"
    tasks = list(dataset.member_specs(root, base, report["files"]["members.jsonl"], tmp_path))
    assert [task["partition_id"] for task in tasks] == [shard["shard_id"] for shard in plan["shards"]]
    with (root / "members.jsonl").open("ab") as stream:
        stream.write(b"\n")
    with pytest.raises(ValueError, match="external pin"):
        list(dataset.member_specs(root, base, report["files"]["members.jsonl"], tmp_path))


def test_reject_stale_duplicate_and_unapproved_missing(accepted, tmp_path):
    _, _, entries, publish = accepted
    with pytest.raises(ValueError, match="Ambiguous"):
        publish(entries + entries[:1], "duplicate")
    with pytest.raises(ValueError, match="Stale"):
        publish(entries, "wrong-dependencies", upstream="d" * 64)
    with pytest.raises(ValueError, match="exact separately approved"):
        publish(entries[:1], "partial")
    missing = [entries[1]["shard_id"]]
    exact = {"missing_sha256": content_digest(missing), "reason": "Explicit scope test"}
    result = publish(entries[:1], "approved", approval=exact)
    assert result["coverage"]["status"] == "partial-approved"
    assert not (tmp_path / "partial").exists()
