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


def test_capture_accounting_is_pinned_and_accepts_older_records(tmp_path):
    import json

    (tmp_path / "native").mkdir()
    phase = tmp_path / "native/capture.json"
    assert whole._useful_cpu([]) is None
    assert whole._useful_cpu(['vjet_capture_timing={"run_cpu_s": 125}']) == 125
    with pytest.raises(ValueError, match="Invalid useful"):
        whole._useful_cpu(['vjet_capture_timing={"run_cpu_s": -1}'])

    for useful in ({}, {"useful_capture_cpu_s": 125}):
        phase.write_text(json.dumps({"worker_cpu_s": 140, "worker_wall_s": 145} | useful))
        body = {"schema": whole.SCHEMA, "files": {"native/capture.json": whole.file_digest(phase)}}
        expected = whole.content_digest(body)
        (tmp_path / "product.json").write_text(json.dumps(body | {"product_id": expected}))
        assert whole.capture_metrics(tmp_path, expected) == {
            "worker_cpu_s": 140, "worker_wall_s": 145, "useful_capture_cpu_s": useful.get("useful_capture_cpu_s")}
        phase.write_text("{}")
        with pytest.raises(ValueError, match="Capture accounting differs"):
            whole.capture_metrics(tmp_path, expected)
