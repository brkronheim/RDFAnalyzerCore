"""Test exact coverage and incremental Boundary D recipe stability."""

import copy
import json

import pytest

from rdfproduction import joint_rows_shard_plan as shards
from rdfproduction.interval_plan import prepare_interval_store
from run_bundle import content_digest, file_digest


def source(n, *, key=None, split_ranges=False):
    row = {"sha256": f"{n:064x}", "tree": "Events", "entries": 100,
           "bytes": 200 * n, "era": "preEE", "capture_ms": 8 * n, "retained_bytes": 4 * n}
    if key is not None:
        row["key"] = key
    if split_ranges:
        row["split_ranges"] = True
    return row


def build(tmp_path, label, files, policy, *, selected=None, previous=None):
    inventory = {"schema": shards.INVENTORY_SCHEMA, "files": files}
    intervals = tmp_path / f"{label}.jsonl"
    ledger = tmp_path / f"{label}.sqlite"
    selected = selected if selected is not None else [(row, ((0, row["entries"]),)) for row in files]
    with intervals.open("w") as out:
        for row, spans in selected:
            for start, stop in spans:
                print(json.dumps(dict(sample="dy", file_sha256=row["sha256"], tree=row["tree"],
                                      start=start, stop=stop)), file=out)
    completed = prepare_interval_store(intervals, ledger, "campaign", file_digest(intervals),
                                       window=10, batch=10, max_attempts=3)
    return shards.plan(ledger, completed["plan_digest"], inventory, shards.inventory_identity(inventory), policy,
                       previous=previous, expected_previous_id=previous["plan_id"] if previous else None)


def group_ids(plan):
    return {shard["shard_id"] for shard in plan["shards"]}


def member_count(plan):
    return [len(shard["members"]) for shard in plan["shards"]]


def test_deterministic_membership_under_enumeration_and_packing_metadata(tmp_path):
    files = [source(n) for n in (1, 2, 4, 5, 7)]
    base = build(tmp_path, "base", files, {"max_files": 2})
    reversed_inputs = build(tmp_path, "reversed", list(reversed(files)), {"max_files": 2})
    assert reversed_inputs == base
    budget = build(tmp_path, "budget", files, {"metric": "entries", "target": 200})
    assert budget["plan_id"] != base["plan_id"]
    assert group_ids(budget) == group_ids(base)
    assert member_count(base) == [2, 2, 1]

    uneven_retention = build(tmp_path, "retention", files, {"metric": "retained_bytes", "target": 26})
    assert member_count(uneven_retention) == [2, 1, 1, 1]
    runtime = build(tmp_path, "runtime", files, {"metric": "capture_ms", "target": 60, "max_files": 2})
    assert member_count(runtime) == [2, 1, 1, 1]

    destination = tmp_path / "plan.json"
    shards.write_plan(destination, base)
    assert shards.open_plan(destination, base["plan_id"]) == base
    with pytest.raises(FileExistsError):
        shards.write_plan(destination, budget)
    assert shards.open_plan(destination, base["plan_id"]) == base


def test_inventory_churn_is_scoped(tmp_path):
    policy = {"max_files": 2}
    files = [source(n, key=f"source-{n}") for n in (1, 4, 6, 8)]
    base = build(tmp_path, "base", files, policy)
    first, second = base["shards"]
    assert group_ids(base) == {first["shard_id"], second["shard_id"]}

    added = build(tmp_path, "add", [*files, source(2)], policy, previous=base)
    assert group_ids(base) < group_ids(added)
    assert len(group_ids(added) - group_ids(base)) == 1

    removed = build(tmp_path, "remove", files[1:], policy, previous=base)
    assert group_ids(base) & group_ids(removed) == {second["shard_id"]}
    assert len(group_ids(removed) - group_ids(base)) == 1

    renamed = build(tmp_path, "rename", [dict(files[0], key="new-key"), *files[1:]], policy, previous=base)
    assert group_ids(renamed) == group_ids(base)

    replacement = source(99, key="source-1")
    replaced = build(tmp_path, "replace", [replacement, *files[1:]], policy, previous=base)
    assert group_ids(base) & group_ids(replaced) == {second["shard_id"]}
    replaced_bucket = next(s for s in replaced["shards"] if s["shard_id"] != second["shard_id"])
    assert [member["file_id"].split("#")[0] for member in replaced_bucket["members"]] == [
        files[1]["sha256"], replacement["sha256"]]


def test_whole_file_keeps_accepted_fine_roots_and_explicit_ranges_can_fallback(tmp_path):
    first, second = source(1), source(2)
    whole = build(tmp_path, "fine-roots", [first, second], {"max_files": 2},
                  selected=[(first, [(0, 20), (20, 100)]), (second, [(0, 100)])])
    assert member_count(whole) == [3]
    exceptional = dict(first, split_ranges=True)
    fallback = build(tmp_path, "split", [exceptional, second], {"max_files": 2},
                     selected=[(exceptional, [(0, 20), (20, 100)]), (second, [(0, 100)])])
    assert member_count(fallback) == [1, 1, 1]
    assert {m["partition_id"] for s in whole["shards"] for m in s["members"]} == {
        m["partition_id"] for s in fallback["shards"] for m in s["members"]
    }


@pytest.mark.parametrize("selected,error", [
    ([(0, 20), (21, 100)], "gaps"),
    ([(0, 90)], "tile the entire"),
])
def test_reject_unaccepted_gap_and_partial_file(tmp_path, selected, error):
    first = source(1)
    with pytest.raises(ValueError, match=error):
        build(tmp_path, "partial", [first], {"max_files": 2}, selected=[(first, selected)])


def test_reject_ambiguous_and_unapproved_inventory(tmp_path):
    first, second = source(1, key="logical"), source(2, key="logical")
    with pytest.raises(ValueError, match="Duplicate source or logical key"):
        build(tmp_path, "duplicate", [first, second], {"max_files": 2})
    with pytest.raises(ValueError, match="absent from inventory"):
        build(tmp_path, "unknown", [first], {"max_files": 2}, selected=[(second, [(0, 100)])])
    with pytest.raises(ValueError, match="different sources"):
        build(tmp_path, "extra", [first, source(3)], {"max_files": 2}, selected=[(first, [(0, 100)])])


def refresh_recipe(plan, shard):
    order = lambda r: (r["file_id"], r["start"], r["stop"], r["partition_id"])
    shard["members"].sort(key=order)
    shard["shard_id"] = shards.shard_identity(plan["campaign"], plan["sample"], plan["era"], shard["members"])
    plan["shards"].sort(key=lambda s: order(s["members"][0]))
    del plan["plan_id"]
    plan["plan_id"] = content_digest(plan)


def test_restore_rejects_changed_pin_and_checks_source_and_coverage_without_ledger(tmp_path):
    files = [source(1), source(2)]
    base = build(tmp_path, "restore", files, {"max_files": 2})
    shard = base["shards"][0]
    wrong_id = copy.deepcopy(base)
    wrong_id["shards"][0]["members"][0]["source_id"] = shard["members"][1]["source_id"]
    with pytest.raises(ValueError, match="Changed D shard plan ID"):
        shards.verify_plan(wrong_id, base["plan_id"])
    refresh_recipe(wrong_id, wrong_id["shards"][0])
    with pytest.raises(ValueError, match="Wrong source identity"):
        shards.verify_plan(wrong_id, wrong_id["plan_id"])
    omitted = copy.deepcopy(base)
    omitted["shards"][0]["members"].pop()
    refresh_recipe(omitted, omitted["shards"][0])
    with pytest.raises(ValueError, match="different sources"):
        shards.verify_plan(omitted, omitted["plan_id"])
    duplicate = copy.deepcopy(base)
    duplicate["shards"][0]["members"].append(shard["members"][0])
    refresh_recipe(duplicate, duplicate["shards"][0])
    with pytest.raises(ValueError, match="overlapping or leave gaps"):
        shards.verify_plan(duplicate, duplicate["plan_id"])


def test_multimetric_ceiling_and_indivisible_outlier(tmp_path):
    files = [source(i) for i in (1, 2, 3, 4, 5)]
    policy = {"metric": "capture_ms", "target": 56, "ceilings": {"bytes": 1_000, "retained_bytes": 20}}
    plan = build(tmp_path, "hybrid", files, policy)
    assert member_count(plan) == [2, 1, 1, 1]
    assert plan["policy"] == policy
    # A whole file of 1,000 bytes / 40 ms is legal at the exact boundary.
    exact = build(tmp_path, "exact", files, {"ceilings": {"capture_ms": 40, "bytes": 1_000}})
    assert member_count(exact) == [2, 1, 1, 1]
    # An indivisible source exceeding all targets still remains explicit.
    small = build(tmp_path, "undersized-target", files, {"ceilings": {"capture_ms": 3, "bytes": 100}})
    assert member_count(small) == [1, 1, 1, 1, 1]
    with pytest.raises(ValueError, match="Duplicate shard work limit"):
        build(tmp_path, "duplicate-metric", files,
              {"metric": "capture_ms", "target": 30, "ceilings": {"capture_ms": 35}})


def test_replacement_above_hybrid_ceiling_leaves_unrelated_shards(tmp_path):
    files = [source(n, key=f"source-{n}") for n in (1, 2, 3, 4)]
    policy = {"max_files": 2, "ceilings": {"bytes": 2_000}}
    base = build(tmp_path, "before", files, policy)
    changed = source(20, key="source-1")
    result = build(tmp_path, "after", [changed, *files[1:]], policy, previous=base)
    assert member_count(result) == [1, 2, 1]
    assert group_ids(base) & group_ids(result) == {base["shards"][1]["shard_id"]}
    assert result["shards"][-1]["members"][0]["file_id"] == changed["sha256"] + "#Events"
