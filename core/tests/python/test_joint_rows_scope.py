"""Adversarial ownership checks on the scoped shared execution proof."""
from copy import deepcopy

import pytest

from rdfproduction.joint_rows_scope import COLUMNS, expected_gate, science_identity, verify_gate
from rdfproduction.joint_rows_shared import dispatch_policy

PID = "d" * 64
SCOPE = {"input": {"ranges": [[10, 20]]}, "authority": {"partition": PID, "id": "original"}}
RECEIPT = {"partition_id": PID, "first_entry": 10, "stop_entry": 20,
           "admitted": 3, "status": 0, "action_id": "snapshot"}


def plan():
    return {"mode": "full", "status": "completed", "slots": 1, "event_loops": 1, "records": [
        {"kind": "branch", "id": "admission"},
        {"kind": "branch", "id": "scope", "parent_branch_id": "admission", "filter_id": "range"},
        {"kind": "filter", "id": "range", "branch_id": "scope", "name": expected_gate(PID, 10, 20),
         "inputs": [COLUMNS[0]], "input_ids": ["entry"]},
        {"kind": "define", "id": "entry", "name": COLUMNS[0], "inputs": ["rdfentry_"], "input_ids": ["raw-entry"]},
        {"kind": "define", "id": "fills", "name": COLUMNS[-1], "branch_id": "admission",
         "input_ids": ["a", "b"]},
        {"kind": "action", "id": "science", "branch_id": "admission", "name": "vjet_joint",
         "input_ids": ["a", "b"]},
        {"kind": "action", "id": "snapshot", "name": f"vjet_joint_rows.{PID}", "branch_id": "scope",
         "inputs": list(COLUMNS), "input_ids": ["entry", "run", "lumi", "event", "fills"],
         "attributes": {"science_action": "vjet_joint", "partition_id": PID, "first_entry": "10",
                        "stop_entry": "20", "tree": "JointIterationRows"}},
        {"kind": "source", "id": "raw-entry", "name": "rdfentry_"},
        {"kind": "opaque", "name": "VjetJointIterationRows", "role": "vjetJointIterationRows",
         "branch_id": "admission"},
        *({"kind": "source", "id": key, "name": column}
          for key, column in zip(("run", "lumi", "event"), COLUMNS[1:4], strict=True)),
    ]}


@pytest.mark.parametrize("index,field,replacement", [
    (2, "name", expected_gate(PID, 11, 20)), (2, "input_ids", ["wrong-entry"]),
    (3, "inputs", ["event"]), (4, "input_ids", ["replacement"]),
    (5, "branch_id", "scope"), (6, "branch_id", "admission"),
])
def test_wrong_gate_or_physics_ancestry(index, field, replacement):
    original = plan()
    assert verify_gate(original, RECEIPT, SCOPE)["partition_id"] == PID
    modified = deepcopy(original)
    modified["records"][index][field] = replacement
    with pytest.raises((ValueError, KeyError)):
        verify_gate(modified, RECEIPT, SCOPE)


def test_good_snapshot_bytes_cannot_excuse_incomplete_loop():
    document = plan()
    document["event_loops"] = 0
    with pytest.raises(ValueError, match="completed observed RDF loop"):
        verify_gate(document, RECEIPT, SCOPE)


def test_identity_is_scope_and_content_not_operational_composition():
    revised = deepcopy(SCOPE)
    revised["authority"]["id"] = "new-plan"
    assert science_identity(revised, "dep", "schema", "rows") == science_identity(
        SCOPE, "dep", "schema", "rows")
    assert science_identity(SCOPE, "dep", "schema", "changed") != science_identity(
        SCOPE, "dep", "schema", "rows")


def test_dense_only_production_policy():
    assert dispatch_policy([(10, 20)])[0] == "independent"
    assert dispatch_policy([(20, 30), (10, 20)])[0] == "shared-graph"
    assert dispatch_policy([(10, 20), (21, 30)])[0] == "bounded-process"
    with pytest.raises(ValueError, match="overlap"):
        dispatch_policy([(10, 20), (19, 30)])
