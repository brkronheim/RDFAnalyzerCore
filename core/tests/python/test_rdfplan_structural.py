"""Consumer-side structural IDs and packed RDF input slots."""

from copy import deepcopy
import unittest

from rdfplan import inspect, format_plan
from rdfplan_structural import format_demand, producer_demand, structural_stats


def op(kind, ident, name="", inputs=(), branch="b0", **fields):
    row = {"kind": kind, "id": ident, "branch_id": branch, "name": name, "input_ids": list(inputs),
           "inputs": [], "logical": name, "role": "", "detail": "", "label": "", "labels": [],
           "attributes": {}}
    return dict(row, **fields)


def fixture():
    rows = [op("branch", "b0", detail="root"),
            op("source", "p0", "event"), op("define", "p1", "selected", ["p0"]),
            op("opaque_input", "px", "raw_mask"), op("filter", "pf", "pass", ["px"], "b1"),
            op("branch", "b1", branch="b1", parent_branch_id="b0", filter_id="pf", detail="filter"),
            op("branch", "b2", branch="b2", parent_branch_id="b0", detail="fork"),
            op("define", "p2", "selected", ["p0"], "b2"),
            op("define", "p3", "weight"), op("define", "p4", "weight_shift", ["p3"]),
            op("define", "p5", "packed_value", ["p1", "p1"], "b1"),
            op("define", "p6", "packed_weight", ["p3", "p4"], "b1"),
            op("action", "a1", "bank", ["p5", "p6"], "b1", attributes={"output.sumw": "bank_sumw"}),
            op("action", "a2", "other", ["p2"], "b2"),
            op("applied", None, "weight_shift", role="calibration", producer_id="p4"),
            op("missing_required", None, "failed", role="leg")]
    for i, name, weight in [(0, "Nominal", "p3"), (1, "pdf", "p4")]:
        rows.append(op("lane", f"l{i}", branch="b1", action_id="a1", label=name,
                       paths={"value": [0, i], "weight": [1, i]}, roles={"value": "p1", "weight": weight}))
    return {"schema": "rdf-observational-plan-v2", "status": "completed", "mode": "full",
            "records": rows, "slots": 1, "event_loops": 1}


class TestStructuralQueries(unittest.TestCase):
    def test_demand_counts_edges_labels_and_union_gate_separately(self):
        plan = fixture()
        row = producer_demand(plan, "p1")
        self.assertEqual(row["direct_consumers"], 1)
        self.assertEqual(len(row["direct_edges"]), 2)
        self.assertEqual([r["label"] for r in row["actions"][0]["lanes"]], ["Nominal", "pdf"])
        self.assertIsNone(row["evaluation"])
        shifted = producer_demand(plan, "p4")
        self.assertEqual([r["label"] for r in shifted["actions"][0]["lanes"]], ["pdf"])
        gate = producer_demand(plan, "px")["actions"]
        self.assertEqual(len(gate), 1)
        self.assertFalse(gate[0]["value_dependency"])
        self.assertEqual(gate[0]["filter_ids"], ["pf"])
        self.assertFalse(gate[0]["lanes"])

    def test_named_demand_resolves_recorded_mapping_and_rejects_ambiguous_branches(self):
        plan = fixture()
        plan["records"].extend([
            op("mapping", None, "weight_shift", logical="weight", label="pdf", producer_id="p4"),
            op("mapping", None, "weight_shift", logical="weight", label="replica", producer_id="p4"),
            op("mapping", None, "weight_shift", logical="pdf_alias", label="pdf", producer_id="p4"),
            op("mapping", None, "packed_weight", logical="weight_shift", label="pdf", producer_id="p6"),
            op("mapping", None, "unknown", logical="unbound", label="pdf"),
            op("alias", "p7", "weight_alias", ["p3"]),
        ])
        report = producer_demand(plan, "weight", label="pdf")
        self.assertEqual(report["producer"], producer_demand(plan, "p4")["producer"])
        self.assertEqual(report["mapped_labels"], ["pdf", "replica"])
        self.assertEqual(report["products"][0]["role"], "calibration")
        self.assertEqual(producer_demand(plan, "weight")["producer"]["id"], "p3")
        self.assertEqual(producer_demand(plan, "weight_shift")["producer"]["id"], "p4")
        self.assertEqual(producer_demand(plan, "weight_shift", label="pdf")["producer"]["id"], "p4")
        self.assertEqual(producer_demand(plan, "pdf_alias")["producer"]["id"], "p4")
        self.assertIn("unmeasured", format_demand(report, limit=1))
        with self.assertRaisesRegex(ValueError, "matches 2 bookings"):
            producer_demand(plan, "selected")
        with self.assertRaisesRegex(ValueError, "No recorded producer"):
            producer_demand(plan, "weight", label="missing")
        with self.assertRaisesRegex(ValueError, "without producer ownership"):
            producer_demand(plan, "unbound", label="pdf")
        with self.assertRaisesRegex(ValueError, "resolve differently on each branch"):
            producer_demand(plan, "weight_alias")

    def test_wrapper_role_does_not_leak_another_lanes_inputs(self):
        plan = fixture()
        for row in plan["records"]:
            if row["kind"] == "lane":
                row["paths"]["weight_packet"] = [1]
                row["roles"]["weight_packet"] = "p6"
        lanes = producer_demand(plan, "p4")["actions"][0]["lanes"]
        self.assertEqual(lanes, [{"lane_id": "l1", "label": "pdf", "roles": ["weight"]}])

    def test_measured_calls_must_belong_to_this_booking_and_sum_across_slots(self):
        plan = fixture()
        row = dict(producer_id="p1", branch_id="b0", physical="selected", logical="selected",
                   label="", calls=0, slots=[{"slot": 0, "calls": 0}])
        plan["evaluations"] = [row]
        self.assertEqual(producer_demand(plan, "p1")["evaluation"]["calls"], 0)
        row["calls"] = 3
        with self.assertRaisesRegex(ValueError, "per-slot"):
            producer_demand(plan, "p1")
        row["calls"] = 0
        row["branch_id"] = "b2"
        with self.assertRaisesRegex(ValueError, "booking"):
            producer_demand(plan, "p1")
        plan["evaluations"].append(dict(row))
        with self.assertRaisesRegex(ValueError, "one completed"):
            producer_demand(plan, "p1")

    def test_member_slots_and_branch_gate_are_independent(self):
        result = inspect(fixture(), output="bank_sumw", label="pdf")
        members = {m["role"]: m for m in result["lanes"][0]["members"]}
        self.assertEqual(members["value"]["chain"], ["a1", "p5", "p1"])
        self.assertEqual(members["value"]["nominal_comparison"], "shared")
        self.assertEqual(members["weight"]["chain"], ["a1", "p6", "p4"])
        self.assertEqual(members["weight"]["nominal_comparison"], "distinct")
        self.assertEqual([r["producer_id"] for r in result["products"]], ["p4"])
        self.assertNotIn("p2", [r["id"] for r in result["producers"]])
        self.assertEqual(result["row_filter_producer_ids"], ["pf", "px"])
        self.assertEqual(result["row_filter_boundaries"][0]["id"], "px")
        self.assertIn("bank_sumw", format_plan(result))

    def test_direct_histogram_matches_booked_variation_and_shows_unnamed_cut(self):
        plan = fixture()
        plan["schema"] = "rdf-observational-plan-v3"
        gate = next(r for r in plan["records"] if r["id"] == "pf")
        gate.update(name="", inputs=["raw_mask"])
        action = op("action", "a3", "shifted", ["p1", "p4"], "b1",
                    attributes={"output.histogram": "python_histograms/shifted",
                                "producer.operation": "histo1d", "variation": "pdf"})
        plan["records"].append(action)
        report = inspect(plan, output="python_histograms/shifted", label="pdf")
        self.assertEqual(report["actions"], [action])
        self.assertEqual(report["lanes"], [])
        self.assertIn("pf filter (b1) <- raw_mask", format_plan(report))
        with self.assertRaisesRegex(ValueError, "No observed action"):
            inspect(plan, output="python_histograms/shifted", label="Nominal")

    def test_explicit_queries_and_duplicate_names(self):
        plan = fixture()
        self.assertEqual(inspect(plan, lane="l1")["lanes"][0]["action_id"], "a1")
        self.assertEqual([r["id"] for r in inspect(plan, branch="b2")["branches"]], ["b2", "b0"])
        self.assertEqual(inspect(plan, producer="p2")["producers"][0]["branch_id"], "b2")
        self.assertEqual(inspect(plan, output="other")["producers"][0]["id"], "p2")
        self.assertEqual(structural_stats(plan)["lanes"], 2)

    def test_opaque_lane_and_failed_product_remain_unknown(self):
        plan = fixture()
        plan["records"].append(op("lane", "l2", branch="b1", action_id="a1", label="unknown",
                                  paths={}, roles={}, attributes={"opaque": "deferred callback"}))
        self.assertEqual(inspect(plan, lane="l2")["boundaries"][0]["kind"], "opaque_lane")
        r = inspect(plan, column="failed")
        self.assertEqual(r["unbound_products"][0]["kind"], "missing_required")
        self.assertFalse(r["producers"])

    def test_malformed_endpoint_or_duplicate_id_cannot_be_reported_as_proof(self):
        plan = fixture()
        plan["records"][-1]["roles"]["weight"] = "p3"
        with self.assertRaisesRegex(ValueError, "endpoint"):
            inspect(plan, lane="l1")
        plan["records"].append(deepcopy(plan["records"][0]))
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            inspect(plan, branch="b0")

    def test_nd_requests_do_not_add_unconsumed_producers(self):
        plan = fixture()
        axis = op("action_input", None, logical="mass", labels=["Nominal"],
                  action_id="a2")
        axis["inputs"] = ["selected"]
        axis["input_ids"] = ["p1"]
        plan["records"].append(axis)
        report = inspect(plan, output="other", label="Nominal")
        self.assertEqual(report["axis_states"][0]["candidate_producer_id"], "p1")
        self.assertEqual(report["axis_states"][0]["binding"], "pretransport_request")
        self.assertEqual([r["id"] for r in report["producers"]], ["p2", "p0"])

    def test_two_logical_lanes_can_bind_the_same_value_and_weight(self):
        plan = fixture()
        # The two physical packs contain identical ID operands at indices 0 and 1.
        packed_weight = next(r for r in plan["records"] if r["id"] == "p6")
        packed_weight["input_ids"][1] = "p3"
        plan["records"][-1]["roles"]["weight"] = "p3"
        r = inspect(plan, output="bank_sumw", label="pdf")
        m = r["lanes"][0]["members"]
        self.assertEqual([s["producer_id"] for s in m], ["p1", "p3"])
        self.assertTrue(all(s["nominal_comparison"] == "shared" for s in m))
        self.assertEqual([s["path"] for s in m], [[0, 1], [1, 1]])

    def test_lane_cannot_claim_another_action_branch(self):
        plan = fixture()
        plan["records"][-1]["branch_id"] = "b2"
        with self.assertRaisesRegex(ValueError, "branch"):
            inspect(plan, lane="l1")

    def test_v1_reports_no_structural_identity(self):
        plan = fixture()
        plan["schema"] = "rdf-observational-plan-v1"
        with self.assertRaisesRegex(ValueError, "require a v2"):
            inspect(plan, branch="b1")
