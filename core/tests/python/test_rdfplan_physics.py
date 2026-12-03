"""Review queries follow booked feature ports and preserve evidence boundaries."""
import unittest

from rdfplan_physics import format_resources, physics_query, resource_query


def row(ident, kind, name, inputs=(), ids=(), attrs=None):
    return dict(id=ident, kind=kind, name=name, logical=name, branch_id="b1", label="Nominal",
                inputs=list(inputs), input_ids=list(ids), attributes=attrs or {}, detail="", role="", labels=[])


def model(prefix, digest, gate="1", layout="pack"):
    fields = {"backend": "FastForest", "provider": "CPU", "output": "sigmoid(raw_margin)",
              "precision": "float32", "resource.path": "f.txt", "resource.sha256": digest,
              "resource.recovery": "observed-only", "pack_input": "0", "gate_input": gate, "gate_false": "-1",
              "feature_count": "2", "expected_feature.0": "z", "expected_feature.1": "a",
              "feature_layout": layout}
    return {prefix + k: v for k, v in fields.items()}


def fixture():
    return dict(schema="rdf-observational-plan-v3", mode="full", status="completed", event_loops=1, slots=1,
                records=[dict(id="b1", kind="branch", name="input", detail=""),
                         row("p1", "source", "a"), row("p2", "source", "z_JESUp"),
                         row("p3", "source", "enabled"), row("p4", "source", "enabled2"),
                         row("p5", "define", "pack", ["z_JESUp", "a"], ["p2", "p1"], {"pack.layout": "scalars"}),
                         row("p6", "define", "scores", ["pack", "enabled", "enabled2"], ["p5", "p3", "p4"],
                             {**model("model.0.", "1" * 64), **model("model.1.", "2" * 64, gate="2")}),
                         row("p7", "define", "second", ["scores"], ["p6"], {"model.output_index": "1"})])


class PhysicsReviewTest(unittest.TestCase):
    def test_projected_score_selects_model_and_ordered_physical_inputs(self):
        d = physics_query(fixture(), "models", column="second", label="Nominal")
        self.assertEqual(len(d["value"]), 1)
        score = d["value"][0]
        self.assertEqual(score["resource"]["sha256"], "2" * 64)
        self.assertEqual(score["gate"], {"physical": "enabled2", "producer_id": "p4"})
        self.assertEqual([(f["index"], f["model_feature"], f["physical"], f["producer_id"])
                          for f in score["ordered_features"]], [(0, "z", "z_JESUp", "p2"), (1, "a", "a", "p1")])

    def test_persisted_actions_and_mixed_uses(self):
        plan = fixture()
        plan["records"].append(row("p8", "define", "derived", ["second"], ["p7"]))
        plan["records"].append(row("a1", "action", "hist", ["derived"], ["p8"]))
        def members():
            return [m["member"] for m in physics_query(plan, "models", output="hist")["value"]]
        self.assertEqual(members(), ["model.1"])
        plan["records"][-1].update(inputs=["derived", "scores"], input_ids=["p8", "p6"])
        self.assertEqual(members(), ["model.0", "model.1"])

    def test_external_transport_does_not_claim_order_from_loader(self):
        plan = fixture()
        plan["records"][5]["attributes"] = {}
        score = physics_query(plan, "models", column="second")["value"][0]
        self.assertIsNone(score["ordered_features"])
        self.assertEqual(score["expected_feature_order"], ["z", "a"])

    def test_invalid_feature_ports_fail_loudly(self):
        plan = fixture()
        plan["records"][6]["attributes"]["model.1.pack_input"] = "8"
        with self.assertRaisesRegex(ValueError, "Invalid operand"):
            physics_query(plan, "models", producer="p7")

    def test_known_feature_permutation_reports_order_mismatch(self):
        plan = fixture()
        plan["records"][2]["logical"] = "z"
        pack = plan["records"][5]
        pack["inputs"].reverse()
        pack["input_ids"].reverse()
        with self.assertRaisesRegex(ValueError, "Feature order disagrees"):
            resource_query(plan, column="second")

    def test_resource_digest_groups_relocated_bindings_and_keeps_dispositions(self):
        plan = fixture()
        for i, ident in enumerate(("p1", "p2")):
            plan["records"].append(
                row(None, "applied", "xy", attrs={
                    "resource.kind": "correctionlib",
                    "resource.sha256": "a" * 64,
                    "resource.path": f"/stage/{i}/xy.json.gz",
                    "era": "2022_preEE",
                    "fallback": "invalid input sentinel",
                }) | {"producer_id": ident, "role": "cms.met.xy", "detail": "formula"})
        result = resource_query(plan, name="cms.met.xy", column="second", label="Nominal")
        self.assertEqual(len(result["resources"]), 1)
        group = result["resources"][0]
        self.assertEqual(group["digest"], "a" * 64)
        self.assertEqual(len(group["paths"]), 2)
        self.assertEqual({r["producer_id"] for r in group["bindings"]}, {"p1", "p2"})
        self.assertIn("invalid input sentinel", format_resources(result, 0))
        self.assertIn("branch=b1", format_resources(result, 0))
        self.assertEqual(resource_query(plan, name="2" * 64, column="second")["resources"][0]["kind"],
                         "FastForest")

    def test_unbound_recipe_is_distinguished_from_selected_ancestry(self):
        plan = fixture()
        plan["records"].append(
            row(None, "applied", "fit", attrs={"resource.kind": "analytic-fit"})
            | {"role": "vjet.top_fit"})
        result = resource_query(plan, name="vjet.top_fit", column="second")
        self.assertEqual(result["status"], "recorded only as unbound worker evidence")
        self.assertEqual(result["resources"][0]["bindings"][0]["scope"], "unbound_in_worker")

    def test_archived_plan_explains_resource_limitation(self):
        plan = fixture()
        plan["schema"] = "rdf-observational-plan-v1"
        self.assertIn("archived plan", resource_query(plan)["status"])

    def test_older_plans_cannot_claim_typed_models(self):
        plan = fixture()
        plan["schema"] = "rdf-observational-plan-v2"
        self.assertEqual(physics_query(plan, "models", column="second")["value"], [])
        self.assertIn("v2", physics_query(plan, "models")["status"])
