"""Physical lane and opacity semantics of the public plan inspection command."""

import gzip
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import types

from rdfplan import booking_stats, format_plan, inspect, load_plan, read_products, verify_leaf


def row(kind, name, inputs=(), logical="", label="", labels=()):
    return dict(kind=kind, name=name, logical=logical, inputs=list(inputs), label=label,
                labels=list(labels), stage=0, attributes={}, detail="", role="")


def plan(records):
    return dict(schema="rdf-observational-plan-v1", mode="full", status="completed",
                slots=1, event_loops=1, stage_semantics="branch identity unknown",
                context={"era": "2024"}, counts={}, records=records)


class TestPlanInspection(unittest.TestCase):
    def test_group_actual_inputs_and_trace_only_selected_lane(self):
        labels = ["Nominal", "JESUp", "pdf14"]
        data = plan([row("define", "score", ["jets"], "score", "Nominal"),
                     row("define", "score_JESUp", ["shiftedJets"], "score", "JESUp"),
                     row("fallback", "pdf14Weight"),
                     row("opaque", "user code"),
                     row("action_input", "mass", ["score", "score_JESUp", "score"], "observable", labels=labels),
                     row("action_input", "mass", ["w", "w", "pdf14Weight"], "weight", labels=labels),
                     row("action", "mass", ["packedValues", "packedWeights"], labels=labels)])
        result = inspect(data, output="mass", label="pdf14")
        self.assertEqual(result["action_states"][0]["labels"], ["Nominal", "pdf14"])
        self.assertEqual([r["name"] for r in result["records"]], ["score", "mass"])
        self.assertEqual([r["name"] for r in result["product_candidates"]], ["pdf14Weight"])
        self.assertEqual(result["opaque_bookings_in_worker"], 1)
        self.assertIn("shiftedJets", format_plan(inspect(data, output="mass", label="JESUp")))
        with self.assertRaisesRegex(ValueError, "No matching"):
            inspect(data, output="mass", label="bad")

    def test_branch_collision_does_not_invent_a_producer(self):
        data = plan([row("define", "p", ["a"]), row("disabled", "p"),
                     row("define", "p", ["b"]), row("applied", "p"),
                     row("action", "plot", ["p", "external"])])
        result = inspect(data, output="plot")
        self.assertEqual([r["name"] for r in result["records"]], ["plot"])
        self.assertEqual(result["product_candidates"], [])
        self.assertEqual(len(result["boundaries"]), 3)
        self.assertIn("multiple prior bookings", format_plan(result))

    def test_labeled_column_finds_subsequently_reported_physical_fallback(self):
        data = plan([row("define", "id_bits", ["jet_pt"], "id_bits", "Nominal"),
                     row("fallback", "id_bits")])
        self.assertEqual([r["kind"] for r in inspect(data, column="id_bits", label="Nominal")["product_candidates"]],
                         ["fallback"])

    def test_prior_filter_is_a_candidate_and_does_not_prove_branch_scope(self):
        data = plan([row("filter", "earlier", ["pass"]), row("action", "h", ["value"]),
                     row("filter", "later", ["veto"])])
        result = inspect(data, output="h")
        self.assertEqual([r["name"] for r in result["prior_filter_candidates"]], ["earlier"])
        self.assertEqual([r["name"] for r in result["records"]], ["h"])

    def test_second_label_can_reference_existing_physical_booking(self):
        data = plan([row("define", "weight_shared", ["ratio"], "weight", "pdf1"),
                     row("mapping", "weight_shared", logical="weight", label="pdf2")])
        selected = inspect(data, column="weight", label="pdf2")
        self.assertEqual([r["kind"] for r in selected["records"]], ["define", "mapping"])
        self.assertEqual(selected["boundaries"][0]["column"], "ratio")

    def test_multiple_product_roles_on_one_physical_input_remain_candidates(self):
        first = row("applied", "jetMomentum")
        second = dict(first, role="smearing")
        data = plan([dict(first, role="calibration"), second,
                     row("action", "jets", ["jetMomentum"])])
        result = inspect(data, output="jets")
        self.assertEqual([p["role"] for p in result["product_candidates"]], ["calibration", "smearing"])

    def test_custom_action_persisted_keys_and_opaque_lane(self):
        action = dict(row("action", "fit", ["packed"]), attributes={"output.sumw": "fit_sumw"})
        result = inspect(plan([action]), output="fit_sumw")
        self.assertEqual(result["boundaries"][0]["column"], "packed")
        with self.assertRaisesRegex(ValueError, "No matching"):
            inspect(plan([action]), output="fit_sumw", label="JESUp")

    def test_shared_weight_lane_reaches_the_original_mask(self):
        graph = plan([row("mask", "mask1", ["pass_nominal"], "selection", "Nominal"),
                      row("mask_mapping", "mask1", logical="selection", label="weightUp"),
                      row("action_input", "h", ["mask1", "mask1"], "accept", labels=["Nominal", "weightUp"]),
                      row("action", "h", ["pack"], labels=["Nominal", "weightUp"])])
        selected = inspect(graph, output="h", label="weightUp")
        self.assertEqual(selected["boundaries"], [{"column": "pass_nominal", "detail": "source or unobserved producer"}])
        self.assertEqual([r["kind"] for r in inspect(graph, column="selection", label="weightUp")["records"]],
                         ["mask", "mask_mapping"])

    def test_axis_name_counts_are_local_to_booking(self):
        axis = row("action_input", "h", ["x", "x", "x_JES"], "value", labels=["Nominal", "pdf", "JES"])
        stats = booking_stats(plan([axis, dict(axis, name="h2")]))
        self.assertEqual(stats["observed_axis_totals"]["value"], {"logical_bindings": 6, "physical_names": 4})
        self.assertEqual(len(stats["observed_action_labels"]), 3)

    def test_uninstrumented_empty_and_resolved_job_inventory(self):
        records = [{"sample": "DY", "id": i, "provenance": provenance} for i, provenance in
                   enumerate([{}, {"observation.products.v1": "[]"},
                              {"observation.products.v1": '[{"kind":"fallback"}]'}])]
        metadata = types.SimpleNamespace(load_metadata_records=lambda path: records)
        with patch.dict(sys.modules, {"metadata_io": metadata}):
            self.assertEqual([j["products"] for j in read_products("merged.root")],
                             [None, [], [{"kind": "fallback"}]])

    def test_bound_run_summary_cannot_be_removed_or_reinterpreted(self):
        data = plan([])
        data.update(schema="rdf-observational-plan-v3", mode="full", event_loops=1, slots=1)
        keys = {"job.logical_id": "a", "observation.records_md5": hashlib.md5(b"").hexdigest(),
                "observation.run_summary": "rdf-observational-plan-v3/full/1/1"}
        data["provenance"] = keys
        data["records"] = data.pop("records")
        raw = json.dumps(data, separators=(",", ":")).encode()
        leaf = {"provenance": keys.copy(), "sample": "DY", "id": "1"}
        mocks = types.SimpleNamespace(load_metadata_records=lambda path: [leaf])
        with patch.dict(sys.modules, {"metadata_io": mocks}):
            self.assertTrue(verify_leaf(data, raw, "x")["run_summary_bound"])
            for field, value in [("schema", "rdf-observational-plan-v2"), ("event_loops", 8)]:
                with self.assertRaisesRegex(ValueError, "run summary"):
                    verify_leaf(dict(data, **{field: value}), raw, "x")
            del keys["observation.run_summary"]
            with self.assertRaisesRegex(ValueError, "matching metadata leaf"):
                verify_leaf(data, raw, "x")

    def test_execution_counts_have_their_own_root_digest(self):
        data = plan([])
        data.pop("records")
        counts = [{"producer_id": "p1", "calls": 2}]
        fields = '"evaluation_unmatched":[],"evaluations":' + json.dumps(counts, separators=(",", ":"))
        keys = {"job.logical_id": "a", "observation.records_md5": hashlib.md5(b"").hexdigest(),
                "observation.evaluations_md5": hashlib.md5(fields.encode()).hexdigest()}
        data.update(provenance=keys, evaluation_unmatched=[], evaluations=counts, records=[])
        leaf = {"provenance": keys.copy(), "sample": "DY", "id": "1"}
        mocks = types.SimpleNamespace(load_metadata_records=lambda path: [leaf])
        raw = json.dumps(data, separators=(",", ":")).encode()
        with patch.dict(sys.modules, {"metadata_io": mocks}):
            self.assertEqual(verify_leaf(data, raw, "leaf.root")["job"], "1")
            with self.assertRaisesRegex(ValueError, "evaluations differ"):
                verify_leaf(data, raw.replace(b'"calls":2', b'"calls":9'), "leaf.root")
            for key in ["evaluations", "evaluation_unmatched"]:
                data.pop(key)
            keys.pop("observation.evaluations_md5")
            with self.assertRaisesRegex(ValueError, "one matching"):
                verify_leaf(data, json.dumps(data, separators=(",", ":")).encode(), "leaf.root")

    def test_verify_bound_records_input_and_attempt_across_leaves(self):
        from copy import deepcopy
        data = plan([])
        data.pop("records")
        records = [row("opaque", "raw", ["jets"])]
        inner = json.dumps(records, separators=(",", ":"))[1:-1].encode()
        keys = {"job.logical_id": "a", "filelist.hash": "f", "job.attempt_id": "1",
                "observation.records_md5": hashlib.md5(inner).hexdigest()}
        data.update(provenance=keys, records=records)
        raw = json.dumps(data, separators=(",", ":")).encode()
        one = {"provenance": keys.copy(), "sample": "DY", "id": "1"}
        other = deepcopy(one)
        other["provenance"]["filelist.hash"] = "other"
        mocks = types.SimpleNamespace(load_metadata_records=lambda path: [other, one])
        with patch.dict(sys.modules, {"metadata_io": mocks}):
            self.assertEqual(verify_leaf(data, raw, "merged.root")["job"], "1")
            with self.assertRaisesRegex(ValueError, "digest"):
                verify_leaf(data, raw.replace(b'"jets"', b'"muons"'), "merged.root")
            other["provenance"] = keys.copy()
            with self.assertRaisesRegex(ValueError, "found 2"):
                verify_leaf(data, raw, "merged.root")
            for leaf in (one, other):
                leaf["provenance"]["job.attempt_id"] = "2"
            with self.assertRaisesRegex(ValueError, "found 0"):
                verify_leaf(data, raw, "merged.root")

    def test_summary_cli_and_invalid_schema(self):
        data = plan([])
        data["mode"] = "summary"
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "plan.json"
            path.write_text(json.dumps(data))
            proc = subprocess.run([sys.executable, "-m", "rdfplan", str(path), "--json"],
                                  text=True, check=True, capture_output=True)
            self.assertEqual(json.loads(proc.stdout), data)
            packed = Path(tmp) / "plan.json.gz"
            packed.write_bytes(gzip.compress(path.read_bytes()))
            self.assertEqual(load_plan(packed), data)
            with self.assertRaisesRegex(ValueError, "full"):
                inspect(load_plan(path), column="p")
            path.write_text("{}")
            with self.assertRaisesRegex(ValueError, "schema|rdf-observational"):
                load_plan(path)

