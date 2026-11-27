"""Qualify the separately released FastForest candidate-row replay inside the campaign sandbox."""
import json
import os
from pathlib import Path
import subprocess
import sys

STAGE = Path("/campaign")
MODEL = STAGE / "model"
sys.path.insert(0, str(STAGE / "controller"))
from rdfplan import load_plan
from rdfplan_physics import physics_query
from run_bundle import file_digest, verify_bundle, write_json


def projections(plan):
    models = physics_query(plan, "models", output="nd_histograms_v1/fold_score_", bundle=MODEL/"bundle")["value"]
    return [{
        "model": m["resource"]["sha256"], "gate": m["gate"]["physical"], "gate_false": m["gate_false"],
        "backend": m["backend"], "provider": m["provider"], "precision": m["precision"], "output": m["output"],
        "features": [(f["model_feature"], f["physical"]) for f in m["ordered_features"]],
        "all_features_bound": all(f["producer_id"] for f in m["ordered_features"]),
        "recoverable": m["bundle_verification"]["state"],
    } for m in models]


def main():
    import ROOT
    from compare_worker_products import histogram_signature
    out = Path("/work/model")
    out.mkdir()
    verify_bundle(MODEL/"bundle")
    config = json.loads((MODEL/"worker.json").read_text())
    (out/"worker.txt").write_text("".join(f"{k}={v}\n" for k, v in config.items()))
    with (out/"worker.log").open("w") as log:
        subprocess.run([os.environ.get("RDF_RELEASE_MODEL_WORKER", MODEL/"bin/worker"), out/"worker.txt"], cwd=MODEL/"bundle",
                       stdout=log, stderr=subprocess.STDOUT, check=True)
    new = load_plan(out/"plan.json", out/"metadata.root")
    old = load_plan(MODEL/"reference/plan.json.gz", MODEL/"reference/metadata.root")
    measured = projections(new)
    if measured != projections(old) or len(measured) != 2 or new["event_loops"] != 1:
        raise ValueError("Restored FastForest model, gate, ordered feature ancestry or loop count changed")
    with ROOT.TFile.Open(str(MODEL/"reference/skim.root")) as ref, ROOT.TFile.Open(str(out/"skim.root")) as actual:
        lt, rt = ref.Get("Events"), actual.Get("Events")
        branches = [b.GetName() for b in lt.GetListOfBranches()]
        if branches != [b.GetName() for b in rt.GetListOfBranches()] or lt.GetEntries() != rt.GetEntries():
            raise ValueError("FastForest skim schema or population changed")
        left = [lt.GetLeaf(k) for k in branches]
        right = [rt.GetLeaf(k) for k in branches]
        for i in range(lt.GetEntries()):
            lt.GetEntry(i)
            rt.GetEntry(i)
            if any(a.GetValue() != b.GetValue() for a, b in zip(left, right)):
                raise ValueError(f"FastForest score/fold/reference mismatch at row {i}")
        n = lt.GetEntries()
    key = "nd_histograms_v1/fold_score_"
    with ROOT.TFile.Open(str(MODEL/"reference/metadata.root")) as ref, ROOT.TFile.Open(str(out/"metadata.root")) as actual:
        if histogram_signature(ref.Get(key)) != histogram_signature(actual.Get(key)):
            raise ValueError("Restored FastForest histogram, flows or variances changed")
    write_json(out/"qualification.json", dict(schema="rdf-campaign-model-replay-v1", rows=n,
               boundary="prepared jet-assignment rows and fold tags", projections=measured,
               input_sha256=file_digest(MODEL/"data/rows.root"), branches=branches, histogram=key))


if __name__ == "__main__":
    main()
