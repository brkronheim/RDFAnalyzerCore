#!/usr/bin/env python3
"""Compare identical nominal and shifted AGC candidate tensors across BDT backends."""

import argparse
import json
from pathlib import Path
import subprocess

import awkward as ak
import numpy as np
import uproot
import xgboost as xgb


def evaluate(tree, models, probe):
    arrays = tree.arrays(["event", "agc_features", "agc_scores"])
    sizes = ak.to_numpy(ak.num(arrays.agc_scores))
    counts = sizes.cumsum()
    starts = np.r_[0, counts[:-1]]
    features = ak.to_numpy(ak.flatten(arrays.agc_features)).reshape(-1, 20)
    probabilities = ak.to_numpy(ak.flatten(arrays.agc_scores))
    events = np.repeat(ak.to_numpy(arrays.event), sizes)
    xgb_margin = np.empty(len(features), "float32")
    fast_margin = np.empty_like(xgb_margin)
    for fold, select_odd in (("even", True), ("odd", False)):
        select = (events % 2) == int(select_odd)
        selected = features[select]
        booster = xgb.Booster(params={"nthread": 1})
        booster.load_model(models / f"model_{fold}.json")
        booster.set_param({"nthread": 1})
        xgb_margin[select] = booster.inplace_predict(selected, predict_type="margin")
        text = "\n".join(" ".join(format(float(value), ".9g") for value in row) for row in selected)
        result = subprocess.run([probe, models / f"model_{fold}.txt"], input=text + "\n",
                                text=True, capture_output=True, check=True)
        fast_margin[select] = np.fromstring(result.stdout, sep=" ", dtype="float32")

    def winners(values):
        return np.array([np.argmax(values[start:stop]) for start, stop in zip(starts, counts, strict=True)])

    expected = winners(xgb_margin)
    ties = sum(np.count_nonzero(xgb_margin[start:stop] == xgb_margin[start + winner]) > 1
               for start, stop, winner in zip(starts, counts, expected, strict=True))
    return {"events": len(sizes), "rows": len(features), "exact_maximum_ties": int(ties),
            "bitwise_margin_differences": int(np.count_nonzero(xgb_margin.view("uint32") != fast_margin.view("uint32"))),
            "maximum_absolute_margin_difference": float(np.max(np.abs(xgb_margin - fast_margin))),
            "raw_winner_differences": int(np.count_nonzero(expected != winners(fast_margin))),
            "xgboost_raw_vs_probability_winner_differences": int(np.count_nonzero(expected != winners(probabilities)))}


def histograms(reference_path, candidate_path):
    reference, candidate = (json.loads(path.read_text()) for path in (reference_path, candidate_path))
    if not reference["histograms"].keys() == candidate["histograms"].keys():
        raise ValueError("histogram inventories differ")
    if any(reference["counts"][name] != candidate["counts"].get(name) for name in reference["counts"]):
        raise ValueError("selection counts differ")
    differing = {}
    for name, bins in reference["histograms"].items():
        for moment, entries in bins.items():
            if not np.allclose(entries, candidate["histograms"][name][moment], rtol=1e-10, atol=1e-8):
                differing.setdefault(name, []).append(moment)
    return {"differing_histograms": differing, "agree": not differing, "histograms": len(reference["histograms"])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("rows", "models", "probe", "coffea-probability", "coffea-raw", "core-probability", "core-raw"):
        parser.add_argument(f"--{name}", type=lambda p: Path(p).resolve(), required=True)
    args = parser.parse_args()
    with uproot.open(args.rows) as data:
        rank = {key: evaluate(data[key], args.models, args.probe) for key in data.keys(cycle=False)}
    print(json.dumps({"xgboost": xgb.__version__, "identical_feature_replay": rank,
                      "probability_histograms": histograms(args.coffea_probability, args.core_probability),
                      "raw_histograms": histograms(args.coffea_raw, args.core_raw)}, indent=2))


if __name__ == "__main__":
    main()
