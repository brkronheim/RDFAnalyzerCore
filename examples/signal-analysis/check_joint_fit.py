"""Check non-nominal two-channel fits and optionally an independent Poisson scan."""
import argparse
import json
from pathlib import Path

import numpy as np
import uproot


def combine_result(path):
    import ROOT

    with ROOT.TFile.Open(str(path)) as root:
        fit = root.Get("fit_s")
        if not fit or fit.status() != 0 or fit.covQual() != 3:
            raise ValueError("Combine signal fit did not converge with a full covariance")
        return {"status": int(fit.status()), "covariance_quality": int(fit.covQual()),
                "parameters": {p.GetName(): {"value": p.getVal(), "error": p.getError()}
                               for p in fit.floatParsFinal()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("injection", type=Path)
    parser.add_argument("--combine", type=Path, required=True, help="FitDiagnostics ROOT file")
    parser.add_argument("--rabbit", type=Path, required=True, help="rabbit_fit_result.json")
    parser.add_argument("--poisson-scan", type=Path, help="Combine grid ROOT output on the Poisson model")
    args = parser.parse_args()

    ref = json.loads(args.injection.read_text())
    combine = combine_result(args.combine)
    rabbit = json.loads(args.rabbit.read_text())["fit"]
    if not rabbit["minimizer_status"]["success"] or abs(rabbit["edm"]) > 1e-5:
        raise ValueError("Rabbit did not minimize the fixed synthetic observations")
    shapes = json.loads(Path(rabbit["histograms"]).read_text())["channels"]
    with uproot.open(args.combine) as diagnostics:
        for channel, expected in ref["channels"].items():
            np.testing.assert_allclose(shapes[channel]["data"], expected["observation"], rtol=1e-7)
            np.testing.assert_allclose(shapes[channel]["postfit"], expected["observation"], rtol=2e-3)
            values = diagnostics[f"shapes_fit_s/{channel}/total"].values()
            np.testing.assert_allclose(values, expected["observation"], rtol=2e-3)
    for name, estimate in (("Combine", combine["parameters"]["r"]), ("Rabbit", rabbit["poi_results"]["r"])):
        if abs(estimate["value"] - ref["strength"]) > 0.005:
            raise ValueError(f"{name}: failed to recover the synthetic injection: {estimate}")
        if not np.isfinite(estimate["error"]) or estimate["error"] <= 0:
            raise ValueError(f"{name}: invalid uncertainty {estimate}")
    if ref["level"] == "poisson":
        info = sum(np.sum(np.square(ch["signal"]) / np.array(ch["observation"]))
                   for ch in ref["channels"].values())
        for estimate in (combine["parameters"]["r"], rabbit["poi_results"]["r"]):
            np.testing.assert_allclose(estimate["error"], 1 / np.sqrt(info), rtol=0.02)
    if args.poisson_scan:
        if ref["level"] != "poisson":
            parser.error("the analytic scan requires the fixed-nuisance Poisson model")
        with uproot.open(args.poisson_scan) as root:
            points = root["limit"].arrays(["r", "deltaNLL"], library="np")
        profiled = np.zeros(len(points["r"]))
        for channel in ref["channels"].values():
            counts = np.array(channel["observation"])
            means = np.array(channel["background"]) + points["r"][:, None] * np.array(channel["signal"])
            profiled += np.sum(means - counts + counts * np.log(counts / means), axis=1)
        np.testing.assert_allclose(points["deltaNLL"], profiled, atol=0.015, rtol=0.005)

    print(json.dumps({"level": ref["level"], "injected_strength": ref["strength"],
                      "combine": combine, "rabbit": {"edm": rabbit["edm"],
                      "parameters": {**rabbit["poi_results"], **rabbit["nuisance_results"]},
                      "covariance_rank": rabbit["covariance_rank"]}}, indent=2))


if __name__ == "__main__":
    main()
