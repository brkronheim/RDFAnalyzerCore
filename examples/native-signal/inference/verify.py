"""Check the model, migration, signed fills and sumw2 from the native tutorial."""
import argparse
from array import array
from collections import defaultdict
import json
import math
from pathlib import Path

import ROOT


def expected_bins(events, axis):
    shifts = {"Nominal": 1.0, "jetPtUp": 1.05, "jetPtDown": 0.95}
    bins = defaultdict(lambda: [0.0, 0.0])
    for event in events:
        # The only accepted muon is exactly on the subleading jet in the
        # overlap events, leaving no pair. This fixture oracle is independent
        # of the framework's collection and DeltaR implementation.
        if (event.event - 1) % 11 == 0:
            continue
        for label, scale in shifts.items():
            # For the remaining events both jets pass every pT variation.
            pt = [float(x) * scale for x in event.Jet_pt]
            eta, phi, mass = event.Jet_eta, event.Jet_phi, event.Jet_mass
            momenta = [
                (pt[i] * math.cos(phi[i]), pt[i] * math.sin(phi[i]),
                 pt[i] * math.sinh(eta[i]))
                for i in range(2)
            ]
            energy = sum(math.sqrt(sum(p * p for p in v) + m * m)
                         for v, m in zip(momenta, mass))
            momentum = [a + b for a, b in zip(*momenta)]
            dijet_mass = math.sqrt(energy**2 - sum(p * p for p in momentum))
            delta_r = math.hypot(eta[0] - eta[1], math.remainder(phi[0] - phi[1], 2 * math.pi))
            score = (7 / 30) * (max(pt) / 100 + dijet_mass / 100 + delta_r) - 19 / 15
            region = "sr" if max(pt) >= 100 else "cr"
            weights = bins[region, label, axis.FindFixBin(score)]
            weights[0] += event.genWeight
            weights[1] += event.genWeight**2
    return bins


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=Path("inputs/signal.root"))
    parser.add_argument("--histograms", type=Path, default=Path("score.root"))
    args = parser.parse_args()

    with ROOT.TFile.Open(str(args.input)) as source, ROOT.TFile.Open(str(args.histograms)) as output:
        schema = json.loads(str(output.Get("__rdf_histogram_schema_v1").GetString()))
        record = next(h for h in schema["histograms"] if h["name"] == "score")
        hist = output.Get(f'{schema["directory"]}/{record["key"]}')
        channel, systematic, observable = (
            next(i for i, axis in enumerate(record["axes"]) if axis["role"] == role)
            for role in ("channel", "systematic", "observable")
        )
        channel_axis, syst_axis, score_axis = (
            hist.GetAxis(i) for i in (channel, systematic, observable)
        )
        expected = expected_bins(source.Get("Events"), score_axis)
        actual = {}
        coords = array("i", [0] * hist.GetNdimensions())
        for i in range(hist.GetNbins()):
            content = hist.GetBinContent(i, coords)
            variance = hist.GetBinError2(i)
            # The categorical underflow represents a failed region predicate.
            region = channel_axis.GetBinLabel(coords[channel])
            if region and (content or variance):
                key = (region,
                       syst_axis.GetBinLabel(coords[systematic]), coords[observable])
                assert key not in actual, f"Unexpected duplicate slice bin: {key}"
                actual[key] = [content, variance]
        assert actual == dict(expected), f"Observed {actual}, expected {dict(expected)}"
        for label in ("Nominal", "jetPtUp", "jetPtDown"):
            totals = [sum(w[0] for (reg, syst, _), w in actual.items()
                          if reg == region and syst == label) for region in ("sr", "cr")]
            print(f"{label} SR={totals[0]:g} CR={totals[1]:g}")
        print(f"Verified contents and sumw2 in {len(actual)} weighted bins")


if __name__ == "__main__":
    main()
