"""Rank the same hadronic dijet candidates using a Python-authored native kernel."""
import argparse
from math import cos, cosh, sin, sinh, sqrt
from pathlib import Path

from rdfanalysis import Analysis, AnalysisConfig, CollectionRef


def ranked_mass(pt, eta, phi, mass):
    # This ordinary numerical function is compiled by define_numba.
    best = -1.
    best_score = float("inf")
    # Match the C++ stable pT ordering in case two pairs have the same score.
    order = (-pt).argsort(kind="mergesort")
    for i in range(len(order)):
        a = order[i]
        if pt[a] <= 30. or abs(eta[a]) >= 2.4:
            continue
        for j in range(i + 1, len(order)):
            b = order[j]
            if pt[b] <= 30. or abs(eta[b]) >= 2.4:
                continue
            x = pt[a]*cos(phi[a]) + pt[b]*cos(phi[b])
            y = pt[a]*sin(phi[a]) + pt[b]*sin(phi[b])
            z = pt[a]*sinh(eta[a]) + pt[b]*sinh(eta[b])
            e = sqrt(mass[a]**2 + (pt[a]*cosh(eta[a]))**2)
            e += sqrt(mass[b]**2 + (pt[b]*cosh(eta[b]))**2)
            pair_mass = sqrt(max(0., e*e - x*x - y*y - z*z))
            score = abs(pair_mass - 125.)
            if score < best_score:
                best, best_score = pair_mass, score
    return best


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input")
    parser.add_argument("--output", default="native-kernel.root")
    args = parser.parse_args()
    analysis = Analysis(AnalysisConfig(files=[args.input], output=args.output, skim=False,
                                       persist_histograms=True, systematics=False,
                                       strict_systematics=True))
    jets = CollectionRef("jets", {key: "Jet_" + key for key in ("pt", "eta", "phi", "mass")})
    analysis.define_numba("candidate", ranked_mass, list(jets.fields.values()), return_type="double")
    analysis.define("valid_candidate", "candidate >= 0.", ["candidate"])
    weights = analysis.weights({"generator": "genWeight"}, normalizations={"sample": 0.5})
    analysis.histogram("candidate_mass", "candidate", 30, 0., 300.,
                       weight=weights["Nominal"], selection="valid_candidate")
    analysis.run()
    print(Path(args.output).with_suffix(".metadata.root"))


if __name__ == "__main__":
    main()
