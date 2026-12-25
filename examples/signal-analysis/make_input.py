"""Write small deterministic NanoAOD-like TTrees for the signal tutorial."""
import argparse
from pathlib import Path

import ROOT


def write_sample(path, leading_pts, repetitions):
    frame = ROOT.RDataFrame(len(leading_pts) * repetitions)
    pts = ", ".join(f"{pt}.f" for pt in leading_pts)
    frame = (frame
        .Define("event", "rdfentry_ + 1")
        .Define("run", "1u")
        .Define("luminosityBlock", "1u")
        .Define("leading_pt", f"ROOT::RVecF{{{pts}}}[rdfentry_ % {len(leading_pts)}]")
        .Define("nJet", "2u")
        .Define("Jet_pt", "ROOT::RVecF{leading_pt, 38.f}")
        .Define("Jet_eta", "ROOT::RVecF{0.3f, -0.4f}")
        .Define("Jet_phi", "ROOT::RVecF{0.f, 2.7f}")
        .Define("Jet_mass", "ROOT::RVecF{12.f, 8.f}")
        .Define("Muon_pt", "ROOT::RVecF{32.f}")
        .Define("Muon_eta", "ROOT::RVecF{rdfentry_ % 11 == 0 ? -0.4f : 1.4f}")
        .Define("Muon_phi", "ROOT::RVecF{rdfentry_ % 11 == 0 ? 2.7f : -1.1f}")
        .Define("Muon_mass", "ROOT::RVecF{0.10566f}")
        .Define("Jet_rawFactor", "ROOT::RVecF{0.1f, 0.1f}")
        .Define("Jet_area", "ROOT::RVecF{0.5f, 0.5f}")
        .Define("Jet_genJetIdx", "ROOT::RVecI{0, 1}")
        .Define("GenJet_pt", "ROOT::RVecF{0.97f * leading_pt, 37.f}")
        .Define("GenJet_eta", "Jet_eta")
        .Define("GenJet_phi", "Jet_phi")
        .Define("Rho_fixedGridRhoFastjetAll", "20.f")
        .Define("PuppiMET_pt", "90.f")
        .Define("PuppiMET_phi", "1.f")
        .Define("Pileup_nTrueInt", "20.f + float(rdfentry_ % 10)")
        .Define("genWeight", "rdfentry_ % 7 == 0 ? -1.f : 1.f"))
    columns = [str(name) for name in frame.GetColumnNames() if name != "leading_pt"]
    frame.Snapshot("Events", str(path), columns)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, default=Path("inputs"))
    args = parser.parse_args()
    args.directory.mkdir(parents=True, exist_ok=True)
    signal = args.directory / "signal.root"
    background = args.directory / "background.root"
    if signal.exists() or background.exists():
        parser.error("input files already exist. Use a fresh --directory.")
    write_sample(signal, [49, 62, 83, 95, 99, 101, 119, 133, 144, 162, 181, 222], 14)
    write_sample(background, [43, 47, 52, 57, 63, 66, 72, 99, 104, 126, 166, 212], 56)
    print(f"Wrote {signal} (168 entries, sumw=120) and {background} (672 entries, sumw=480)")


if __name__ == "__main__":
    main()
