"""Generate a deterministic local NanoAOD-shaped TTree for the benchmark."""
import argparse

import ROOT


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output")
    parser.add_argument("--events", type=int, default=500000)
    args = parser.parse_args()
    ROOT.gInterpreter.Declare("""
    ROOT::RVecF benchmarkJets(ULong64_t event, unsigned kind) {
      // Entries 0 and 1 exercise empty input and a deterministic equal-score tie.
      if (event == 1) {
        if (kind == 0) return {59.5f, 60.f, 60.f};
        if (kind == 1) return {0.f, 0.f, 0.f};
        if (kind == 2) return {0.f, 3.125f, 3.125f};
        return {8.f, 8.f, 8.f};
      }
      ROOT::RVecF values(event % 17);
      for (unsigned i = 0; i < values.size(); ++i) {
        const auto code = (event * 151 + i * 971 + kind * 59) % 1039;
        switch (kind) {
          case 0: values[i] = 15.f + code * .125f; break;
          case 1: values[i] = -3.f + code * .00575f; break;
          case 2: values[i] = -3.14f + code * .00604f; break;
          default: values[i] = 1.f + code * .022f;
        }
      }
      return values;
    }
    """)
    frame = ROOT.RDataFrame(args.events)
    columns = ["Jet_pt", "Jet_eta", "Jet_phi", "Jet_mass"]
    for index, name in enumerate(columns):
        frame = frame.Define(name, f"benchmarkJets(rdfentry_, {index})")
    extra = {
        "genWeight": "rdfentry_ % 13 == 0 ? -0.8f : 1.f",
        "Jet_tag": "Jet_pt / 160.f",
        "Muon_eta": "ROOT::RVecF{float(rdfentry_%17)/5.f-1.6f}",
        "Muon_phi": "ROOT::RVecF{float(rdfentry_%31)/5.f-3.f}",
    }
    for name, expression in extra.items():
        frame = frame.Define(name, expression)
    frame.Snapshot("Events", args.output, columns + list(extra))


if __name__ == "__main__":
    main()
