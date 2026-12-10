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
    frame.Snapshot("Events", args.output, columns)


if __name__ == "__main__":
    main()
