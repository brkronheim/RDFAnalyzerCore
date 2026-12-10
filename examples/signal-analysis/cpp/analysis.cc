#include <analyzer.h>

#include <TFile.h>

#include <exception>
#include <iostream>

int main(int argc, char **argv) {
  if (argc != 2) {
    std::cerr << "Usage: signal_cpp config.yaml\n";
    return 2;
  }

  try {
    Analyzer analysis(argv[1]);
    auto events = analysis.getDataFrameProvider().getDataFrame();
    auto histogram = events.Histo1D<UInt_t>(
        {"n_jet", "Jet multiplicity", 12, 0., 12.}, "nJet");
    analysis.run();

    TFile output("signal-cpp.root", "CREATE");
    if (output.IsZombie() || histogram->Write() <= 0) {
      std::cerr << "Cannot write signal-cpp.root. Use a fresh run directory.\n";
      return 1;
    }
    std::cout << "Wrote " << histogram->GetEntries()
              << " entries to signal-cpp.root\n";
  } catch (const std::exception &error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
