#include "Workload.h"

int main(int argc, char **argv) {
  if (argc != 7) return 2;
  const auto start = rdf_benchmark::Clock::now();
  const bool complex = std::string(argv[2]) == "complex";
  const auto threads = std::stoi(argv[3]);
  if (threads > 1) ROOT::EnableImplicitMT(threads);
  const auto graphStart = rdf_benchmark::Clock::now();
  ROOT::RDataFrame events("Events", argv[1]);
  rdf_benchmark::Nodes nodes;
  for (int label = 0; label <= (complex ? 4 : 0); ++label) {
    auto inputs = rdf_benchmark::input(events, label % 2 ? (label + 1) / 2 : -label / 2);
    nodes.push_back(rdf_benchmark::bookNative(inputs, complex));
  }
  rdf_benchmark::finish(events, nodes, complex,
      std::chrono::duration<double>(graphStart - start).count(), 0., 0.,
      rdf_benchmark::seconds(graphStart), std::stoul(argv[4]), std::string(argv[5]) == "flush",
      argv[6]);
}
