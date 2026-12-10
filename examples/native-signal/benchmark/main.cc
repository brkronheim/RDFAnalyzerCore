#include "Workload.h"

int main(int argc, char **argv) {
  if (argc != 4) return 2;
  const auto start = rdf_benchmark::Clock::now();
  const bool complex = std::string(argv[2]) == "complex";
  const auto threads = std::stoi(argv[3]);
  if (threads > 1) ROOT::EnableImplicitMT(threads);
  const auto graphStart = rdf_benchmark::Clock::now();
  ROOT::RDataFrame events("Events", argv[1]);
  rdf_benchmark::Sums checks;
  for (int label = 0; label <= (complex ? 4 : 0); ++label) {
    auto inputs = rdf_benchmark::input(events, label % 2 ? (label + 1) / 2 : -label / 2);
    rdf_benchmark::bookChecks(rdf_benchmark::bookNative(inputs, complex), complex, checks);
  }
  auto count = events.Count();
  rdf_benchmark::finish(checks, count, std::chrono::duration<double>(graphStart - start).count(),
                        rdf_benchmark::seconds(graphStart));
}
