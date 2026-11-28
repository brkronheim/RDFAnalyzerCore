#include <SystematicManager.h>
#include <detail/DefineVariations.h>

#include <chrono>
#include <ctime>
#include <iostream>
#include <stdexcept>

int main(int argc, char **argv) {
  if (argc != 5)
    throw std::invalid_argument("usage: booking LABELS SHAPES PRODUCERS REPEATS");
  const int labels = std::stoi(argv[1]);
  const int shapes = std::stoi(argv[2]);
  const int producers = std::stoi(argv[3]);
  const int repeats = std::stoi(argv[4]);
  if (shapes > labels) throw std::invalid_argument("shapes exceed labels");
  for (int repeat = 0; repeat < repeats; ++repeat) {
    SystematicManager registry;
    ROOT::RDF::RNode node = ROOT::RDataFrame(1);
    node = node.Define("kinematics", [] { return 1.0; });
    for (int i = 0; i < labels; ++i) {
      const auto label = "Replica_" + std::to_string(i);
      if (i < shapes) {
        const auto name = "shifted_" + std::to_string(i);
        node = node.Define(name, [i] { return 2.0 + i; });
        registry.registerVariationColumn("kinematics", label, name);
      } else {
        registry.registerVariationColumn("eventWeight", label, "weights_" + std::to_string(i));
      }
    }
    const auto start = std::chrono::steady_clock::now();
    const auto cpu = std::clock();
    for (int i = 0; i < producers; ++i) {
      node = rdf::detail::defineWithVariations(node, "derived_" + std::to_string(i),
        {"kinematics"}, registry,
        [](ROOT::RDF::RNode df, const std::string &name,
           const std::vector<std::string> &inputs) {
          return df.Define(name, [](double x) { return x * 2.0; }, inputs);
        });
    }
    const auto seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    std::cout << labels + 1 << ',' << shapes + 1 << ',' << producers << ','
              << node.GetDefinedColumnNames().size() << ',' << seconds << ','
              << (std::clock() - cpu) / double(CLOCKS_PER_SEC) << '\n';
  }
}
