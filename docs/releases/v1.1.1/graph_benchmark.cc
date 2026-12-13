#include <DataManager.h>
#include <SystematicManager.h>

#include <array>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <string>

int main(int argc, char **argv) {
  if (argc != 2 || (std::string(argv[1]) != "strict" && std::string(argv[1]) != "legacy"))
    return 2;
  using Clock = std::chrono::steady_clock;
  const auto seconds = [](Clock::duration d) { return std::chrono::duration<double>(d).count(); };
  DataManager data(400000);
  SystematicManager systematics;
  systematics.setStrictDefinitions(std::string(argv[1]) == "strict");
  data.DefineNominal("energy", [](ULong64_t entry) { return double(entry % 100); }, {"rdfentry_"});
  data.DefineNominal("energy_up", [](double x) { return x * 1.05; }, {"energy"});
  data.DefineNominal("energy_down", [](double x) { return x * 0.95; }, {"energy"});
  systematics.registerVariationColumns("energy", "scale", "energy_up", "energy_down");

  const auto start = Clock::now();
  std::string previous;
  for (int index = 0; index < 160; ++index) {
    const auto name = "feature_" + std::to_string(index);
    data.Define(name, [](double x) { return x * 1.02 + 0.1; },
                {index % 8 == 0 ? "energy" : previous}, systematics);
    previous = name;
  }
  const auto booked = Clock::now();
  auto node = data.getDataFrame();
  const auto run = [&] {
    auto nominal = node.Sum<double>(previous);
    auto up = node.Sum<double>(previous + "_scaleUp");
    auto down = node.Sum<double>(previous + "_scaleDown");
    return std::array<double, 3>{*nominal, *up, *down};
  };
  run();
  const auto warm = Clock::now();
  const auto sums = run();
  const auto complete = Clock::now();
  std::cout << std::setprecision(17) << argv[1] << '\t' << seconds(booked - start)
            << '\t' << seconds(complete - warm);
  for (const auto sum : sums) std::cout << '\t' << sum;
  std::cout << '\n';
}
