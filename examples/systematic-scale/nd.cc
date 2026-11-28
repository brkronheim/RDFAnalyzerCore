#include <DataManager.h>
#include <ManagerFactory.h>
#include <NDHistogramManager.h>
#include <SystematicManager.h>
#include <DefaultLogger.h>
#include <NullOutputSink.h>
#include <api/ManagerContext.h>
#include <TFile.h>

#include <chrono>
#include <ctime>
#include <filesystem>
#include <iostream>
#include <sys/resource.h>

int main(int argc, char **argv) {
  if (argc != 7) return 2;
  const int labels = std::stoi(argv[1]), actions = std::stoi(argv[2]);
  const unsigned slots = std::stoul(argv[3]);
  const auto entries = std::stoull(argv[4]);
  if (slots > 1) ROOT::EnableImplicitMT(slots);
  auto config = ManagerFactory::createConfigurationManager(argv[5]);
  SystematicManager registry;
  DataManager data(entries);
  DefaultLogger log;
  NullOutputSink skim, meta;
  NDHistogramManager histograms(*config);
  ManagerContext context{*config, data, registry, log, skim, meta};
  histograms.setContext(context);
  data.Define("observable", [](ULong64_t entry) -> float {
    return float(entry % 17) - 1.5f;
  }, {"rdfentry_"}, registry);
  data.Define("category", [] { return 0.f; }, {}, registry);
  data.Define("nominalWeight", [](ULong64_t entry) -> float {
    return entry % 5 == 0 ? -2.f : 1.f;
  }, {"rdfentry_"}, registry);
  data.Define("replicaWeight", [](float nominal) -> float {
    return 1.25f * nominal;
  }, {"nominalWeight"}, registry);
  for (int i = 1; i < labels; ++i)
    registry.registerVariationColumn("nominalWeight", "Replica_" + std::to_string(i),
                                     "replicaWeight");
  std::vector<histInfo> infos;
  for (int i = 0; i < actions; ++i)
    infos.emplace_back(("h" + std::to_string(i)).c_str(), "observable", "x", "nominalWeight", 16, 0., 14.);
  std::vector<selectionInfo> selections(3, selectionInfo("category", 1, -.5, .5));
  std::vector<std::vector<std::string>> regionNames{{"fixture"}};
  const auto wall = [] { return std::chrono::duration<double>(
    std::chrono::steady_clock::now().time_since_epoch()).count(); };
  const auto cpu = [] { return std::clock() / double(CLOCKS_PER_SEC); };
  const auto rss = [] { rusage r{}; getrusage(RUSAGE_SELF, &r); return r.ru_maxrss; };

  auto start = wall(), startCpu = cpu();
  histograms.bookND(infos, selections, "fixture", regionNames);
  const auto defines = data.getDataFrame().GetDefinedColumnNames().size();
  auto booked = wall(), bookedCpu = cpu();
  const auto bookingRss = rss();
  auto &results = histograms.GetHistos();
  for (auto &result : results) result.GetValue();
  auto done = wall(), doneCpu = cpu();
  const auto loopRss = rss();
  if (results.size() != static_cast<std::size_t>(actions)) return 3;
  {
    TFile output(argv[6], "RECREATE");
    if (output.IsZombie()) return 3;
    for (auto &result : results) result->Write();
  }
  auto written = wall();
  TFile input(argv[6], "READ");
  auto validate = [&](THnSparseF &hist, double factor) {
    if (hist.GetAxis(3)->GetNbins() != labels)
      throw std::runtime_error("Wrong lane cardinality");
    const auto &axis = *hist.GetAxis(4);
    std::vector<double> binSums(axis.GetNbins() + 2), binSquares(binSums.size());
    std::size_t occupied = 0;
    for (ULong64_t entry = 0; entry < entries; ++entry) {
      const int bin = axis.FindFixBin(float(entry % 17) - 1.5f);
      const double weight = entry % 5 == 0 ? -2. : 1.;
      occupied += binSquares.at(bin) == 0.;
      binSums.at(bin) += weight;
      binSquares.at(bin) += weight * weight;
    }
    if (hist.GetNbins() != static_cast<Long64_t>(occupied * labels))
      throw std::runtime_error("Unexpected occupied-bin inventory");
    for (Long64_t bin = 0; bin < hist.GetNbins(); ++bin) {
      Int_t axes[5];
      const double actual = hist.GetBinContent(bin, axes);
      if (axes[0] != 1 || axes[1] != 1 || axes[2] != 1 || axes[3] < 1 || axes[3] > labels)
        throw std::runtime_error("Unexpected category or lane coordinates");
      const double scale = axes[3] == 1 ? 1.0 : 1.25;
      if (actual != factor * binSums.at(axes[4]) * scale ||
          hist.GetBinError2(bin) != factor * binSquares.at(axes[4]) * scale * scale)
        throw std::runtime_error("Signed bin or variance mismatch");
    }
  };
  THnSparseF *first = nullptr;
  for (int i = 0; i < actions; ++i) {
    THnSparseF *hist = nullptr;
    input.GetObject(("h" + std::to_string(i) + "_fixture").c_str(), hist);
    if (!hist) throw std::runtime_error("Missing histogram");
    validate(*hist, 1.);
    if (i == 0) first = hist;
  }
  auto read = wall();
  std::unique_ptr<THnSparseF> merged(static_cast<THnSparseF *>(first->Clone("merged")));
  merged->Add(first);
  const auto reduced = wall();
  validate(*merged, 2.);
  std::cout << "nd," << labels << ',' << actions << ',' << slots << ',' << entries << ','
            << defines << ',' << booked-start << ',' << bookedCpu-startCpu << ','
            << bookingRss << ',' << done-booked << ',' << doneCpu-bookedCpu << ','
            << loopRss << ',' << written-done << ',' << read-written << ','
            << reduced-read << ',' << std::filesystem::file_size(argv[6]) << '\n';
}
