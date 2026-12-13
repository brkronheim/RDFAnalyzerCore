#include <CorrectionManager.h>
#include <EfficiencyMeasurement.h>
#include <PhysicsObjectCollection.h>
#include <TaggerWorkingPointManager.h>
#include <analyzer.h>

#include <TFile.h>
#include <iostream>

namespace {
void measure() {
  ROOT::RDataFrame events(100);
  // One pretag-selected b jet per toy MC event. Exactly 60 pass M.
  auto jets = events.Define("indices", [] { return ROOT::RVecI{0}; })
                   .Define("flavors", [] { return ROOT::RVecI{5}; })
                   .Define("scores", [](ULong64_t i) {
                     return ROOT::RVecF{i < 60 ? .8f : .2f};
                   }, {"rdfentry_"})
                   .Define("pt", [] { return ROOT::RVecF{55.f}; })
                   .Define("eta", [] { return ROOT::RVecF{-.4f}; })
                   .Define("event_weight", [] { return 1.; });
  rdf::EfficiencyMeasurement measurement;
  measurement.prefix = "toy";
  measurement.indices = "indices";
  measurement.flavors = "flavors";
  measurement.scores = "scores";
  measurement.pt = "pt";
  measurement.eta = "eta";
  measurement.weight = "event_weight";
  measurement.flavorCodes = {5};
  measurement.workingPoints = {{"M", .5f}};
  measurement.ptEdges = {25., 100.};
  measurement.etaEdges = {0., 2.5};
  auto histograms = rdf::bookEfficiencyMeasurement(jets, measurement);

  TFile file("tagging-counts.root", "RECREATE");
  if (file.IsZombie())
    throw std::runtime_error("Cannot create tagging-counts.root");
  auto *directory = file.mkdir("taggerEfficiencies");
  if (!directory)
    throw std::runtime_error("Cannot create taggerEfficiencies directory");
  for (auto &histogram : histograms)
    if (directory->WriteTObject(histogram.GetPtr()) <= 0)
      throw std::runtime_error("Cannot write tagging counts");
  file.Close();

  // Independent application rows, one passing and one failing, with known SF.
  ROOT::RDataFrame application(2);
  application.Define("pt", [] { return ROOT::RVecF{55.f}; })
             .Define("eta", [] { return ROOT::RVecF{-.4f}; })
             .Define("flavors", [] { return ROOT::RVecI{5}; })
             .Define("scores", [](ULong64_t i) {
               return ROOT::RVecF{i == 0 ? .8f : .2f};
             }, {"rdfentry_"})
             .Snapshot("Events", "tagging-events.root", {"pt", "eta", "flavors", "scores"});
}

void apply(const char *config) {
  Analyzer analysis(config);
  analysis.Define("phi", [] { return ROOT::RVecF{0.f}; });
  analysis.Define("mass", [] { return ROOT::RVecF{10.f}; });
  analysis.Define("abs_eta", [](const ROOT::RVecF &eta) { return abs(eta); }, {"eta"});
  analysis.Define("selected_jets", [](const ROOT::RVecF &pt, const ROOT::RVecF &eta,
                                      const ROOT::RVecF &phi, const ROOT::RVecF &mass) {
    return PhysicsObjectCollection(pt, eta, phi, mass, ROOT::RVecI{0});
  }, {"pt", "eta", "phi", "mass"});
  analysis.Define("sf_M", [] { return ROOT::RVecF{1.1f}; });

  auto corrections = CorrectionManager::create(analysis);
  corrections->registerCorrection("efficiency", "maps/toy_btag_efficiencies.json",
                                  "toy_eff", {"flavors", "abs_eta", "pt"});
  corrections->requireCategoryKeys("efficiency", "working_point", {"M"});
  corrections->applyCorrectionsVec("efficiency", {{"M"}}, {}, {"eff_M"});

  auto tagger = TaggerWorkingPointManager::create(analysis);
  tagger->setObjectColumns("pt", "eta", "phi", "mass");
  tagger->setTaggerColumn("scores");
  tagger->addWorkingPoint("M", .5f);
  tagger->setInputObjectCollection("selected_jets");
  tagger->defineFixedWorkingPointWeight({"sf_M"}, {"eff_M"}, "tag_weight");

  analysis.run();
  auto df = analysis.getDataFrameProvider().getDataFrame();
  auto result = df.Take<float>("tag_weight");
  const auto &weights = result.GetValue();
  if (weights.size() != 2 || std::abs(weights.at(0) - 1.1f) > 1.e-6f ||
      std::abs(weights.at(1) - .85f) > 1.e-6f) {
    throw std::runtime_error("unexpected tagged or untagged event weight");
  }
  std::cout << "tagged=" << weights[0] << " untagged=" << weights[1] << '\n';
}
} // namespace

int main(int argc, char **argv) {
  try {
    if (argc == 1)
      measure();
    else if (argc == 2)
      apply(argv[1]);
    else
      throw std::invalid_argument("Usage: native_efficiency [tagging.yaml]");
  } catch (const std::exception &error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
