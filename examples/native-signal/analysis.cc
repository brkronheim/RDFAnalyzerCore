#include "Physics.h"

#include <RegionManager.h>
#include <WeightManager.h>
#include <analyzer.h>

#include <TFile.h>

#include <cmath>
#include <iostream>
#include <string>
#include <vector>

#ifdef NATIVE_SIGNAL_CMS
#include "CmsRecipes.h"
#endif

int main(int argc, char **argv) {
  if (argc != 2) {
    std::cerr << "Usage: native_signal config.yaml\n";
    return 2;
  }
  try {
    Analyzer analysis(argv[1]);
    const auto &config = analysis.getConfigurationProvider();
    const auto &options = config.getConfigMap();
    const auto option = [&](const std::string &key, const std::string &fallback) {
      const auto it = options.find(key);
      return it == options.end() ? fallback : it->second;
    };
    const auto era = option("era", "");
    const auto dtype = option("dtype", "mc");
    if (dtype != "mc" && dtype != "data")
      throw std::invalid_argument("dtype must be mc or data");
    const bool corrected = !era.empty();
    const bool pileup = option("tutorialPileup", "false") == "true";
    if (pileup && (!corrected || dtype != "mc"))
      throw std::invalid_argument("tutorialPileup requires a simulation era");
    const std::string pt = corrected ? "Jet_pt_corr_nominal" : "Jet_pt";
    const std::string mass = corrected ? "Jet_mass_corr_nominal" : "Jet_mass";
#ifdef NATIVE_SIGNAL_CMS
    if (corrected)
      tutorial::configureJets(analysis, era, pileup);
#else
    if (corrected)
      throw std::invalid_argument("An era needs a build with NATIVE_SIGNAL_CMS=ON");
#endif
    // Register variations before declaring the columns that depend on them.
    auto &variations = analysis.getSystematicManager();
    auto weights = WeightManager::create(analysis);
    if (dtype == "mc") {
      double scale = std::stod(option("tutorialNormalization", "1"));
      const auto luminosity = option("tutorialLuminosityPb", "");
      if (!luminosity.empty()) {
        if (options.count("tutorialNormalization"))
          throw std::invalid_argument("Choose tutorialNormalization or tutorialLuminosityPb.");
        const double crossSection = std::stod(config.get("xsec"));
        const double sumWeights = std::stod(config.get("sum_weights"));
        if (!std::isfinite(crossSection) || crossSection <= 0 ||
            !std::isfinite(sumWeights) || sumWeights == 0.)
          throw std::invalid_argument("Production normalization needs a positive xsec and nonzero sum_weights.");
        scale = std::stod(luminosity) * crossSection / sumWeights;
      }
      if (!std::isfinite(scale))
        throw std::invalid_argument("Tutorial normalization must be finite");
      weights->addScaleFactor("generator", "genWeight");
      weights->addNormalization("sample", scale);
    }
    if (pileup) {
      weights->addScaleFactor("pileup", "pileup_weight_nominal");
      weights->addWeightVariation("pileup", "pileup", "pileup_weight_up", "pileup_weight_down");
      weights->defineVariedWeight("pileup", "up", "event_weight_pileup_up");
      weights->defineVariedWeight("pileup", "down", "event_weight_pileup_down");
    }
    weights->defineNominalWeight("event_weight");
    if (pileup && variations.isEnabled())
      variations.registerVariationColumns("event_weight", "pileup", "event_weight_pileup_up",
                                         "event_weight_pileup_down");

    analysis.Define("jets", tutorial::selectJets, {pt, "Jet_eta", "Jet_phi", mass});
    analysis.Define("dijet", tutorial::bestDijet, {"jets"});
    analysis.Define("candidate_mass", [](const tutorial::Dijet &p) { return p.mass; }, {"dijet"});
    analysis.Define("candidate_dr", [](const tutorial::Dijet &p) { return p.deltaR; }, {"dijet"});
    analysis.Define("leading_pt", [](const PhysicsObjectCollection &jets) {
      return jets.size() ? static_cast<float>(jets.at(0).Pt()) : -1.f;
    }, {"jets"});
    analysis.Define("two_jets", [](const PhysicsObjectCollection &jets) { return jets.size() >= 2; }, {"jets"});
    analysis.Define("sr", [](bool two, float pt) { return two && pt >= 100.f; }, {"two_jets", "leading_pt"});
    analysis.Define("cr", [](bool two, float pt) { return two && pt < 100.f; }, {"two_jets", "leading_pt"});

    auto regions = RegionManager::create(analysis);
    regions->declareRegion("sr", "sr");
    regions->declareRegion("cr", "cr");
    auto frame = analysis.getDataFrameProvider().getDataFrame();
    std::vector<ROOT::RDF::RResultPtr<TH1D>> histograms;
    std::string labels;
    for (const auto &label : variations.getVariationLabels()) {
      labels += labels.empty() ? label : "," + label;
      const auto column = [&](const std::string &name) {
        return label == "Nominal" ? name : variations.getVariationColumnName(name, label);
      };
      const auto suffix = label == "Nominal" ? "" : "_" + label;
      for (const std::string region : {"sr", "cr"}) {
        // The RegionManager's RDF handles use nominal predicates. For each
        // variation bind its predicate explicitly on the inclusive node.
        auto selected = label == "Nominal" ? regions->getRegionDataFrame(region)
            : frame.Filter([](bool pass) { return pass; }, {column(region)});
        const auto name = "fit_pt_" + region + suffix;
        histograms.push_back(selected.Histo1D<float, double>(
            {name.c_str(), "Leading selected jet p_{T} [GeV]", 3,
             region == "sr" ? 100. : 25., region == "sr" ? 250. : 100.},
            column("leading_pt"), column("event_weight")));
      }
      const auto name = "candidate_mass" + suffix;
      histograms.push_back(frame.Filter([](bool pass) { return pass; }, {column("two_jets")})
                               .Histo1D<float, double>(
                                   {name.c_str(), "Best dijet mass [GeV]", 30, 0., 300.},
                                   column("candidate_mass"), column("event_weight")));
    }
    if (corrected)
      histograms.push_back(frame.Histo1D<float, double>(
          {"corrected_met", "Corrected PUPPI missing p_{T} [GeV]", 50, 0., 250.},
          "PuppiMET_pt_corr_nominal", "event_weight"));

    analysis.setTaskMetadata("tutorial.variations", labels);
    analysis.run();
    // Save portable TH1 slices beside the Analyzer's counters and provenance.
    // Native sparse histograms are available with NDHistogramManager instead.
    const auto output = config.get("metaFile");
    TFile file(output.c_str(), "UPDATE");
    if (file.IsZombie())
      throw std::runtime_error("Cannot write " + output);
    for (auto &histogram : histograms)
      if (histogram->Write(histogram->GetName(), TObject::kOverwrite) <= 0)
        throw std::runtime_error("Cannot write a histogram to " + output);
    std::cout << "Wrote " << histograms.size() << " histograms to " << output << '\n';
  } catch (const std::exception &error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
