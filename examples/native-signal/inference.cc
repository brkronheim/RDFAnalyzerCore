#include "Physics.h"

#include <NDHistogramManager.h>
#include <OnnxManager.h>
#include <RegionManager.h>
#include <WeightManager.h>
#include <analyzer.h>

#include <iostream>

int main(int argc, char **argv) {
  if (argc != 2) {
    std::cerr << "Usage: native_inference inference.yaml\n";
    return 2;
  }
  try {
    Analyzer analysis(argv[1]);
    auto &systematics = analysis.getSystematicManager();

    // Teaching shifts for one pT input. Register before building its consumers.
    analysis.DefineNominal("jet_pt_up", [](const ROOT::RVecF &pt) {
      return pt * 1.05f;
    }, {"Jet_pt"});
    analysis.DefineNominal("jet_pt_down", [](const ROOT::RVecF &pt) {
      return pt * .95f;
    }, {"Jet_pt"});
    systematics.registerVariationColumns("Jet_pt", "jetPt", "jet_pt_up", "jet_pt_down");

    analysis.Define("selected_jets", tutorial::selectJets,
                    {"Jet_pt", "Jet_eta", "Jet_phi", "Jet_mass"});
    analysis.Define("muons", [](const tutorial::Floats &pt, const tutorial::Floats &eta,
                                const tutorial::Floats &phi, const tutorial::Floats &mass,
                                float minPt, float maxEta) {
      ROOT::RVec<bool> accepted;
      accepted.reserve(pt.size());
      if (eta.size() != pt.size()) throw std::invalid_argument("Muon_pt and Muon_eta have different lengths");
      for (std::size_t i = 0; i < pt.size(); ++i)
        accepted.push_back(pt[i] >= minPt && std::abs(eta[i]) <= maxEta);
      return PhysicsObjectCollection(pt, eta, phi, mass, accepted);
    }, {"Muon_pt", "Muon_eta", "Muon_phi", "Muon_mass", "tutorialMuonPtMin", "tutorialMuonAbsEtaMax"});
    analysis.Define("jets", [](const PhysicsObjectCollection &jets,
                               const PhysicsObjectCollection &muons, float radius) {
      return jets.removeOverlap(muons, radius);
    }, {"selected_jets", "muons", "tutorialJetMuonDR"});
    analysis.Define("dijet", tutorial::bestDijet, {"jets"});
    analysis.Define("two_jets", [](const PhysicsObjectCollection &jets) {
      return jets.size() >= 2;
    }, {"jets"});
    analysis.Define("leading_pt", [](const PhysicsObjectCollection &jets) {
      return jets.size() ? static_cast<float>(jets.at(0).Pt()) : 0.f;
    }, {"jets"});
    analysis.Define("pt_feature", [](float pt) { return pt / 100.f; }, {"leading_pt"});
    analysis.Define("mass_feature", [](const tutorial::Dijet &dijet) {
      return dijet.mass / 100.f;
    }, {"dijet"});
    analysis.Define("dr_feature", [](const tutorial::Dijet &dijet) {
      return dijet.deltaR;
    }, {"dijet"});

    auto models = OnnxManager::create(analysis);
    models->applyModel("score");

    analysis.Define("high_pt", [](bool pair, float pt) { return pair && pt >= 100.f; },
                    {"two_jets", "leading_pt"});
    analysis.Define("low_pt", [](bool pair, float pt) { return pair && pt < 100.f; },
                    {"two_jets", "leading_pt"});
    auto regions = RegionManager::create(analysis);
    regions->declareRegion("sr", "high_pt");
    regions->declareRegion("cr", "low_pt");

    auto weights = WeightManager::create(analysis);
    weights->addScaleFactor("generator", "genWeight");
    weights->defineNominalWeight("event_weight");

    // The native histogram stores the score with region and systematic axes.
    auto histograms = NDHistogramManager::create(analysis);
    histograms->bindToRegionManager(regions.get());
    analysis.bookConfigHistograms();
    analysis.run();
  } catch (const std::exception &error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
