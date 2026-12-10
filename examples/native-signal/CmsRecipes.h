#ifndef NATIVE_SIGNAL_CMS_RECIPES_H
#define NATIVE_SIGNAL_CMS_RECIPES_H

#include <analyzer.h>
#include <CmsCorrections.h>
#include <CmsNanoAodCompat.h>
#include <CmsWeights.h>
#include <CorrectedObjectCollectionManagers.h>
#include <CorrectionManager.h>
#include <ElectronEnergyScaleManager.h>
#include <JetEnergyScaleManager.h>
#include <MuonRochesterManager.h>

#include <iostream>

namespace tutorial {
// Configure only the requested correction managers. The all-stack setup also
// configures cleaning and can require assets that this simulation recipe does not use.
inline void calibrate(Analyzer &analysis, const cms::CmsCorrectionConfig &config) {
  if (config.applyMuonCorrections && config.yearSettings->muonScaleResolutionFile.empty())
    throw std::invalid_argument("Use an explicit RoccoR text-file recipe for Run 2 muons");
  cms::defineNanoAodCompatibilityColumns(analysis);
  CorrectionManager::create(analysis);
  if (config.applyJetCorrections) {
    JetEnergyScaleManager::create(analysis);
    CorrectedJetCollectionManager::create(analysis);
  }
  if (config.applyFatJetCorrections) {
    JetEnergyScaleManager::create(analysis, "fatJetEnergyScaleManager");
    CorrectedFatJetCollectionManager::create(
        analysis, "correctedFatJetCollectionManager", "fatJetEnergyScaleManager");
  }
  if (config.applyElectronCorrections) {
    ElectronEnergyScaleManager::create(analysis);
    CorrectedElectronCollectionManager::create(analysis);
  }
  if (config.applyMuonCorrections) {
    MuonRochesterManager::create(analysis);
    CorrectedMuonCollectionManager::create(analysis);
  }
  cms::defineCmsCorrectionInputs(analysis, config);
  cms::configureCmsCorrectionWorkflow(analysis, config);
}

inline void configureJets(Analyzer &analysis, const std::string &era,
                          bool pileup) {
  cms::CmsYearRegistry registry;
  registry.setYear(era);
  const auto settings = registry.load();
  cms::CmsCorrectionConfig jets;
  jets.yearSettings = &settings;
  jets.applyJetCorrections = true;
  jets.applyMetType1 = true;
  jets.jesMode = cms::CmsCorrectionConfig::Total;
  calibrate(analysis, jets);
  analysis.setTaskMetadata("tutorial.cms.era", settings.canonicalYear);
  std::cout << "Resolved " << settings.canonicalYear << " JME " << settings.jmeFile << '\n';
  if (pileup) {
    cms::CmsWeightConfig weights;
    weights.yearSettings = &settings;
    weights.isMC = true;
    weights.applyPileupWeights = true;
    cms::defineCmsPileupWeights(analysis, weights);
    auto &configuration = analysis.getConfigurationProvider();
    configuration.set("tutorialPileupFile", settings.pileupFile);
    configuration.set("tutorialPileupCorrection", settings.pileupCorrection);
    std::cout << "Pileup " << settings.pileupFile << " key " << settings.pileupCorrection << '\n';
  }
}
} // namespace tutorial
#endif
