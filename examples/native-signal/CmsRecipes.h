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

#include <openssl/sha.h>

#include <array>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <sstream>

namespace tutorial {
// Reuse the Analyzer metadata writer so the resolved payload identity
// travels with the job metadata through the standard merge.
inline void recordPayload(Analyzer &analysis, const std::string &family,
                          const std::string &path) {
  std::ifstream stream(path, std::ios::binary);
  if (!stream)
    throw std::runtime_error("Cannot read calibration payload " + path);
  const std::string bytes{std::istreambuf_iterator<char>(stream), {}};
  std::array<unsigned char, SHA256_DIGEST_LENGTH> digest{};
  if (!SHA256(reinterpret_cast<const unsigned char *>(bytes.data()), bytes.size(), digest.data()))
    throw std::runtime_error("Cannot hash calibration payload " + path);
  std::ostringstream encoded;
  encoded << std::hex << std::setfill('0');
  for (auto byte : digest)
    encoded << std::setw(2) << static_cast<unsigned>(byte);
  analysis.setTaskMetadata("tutorial.cms." + family + ".path", path);
  analysis.setTaskMetadata("tutorial.cms." + family + ".sha256", encoded.str());
}

// Configure only the requested correction managers. The all-stack setup also
// configures cleaning and can require assets that this simulation recipe does not use.
inline void calibrate(Analyzer &analysis, const cms::CmsCorrectionConfig &config) {
  if (!config.yearSettings)
    throw std::invalid_argument("Set the CMS year settings before applying corrections");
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
  const auto &settings = *config.yearSettings;
  const auto &native = analysis.getConfigurationProvider().getConfigMap();
  analysis.setTaskMetadata("tutorial.cms.era", settings.canonicalYear);
  const auto &dtype = native.at("dtype");
  analysis.setTaskMetadata("tutorial.cms.dtype", dtype);
  if (config.applyJetCorrections) {
    recordPayload(analysis, "jme", settings.jmeFile);
    analysis.setTaskMetadata("tutorial.cms.jec", native.at(config.configKeyPrefix + "JecCompoundCorrection"));
    analysis.setTaskMetadata("tutorial.cms.jer_resolution", settings.jerPtResolutionCorrection);
    analysis.setTaskMetadata("tutorial.cms.jer_scale", settings.jerScaleFactorCorrection);
    analysis.setTaskMetadata("tutorial.cms.jes_total", settings.jesTotalCorrection);
  }
  if (config.applyFatJetCorrections)
    recordPayload(analysis, "ak8", settings.fatJetJmeFile);
  if (config.applyElectronCorrections && !settings.electronScaleSmearingFile.empty())
    recordPayload(analysis, "electron", settings.electronScaleSmearingFile);
  if (config.applyMuonCorrections)
    recordPayload(analysis, "muon", settings.muonScaleResolutionFile);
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
  analysis.setTaskMetadata("tutorial.cms.met", "stored-puppi-jet-delta");
  std::cout << "Resolved " << settings.canonicalYear << " JME " << settings.jmeFile << '\n';
  if (pileup) {
    cms::CmsWeightConfig weights;
    weights.yearSettings = &settings;
    weights.isMC = true;
    weights.applyPileupWeights = true;
    cms::defineCmsPileupWeights(analysis, weights);
    recordPayload(analysis, "pileup", settings.pileupFile);
    analysis.setTaskMetadata("tutorial.cms.pileup.correction", settings.pileupCorrection);
    std::cout << "Pileup " << settings.pileupFile << " key " << settings.pileupCorrection << '\n';
  }
}
} // namespace tutorial
#endif
