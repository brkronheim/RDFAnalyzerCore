#include "CmsRecipes.h"
#include "Physics.h"

#include <PhotonEnergyScaleManager.h>
#include <TauEnergyScaleManager.h>

#include <TFile.h>

#include <iostream>
#include <stdexcept>
#include <string>

namespace {

std::string authorObjects(Analyzer &analysis) {
  auto &config = analysis.getConfigurationProvider();
  const auto recipe = config.get("recipe");
  const auto era = config.get("era");
  const auto dtype = config.get("dtype");
  if (dtype != "mc" && dtype != "data")
    throw std::invalid_argument("Set dtype to mc or data");

  cms::CmsYearRegistry registry;
  registry.setYear(era);
  auto settings = registry.load();
  cms::CmsCorrectionConfig corrections;
  corrections.yearSettings = &settings;
  corrections.jesMode = cms::CmsCorrectionConfig::Total;
  if (recipe == "ak8" || recipe == "electron" || recipe == "muon") {
    corrections.applyFatJetCorrections = recipe == "ak8";
    corrections.applyJetCorrections = corrections.applyFatJetCorrections;
    corrections.applyElectronCorrections = recipe == "electron";
    corrections.applyMuonCorrections = recipe == "muon";
    tutorial::calibrate(analysis, corrections);
    if (recipe == "ak8") return "FatJet_mass_corr_nominal";
    return recipe == "electron" ? "Electron_pt_corr_nominal" : "Muon_pt_corr_nominal";
  }

  if (recipe == "muon-id" || recipe == "muon-iso" ||
      recipe == "electron-id" || recipe == "electron-reco") {
    if (dtype != "mc")
      throw std::invalid_argument("Lepton efficiency scale factors require dtype: mc");
    CorrectionManager::create(analysis);
    cms::CmsWeightConfig weights;
    weights.yearSettings = &settings;
    weights.isMC = true;
    auto &systematics = analysis.getSystematicManager();
    if (recipe == "muon-id" || recipe == "muon-iso") {
      settings.muonCorrection = config.get("muonIDCorrection");
      weights.muonIsoCorrection = config.get("muonIsoCorrection");
      weights.applyMuonScaleFactors = true;
      cms::defineCmsMuonScaleFactors(analysis, weights);
      tutorial::recordPayload(analysis, "muon_sf", settings.muonFile);
      const std::string base = recipe == "muon-id" ? "muon_id_sf_" : "muon_iso_sf_";
      systematics.registerVariationColumns(base + "nominal_vec", "muonSF",
                                           base + "systup_vec", base + "systdown_vec");
      return base + "nominal_vec";
    }
    settings.electronWorkingPoint = config.get("electronWorkingPoint");
    weights.applyElectronScaleFactors = true;
    cms::defineCmsElectronScaleFactors(analysis, weights);
    tutorial::recordPayload(analysis, "electron_sf", settings.electronFile);
    const std::string base = recipe == "electron-id" ? "electron_id_sf_" : "electron_reco_sf_";
    systematics.registerVariationColumns(base + "nominal_vec", "electronSF",
                                         base + "up_vec", base + "down_vec");
    return base + "nominal_vec";
  }

  // The photon and tau recipes use explicit Summer22 payloads and category choices.
  if (settings.canonicalYear != "2022_preEE")
    throw std::invalid_argument("This payload recipe expects era 22pre");
  const bool photonWeight = recipe == "photon-id" || recipe == "photon-csev" ||
                            recipe == "photon-pixel-veto";
  if ((recipe == "photon-scale" && dtype != "data") ||
      ((photonWeight || recipe == "tau-energy" || recipe == "tau-id") && dtype != "mc"))
    throw std::invalid_argument("photon-scale is a data example; photon and tau SFs require simulation");
  const auto payload = config.get("payload");
  auto manager = CorrectionManager::create(analysis);
  auto &systematics = analysis.getSystematicManager();
  tutorial::recordPayload(analysis, recipe, payload);
  std::cout << "Using " << payload << '\n';

  if (photonWeight) {
    const bool id = recipe == "photon-id";
    const std::string key = id ? "Photon-ID-SF" :
                            recipe == "photon-csev" ? "Photon-CSEV-SF" : "Photon-PixVeto-SF";
    const std::string prefix = id ? "photon_id" :
                               recipe == "photon-csev" ? "photon_csev" : "photon_pixel_veto";
    const std::string scenario = "2022Re-recoBCD";
    const auto scEta = config.get("photonScEtaColumn");
    const auto wp = config.get("photonWorkingPoint");
    if (scEta.empty() || wp.empty())
      throw std::invalid_argument("Set photonScEtaColumn and photonWorkingPoint for " + key);
    manager->registerCorrection(prefix, payload, key, {scEta, id ? "Photon_pt" : "Photon_r9"});
    manager->requireCategoryKeys(prefix, "ValType", {"sf", "sfup", "sfdown"}, {{"year", scenario}});
    for (const auto &direction : {"sf", "sfup", "sfdown"})
      manager->requireCategoryKeys(prefix, "WorkingPoint", {wp},
                                   {{"year", scenario}, {"ValType", direction}});
    const auto nominal = prefix + "_nominal", up = prefix + "_up", down = prefix + "_down";
    manager->applyCorrectionsVec(prefix,
        {{scenario, "sf", wp}, {scenario, "sfup", wp}, {scenario, "sfdown", wp}},
        {}, {nominal, up, down});
    systematics.registerVariationColumns(nominal, prefix, up, down);
    return nominal;
  }

  if (recipe == "photon-scale") {
    const auto scEta = config.get("photonScEtaColumn");
    auto energy = PhotonEnergyScaleManager::create(analysis);
    energy->setObjectColumns("Photon_pt", "Photon_eta", "Photon_phi", "");
    manager->registerCorrection("photon_scale", payload, "EGMScale_PhoPTsplit_2022preEE",
                                {"Photon_pt", "Photon_r9", scEta});
    manager->applyCorrectionsVec("photon_scale", {{"scale"}, {"scale_up"}, {"scale_down"}},
                                 {}, {"pho_scale", "pho_scale_up", "pho_scale_down"});
    energy->applyCorrection("Photon_pt", "pho_scale", "photon_pt_calibrated");
    energy->applyCorrection("Photon_pt", "pho_scale_up", "photon_pt_up");
    energy->applyCorrection("Photon_pt", "pho_scale_down", "photon_pt_down");
    energy->execute();
    systematics.registerVariationColumns("photon_pt_calibrated", "photonScale", "photon_pt_up", "photon_pt_down");
    return "photon_pt_calibrated";
  }

  // The recipe takes the physical NanoAOD type for genPartFlav and supplies
  // the correction's declared integer inputs in the exact numeric order.
  if (recipe == "tau-energy" || recipe == "tau-id") {
    analysis.Define("tau_match", [](const ROOT::VecOps::RVec<unsigned char> &code) {
      return ROOT::VecOps::RVec<int>(code.begin(), code.end());
    }, {"Tau_genPartFlav"});
    const auto wp = config.get("tauVSjetWorkingPoint");
    const auto vse = config.get("tauVSeWorkingPoint");
    if (recipe == "tau-id") {
      manager->registerCorrection("tau_id", payload, "DeepTau2018v2p5VSjet",
                                  {"Tau_pt", "Tau_decayMode", "tau_match"});
      const auto source = config.get("tauIDSyst");
      // In this payload the nominal value is the deliberate category default.
      manager->requireCategoryKeys("tau_id", "syst", {source + "_up", source + "_down"},
                                   {{"flag", "dm"}, {"wp", wp}, {"wp_VSe", vse}});
      manager->applyCorrectionsVec("tau_id",
          {{wp, vse, "nom", "dm"}, {wp, vse, source + "_up", "dm"},
           {wp, vse, source + "_down", "dm"}},
          {}, {"tau_id_nominal", "tau_id_up", "tau_id_down"});
      systematics.registerVariationColumns("tau_id_nominal", "tauID", "tau_id_up", "tau_id_down");
      return "tau_id_nominal";
    }
    auto energy = TauEnergyScaleManager::create(analysis);
    energy->setObjectColumns("Tau_pt", "Tau_eta", "Tau_phi", "Tau_mass");
    manager->registerCorrection("tau_es", payload, "tau_energy_scale",
        {"Tau_pt", "Tau_eta", "Tau_decayMode", "tau_match"});
    manager->applyCorrectionsVec("tau_es",
        {{"DeepTau2018v2p5", wp, vse, "nom"}, {"DeepTau2018v2p5", wp, vse, "up"},
         {"DeepTau2018v2p5", wp, vse, "down"}},
        {}, {"tau_es_nominal", "tau_es_up", "tau_es_down"});
    energy->applyCorrection("Tau_pt", "tau_es_nominal", "tau_pt_calibrated",
                           true, "Tau_mass", "tau_mass_calibrated");
    energy->applyCorrection("Tau_pt", "tau_es_up", "tau_pt_up", true, "Tau_mass", "tau_mass_up");
    energy->applyCorrection("Tau_pt", "tau_es_down", "tau_pt_down", true, "Tau_mass", "tau_mass_down");
    energy->execute();
    systematics.registerVariationColumns("tau_pt_calibrated", "tauES", "tau_pt_up", "tau_pt_down");
    systematics.registerVariationColumns("tau_mass_calibrated", "tauES", "tau_mass_up", "tau_mass_down");
    return "tau_pt_calibrated";
  }
  throw std::invalid_argument("Unknown recipe: " + recipe);
}
} // namespace

int main(int argc, char **argv) {
  if (argc != 2) {
    std::cerr << "Usage: native_corrections config.yaml\n";
    return 2;
  }
  try {
    Analyzer analysis(argv[1]);
    const auto column = authorObjects(analysis);
    // Book an inspection histogram and a snapshot of the varied vectors. Keep
    // all input events so empty collections and event alignment can be checked.
    auto frame = analysis.getDataFrameProvider().getDataFrame();
    auto &systematics = analysis.getSystematicManager();
    std::vector<std::string> selected{column};
    std::vector<ROOT::RDF::RResultPtr<TH1D>> histograms;
    for (const auto &label : systematics.getVariationLabels()) {
      const auto name = label == "Nominal" ? column :
          systematics.getVariationColumnName(column, label);
      if (std::find(selected.begin(), selected.end(), name) == selected.end())
        selected.push_back(name);
      const auto histogram = "correction_" + label;
      histograms.push_back(frame.Histo1D<tutorial::Floats>(
          {histogram.c_str(), "Correction output", 200, 0., 400.}, name));
    }
    ROOT::RDF::RSnapshotOptions options;
    options.fLazy = true;
    const auto snapshot = analysis.getConfigurationProvider().get("saveFile");
    auto values = frame.Snapshot("Events", snapshot, selected, options);
    analysis.run();
    values.GetValue();
    const auto metadata = analysis.getConfigurationProvider().get("metaFile");
    TFile output(metadata.c_str(), "UPDATE");
    if (output.IsZombie())
      throw std::runtime_error("Cannot write " + metadata);
    for (auto &histogram : histograms)
      if (histogram->Write(histogram->GetName(), TObject::kOverwrite) <= 0)
        throw std::runtime_error("Cannot write correction histogram");
    std::cout << "Wrote " << column << " and " << selected.size() - 1 << " shifted columns\n";
  } catch (const std::exception &error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
