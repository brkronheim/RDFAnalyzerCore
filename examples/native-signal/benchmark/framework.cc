#include "FrameworkAPI.h"
#include "Workload.h"

#include <PhysicsObjectCollection.h>
#include <RegionManager.h>
#include <WeightManager.h>
#include <analyzer.h>

#include <TFile.h>
#include <memory>
#include <set>

namespace rdf_benchmark {
namespace {
using Collection = PhysicsObjectCollection;
using Histograms = std::vector<ROOT::RDF::RResultPtr<TH1D>>;

Collection cleanJets(const Floats &pt, const Floats &eta, const Floats &phi, const Floats &mass,
                     const Floats &muEta, const Floats &muPhi) {
  ROOT::RVecB pass(pt.size());
  for (std::size_t i = 0; i < pt.size(); ++i)
    pass[i] = pt[i] > 30.f && std::abs(eta[i]) < 2.4f;
  const Collection jets(pt, eta, phi, mass, pass);
  const Floats muPt(muEta.size(), 25.f), muMass(muEta.size(), .105f);
  const Collection muons(muPt, muEta, muPhi, muMass, ROOT::RVecB(muEta.size(), true));
  return jets.removeOverlap(muons, .4f);
}

Floats maskedPt(const Collection &jets, const Floats &pt) {
  Floats result(pt.size(), 0.f);
  for (std::size_t i = 0; i < jets.size(); ++i)
    result[jets.index(i)] = pt[jets.index(i)];
  return result;
}

float taggedWeight(const Collection &jets, const Floats &tags) {
  float weight = 1.f;
  for (const auto tag : jets.getValue(tags))
    weight *= .98f + .04f * tag;
  return weight;
}

struct HistogramSpec {
  ROOT::RDF::RNode frame;
  std::string name, observable, weight;
  int bins;
  double max;
};

Histograms book(const std::vector<HistogramSpec> &specs) {
  Histograms histograms;
  for (auto spec : specs)
    histograms.push_back(spec.frame.Histo1D<double, double>(
        {spec.name.c_str(), "", spec.bins, 0., spec.max}, spec.observable, spec.weight));
  return histograms;
}

void compare(Histograms &warm, Histograms &first) {
  for (std::size_t i = 0; i < warm.size(); ++i) {
    const auto &a = *warm[i].GetPtr(), &b = *first[i].GetPtr();
    for (int bin = 0; bin < a.GetNcells(); ++bin) {
      if (std::abs(a.GetBinContent(bin) - b.GetBinContent(bin)) > 1e-7 ||
          std::abs(a.GetSumw2()->At(bin) - b.GetSumw2()->At(bin)) > 1e-7)
        throw std::runtime_error("A warm histogram differs from its first execution");
    }
  }
}
} // namespace

class FrameworkJob {
public:
  FrameworkJob(const std::string &config, bool isComplex)
      : analysis(config), complex(isComplex) {}

  Analyzer analysis;
  bool complex;
};

FrameworkJob *openFramework(const std::string &config, bool complex) {
  return new FrameworkJob(config, complex);
}

void closeFramework(FrameworkJob *job) { delete job; }

void prepareFramework(FrameworkJob *job, unsigned variations, const std::string &family) {
  if (variations % 2 || (family != "weight" && family != "kinematic" && family != "mixed"))
    throw std::invalid_argument("Select an even number of directions and weight, kinematic or mixed");
  auto &an = job->analysis;
  auto &systematics = an.getSystematicManager();
  const unsigned pairs = variations / 2;
  const unsigned kinematic = family == "kinematic" ? pairs : family == "mixed" ? pairs / 2 : 0;
  for (unsigned i = 0; i < kinematic; ++i) {
    const auto source = "kin" + std::to_string(i);
    const auto shift = [&](const std::string &column, const std::string &dir, float factor) {
      const auto shifted = column + "_" + source + dir;
      an.DefineNominal(shifted, [factor](const Floats &v) { return v * factor; }, {column});
      return shifted;
    };
    for (const std::string column : {"Jet_pt", "Jet_mass"}) {
      const auto scale = .006f * (i + 1);
      auto up = shift(column, "Up", 1.f + scale);
      auto down = shift(column, "Down", 1.f - scale);
      systematics.registerVariationColumns(column, source, up, down);
    }
  }

  auto weights = WeightManager::create(an);
  weights->addScaleFactor("generator", "genWeight");
  weights->addNormalization("sample", .75);
  an.Define("eff", [] { return 1.f; }, {});
  weights->addScaleFactor("eff", "eff");
  if (job->complex) {
    an.Define("jets", cleanJets, {"Jet_pt", "Jet_eta", "Jet_phi", "Jet_mass", "Muon_eta", "Muon_phi"});
    an.Define("masked_pt", maskedPt, {"jets", "Jet_pt"});
    an.Define("tag_factor", taggedWeight, {"jets", "Jet_tag"});
    weights->addScaleFactor("tag", "tag_factor");
  }
  for (unsigned i = kinematic; i < pairs; ++i) {
    const auto name = "weight" + std::to_string(i);
    const float step = .003f * (i + 1);
    an.Define(name + "_effUp", [step] { return 1.f + step; }, {});
    an.Define(name + "_effDown", [step] { return 1.f - step; }, {});
    weights->addWeightVariation(name, "eff", name + "_effUp", name + "_effDown");
    weights->defineVariedWeight(name, "up", name + "_up");
    weights->defineVariedWeight(name, "down", name + "_down");
  }
  if (job->complex) {
    for (unsigned i = 0; i < kinematic; ++i) {
      const auto name = "kin" + std::to_string(i);
      weights->addWeightVariation(name, "tag",
          systematics.getVariationColumnName("tag_factor", name + "Up"),
          systematics.getVariationColumnName("tag_factor", name + "Down"));
      weights->defineVariedWeight(name, "up", name + "_up");
      weights->defineVariedWeight(name, "down", name + "_down");
      systematics.registerVariationColumns("event_weight", name, name + "_up", name + "_down");
    }
  }
  weights->defineNominalWeight("event_weight");
  for (unsigned i = kinematic; i < pairs; ++i) {
    const auto name = "weight" + std::to_string(i);
    systematics.registerVariationColumns("event_weight", name, name + "_up", name + "_down");
  }
}

void defineFrameworkCandidate(FrameworkJob *job, const std::string &symbol) {
  auto &an = job->analysis;
  const std::vector<std::string> inputs = job->complex
      ? std::vector<std::string>{"masked_pt", "Jet_eta", "Jet_phi", "Jet_mass"}
      : std::vector<std::string>{"Jet_pt"};
  if (symbol.empty()) {
    if (job->complex) an.Define("candidate", candidate, inputs);
    else an.Define("candidate", sumPt, inputs);
    return;
  }
  // Use the framework's declared-input variation builder for both expression modes.
  an.getDataFrameProvider().DefineWithVariationsFromInputs(
      "candidate", inputs, an.getSystematicManager(),
      [symbol](ROOT::RDF::RNode node, const std::string &name, const std::vector<std::string> &columns) {
        std::string expression = symbol + "(";
        for (const auto &column : columns) {
          if (expression.back() != '(') expression += ',';
          expression += column;
        }
        return node.Define(name, expression + ')');
      });
}

void runFramework(FrameworkJob *job, double ready, double load, double compile, double setup,
                  unsigned warmRuns) {
  auto &an = job->analysis;
  const auto graphStart = Clock::now();
  if (job->complex) {
    an.Define("mass", [](const ROOT::RVecD &v) { return v[0]; }, {"candidate"});
    an.Define("momentum", [](const ROOT::RVecD &v) { return v[1]; }, {"candidate"});
    an.Define("separation", [](const ROOT::RVecD &v) { return v[2]; }, {"candidate"});
    an.Define("multiplicity", [](const ROOT::RVecD &v) { return v[3]; }, {"candidate"});
    an.Define("sr", [](double mass, double pt, double n) { return n >= 2 && mass > 80. && pt > 80.; },
              {"mass", "momentum", "multiplicity"});
    an.Define("cr", [](double mass, double pt, double n) { return n >= 2 && !(mass > 80. && pt > 80.); },
              {"mass", "momentum", "multiplicity"});
  } else {
    an.Define("sr", [](double pt) { return pt > 250.; }, {"candidate"});
    an.Define("cr", [](double pt) { return pt <= 250.; }, {"candidate"});
  }
  auto regions = RegionManager::create(an);
  regions->declareRegion("sr", "sr");
  regions->declareRegion("cr", "cr");
  auto frame = an.getDataFrameProvider().getDataFrame();
  auto &systematics = an.getSystematicManager();
  auto labels = systematics.getVariationLabels();
  std::set<std::string> candidates, weights;
  std::vector<HistogramSpec> specs;
  for (const auto &label : labels) {
    const auto column = [&](const std::string &name) {
      return systematics.getVariationColumnName(name, label);
    };
    candidates.insert(column("candidate"));
    weights.insert(column("event_weight"));
    for (const std::string region : {"sr", "cr"}) {
      auto selected = label == "Nominal" ? regions->getRegionDataFrame(region)
          : frame.Filter([](bool pass) { return pass; }, {column(region)});
      const auto add = [&](const std::string &observable, double max) {
        specs.push_back({selected, region + "_" + observable + "_" + label,
                         column(observable), column("event_weight"), 32, max});
      };
      if (job->complex) {
        add("mass", 500.);
        add("momentum", 400.);
        add("separation", 5.);
        add("multiplicity", 17.);
      } else add("candidate", 1600.);
    }
  }
  const auto graph = setup + seconds(graphStart);
  const auto beforeBook = Clock::now();
  auto histograms = book(specs);
  auto count = frame.Count();
  const auto booked = seconds(beforeBook);
  if (frame.GetNRuns() != 0) throw std::runtime_error("Framework graph ran during setup");

  const auto started = Clock::now();
  an.run();
  const auto run = seconds(started);
  const auto beforeMaterialize = Clock::now();
  auto &first = histograms.front().GetValue();
  const auto remaining = seconds(beforeMaterialize);
  if (!count.IsReady() || frame.GetNRuns() != 1 || first.GetNcells() == 0)
    throw std::runtime_error("Expected a single materialized framework loop");

  const auto beforeWrite = Clock::now();
  {
    TFile file(an.getConfigurationProvider().get("metaFile").c_str(), "UPDATE");
    if (file.IsZombie()) throw std::runtime_error("Cannot open benchmark metadata output");
    for (auto &histogram : histograms)
      if (!histogram.IsReady() || histogram->Write() <= 0)
        throw std::runtime_error("Unable to persist a benchmark histogram");
  }
  const auto write = seconds(beforeWrite);
  std::vector<double> warmTimes, warmBooking;
  for (unsigned i = 0; i < warmRuns; ++i) {
    const auto before = Clock::now();
    auto next = book(specs);
    warmBooking.push_back(seconds(before));
    const auto warmStart = Clock::now();
    static_cast<void>(next.front().GetValue());
    warmTimes.push_back(seconds(warmStart));
    if (frame.GetNRuns() != i + 2) throw std::runtime_error("Warm framework loop did not run");
    compare(next, histograms);
  }
  std::cout.precision(16);
  std::cout << "{\"events\":" << *count << ",\"ready_s\":" << ready
            << ",\"library_s\":" << load << ",\"explicit_compile_s\":" << compile
            << ",\"graph_s\":" << graph << ",\"booking_s\":" << booked
            << ",\"analyzer_run_s\":" << run << ",\"first_action_s\":" << remaining
            << ",\"output_s\":" << write << ",\"loops\":" << frame.GetNRuns()
            << ",\"histograms\":" << specs.size() << ",\"varied_directions\":" << labels.size() - 1
            << ",\"candidate_columns\":" << candidates.size() << ",\"weight_columns\":" << weights.size();
  const auto array = [](const char *name, const std::vector<double> &timings) {
    std::cout << ",\"" << name << "\":[";
    for (std::size_t i = 0; i < timings.size(); ++i) std::cout << (i ? "," : "") << timings[i];
    std::cout << ']';
  };
  array("warm_s", warmTimes);
  array("warm_booking_s", warmBooking);
  std::cout << "}\n";
}
}
