#pragma once

#include <ROOT/RDataFrame.hxx>
#include <ROOT/RVec.hxx>

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <iostream>
#include <limits>

namespace rdf_benchmark {
using Floats = ROOT::RVec<float>;
using Clock = std::chrono::steady_clock;

inline double seconds(Clock::time_point since) {
  return std::chrono::duration<double>(Clock::now() - since).count();
}

inline double sumPt(const Floats &pt) { return ROOT::VecOps::Sum(pt); }

inline ROOT::RVecD candidate(const Floats &pt, const Floats &eta,
                             const Floats &phi, const Floats &mass) {
  std::vector<std::size_t> indices;
  std::vector<std::array<double, 4>> vectors;
  for (std::size_t i = 0; i < pt.size(); ++i) {
    if (pt[i] <= 30. || std::abs(eta[i]) >= 2.4) continue;
    indices.push_back(i);
    const double p = pt[i], a = eta[i], f = phi[i], m = mass[i];
    vectors.push_back({p * std::cos(f), p * std::sin(f), p * std::sinh(a),
                       std::sqrt(m * m + std::pow(p * std::cosh(a), 2))});
  }
  ROOT::RVecD result{-1., -1., -1., static_cast<double>(indices.size())};
  double best = std::numeric_limits<double>::infinity();
  for (std::size_t i = 0; i < indices.size(); ++i) {
    for (std::size_t j = i + 1; j < indices.size(); ++j) {
      const double x = vectors[i][0] + vectors[j][0], y = vectors[i][1] + vectors[j][1];
      const double z = vectors[i][2] + vectors[j][2], e = vectors[i][3] + vectors[j][3];
      const double m = std::sqrt(std::max(0., e * e - x * x - y * y - z * z));
      const double score = std::abs(m - 125.);
      if (score >= best) continue;
      best = score;
      result[0] = m;
      result[1] = std::hypot(x, y);
      result[2] = std::abs(static_cast<double>(eta[indices[i]]) - eta[indices[j]]);
    }
  }
  return result;
}

inline ROOT::RDF::RNode input(ROOT::RDF::RNode node, int label) {
  if (label == 0) return node;
  const auto scale = [label](const Floats &x) { return x * (1.f + label * .015625f); };
  return node.Redefine("Jet_pt", scale, {"Jet_pt"}).Redefine("Jet_mass", scale, {"Jet_mass"});
}

inline ROOT::RDF::RNode bookNative(ROOT::RDF::RNode node, bool complex) {
  if (!complex) return node.Define("summary", sumPt, {"Jet_pt"});
  return node.Define("summary", candidate, {"Jet_pt", "Jet_eta", "Jet_phi", "Jet_mass"});
}

using Sums = std::vector<ROOT::RDF::RResultPtr<double>>;

inline void bookChecks(ROOT::RDF::RNode node, bool complex, Sums &checks) {
  if (!complex) {
    checks.push_back(node.Sum<double>("summary"));
    checks.push_back(node.Define("summary_squared", [](double v) { return v * v; },
                                 {"summary"}).Sum<double>("summary_squared"));
    return;
  }
  for (std::size_t i = 0; i < 4; ++i) {
    auto values = node.Define("component", [i](const ROOT::RVecD &v) { return v[i]; }, {"summary"});
    checks.push_back(values.Sum<double>("component"));
    checks.push_back(values.Define("component_squared", [](double v) { return v * v; },
                                   {"component"}).Sum<double>("component_squared"));
  }
}

inline void finish(Sums &checks, ROOT::RDF::RResultPtr<ULong64_t> &count,
                   double frontend, double graph) {
  const auto start = Clock::now();
  const auto events = *count;
  const auto loop = seconds(start);
  std::cout.precision(16);
  std::cout << "{\"events\":" << events << ",\"frontend_s\":" << frontend
            << ",\"graph_s\":" << graph << ",\"loop_plus_pending_jit_s\":" << loop
            << ",\"checks\":[";
  for (std::size_t i = 0; i < checks.size(); ++i)
    std::cout << (i ? "," : "") << *checks[i];
  std::cout << "]}\n";
}
}
