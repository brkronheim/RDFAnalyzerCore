#pragma once

#include <ROOT/RDataFrame.hxx>
#include <ROOT/RDFHelpers.hxx>
#include <ROOT/RVec.hxx>

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <fstream>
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
  ROOT::RVecD result{-1., -1., -1., static_cast<double>(indices.size()), -1., -1.};
  result.insert(result.end(), indices.begin(), indices.end());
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
      result[4] = indices[i];
      result[5] = indices[j];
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

using Nodes = std::vector<ROOT::RDF::RNode>;
using Sums = std::vector<ROOT::RDF::RResultPtr<double>>;

inline Nodes outputs(const Nodes &nodes, bool complex) {
  Nodes projected;
  for (auto node : nodes) {
    if (!complex) {
      projected.push_back(node.Define("value", [](double value) { return value; }, {"summary"}));
      continue;
    }
    for (std::size_t i = 0; i < 6; ++i)
      projected.push_back(node.Define("value", [i](const ROOT::RVecD &v) { return v[i]; }, {"summary"}));
  }
  for (auto &node : projected)
    node = node.Define("square", [](double v) { return v * v; }, {"value"});
  return projected;
}

inline void writeRows(const Nodes &nodes, bool complex, const std::string &path) {
  std::ofstream stream(path);
  if (!stream) throw std::runtime_error("Cannot open validation rows " + path);
  stream.precision(17);
  std::vector<ROOT::RDF::RResultPtr<std::vector<ROOT::RVecD>>> vectors;
  std::vector<ROOT::RDF::RResultPtr<std::vector<double>>> scalars;
  for (auto node : nodes) {
    if (complex) vectors.push_back(node.Take<ROOT::RVecD>("summary"));
    else scalars.push_back(node.Take<double>("summary"));
  }
  if (complex) {
    for (auto &result : vectors) {
      for (const auto &row : result.GetValue()) {
        for (const auto value : row) stream << value << ' ';
        stream << '\n';
      }
    }
  } else {
    for (auto &result : scalars)
      for (const auto value : result.GetValue()) stream << value << '\n';
  }
}

inline void finish(ROOT::RDF::RNode events, const Nodes &nodes, bool complex,
                   double readiness, double load, double compile, double graph,
                   unsigned warmRuns, bool flushJit, const std::string &validation) {
  const auto projectionStart = Clock::now();
  auto projected = outputs(nodes, complex);
  graph += seconds(projectionStart);
  unsigned long long entries = 0;
  std::vector<double> reference, elapsed, booking;
  double flushSeconds = 0.;
  if (events.GetNRuns() != 0) throw std::runtime_error("Graph ran during setup");
  for (unsigned pass = 0; pass <= warmRuns; ++pass) {
    const auto setup = Clock::now();
    auto count = events.Count();
    Sums sums;
    for (auto node : projected) {
      sums.push_back(node.Sum<double>("value"));
      sums.push_back(node.Sum<double>("square"));
    }
    booking.push_back(seconds(setup));
    if (flushJit && pass == 0) {
      // On the qualified ROOT version, VariationsFor flushes RDF's pending JIT.
      // This isolated graph has explicit branches and no ROOT Vary columns.
      const auto start = Clock::now();
      const auto nominal = ROOT::RDF::Experimental::VariationsFor(sums.front());
      flushSeconds = seconds(start);
      if (nominal.GetKeys().size() != 1 || events.GetNRuns() != 0)
        throw std::runtime_error("The JIT probe must not run the event loop");
    }
    const auto start = Clock::now();
    static_cast<void>(sums.front().GetValue()); // Run all results in the same loop via a data-dependent action.
    elapsed.push_back(seconds(start));
    if (events.GetNRuns() != pass + 1 || !count.IsReady())
      throw std::runtime_error("Each pass must run exactly one event loop");
    entries = *count;
    std::vector<double> result;
    for (auto &sum : sums) {
      if (!sum.IsReady()) throw std::runtime_error("A benchmark reduction was not executed");
      result.push_back(*sum);
    }
    if (pass == 0) reference = std::move(result);
    else if (!std::equal(result.begin(), result.end(), reference.begin(),
        [](double a, double b) { return std::abs(a - b) <= 1e-8 + 1e-12 * std::abs(a); }))
      throw std::runtime_error("Warm results differ from first execution");
  }
  if (!validation.empty()) writeRows(nodes, complex, validation);
  const auto array = [](const char *name, const auto &values) {
    std::cout << ",\"" << name << "\":[";
    for (std::size_t i = 0; i < values.size(); ++i)
      std::cout << (i ? "," : "") << values[i];
    std::cout << ']';
  };
  std::cout.precision(16);
  std::cout << "{\"events\":" << entries << ",\"ready_s\":" << readiness
            << ",\"library_s\":" << load << ",\"explicit_compile_s\":" << compile
            << ",\"graph_s\":" << graph << ",\"jit_probe_s\":" << flushSeconds
            << ",\"loops\":" << events.GetNRuns();
  array("booking_s", booking);
  array("execution_s", elapsed);
  array("checks", reference);
  std::cout << "}\n";
}
}
