#ifndef NATIVE_SIGNAL_PHYSICS_H
#define NATIVE_SIGNAL_PHYSICS_H

#include <PhysicsObjectCollection.h>

#include <algorithm>
#include <cmath>
#include <limits>

namespace tutorial {
using Floats = ROOT::VecOps::RVec<float>;

inline PhysicsObjectCollection selectJets(const Floats &pt, const Floats &eta,
                                           const Floats &phi, const Floats &mass) {
  if (pt.size() != eta.size())
    throw std::runtime_error("Jet_pt and Jet_eta must have the same length");
  ROOT::VecOps::RVec<int> indices;
  indices.reserve(pt.size());
  for (std::size_t i = 0; i < pt.size(); ++i)
    if (pt[i] > 30.f && std::abs(eta[i]) < 2.4f)
      indices.push_back(static_cast<int>(i));
  std::stable_sort(indices.begin(), indices.end(),
                   [&](int a, int b) { return pt[a] > pt[b]; });
  return {pt, eta, phi, mass, indices};
}

struct Dijet {
  float mass = -1.f;
  float pt = -1.f;
  float deltaR = -1.f;
  int first = -1;
  int second = -1;
};

// Rank all selected pairs by proximity to a teaching mass hypothesis.
// Visit pairs directly so a large jet collection needs no temporary pair vector.
inline Dijet bestDijet(const PhysicsObjectCollection &jets) {
  Dijet result;
  double best = std::numeric_limits<double>::infinity();
  for (std::size_t i = 0; i < jets.size(); ++i) {
    const auto &first = jets.at(i);
    for (std::size_t j = i + 1; j < jets.size(); ++j) {
      const auto &second = jets.at(j);
      const auto candidate = first + second;
      const double score = std::abs(candidate.M() - 125.);
      if (score < best) {
        best = score;
        result = {static_cast<float>(candidate.M()), static_cast<float>(candidate.Pt()),
                  static_cast<float>(PhysicsObjectCollection::deltaR(first, second)),
                  jets.index(i), jets.index(j)};
      }
    }
  }
  return result;
}
} // namespace tutorial
#endif
