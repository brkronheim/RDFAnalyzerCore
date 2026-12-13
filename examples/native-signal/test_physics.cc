#include "Physics.h"

#include <gtest/gtest.h>

TEST(NativeSignalPhysics, RanksPairsAndPreservesOriginalIndices) {
  const auto jets = tutorial::selectJets({50.f, 75.f, 72.f, 5.f},
      {0.f, 0.f, 0.f, 0.f}, {3.f, 0.f, .2f, 0.f}, {0.f, 0.f, 0.f, 0.f});
  ASSERT_EQ(jets.size(), 3u);
  EXPECT_EQ(jets.index(0), 1);
  EXPECT_EQ(jets.index(1), 2);
  const auto best = tutorial::bestDijet(jets);
  EXPECT_EQ(best.first, 1);
  EXPECT_EQ(best.second, 0);
  EXPECT_NEAR(best.mass, std::sqrt(2. * 75. * 50. * (1. - std::cos(3.))), 1e-4);
  EXPECT_NEAR(best.deltaR, 3., 1e-5);

  const PhysicsObjectCollection photons(tutorial::Floats{43.f}, tutorial::Floats{0.f},
      tutorial::Floats{3.f}, tutorial::Floats{0.f}, ROOT::VecOps::RVec<bool>{true});
  const auto clean = jets.removeOverlap(photons, .4f);
  ASSERT_EQ(clean.size(), 2u);
  EXPECT_EQ(clean.index(0), 1);
  EXPECT_EQ(clean.index(1), 2);
}

TEST(NativeSignalPhysics, HandlesEmptyCollectionsAndRejectsMisalignment) {
  const auto empty = tutorial::selectJets({}, {}, {}, {});
  EXPECT_EQ(tutorial::bestDijet(empty).first, -1);
  EXPECT_THROW(tutorial::selectJets({60.f}, {}, {0.f}, {1.f}), std::runtime_error);
  EXPECT_THROW(tutorial::selectJets({60.f}, {0.f}, {}, {1.f}), std::runtime_error);
}
