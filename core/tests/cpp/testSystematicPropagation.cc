#include <analyzer.h>
#include <CheckedDefine.h>
#include <HistogramVariations.h>
#include <Producer.h>
#include <MeasuredDefine.h>
#include <yaml-cpp/yaml.h>
#include <TObjString.h>
#include <DataManager.h>
#include <SystematicManager.h>
#include <test_util.h>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <vector>
#include <ROOT/RDataFrame.hxx>
#include <algorithm>
#include <ConfigurationManager.h>
#include <CorrectionManager.h>
#include <NDHistogramManager.h>
#include <TriggerManager.h>
#include <BDTManager.h>
#include <unordered_map>
#include <api/IPluggableManager.h>
#include <DefaultLogger.h>
#include <NullOutputSink.h>
#include <RootOutputSink.h>
#include <THnSparse.h>
#include <map>
/**
 * @file testSystematicPropagation.cc
 * @brief Full stack integration tests for systematic propagation using Analyzer, DataManager, and SystematicManager.
 *
 * This test verifies that systematics registered in SystematicManager are correctly propagated through DataManager and Analyzer,
 * and that defining and filtering variables with systematics results in the expected systematic variation columns in the output.
 */

class SystematicPropagationTest : public ::testing::Test {
protected:
  void SetUp() override {
    std::cout << "Setting up SystematicPropagationTest" << std::endl;
    ChangeToTestSourceDir();
    // Set up SystematicManager and register a systematic for "energy"
    auto sysMgr = std::make_unique<SystematicManager>();
    sysMgr->registerSystematic("testSyst", {"energy"});

    // Set up DataManager with 5 in-memory entries
    auto dataMgr = std::make_unique<DataManager>(5);

    // Set up dummy ConfigurationManager
    auto configMgr = std::make_unique<ConfigurationManager>("cfg/test_data_config_minimal.yaml");

    // Set up dummy CorrectionManager
    auto corrMgr = std::make_shared<CorrectionManager>(*configMgr);

    // Set up dummy NDHistogramManager
    //auto ndHistMgr = std::make_shared<NDHistogramManager>(*configMgr);
    
    // Set up dummy TriggerManager
    auto trigMgr = std::make_shared<TriggerManager>(*configMgr);
    
    // Set up dummy BDTManager
    auto bdtMgr = std::make_shared<BDTManager>(*configMgr);
    
    std::unordered_map<std::string, std::shared_ptr<IPluggableManager>> plugins;
    plugins["bdt"] = bdtMgr;
    plugins["corr"] = corrMgr;
    plugins["trig"] = trigMgr;
    //plugins["ndhist"] = ndHistMgr;

    // Transfer ownership to Analyzer
    auto logger = std::make_unique<DefaultLogger>();
    auto skimSink = std::make_unique<NullOutputSink>();
    auto metaSink = std::make_unique<NullOutputSink>();

    analyzer = std::make_unique<Analyzer>(
      std::move(configMgr),
      std::move(dataMgr),
      std::move(plugins),
      std::move(sysMgr),
      std::move(logger),
      std::move(skimSink),
      std::move(metaSink)
    );

    std::cout << "Analyzer set up" << std::endl;
    // After this, do not use dataMgr or sysMgr
  }

  void TearDown() override {
    // Unique pointers clean up
  }

  std::unique_ptr<Analyzer> analyzer;
};

/**
 * @brief Test that defining a variable with systematics results in systematic variation columns.
 */
TEST_F(SystematicPropagationTest, DefineWithSystematicsPropagates) {
  IDataFrameProvider* idata = &analyzer->getDataFrameProvider();
  auto* dataManager = dynamic_cast<DataManager*>(idata);
  ASSERT_NE(dataManager, nullptr);
  ISystematicManager* sysManager = &analyzer->getSystematicManager();
  ASSERT_NE(sysManager, nullptr);
  // Use makeSystList to define systematic index variables for 'energy'
  sysManager->makeSystList("energy", *dataManager);

  auto df = dataManager->getDataFrame();
  auto columns = df.GetColumnNames();
  // These are index variables for systematic bins, not physics variables
  EXPECT_NE(std::find(columns.begin(), columns.end(), "energy"), columns.end());
  EXPECT_NE(std::find(columns.begin(), columns.end(), "energy_testSystUp"), columns.end());
  EXPECT_NE(std::find(columns.begin(), columns.end(), "energy_testSystDown"), columns.end());
}

TEST_F(SystematicPropagationTest, DerivedChainPropagatesExplicitReplicas) {
  auto &systematics = analyzer->getSystematicManager();
  analyzer->DefineNominal("replica_pt", [](ULong64_t e) { return float(e + 24); },
                           {"rdfentry_"});
  analyzer->DefineNominal("replica_shift", [](ULong64_t e) { return float(e + 27); },
                           {"rdfentry_"});
  systematics.registerVariationColumn("replica_pt", "pdf_0", "replica_shift");
  analyzer->Define("scaled_pt", [](float pt) { return pt * 2; }, {"replica_pt"});
  analyzer->Define("observable", [](float pt) { return pt + 1; }, {"scaled_pt"});
  analyzer->Filter("kin", [](float value) { return value > 50; }, {"observable"});
  auto df = analyzer->getDataFrameProvider().getDataFrame();
  auto nominal = df.Take<float>("observable");
  auto varied = df.Take<float>("observable_pdf_0");
  auto mask = df.Take<bool>(systematics.getSelectionMaskColumn("Nominal"));
  analyzer->run();
  EXPECT_EQ(nominal.GetValue(), (std::vector<float>{49, 51, 53, 55, 57}));
  EXPECT_EQ(varied.GetValue(), (std::vector<float>{55, 57, 59, 61, 63}));
  EXPECT_EQ(mask.GetValue(), (std::vector<bool>{false, true, true, true, true}));
}

TEST(SelectionMaskUnionTest, CompiledAndFallbackUnionsPreserveAcceptance) {
  ROOT::RDataFrame source(5);
  ROOT::RDF::RNode df = source;
  std::vector<std::string> masks;
  for (unsigned i = 0; i < 5; ++i) {
    const auto name = "mask_" + std::to_string(i);
    df = df.Define(name, [i](ULong64_t entry) { return entry == i; }, {"rdfentry_"});
    masks.push_back(name);
  }
  for (unsigned count = 1; count <= 5; ++count) {
    const std::vector<std::string> inputs(masks.begin(), masks.begin() + count);
    auto selected = rdf::detail::filterAnyMask(df, inputs, "selection");
    EXPECT_EQ(*selected.Count(), count);
  }
}

/**
 * @brief Test that filtering on a variable with systematics does not remove systematic columns.
 */
TEST_F(SystematicPropagationTest, FilterWithSystematicsKeepsSystematicColumns) {
  IDataFrameProvider* idata = &analyzer->getDataFrameProvider();
  auto* dataManager = dynamic_cast<DataManager*>(idata);
  ASSERT_NE(dataManager, nullptr);
  ISystematicManager* sysManager = &analyzer->getSystematicManager();
  ASSERT_NE(sysManager, nullptr);
  sysManager->makeSystList("energy", *dataManager);
  // Apply a filter on the systematic index variable (e.g., energy > -1)
  analyzer->Filter("energy_valid", [](float x) { return x > -1.0f; }, {"energy"});
  auto df = dataManager->getDataFrame();
  auto columns = df.GetColumnNames();
  EXPECT_NE(std::find(columns.begin(), columns.end(), "energy_testSystUp"), columns.end());
  EXPECT_NE(std::find(columns.begin(), columns.end(), "energy_testSystDown"), columns.end());
}

TEST_F(SystematicPropagationTest, FilterAutoRegistersConventionalInputVariations) {
  analyzer->Define("auto_selection_input", []() { return false; }, {});
  analyzer->Define("auto_selection_input_migrationUp", []() { return true; }, {});
  analyzer->Define("auto_selection_input_migrationDown", []() { return false; }, {});

  analyzer->Filter("auto_selection", [](bool pass) { return pass; },
                   {"auto_selection_input"});

  const auto &systematics = analyzer->getSystematicManager();
  EXPECT_NE(systematics.getSystematics().find("migration"),
            systematics.getSystematics().end());
  auto df = analyzer->getDataFrameProvider().getDataFrame();
  auto retainedEntries = df.Take<ULong64_t>("rdfentry_");
  auto upMask = df.Take<bool>(
      systematics.getSelectionMaskColumn("migrationUp"));

  analyzer->run();

  EXPECT_EQ(retainedEntries.GetValue(),
            (std::vector<ULong64_t>{0, 1, 2, 3, 4}));
  ASSERT_EQ(upMask->size(), 5u);
  EXPECT_TRUE(std::all_of(upMask->begin(), upMask->end(),
                          [](bool passed) { return passed; }));
}

TEST_F(SystematicPropagationTest, FilterDefinesShiftedPredicateColumns) {
  auto &systematics = analyzer->getSystematicManager();
  analyzer->Define("selection_input", []() { return 15.0f; }, {});
  analyzer->Define("selection_input_up", []() { return 20.0f; }, {});
  analyzer->Define("selection_input_down", []() { return 5.0f; }, {});
  systematics.registerVariationColumns("selection_input", "testSyst",
                                       "selection_input_up",
                                       "selection_input_down");

  analyzer->Filter("selection", [](float value) { return value > 10.0f; },
                   {"selection_input"});

  auto df = analyzer->getDataFrameProvider().getDataFrame();
  auto nominal = df.Take<bool>("pass_selection");
  auto up = df.Take<bool>("pass_selection_testSystUp");
  auto down = df.Take<bool>("pass_selection_testSystDown");
  ASSERT_EQ(nominal->size(), 5u);
  ASSERT_EQ(up->size(), 5u);
  ASSERT_EQ(down->size(), 5u);
  EXPECT_TRUE(nominal->front());
  EXPECT_TRUE(up->front());
  EXPECT_FALSE(down->front());
}

TEST_F(SystematicPropagationTest,
       SequentialFiltersRetainUnionAndMaskHistogramPerVariation) {
  auto &systematics = analyzer->getSystematicManager();

  // The per-filter pass decisions deliberately migrate between nominal, Up,
  // and Down.  The second filter also has events that pass a variation which
  // failed the first filter, so a filter-by-filter OR would incorrectly count
  // those events in that variation's histogram.
  analyzer->Define(
      "first_input",
      [](ULong64_t entry) { return entry == 1 || entry == 3; }, {"rdfentry_"});
  analyzer->Define(
      "first_input_up",
      [](ULong64_t entry) { return entry == 0 || entry == 2; }, {"rdfentry_"});
  analyzer->Define("first_input_down",
                   [](ULong64_t entry) { return entry == 1; }, {"rdfentry_"});
  systematics.registerVariationColumns("first_input", "testSyst",
                                       "first_input_up", "first_input_down");
  analyzer->Filter("first", [](bool pass) { return pass; }, {"first_input"});

  analyzer->Define("second_input",
                   [](ULong64_t entry) { return entry == 0 || entry == 3; },
                   {"rdfentry_"});
  analyzer->Define("second_input_up",
                   [](ULong64_t entry) { return entry == 0 || entry == 1 || entry == 3; },
                   {"rdfentry_"});
  analyzer->Define("second_input_down",
                   [](ULong64_t entry) { return entry == 1; }, {"rdfentry_"});
  systematics.registerVariationColumns("second_input", "testSyst",
                                       "second_input_up", "second_input_down");
  analyzer->Filter("second", [](bool pass) { return pass; }, {"second_input"});

  // Expected cumulative pass masks after both filters:
  // entry 0: nominal=0, Up=1, Down=0
  // entry 1: nominal=0, Up=0, Down=1
  // entry 2: nominal=0, Up=0, Down=0 (must be removed)
  // entry 3: nominal=1, Up=0, Down=0
  // entry 4: all variations fail the first filter and must be removed.
  analyzer->Define("event_value",
                   [](ULong64_t entry) {
                     return static_cast<Float_t>(entry) + 0.5f;
                   },
                   {"rdfentry_"});
  analyzer->Define("event_weight", []() { return 1.0f; }, {});

  auto histogramManager = NDHistogramManager::create(*analyzer);
  histInfo info("filter_migration", "event_value", "event value",
                "event_weight", 5, 0.0f, 5.0f);
  histogramManager->BookSingleHistogram(info);

  const auto systematicLabels =
      systematics.makeSystList("SystematicCounter", analyzer->getDataFrameProvider());
  ASSERT_EQ(systematicLabels,
            (std::vector<std::string>{"Nominal", "testSystUp", "testSystDown"}));

  // Book the row-count action on the histogram's final dataframe node so both
  // assertions are materialized by the same lazy event loop.
  auto retainedEntries = analyzer->getDataFrameProvider()
                             .getDataFrame()
                             .Take<ULong64_t>("rdfentry_");
  analyzer->run();

  const auto entries = retainedEntries.GetValue();
  EXPECT_EQ(entries, (std::vector<ULong64_t>{0, 1, 3}));

  ASSERT_EQ(histogramManager->GetHistos().size(), 1u);
  auto *histogram = histogramManager->GetHistos().front().GetPtr();
  ASSERT_NE(histogram, nullptr);

  // Sparse bin indices on axis 3 identify the systematic label; axis 4 is the
  // event_value bin.  These expected cells prove both the accumulated masks
  // and the per-variation weight masking seen by the histogram filler.
  std::map<std::pair<std::string, Int_t>, Float_t> contents;
  std::vector<Int_t> indices(histogram->GetNdimensions());
  for (Long64_t bin = 0; bin < histogram->GetNbins(); ++bin) {
    const Float_t content = histogram->GetBinContent(bin, indices.data());
    if (content == 0.0f) {
      continue;
    }
    const Int_t systematicIndex = indices[3] - 1;
    ASSERT_GE(systematicIndex, 0);
    ASSERT_LT(systematicIndex, static_cast<Int_t>(systematicLabels.size()));
    contents[{systematicLabels[systematicIndex], indices[4]}] += content;
  }

  EXPECT_FLOAT_EQ(contents[std::make_pair(std::string("Nominal"), 4)],
                  1.0f); // entry 3
  EXPECT_FLOAT_EQ(contents[std::make_pair(std::string("testSystUp"), 1)],
                  1.0f); // entry 0
  EXPECT_FLOAT_EQ(contents[std::make_pair(std::string("testSystDown"), 2)],
                  1.0f); // entry 1
  EXPECT_EQ(contents.size(), 3u);
}

TEST_F(SystematicPropagationTest,
       FilterPropagatesExplicitVariationLabels) {
  auto &systematics = analyzer->getSystematicManager();
  analyzer->Define("replica_input", [](ULong64_t) { return false; },
                   {"rdfentry_"});
  analyzer->Define("replica_input_replica_1",
                   [](ULong64_t entry) { return entry == 1; }, {"rdfentry_"});
  systematics.registerVariationColumn("replica_input", "replica_1",
                                      "replica_input_replica_1");

  analyzer->Filter("replica", [](bool pass) { return pass; },
                   {"replica_input"});

  auto df = analyzer->getDataFrameProvider().getDataFrame();
  auto retainedEntries = df.Take<ULong64_t>("rdfentry_");
  const auto labels = systematics.getVariationLabels();
  ASSERT_EQ(labels, (std::vector<std::string>{
                        "Nominal", "testSystUp", "testSystDown", "replica_1"}));
  auto nominalMask = df.Take<bool>(
      systematics.getSelectionMaskColumn("Nominal"));
  auto pairedMask = df.Take<bool>(
      systematics.getSelectionMaskColumn("testSystUp"));
  auto replicaMask = df.Take<bool>(
      systematics.getSelectionMaskColumn("replica_1"));

  analyzer->run();

  EXPECT_EQ(retainedEntries.GetValue(), (std::vector<ULong64_t>{1}));
  ASSERT_EQ(nominalMask->size(), 1u);
  ASSERT_EQ(pairedMask->size(), 1u);
  ASSERT_EQ(replicaMask->size(), 1u);
  EXPECT_FALSE(nominalMask->front());
  EXPECT_FALSE(pairedMask->front());
  EXPECT_TRUE(replicaMask->front());
}

TEST_F(SystematicPropagationTest,
       FilterMaskSkipsFailedVariationInBoostHistogramBackend) {
  analyzer->getConfigurationProvider().set("histogramBackend", "boost");
  auto &systematics = analyzer->getSystematicManager();
  analyzer->Define("boost_selection_input", []() { return false; }, {});
  analyzer->Define("boost_selection_input_up", []() { return true; }, {});
  analyzer->Define("boost_selection_input_down", []() { return false; }, {});
  systematics.registerVariationColumns("boost_selection_input", "testSyst",
                                       "boost_selection_input_up",
                                       "boost_selection_input_down");
  analyzer->Filter("boost_selection", [](bool pass) { return pass; },
                   {"boost_selection_input"});

  analyzer->Define("boost_hist_value", []() { return 5.5f; }, {});
  analyzer->Define("boost_hist_weight", []() { return 1.0f; }, {});
  auto histogramManager = NDHistogramManager::create(*analyzer);
  histInfo info("boost_filter_mask", "boost_hist_value", "value",
                "boost_hist_weight", 10, 0.0f, 10.0f);
  histogramManager->BookSingleHistogram(info);
  const auto labels =
      systematics.makeSystList("SystematicCounter", analyzer->getDataFrameProvider());

  analyzer->run();

  ASSERT_EQ(histogramManager->GetHistos().size(), 1u);
  auto *histogram = histogramManager->GetHistos().front().GetPtr();
  ASSERT_NE(histogram, nullptr);
  std::vector<Float_t> contents(labels.size(), 0.0f);
  std::vector<Int_t> indices(histogram->GetNdimensions());
  for (Long64_t bin = 0; bin < histogram->GetNbins(); ++bin) {
    const Float_t content = histogram->GetBinContent(bin, indices.data());
    if (content == 0.0f) {
      continue;
    }
    const Int_t systematicIndex = indices[3] - 1;
    ASSERT_GE(systematicIndex, 0);
    ASSERT_LT(systematicIndex, static_cast<Int_t>(labels.size()));
    contents[systematicIndex] += content;
  }

  ASSERT_EQ(labels,
            (std::vector<std::string>{"Nominal", "testSystUp", "testSystDown"}));
  EXPECT_FLOAT_EQ(contents[0], 0.0f);
  EXPECT_FLOAT_EQ(contents[1], 5.0f);
  EXPECT_FLOAT_EQ(contents[2], 0.0f);
}

/**
 * @brief Test that the values in the systematic columns are as expected.
 */
TEST_F(SystematicPropagationTest, SystematicColumnValuesAreCorrect) {
  IDataFrameProvider* idata = &analyzer->getDataFrameProvider();
  auto* dataManager = dynamic_cast<DataManager*>(idata);
  ASSERT_NE(dataManager, nullptr);
  ISystematicManager* sysManager = &analyzer->getSystematicManager();
  ASSERT_NE(sysManager, nullptr);
  sysManager->makeSystList("Systematic", *dataManager);
  auto df = dataManager->getDataFrame();
  auto up = df.Take<float>("Systematic_testSystUp");
  auto down = df.Take<float>("Systematic_testSystDown");
  ASSERT_EQ(up->size(), 5);
  ASSERT_EQ(down->size(), 5);
  for (size_t i = 0; i < 5; ++i) {
    EXPECT_EQ((*up)[i], 1);
    EXPECT_EQ((*down)[i], 2);
  }
}

int main(int argc, char **argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

TEST_F(SystematicPropagationTest, TerminalVariationDoesNotExpandIndependentShapes) {
  analyzer->DefineNominal("shape_input", []() { return 2.0f; });
  analyzer->DefineNominal("shape_input_shiftUp", []() { return 3.0f; });
  analyzer->DefineNominal("shape_input_shiftDown", []() { return 1.0f; });
  auto &sys = analyzer->getSystematicManager();
  sys.registerVariationColumns("shape_input", "shift", "shape_input_shiftUp", "shape_input_shiftDown");
  analyzer->Define("nominal_weight", [](float x) { return x * 10; }, {"shape_input"});
  analyzer->DefineNominal("weight_pileup_up", [](float x) { return x * 11; }, {"shape_input"});
  sys.registerVariationColumn("nominal_weight", "pileupUp", "weight_pileup_up");
  auto df = analyzer->getDataFrameProvider().getDataFrame();
  EXPECT_FLOAT_EQ(*df.Take<float>("nominal_weight_shiftUp")->begin(), 30.f);
  EXPECT_FLOAT_EQ(*df.Take<float>(sys.getVariationColumnName("nominal_weight", "pileupUp"))->begin(), 22.f);
  EXPECT_FALSE(df.HasColumn("weight_pileup_up_shiftUp"));
  EXPECT_FALSE(sys.isVariableAffectedBySystematic("weight_pileup_up", "shiftUp"));
}

TEST(VariationDefinitionPreflight, RejectsConflictingRequestsBeforeLowering) {
  for (bool pairedCollision : {false, true}) {
    SCOPED_TRACE(pairedCollision);
    ROOT::RDataFrame frame(1);
    ROOT::RDF::RNode df = frame.Define("input", [] { return 1.f; })
        .Define("up", [] { return 2.f; })
        .Define("down", [] { return 0.f; })
        .Define("replica", [] { return 3.f; });
    SystematicManager sm;
    sm.registerVariationColumn("input", "pdfA", "up");
    sm.registerVariationColumn("input", "pdfB", "replica");
    const std::string target = pairedCollision ? "result_shiftUp" : "shared_result";
    if (pairedCollision) {
      sm.registerVariationColumns("input", "shift", "up", "down");
      sm.registerVariationColumn("result", "pdfB", target);
    } else {
      sm.registerVariationColumn("result", "pdfA", target);
      sm.registerVariationColumn("result", "pdfB", target);
    }
    const auto beforeLabels = sm.getVariationLabels();
    const auto beforeResultFamilies = sm.getSystematicsForVariable("result");
    unsigned definitions = 0;
    try {
      rdf::detail::defineWithVariations(df, "result", {"input"}, sm,
          [&](ROOT::RDF::RNode node, const std::string &name,
              const std::vector<std::string> &inputs) {
            ++definitions;
            return node.Define(name, [](float value) { return 2 * value; }, inputs);
          });
      FAIL() << "Conflicting producers must not silently share a column";
    } catch (const std::invalid_argument &error) {
      const std::string message = error.what();
      EXPECT_NE(message.find(target), std::string::npos);
      EXPECT_NE(message.find("pdfB"), std::string::npos);
      EXPECT_NE(message.find("replica"), std::string::npos);
      EXPECT_NE(message.find(pairedCollision ? "shiftUp" : "pdfA"), std::string::npos);
      EXPECT_NE(message.find("up"), std::string::npos);
    }
    EXPECT_EQ(definitions, 0u);
    EXPECT_FALSE(df.HasColumn("result"));
    EXPECT_EQ(sm.getVariationLabels(), beforeLabels);
    EXPECT_EQ(sm.getSystematicsForVariable("result"), beforeResultFamilies);
  }
}

TEST(VariationDefinitionPreflight, SharedIdenticalRequestsUseOneComputation) {
  ROOT::RDataFrame frame(4);
  ROOT::RDF::RNode df = frame.Define("input", [] { return 1.f; })
      .Define("shifted", [] { return 2.f; });
  SystematicManager sm;
  sm.registerVariationColumn("input", "pdfA", "shifted");
  sm.registerVariationColumn("input", "pdfB", "shifted");
  sm.registerVariationColumn("result", "pdfA", "shared_result");
  sm.registerVariationColumn("result", "pdfB", "shared_result");
  unsigned definitions = 0, calls = 0;
  df = rdf::detail::defineWithVariations(df, "result", {"input"}, sm,
      [&](ROOT::RDF::RNode node, const std::string &name,
          const std::vector<std::string> &inputs) {
        ++definitions;
        return node.Define(name, [&calls](float value) { ++calls; return 2 * value; }, inputs);
      });
  auto a = df.Take<float>(sm.getVariationColumnName("result", "pdfA"));
  auto b = df.Take<float>(sm.getVariationColumnName("result", "pdfB"));
  EXPECT_EQ(a.GetValue(), (std::vector<float>{4, 4, 4, 4}));
  EXPECT_EQ(b.GetValue(), a.GetValue());
  EXPECT_EQ(definitions, 2u); // Shared varied producer plus nominal.
  EXPECT_EQ(calls, 4u); // Only the demanded shared producer, once per entry.
}

TEST(VariationDefinitionPreflight, DistinguishesBareExplicitLabelFromPairedDirections) {
  ROOT::RDataFrame source(1);
  ROOT::RDF::RNode df = source.Define("jet", [] { return 10; })
      .Define("jet_scaleUp", [] { return 11; })
      .Define("jet_scaleDown", [] { return 9; })
      .Define("weight", [] { return 2; })
      .Define("weight_alternate", [] { return 3; });
  SystematicManager sm;
  sm.registerSystematic("scale", {"jet"});
  sm.registerVariationColumn("weight", "scale", "weight_alternate");
  EXPECT_EQ(sm.getVariationColumnName("jet", "scale"), "jet");
  df = rdf::detail::defineWithVariations(df, "weighted", {"jet", "weight"}, sm,
      [](ROOT::RDF::RNode node, const std::string &name, const auto &inputs) {
        return node.Define(name, [](int jet, int weight) { return jet * weight; }, inputs);
      });
  auto nominal = df.Take<int>("weighted");
  auto up = df.Take<int>("weighted_scaleUp");
  auto down = df.Take<int>("weighted_scaleDown");
  auto replica = df.Take<int>("weighted_scale");
  EXPECT_EQ(nominal->front(), 20);
  EXPECT_EQ(up->front(), 22);
  EXPECT_EQ(down->front(), 18);
  EXPECT_EQ(replica->front(), 30);
}

TEST(VariationDefinitionPreflight, DistinctOutputsKeepStatefulCallableInvocations) {
  DataManager data(4);
  SystematicManager sm;
  data.DefineNominal("x", [] { return 1; });
  data.DefineNominal("shared_input", [] { return 2; });
  sm.registerVariationColumn("x", "replicaA", "shared_input");
  sm.registerVariationColumn("x", "replicaB", "shared_input");
  unsigned calls = 0;
  data.Define("sample", [&calls](int value) { ++calls; return value; }, {"x"}, sm);
  auto df = data.getDataFrame();
  auto a = df.Sum<int>("sample_replicaA");
  auto b = df.Sum<int>("sample_replicaB");
  EXPECT_EQ(*a, 8);
  EXPECT_EQ(*b, 8);
  EXPECT_EQ(calls, 8u);
}

TEST(VariationDefinitionPreflight, PreexistingExplicitProducerKeepsLegacyBehavior) {
  ROOT::RDataFrame frame(1);
  ROOT::RDF::RNode df = frame.Define("input", [] { return 1.f; })
      .Define("shifted", [] { return 2.f; })
      .Define("calibrated", [] { return 42.f; });
  SystematicManager sm;
  sm.registerVariationColumn("input", "pdfA", "shifted");
  sm.registerVariationColumn("result", "pdfA", "calibrated");
  df = rdf::detail::defineWithVariations(df, "result", {"input"}, sm,
      [](ROOT::RDF::RNode node, const std::string &name,
          const std::vector<std::string> &inputs) {
        return node.Define(name, [](float value) { return 2 * value; }, inputs);
      });
  EXPECT_EQ(sm.getVariationColumnName("result", "pdfA"), "calibrated");
  EXPECT_FLOAT_EQ(df.Take<float>("calibrated").GetValue()[0], 42.f);
  EXPECT_FLOAT_EQ(df.Take<float>("result").GetValue()[0], 2.f);
}

TEST_F(SystematicPropagationTest, CheckedDefinitionRejectsNominalAndBooksFreshOutputs) {
  auto twice = [](int n) { return 2 * n; };
  rdf::DefineChecked(*analyzer, "checked_input", [] { return 4; });
  analyzer->DefineNominal("checked_shift", [] { return 7; });
  auto &sm = analyzer->getSystematicManager();
  sm.registerVariationColumn("checked_input", "replica", "checked_shift");
  ASSERT_EQ(rdf::DefineChecked(*analyzer, "checked_weight", twice, {"checked_input"}),
            analyzer.get());
  try {
    rdf::DefineChecked(*analyzer, "checked_weight", twice, {"checked_shift"}, "selection");
    FAIL() << "expected nominal collision";
  } catch (const std::invalid_argument &e) {
    const std::string message = e.what();
    for (auto word : {"nominal", "checked_weight", "checked_shift", "selection"})
      EXPECT_NE(message.find(word), std::string::npos) << message;
  }
  auto df = analyzer->getDataFrameProvider().getDataFrame();
  auto nominal = df.Take<int>("checked_weight");
  auto varied = df.Take<int>("checked_weight_replica");
  EXPECT_EQ(nominal->front(), 8);
  EXPECT_EQ(varied->front(), 14);
}

TEST_F(SystematicPropagationTest, CheckedDefinitionRejectsExternalMappedOutputBeforeBooking) {
  auto twice = [](int n) { return 2 * n; };
  for (auto name : {"input_x", "input_x_shapeUp", "input_x_shapeDown", "external_shift"})
    analyzer->DefineNominal(name, [] { return 5; });
  auto &sm = analyzer->getSystematicManager();
  sm.registerSystematic("shape", {"input_x"});
  sm.registerVariationColumn("input_x", "replica", "input_x_shapeUp");
  sm.registerVariationColumn("value_x", "replica", "external_shift");
  try {
    rdf::DefineChecked(*analyzer, "value_x", twice, {"input_x"}, "jet calibration");
    FAIL() << "expected physical collision";
  } catch (const std::invalid_argument &e) {
    const std::string message = e.what();
    for (auto word : {"external_shift", "replica", "input_x_shapeUp", "jet calibration"})
      EXPECT_NE(message.find(word), std::string::npos) << message;
  }
  auto df = analyzer->getDataFrameProvider().getDataFrame();
  EXPECT_FALSE(df.HasColumn("value_x"));
  EXPECT_FALSE(df.HasColumn("value_x_shapeUp"));
  EXPECT_FALSE(df.HasColumn("value_x_shapeDown"));
  EXPECT_FALSE(sm.isVariableAffectedBySystematic("value_x", "shapeUp"));
  EXPECT_EQ(sm.getVariationColumnName("value_x", "replica"), "external_shift");
  // An analysis explicitly opting into external ownership can still use Define.
  analyzer->Define("value_x", twice, {"input_x"});
  EXPECT_EQ(analyzer->getDataFrameProvider().getDataFrame().Take<int>("external_shift")->front(), 5);
}

TEST_F(SystematicPropagationTest, CheckedDefinitionRejectsSharedRequestedOutput) {
  analyzer->DefineNominal("checked_base", [] { return 1; });
  analyzer->DefineNominal("checked_alt", [] { return 2; });
  auto &sm = analyzer->getSystematicManager();
  for (auto label : {"replicaA", "replicaB"}) {
    sm.registerVariationColumn("checked_base", label, "checked_alt");
    sm.registerVariationColumn("checked_score", label, "shared_physical_score");
  }
  EXPECT_THROW(rdf::DefineChecked(*analyzer, "checked_score", [](int n) { return n; },
                                  {"checked_base"}), std::invalid_argument);
  EXPECT_FALSE(analyzer->getDataFrameProvider().getDataFrame().HasColumn("checked_score"));
  EXPECT_FALSE(analyzer->getDataFrameProvider().getDataFrame().HasColumn("shared_physical_score"));
}

TEST_F(SystematicPropagationTest, StrictDefinitionsRejectLateAndConflictingProducers) {
  auto &systematics = analyzer->getSystematicManager();
  systematics.setStrictDefinitions(true);
  analyzer->DefineNominal("x", [] { return 1.f; });
  analyzer->DefineNominal("calibrated_up", [](float x) { return x + 2.f; }, {"x"});
  analyzer->DefineNominal("calibrated_down", [](float x) { return x - 2.f; }, {"x"});
  const auto twice = [](float value) { return 2 * value; };
  systematics.registerVariationColumns("x", "scale", "calibrated_up", "x");
  systematics.registerVariationColumns("x", "scale", "calibrated_up", "calibrated_down");
  systematics.registerVariationColumn("x", "scaleUp", "calibrated_up");
  EXPECT_THROW(analyzer->DefineNominal("calibrated_up", [] { return 99.f; }), std::invalid_argument);
  analyzer->Define("twice", twice, {"x"});
  analyzer->DefineVector("packed", {"twice"}, "Float_t");
  EXPECT_THROW(analyzer->Define("twice", twice, {"x"}), std::invalid_argument);
  EXPECT_THROW(analyzer->DefineVector("packed", {"twice"}, "Float_t"), std::invalid_argument);
  EXPECT_NO_THROW(systematics.registerVariationColumns("x", "scale", "calibrated_up", "calibrated_down"));
  EXPECT_THROW(systematics.registerVariationColumns("x", "scale", "calibrated_up", "x"), std::invalid_argument);
  EXPECT_THROW(systematics.registerVariationColumn("x", "late", "calibrated_up"), std::invalid_argument);
  EXPECT_THROW(systematics.registerVariationColumn("twice", "late", "calibrated_up"), std::invalid_argument);
  EXPECT_FALSE(systematics.isVariableAffectedBySystematic("x", "late"));
  EXPECT_EQ(systematics.getVariationColumnName("x", "scaleDown"), "calibrated_down");

  analyzer->DefineNominal("collision_scaleDown", [] { return 0.f; });
  EXPECT_THROW(analyzer->Define("collision", twice, {"x"}), std::invalid_argument);
  EXPECT_THROW(analyzer->DefineVector("collision", {"x"}, "Float_t"), std::invalid_argument);
  EXPECT_FALSE(analyzer->HasColumn("collision_scaleUp"));
  EXPECT_FALSE(analyzer->HasColumn("collision"));
  analyzer->DefineNominal("missing_input", [] { return 1.f; });
  systematics.registerVariationColumn("missing_input", "replica", "missing_physical");
  EXPECT_THROW(analyzer->Define("bad", twice, {"missing_input"}), std::invalid_argument);
  EXPECT_FALSE(analyzer->HasColumn("bad"));
  systematics.registerVariationColumn("masked_output", "scaleUp", "masked_output");
  EXPECT_THROW(analyzer->Define("masked_output", twice, {"x"}), std::invalid_argument);
  EXPECT_FALSE(analyzer->HasColumn("masked_output"));

  auto node = analyzer->getDataFrameProvider().getDataFrame();
  auto nominal = node.Take<ROOT::VecOps::RVec<float>>("packed");
  auto up = node.Take<ROOT::VecOps::RVec<float>>("packed_scaleUp");
  auto down = node.Take<ROOT::VecOps::RVec<float>>("packed_scaleDown");
  EXPECT_FLOAT_EQ(nominal->front()[0], 2.f);
  EXPECT_FLOAT_EQ(up->front()[0], 6.f);
  EXPECT_FLOAT_EQ(down->front()[0], -2.f);
}

TEST_F(SystematicPropagationTest, StrictFilterFailureKeepsPriorMasksAvailable) {
  auto &systematics = analyzer->getSystematicManager();
  systematics.setStrictDefinitions(true);
  analyzer->DefineNominal("pt", [] { return 10.f; });
  analyzer->DefineNominal("shift", [] { return 20.f; });
  systematics.registerVariationColumn("pt", "shape", "shift");
  analyzer->Filter("inclusive", [] { return true; });
  const auto prior = systematics.getSelectionMaskColumn("Nominal");
  analyzer->DefineNominal("__rdf_filter_mask_1_1", [] { return true; });
  EXPECT_ANY_THROW(analyzer->Filter("threshold", [](float pt) { return pt > 15; }, {"pt"}));
  EXPECT_EQ(systematics.getSelectionMaskColumn("Nominal"), prior);
  EXPECT_EQ(systematics.getSelectionMaskColumn("shape"), prior);
  EXPECT_FALSE(analyzer->HasColumn("__rdf_filter_mask_1_0"));
}

TEST_F(SystematicPropagationTest, StrictModeRejectsEnablingSystematicsAfterNominalBooking) {
  auto &systematics = analyzer->getSystematicManager();
  systematics.setStrictDefinitions(true);
  systematics.setEnabled(false);
  analyzer->DefineNominal("source", [] { return 10.f; });
  analyzer->Define("derived", [](float value) { return value + 1.f; }, {"source"});
  EXPECT_THROW(systematics.setEnabled(true), std::logic_error);
  EXPECT_FALSE(systematics.isEnabled());
}

TEST_F(SystematicPropagationTest, StrictHistogramRetainsMigrationsAndWeightMoments) {
  auto &systematics = analyzer->getSystematicManager();
  systematics.setStrictDefinitions(true);
  analyzer->DefineNominal("pt", [](ULong64_t i) { return i % 2 ? 15.f : 5.f; }, {"rdfentry_"});
  analyzer->DefineNominal("shift", [](float value) { return 20.f - value; }, {"pt"});
  analyzer->DefineNominal("weight", [] { return -2.f; });
  analyzer->DefineNominal("weight_alt", [] { return 3.f; });
  systematics.registerVariationColumn("pt", "shape", "shift");
  systematics.registerVariationColumn("weight", "rate", "weight_alt");
  analyzer->Filter("threshold", [](float pt) { return pt > 10; }, {"pt"});
  auto slices = rdf::BookHistogramVariations<float, float>(*analyzer,
      {"pt_slice", "pt", 1, 0., 20.}, "pt", "weight");
  auto manager = NDHistogramManager::create(*analyzer);
  histInfo histogram("pt", "pt", "pt", "weight", 1, 0.f, 20.f);
  manager->BookSingleHistogram(histogram);
  EXPECT_THROW(systematics.registerVariationColumn("weight", "rate", "weight"), std::invalid_argument);
  EXPECT_THROW(systematics.registerVariationColumn("new_input", "late", "shift"), std::invalid_argument);
  analyzer->run();
  auto *result = manager->GetHistos().front().GetPtr();
  const auto labels = systematics.getVariationLabels();
  std::map<std::string, std::pair<double, double>> moments;
  std::vector<int> coordinates(result->GetNdimensions());
  for (Long64_t bin = 0; bin < result->GetNbins(); ++bin) {
    const auto yield = result->GetBinContent(bin, coordinates.data());
    moments[labels.at(coordinates[3] - 1)] = {yield, result->GetBinError2(bin)};
  }
  EXPECT_EQ(moments["Nominal"], std::make_pair(-4., 8.));
  EXPECT_EQ(moments["shape"], std::make_pair(-6., 12.));
  EXPECT_EQ(moments["rate"], std::make_pair(6., 18.));
  ASSERT_EQ(slices.size(), labels.size());
  for (std::size_t i = 0; i < slices.size(); ++i) {
    EXPECT_DOUBLE_EQ(slices[i]->GetBinContent(1), moments[labels[i]].first);
    EXPECT_DOUBLE_EQ(slices[i]->GetSumw2()->At(1), moments[labels[i]].second);
  }
}

TEST(HistogramSelectionTest, RebindingPreservesIndependentPopulationsAndFlows) {
  ChangeToTestSourceDir();
  ASSERT_FALSE(ROOT::IsImplicitMTEnabled());
  for (const bool imt : {false, true}) {
    if (imt) ROOT::EnableImplicitMT(2);
    struct DisableMT {
      ~DisableMT() { ROOT::DisableImplicitMT(); }
    } resetMT;

    auto cfg = std::make_unique<ConfigurationManager>("cfg/test_data_config_minimal.yaml");
    ROOT::RDataFrame source(4);
    auto data = std::make_unique<DataManager>(4);
    data->setDataFrame(source);
    Analyzer analysis(std::move(cfg), std::move(data), {},
                      std::make_unique<SystematicManager>(), std::make_unique<DefaultLogger>(),
                      std::make_unique<NullOutputSink>(), std::make_unique<RootOutputSink>());
    auto &systs = analysis.getSystematicManager();
    systs.setStrictDefinitions(true);
    analysis.DefineNominal("x", [](ULong64_t i) { return i == 0 ? -1.f : i == 2 ? 11.f : 5.f; }, {"rdfentry_"});
    analysis.DefineNominal("w", [] { return -2.; });
    analysis.DefineNominal("w_up", [] { return 3.; });
    analysis.DefineNominal("selected", [](ULong64_t i) { return i % 2 == 0; }, {"rdfentry_"});
    systs.registerVariationColumn("w", "rate", "w_up");
    auto &provider = analysis.getDataFrameProvider();
    auto frame = provider.getDataFrame();
    const auto book = [&](const char *name) {
      return rdf::BookHistogramVariations(analysis, {name, "x", 1, 0., 10.}, "x", "w", "selected");
    };
    auto bank = rdf::BookHistogramVariationBank(
        analysis, {{{"even", "x", 1, 0., 10.}, "x", "w", "selected"},
                   {{"also_even", "x", 1, 0., 10.}, "x", "w", "selected"}});
    ASSERT_EQ(bank.labels, (std::vector<std::string>{"Nominal", "rate"}));
    ASSERT_EQ(bank.histograms.size(), 2u);
    auto &even = bank.histograms[0];
    auto &alsoEven = bank.histograms[1];
    auto sameFrame = book("same_frame");
    EXPECT_EQ(source.GetFilterNames().size(), 1u);
    auto rebound = frame;
    provider.setDataFrame(rebound.Redefine("selected", [](ULong64_t i) { return i % 2 == 1; }, {"rdfentry_"}));
    auto odd = book("odd");
    provider.setDataFrame(frame);
    auto restored = book("restored");

    ASSERT_EQ(systs.getVariationLabels(), (std::vector<std::string>{"Nominal", "rate"}));
    for (std::size_t i = 0; i < even.size(); ++i) {
      const double weight = i == 0 ? -2. : 3.;
      for (int bin = 0; bin <= 2; ++bin) {
        const auto flowWeight = bin == 1 ? 0. : weight;
        for (auto *group : {&even, &alsoEven, &sameFrame, &restored}) {
          EXPECT_EQ((*group)[i]->GetBinContent(bin), flowWeight);
          EXPECT_EQ((*group)[i]->GetSumw2()->At(bin), flowWeight * flowWeight);
        }
        EXPECT_EQ(odd[i]->GetBinContent(bin), bin == 1 ? 2. * weight : 0.);
        EXPECT_EQ(odd[i]->GetSumw2()->At(bin), bin == 1 ? 2. * weight * weight : 0.);
      }
    }
    EXPECT_STREQ(even[0]->GetName(), "even");
    EXPECT_STREQ(alsoEven[1]->GetName(), "also_even_rate");
    EXPECT_EQ(frame.GetNRuns(), 1u);
    auto nextLoop = book("next_loop");
    EXPECT_EQ(nextLoop.front()->GetBinContent(0), -2.);
    EXPECT_EQ(frame.GetNRuns(), 2u);
  }
}

TEST(ObservationPlanTest, TracesMigratingShapesAndWeightOnlyLanesWithIdenticalMoments) {
  ChangeToTestSourceDir();
  ROOT::DisableImplicitMT();
  std::map<std::string, std::size_t> summary;
  std::string previousFull;
  for (const std::string mode : {"disabled", "summary", "full", "full"}) {
    const auto metaFile = mode + "_plan_meta.root";
    const auto sidecar = mode + "_plan.json";
    auto cfg = std::make_unique<ConfigurationManager>("cfg/test_data_config_minimal.yaml");
    cfg->set("observationalPlan", mode);
    cfg->set("observationalPlanFile", sidecar);
    cfg->set("metaFile", metaFile);
    cfg->set("enableCounters", "true");
    Analyzer analyzer(std::move(cfg), std::make_unique<DataManager>(3), {},
                      std::make_unique<SystematicManager>(), std::make_unique<DefaultLogger>(),
                      std::make_unique<NullOutputSink>(), std::make_unique<RootOutputSink>());
    auto &provider = analyzer.getDataFrameProvider();
    auto &systs = analyzer.getSystematicManager();
    analyzer.DefineNominal("jet_pt", [](ULong64_t i) { return i == 2 ? 5.f : 15.f; }, {"rdfentry_"});
    analyzer.DefineNominal("jets_shifted", []() { return 20.f; });
    analyzer.DefineNominal("weight", [](ULong64_t i) { return i == 0 ? -1.f : 1.f; }, {"rdfentry_"});
    analyzer.DefineNominal("weight_alt", []() { return 2.f; });
    systs.registerVariationColumn("jet_pt", "JESUp", "jets_shifted");
    systs.registerVariationColumn("weight", "weightUp", "weight_alt");
    systs.registerVariationColumn("weight", "weightShared", "weight_alt");
    // Exercise legacy reuse of an existing nominal predicate. Filter still
    // has to book the independently shifted predicate on its direct RDF path.
    analyzer.DefineNominal("pass_threshold", [](float pt) { return pt > 10; }, {"jet_pt"});
    analyzer.Filter("threshold", [](float pt) { return pt > 10; }, {"jet_pt"});
    rdf::observeProduct(provider, "jet_pt", "toy", "applied", "test calibration", {{"era","2022"}});
    auto manager = NDHistogramManager::create(analyzer);
    histInfo histogram("pt", "jet_pt", "jet pt", "weight", 1, 0.f, 30.f);
    manager->BookSingleHistogram(histogram);
    auto selected = provider.getDataFrame().Count();
    analyzer.run();
    EXPECT_EQ(*selected, 3u);
    auto *result = manager->GetHistos().front().GetPtr();
    const auto labels = systs.getVariationLabels();
    std::map<std::string, std::pair<double, double>> moments;
    std::vector<int> coordinate(result->GetNdimensions());
    for (Long64_t bin = 0; bin < result->GetNbins(); ++bin) {
      const auto value = result->GetBinContent(bin, coordinate.data());
      moments[labels.at(coordinate[3] - 1)] = {value, result->GetBinError2(bin)};
    }
    EXPECT_EQ(moments["Nominal"], std::make_pair(0., 2.));
    EXPECT_EQ(moments["JESUp"], std::make_pair(1., 3.));
    EXPECT_EQ(moments["weightUp"], std::make_pair(4., 8.));
    EXPECT_EQ(moments["weightShared"], std::make_pair(4., 8.));
    if (mode == "disabled") {
      EXPECT_FALSE(std::filesystem::exists(sidecar));
      continue;
    }
    auto plan = YAML::LoadFile(sidecar);
    EXPECT_EQ(plan["event_loops"].as<int>(), 1);
    EXPECT_EQ(plan["slots"].as<int>(), 1);
    EXPECT_EQ(plan["counts"]["action_input"].as<int>(), 6);
    auto counts = plan["counts"].as<decltype(summary)>();
    if (mode == "summary") {
      summary = counts;
      EXPECT_EQ(plan["records"].size(), 0u);
      continue;
    }
    EXPECT_EQ(counts, summary);
    std::ifstream stream(sidecar);
    const std::string serialized{std::istreambuf_iterator<char>(stream), std::istreambuf_iterator<char>()};
    if (!previousFull.empty()) EXPECT_EQ(serialized, previousFull);
    previousFull = serialized;
    std::map<std::string, std::vector<std::string>> axes;
    std::string histogramOutputKey;
    std::set<std::string> weightLabels;
    std::vector<std::string> shiftedPredicateInputs;
    std::map<std::string, std::size_t> bookedMasks;
    std::map<std::string, std::string> mappedMasks;
    for (const auto &row : plan["records"]) {
      const auto kind = row["kind"].as<std::string>();
      if (kind == "action" && row["role"].as<std::string>() == "histogramManager")
        histogramOutputKey = row["attributes"]["output.histogram"].as<std::string>();
      if (kind == "define" && row["name"].as<std::string>() == "pass_threshold_JESUp")
        shiftedPredicateInputs = row["inputs"].as<std::vector<std::string>>();
      if (kind == "mask") ++bookedMasks[row["name"].as<std::string>()];
      if (kind == "mask_mapping") mappedMasks[row["label"].as<std::string>()] = row["name"].as<std::string>();
      if (row["kind"].as<std::string>() == "mapping" && row["name"].as<std::string>() == "weight_alt")
        weightLabels.insert(row["label"].as<std::string>());
      if (row["kind"].as<std::string>() == "action_input") {
        EXPECT_EQ(row["labels"].as<std::vector<std::string>>(), labels);
        axes[row["logical"].as<std::string>()] = row["inputs"].as<std::vector<std::string>>();
      }
    }
    EXPECT_EQ(histogramOutputKey, std::string("nd_histograms_v1/") + result->GetName());
    EXPECT_EQ(weightLabels, (std::set<std::string>{"weightUp", "weightShared"}));
    EXPECT_EQ(shiftedPredicateInputs, (std::vector<std::string>{"jets_shifted"}));
    EXPECT_EQ(bookedMasks.size(), 2u);
    EXPECT_EQ(bookedMasks.at(systs.getSelectionMaskColumn("Nominal")), 1u);
    EXPECT_EQ(bookedMasks.at(systs.getSelectionMaskColumn("JESUp")), 1u);
    for (const auto &weight : weightLabels)
      EXPECT_EQ(mappedMasks.at(weight), systs.getSelectionMaskColumn("Nominal"));
    for (std::size_t i = 0; i < labels.size(); ++i) {
      EXPECT_EQ(axes.at("observable").at(i), labels[i] == "JESUp" ? "jets_shifted" : "jet_pt");
      EXPECT_EQ(axes.at("weight").at(i), weightLabels.count(labels[i]) ? "weight_alt" : "weight");
      EXPECT_EQ(axes.at("selection_mask").at(i), systs.getSelectionMaskColumn(labels[i]));
    }
    TFile metadata(metaFile.c_str(), "READ");
    auto *stored = metadata.Get<TObjString>("__rdf_job_metadata_v1");
    ASSERT_NE(stored, nullptr);
    auto record = YAML::Load(stored->GetString().Data());
    auto products = YAML::Load(record["provenance"]["observation.products.v1"].as<std::string>());
    ASSERT_EQ(products.size(), 1u);
    EXPECT_EQ(products[0]["name"].as<std::string>(), "jet_pt");
    EXPECT_EQ(products[0]["attributes"]["era"].as<std::string>(), "2022");
  }
}

TEST(ObservationPlanTest, RejectsUnrelatedFilesAndPreservesConstructionFailure) {
  ChangeToTestSourceDir();
  const std::string path = "observation_failure.json";
  auto make = [&](const std::string &mode) {
    auto cfg = std::make_unique<ConfigurationManager>("cfg/test_data_config_minimal.yaml");
    cfg->set("observationalPlan", mode);
    cfg->set("observationalPlanFile", path);
    return std::make_unique<Analyzer>(std::move(cfg), std::make_unique<DataManager>(1),
        std::unordered_map<std::string, std::shared_ptr<IPluggableManager>>{},
        std::make_unique<SystematicManager>(), std::make_unique<DefaultLogger>(),
        std::make_unique<NullOutputSink>(), std::make_unique<NullOutputSink>());
  };
  EXPECT_THROW(make("typo"), std::invalid_argument);
  { std::ofstream(path) << "original"; }
  EXPECT_THROW(make("full"), std::invalid_argument);
  std::string original;
  std::ifstream(path) >> original;
  EXPECT_EQ(original, "original");
  std::filesystem::remove(path);  // process-private test fixture
  EXPECT_THROW({
    auto analyzer = make("full");
    rdf::observeProduct(analyzer->getDataFrameProvider(), "weight", "toy", "missing_required", "absent");
    throw std::logic_error("missing payload");
  }, std::logic_error);
  auto plan = YAML::LoadFile(path);
  EXPECT_EQ(plan["status"].as<std::string>(), "interrupted");
  EXPECT_TRUE(plan["event_loops"].IsNull());
  EXPECT_EQ(plan["counts"]["missing_required"].as<int>(), 1);
}

TEST(ObservationPlanTest, PublishesInterruptedRunWhileAnalyzerIsStillAlive) {
  class FailingSink final : public NullOutputSink {
    void writeDataFrame(ROOT::RDF::RNode &, const IConfigurationProvider &,
                        const ISystematicManager *, OutputChannel) override {
      throw std::runtime_error("test sink failed");
    }
  };
  ChangeToTestSourceDir();
  auto cfg = std::make_unique<ConfigurationManager>("cfg/test_data_config_minimal.yaml");
  cfg->set("observationalPlan", "full");
  cfg->set("observationalPlanFile", "failed_run_plan.json");
  cfg->set("enableSkim", "true");
  Analyzer analyzer(std::move(cfg), std::make_unique<DataManager>(1), {},
                    std::make_unique<SystematicManager>(), std::make_unique<DefaultLogger>(),
                    std::make_unique<FailingSink>(), std::make_unique<NullOutputSink>());
  analyzer.DefineNominal("count_me", []() { return 1; });
  try {
    analyzer.run();
    FAIL() << "expected sink failure";
  } catch (const std::runtime_error &error) {
    EXPECT_STREQ(error.what(), "test sink failed");
  }
  const auto outcome = YAML::LoadFile("failed_run_plan.json");
  EXPECT_EQ(outcome["status"].as<std::string>(), "interrupted");
  EXPECT_GE(outcome["counts"]["define"].as<int>(), 1);
  EXPECT_TRUE(outcome["event_loops"].IsNull());
}

TEST(ObservationPlanTest, SavedBranchesShadowIndependentlyAndRawImportStopsAncestry) {
  ChangeToTestSourceDir();
  ROOT::DisableImplicitMT();
  auto cfg = std::make_unique<ConfigurationManager>("cfg/test_data_config_minimal.yaml");
  cfg->set("observationalPlan","full");
  cfg->set("observationalPlanFile","identity_branches.json");
  cfg->set("metaFile","identity_branches.root");
  Analyzer analyzer(std::move(cfg), std::make_unique<DataManager>(3), {},
                    std::make_unique<SystematicManager>(), std::make_unique<DefaultLogger>(),
                    std::make_unique<NullOutputSink>(), std::make_unique<RootOutputSink>());
  auto &provider = analyzer.getDataFrameProvider();
  provider.DefineColumn("seed", [](ULong64_t n){ return int(n); }, {"rdfentry_"});
  const auto base = provider.captureBranch();
  provider.DefineColumn("dup", [](int x){ return x + 1; }, {"seed"});
  provider.FilterOnBranch([](int x){return x > 1;}, {"dup"}, "left selection");
  const auto left = provider.captureBranch();
  auto leftSum = left.node().Sum<int>("dup");
  const auto leftAction = rdf::observeAction(left, "left", {"dup"}, {{"output.sumw","left_sum"}});
  rdf::observeLane(left,leftAction,"nominal",{{"value",{0}},{"seed",{0,0}}});
  provider.restoreBranch(base);
  provider.DefineColumn("dup", [](int x){ return 2*x; }, {"seed"});
  const auto right = provider.captureBranch();
  auto rightSum = right.node().Sum<int>("dup");
  const auto rightAction = rdf::observeAction(right, "right", {"dup"}, {});
  provider.DefineAlias("alias1","dup");
  provider.DefineAlias("alias2","alias1");
  const auto before = provider.captureBranch();
  auto beforeSum = before.node().Sum<int>("alias2");
  auto beforeAction = rdf::observeAction(before, "original_alias", {"alias2"}, {});
  provider.Redefine("dup", [](int x){return x+10;}, {"dup"});
  const auto after = provider.captureBranch();
  auto afterSum = after.node().Sum<int>("alias2");
  auto afterAction = rdf::observeAction(after, "redefined_alias", {"alias2"}, {});
  provider.setDataFrame(base.node().Define("dup", [] { return 20; }));
  provider.DefineColumn("after_import", [](int x){ return x; }, {"dup"});
  const auto imported = provider.captureBranch();
  auto rawSum = imported.node().Sum<int>("after_import");
  rdf::observeAction(imported,"raw", {"after_import"}, {});
  // This API accepts no bound node and therefore cannot prove action ownership.
  rdf::observeAction(provider,"compatibility",{"dup"},{});
  analyzer.run();
  EXPECT_EQ(*leftSum,5);
  EXPECT_EQ(*rightSum,6);
  EXPECT_EQ(*beforeSum,6);
  EXPECT_EQ(*afterSum,36);
  EXPECT_EQ(*rawSum,60);
  auto data = YAML::LoadFile("identity_branches.json");
  EXPECT_EQ(data["schema"].as<std::string>(),"rdf-observational-plan-v3");
  std::map<std::string,YAML::Node> ids;
  std::set<std::string> seen;
  std::string importedId, laneId;
  for (const auto &row : data["records"]) {
    if (row["id"]) {
      auto id = row["id"].as<std::string>();
      EXPECT_TRUE(seen.insert(id).second);
      ids.emplace(id,row);
      if (row["kind"].as<std::string>() == "lane") laneId=id;
      if (row["name"].as<std::string>() == "after_import") importedId=id;
    }
    if (row["name"].as<std::string>() == "compatibility") EXPECT_FALSE(row["branch_id"]);
  }
  auto parent = [](const YAML::Node &n) { return n["input_ids"][0].as<std::string>(); };
  auto branch = [](const YAML::Node &n) { return n["branch_id"].as<std::string>(); };
  ASSERT_NE(leftAction,rightAction);
  const auto leftDup = parent(ids.at(leftAction)), rightDup = parent(ids.at(rightAction));
  EXPECT_NE(leftDup,rightDup);
  EXPECT_EQ(parent(ids.at(beforeAction)),rightDup);
  const auto &redefined = ids.at(parent(ids.at(afterAction)));
  EXPECT_EQ(redefined["kind"].as<std::string>(),"redefine");
  EXPECT_EQ(parent(redefined),rightDup);
  EXPECT_EQ(parent(ids.at(leftDup)),parent(ids.at(rightDup)));
  EXPECT_EQ(ids.at(laneId)["action_id"].as<std::string>(),leftAction);
  EXPECT_EQ(ids.at(laneId)["roles"]["seed"].as<std::string>(),parent(ids.at(leftDup)));
  EXPECT_EQ(ids.at(branch(ids.at(leftAction)))["parent_branch_id"].as<std::string>(),branch(ids.at(leftDup)));
  EXPECT_EQ(ids.at(branch(ids.at(leftAction)))["detail"].as<std::string>(),"filter");
  EXPECT_EQ(ids.at(branch(ids.at(rightDup)))["detail"].as<std::string>(),"fork");
  const auto &opaque = ids.at(parent(ids.at(importedId)));
  EXPECT_EQ(opaque["kind"].as<std::string>(),"opaque_input");
  EXPECT_EQ(ids.at(branch(opaque))["detail"].as<std::string>(),"opaque");
  EXPECT_FALSE(ids.at(branch(opaque))["parent_branch_id"]);
}

TEST(ObservationPlanTest, PreconfiguredRawRootCannotAttestToSourcesOrPreviousFilters) {
  ChangeToTestSourceDir();
  auto data = std::make_unique<DataManager>(2);
  data->setDataFrame(data->getDataFrame().Define("x",[]{return 1;}).Alias("ax","x")
                         .Filter([](int x){return x==1;},{"ax"}));
  auto cfg = std::make_unique<ConfigurationManager>("cfg/test_data_config_minimal.yaml");
  cfg->set("observationalPlan","full");
  cfg->set("observationalPlanFile","opaque_input.json");
  Analyzer analyzer(std::move(cfg), std::move(data), {}, std::make_unique<SystematicManager>(),
                    std::make_unique<DefaultLogger>(), std::make_unique<NullOutputSink>(),
                    std::make_unique<NullOutputSink>());
  analyzer.DefineNominal("output",[](int value){return value;},{"ax"});
  auto sum = analyzer.getDataFrameProvider().getDataFrame().Sum<int>("output");
  analyzer.run();
  EXPECT_EQ(*sum,2);
  auto plan = YAML::LoadFile("opaque_input.json");
  bool import = false, unknown = false;
  for (const auto &row : plan["records"]) {
    const auto kind = row["kind"].as<std::string>();
    if (kind == "branch" && row["detail"].as<std::string>() == "opaque") import = true;
    if (row["name"].as<std::string>() == "ax" && kind == "opaque_input") unknown = true;
    EXPECT_NE(kind,"source");
  }
  EXPECT_TRUE(import);
  EXPECT_TRUE(unknown);
}

TEST(ObservationPlanTest, MeasuredDefinesCountActualSlotCallsAndKeepSiblingIdentity) {
  ChangeToTestSourceDir();
  ROOT::EnableImplicitMT(2);
  struct RestoreIMT { ~RestoreIMT() { ROOT::DisableImplicitMT(); } } restore;
  const auto run = [](bool measure) {
    auto cfg = std::make_unique<ConfigurationManager>("cfg/test_data_config_minimal.yaml");
    cfg->set("observationalPlan", "full");
    cfg->set("observationalPlanFile", "evaluation_plan.json");
    cfg->set("metaFile", "evaluation_plan.root");
    if (measure) {
      cfg->set("observationalPlanEvaluate", "result, result_shiftUp, unused, absent");
      cfg->set("observationalPlanEvaluationTiming", "true");
    }
    Analyzer an(std::move(cfg), std::make_unique<DataManager>(10000), {},
                std::make_unique<SystematicManager>(), std::make_unique<DefaultLogger>(),
                std::make_unique<NullOutputSink>(), std::make_unique<RootOutputSink>());
    auto &p = an.getDataFrameProvider();
    an.DefineNominal("seed", [](ULong64_t entry) { return int(entry % 2); }, {"rdfentry_"});
    an.DefineNominal("shifted", [] { return 3; });
    an.getSystematicManager().registerVariationColumn("seed", "shiftUp", "shifted");
    const auto root = p.captureBranch();
    p.FilterOnBranch([](int n) { return n == 1; }, {"seed"}, "odd");
    rdf::DefineMeasured(an, "result", [](const int &n) { return n + 10; }, {"seed"});
    rdf::DefineMeasured(an, "unused", [] { return 7; });
    const auto left = p.captureBranch();
    auto sum = left.node().Sum<int>("result");
    auto mean = left.node().Mean<int>("result");
    auto shifted = left.node().Sum<int>("result_shiftUp");
    p.restoreBranch(root);
    rdf::DefineMeasured(an, "result", [] { return 2; });
    auto other = p.getDataFrame().Sum<int>("result");
    EXPECT_EQ(*sum, 55000);
    EXPECT_DOUBLE_EQ(*mean, 11.);
    EXPECT_EQ(*shifted, 65000);
    EXPECT_EQ(*other, 20000);
    an.run();
    return YAML::LoadFile("evaluation_plan.json");
  };
  const auto control = run(false), measured = run(true);
  EXPECT_EQ(measured["provenance"]["observation.records_md5"].as<std::string>(),
            control["provenance"]["observation.records_md5"].as<std::string>());
  EXPECT_FALSE(control["evaluations"]);
  EXPECT_FALSE(control["provenance"]["observation.evaluations_md5"]);
  EXPECT_TRUE(measured["provenance"]["observation.evaluations_md5"]);
  EXPECT_EQ(measured["event_loops"].as<int>(), 1);
  ASSERT_EQ(measured["evaluation_unmatched"].as<std::vector<std::string>>(),
            std::vector<std::string>{"absent"});
  ASSERT_EQ(measured["evaluations"].size(), 4u);
  std::map<std::string, YAML::Node> producers;
  for (const auto &r : measured["records"])
    if (r["id"] && r["kind"].as<std::string>() == "define")
      producers.emplace(r["id"].as<std::string>(), r);
  std::set<std::string> measuredIds, resultBranches;
  std::vector<int> resultCalls;
  for (const auto &row : measured["evaluations"]) {
    const auto id = row["producer_id"].as<std::string>();
    EXPECT_TRUE(measuredIds.insert(id).second);
    const auto &record = producers.at(id);
    EXPECT_EQ(row["physical"].as<std::string>(), record["name"].as<std::string>());
    EXPECT_EQ(row["label"].as<std::string>(), record["label"].as<std::string>());
    EXPECT_EQ(row["branch_id"].as<std::string>(), record["branch_id"].as<std::string>());
    ASSERT_EQ(row["slots"].size(), measured["slots"].as<unsigned>());
    EXPECT_EQ(row["slots"].size(), 2u);
    unsigned total = 0, nextSlot = 0;
    for (const auto &slot : row["slots"]) {
      EXPECT_EQ(slot["slot"].as<unsigned>(), nextSlot++);
      total += slot["calls"].as<unsigned>();
    }
    EXPECT_EQ(row["calls"].as<unsigned>(), total);
    if (row["physical"].as<std::string>() == "unused") EXPECT_EQ(total, 0u);
    else {
      EXPECT_GT(row["elapsed_ns"].as<uint64_t>(), 0u);
      if (row["physical"].as<std::string>() == "result_shiftUp") EXPECT_EQ(total, 5000u);
      else {
        resultCalls.push_back(total);
        resultBranches.insert(row["branch_id"].as<std::string>());
      }
    }
  }
  std::sort(resultCalls.begin(), resultCalls.end());
  EXPECT_EQ(resultCalls, (std::vector<int>{5000, 10000}));
  EXPECT_EQ(resultBranches.size(), 2u);
}

TEST(ProducerContractTest, TypedBookingsUseResolvedInputsAndOwnOnlyNewProducts) {
  ChangeToTestSourceDir();
  ROOT::DisableImplicitMT();
  auto cfg = std::make_unique<ConfigurationManager>("cfg/test_data_config_minimal.yaml");
  cfg->set("observationalPlan", "full");
  cfg->set("observationalPlanFile", "typed_plan.json");
  cfg->set("metaFile", "typed_plan.root");
  Analyzer an(std::move(cfg), std::make_unique<DataManager>(4), {},
              std::make_unique<SystematicManager>(), std::make_unique<DefaultLogger>(),
              std::make_unique<NullOutputSink>(), std::make_unique<RootOutputSink>());
  auto &provider = an.getDataFrameProvider();
  EXPECT_THROW(rdf::DefineColumnProducer(provider, "implicit", [](int v) { return v; }), std::invalid_argument);
  EXPECT_FALSE(provider.getDataFrame().HasColumn("implicit"));
  rdf::DefineColumnProducer(provider, "nom", [](ULong64_t e) { return int(e); }, {"rdfentry_"});
  rdf::DefineColumnProducer(provider, "shift", [] { return -1; });
  an.getSystematicManager().registerVariationColumn("nom", "shapeUp", "shift");
  const rdf::ProductDecision applied{rdf::ProductState::Applied, "unit test", "computed", {}};
  rdf::DefineProduct(an, "v", [](int x) { return double(x + 1); }, {"nom"}, applied);
  // A new decision cannot claim an already-owned column on the compatibility path.
  const rdf::ProductDecision disabled{rdf::ProductState::Disabled, "unit test", "skipped", {}};
  rdf::DefineProduct(an, "v", [] { return 1.; }, {}, disabled);
  auto base = provider.captureBranch();
  auto left = base.Filter([](double x) { return x > 2; }, {"v"}, "cut");
  auto leftSum = left.node().Sum<double>("v");
  auto inclusive = base.node().Sum<double>("v");
  auto allShift = base.node().Sum<double>("v_shapeUp");
  an.run();
  EXPECT_EQ(*leftSum, 7.);
  EXPECT_EQ(*inclusive, 10.);
  EXPECT_EQ(*allShift, 0.);
  const auto plan = YAML::LoadFile("typed_plan.json");
  EXPECT_EQ(plan["schema"].as<std::string>(), "rdf-observational-plan-v3");
  std::map<std::string, YAML::Node> byName;
  std::set<std::string> attached;
  for (const auto &r : plan["records"]) {
    const auto kind = r["kind"].as<std::string>();
    if (kind == "define") byName.emplace(r["name"].as<std::string>(), r);
    if (kind == "applied") attached.insert(r["producer_id"].as<std::string>());
    EXPECT_NE(kind, "disabled");
  }
  for (const auto &[output, input] : std::map<std::string,std::string>{{"v", "nom"}, {"v_shapeUp", "shift"}}) {
    const auto row = byName.at(output);
    const auto attrs = row["attributes"];
    EXPECT_EQ(attrs["producer.operation"].as<std::string>(), "define");
    EXPECT_EQ(attrs["producer.input_type.0"].as<std::string>(), "int");
    EXPECT_EQ(attrs["producer.output_type"].as<std::string>(), "double");
    EXPECT_EQ(row["input_ids"][0].as<std::string>(), byName.at(input)["id"].as<std::string>());
    EXPECT_EQ(attached.count(row["id"].as<std::string>()), 1u);
  }
  EXPECT_EQ(attached.size(), 2u);
}
