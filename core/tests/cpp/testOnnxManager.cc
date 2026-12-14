#include <OnnxManager.h>
#include <SystematicBundle.h>
#include <detail/InferenceBatch.h>
#include <test_util.h>
#include <ConfigurationManager.h>
#include <DataManager.h>
#include <ROOT/RDataFrame.hxx>
#include <ROOT/RVec.hxx>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <vector>
#include <ManagerFactory.h>
#include <DefaultLogger.h>
#include <NullOutputSink.h>
#include <api/ManagerContext.h>
#include <SystematicManager.h>
#include <ROOT/TThreadExecutor.hxx>

TEST(InferenceBatchTest, ReusedScratchClearsPreviousRowsAndKeepsBitwiseIdentity) {
  rdf::detail::InferenceBatchRows rows;
  const auto inactive = rdf::detail::InferenceBatchRows::disabled;
  const ROOT::VecOps::RVec<float> inputs{0.f, -0.f, 0.f, 3.f};
  rows.assign(inputs, 1, {true, true, true, false});
  EXPECT_EQ(rows.representatives, (std::vector<std::size_t>{0, 1}));
  EXPECT_EQ(rows.rowForVariation, (std::vector<std::size_t>{0, 1, 0, inactive}));
  rows.assign(inputs, 1, {false, false, true, true});
  EXPECT_EQ(rows.representatives, (std::vector<std::size_t>{2, 3}));
  EXPECT_EQ(rows.rowForVariation, (std::vector<std::size_t>{inactive, inactive, 0, 1}));
  rows.assign(inputs, 1, {true, false, true, false}, false);
  EXPECT_EQ(rows.representatives, (std::vector<std::size_t>{0, 2}));
  rows.assign(inputs, 1, {false, false, false, false});
  EXPECT_TRUE(rows.representatives.empty());
}

/**
 * @file testOnnxManager.cc
 *
 * Scalar and vector-valued feature columns are both supported. Scalar
 * columns contribute one element to the packed ONNX input, while vector
 * columns are appended in order.
 */

class OnnxManagerTest : public ::testing::Test {
protected:
  void SetUp() override {
    ChangeToTestSourceDir();
    std::string configFile = "cfg/test_data_config.yaml";
    configManager = ManagerFactory::createConfigurationManager(configFile);
    systematicManager = std::make_unique<SystematicManager>();
    dataManager = std::make_unique<DataManager>(2);
    
    logger = std::make_unique<DefaultLogger>();
    skimSink = std::make_unique<NullOutputSink>();
    metaSink = std::make_unique<NullOutputSink>();

    // Create OnnxManager and set up its dependencies
    onnxManager = std::make_unique<OnnxManager>(*configManager);

    // Set up the OnnxManager with its dependencies
    ManagerContext ctx{*configManager, *dataManager, *systematicManager, *logger, *skimSink, *metaSink};
    onnxManager->setContext(ctx);
  }
  
  void TearDown() override {
    // Using smart pointers, so nothing to delete
  }

  void setContextFor(DataManager& manager) {
    ManagerContext ctx{*configManager, manager, *systematicManager, *logger, *skimSink, *metaSink};
    onnxManager->setContext(ctx);
  }
  
  std::unique_ptr<IConfigurationProvider> configManager;
  std::unique_ptr<OnnxManager> onnxManager;
  std::unique_ptr<SystematicManager> systematicManager;
  std::unique_ptr<DataManager> dataManager;
  std::unique_ptr<DefaultLogger> logger;
  std::unique_ptr<NullOutputSink> skimSink;
  std::unique_ptr<NullOutputSink> metaSink;
};

// Construction
TEST_F(OnnxManagerTest, RejectsNonFloatOutputsBeforeBooking) {
  auto invalidConfig = ManagerFactory::createConfigurationManager("cfg/test_data_config_minimal.yaml");
  invalidConfig->set("onnxConfig", "cfg/onnx_model_nonfloat_output.yaml");
  try {
    OnnxManager invalid(*invalidConfig);
    FAIL() << "A model with an integer output was accepted.";
  } catch (const std::runtime_error &error) {
    EXPECT_NE(std::string(error.what()).find("output tensor 0 must have float32 elements"),
              std::string::npos) << error.what();
  }
}

TEST_F(OnnxManagerTest, ConstructorCreatesValidManager) {
  EXPECT_NO_THROW({
    auto config = ManagerFactory::createConfigurationManager("cfg/test_data_config.yaml");
    auto manager = std::make_unique<OnnxManager>(*config);
  });
}

// Model retrieval
TEST_F(OnnxManagerTest, GetModel_Valid) {
  EXPECT_NO_THROW({
    auto model = onnxManager->getModel("test_model");
    EXPECT_TRUE(model != nullptr);
  });
}

TEST_F(OnnxManagerTest, GetModel_Invalid) {
  EXPECT_THROW(onnxManager->getModel("nonexistent_model"), std::runtime_error);
}

// Feature retrieval
TEST_F(OnnxManagerTest, GetModelFeatures_Valid) {
  EXPECT_NO_THROW({
    const auto &features = onnxManager->getModelFeatures("test_model");
    EXPECT_EQ(features.size(), 3);
    EXPECT_EQ(features[0], "feature1");
  });
}

TEST_F(OnnxManagerTest, GetModelFeatures_Invalid) {
  EXPECT_THROW(onnxManager->getModelFeatures("nonexistent_model"),
               std::runtime_error);
}

TEST_F(OnnxManagerTest, SetModelFeatures_Valid) {
  onnxManager->setModelFeatures("test_model", {"alt1", "alt2"});
  const auto &features = onnxManager->getModelFeatures("test_model");
  ASSERT_EQ(features.size(), 2);
  EXPECT_EQ(features[0], "alt1");
  EXPECT_EQ(features[1], "alt2");
}

// RunVar retrieval
TEST_F(OnnxManagerTest, GetRunVar_Valid) {
  EXPECT_NO_THROW({
    const auto &runVar = onnxManager->getRunVar("test_model");
    EXPECT_EQ(runVar, "run_number");
  });
}

TEST_F(OnnxManagerTest, GetRunVar_Invalid) {
  EXPECT_THROW(onnxManager->getRunVar("nonexistent_model"), std::runtime_error);
}

// All model names
TEST_F(OnnxManagerTest, GetAllModelNames) {
  const auto &names = onnxManager->getAllModelNames();
  EXPECT_EQ(names.size(), 5);
  EXPECT_TRUE(std::find(names.begin(), names.end(), "test_model") != names.end());
  EXPECT_TRUE(std::find(names.begin(), names.end(), "test_model2") != names.end());
  EXPECT_TRUE(std::find(names.begin(), names.end(), "test_model_multi") != names.end());
  EXPECT_TRUE(std::find(names.begin(), names.end(), "test_model_padded") != names.end());
  EXPECT_TRUE(std::find(names.begin(), names.end(), "test_model_fixed_batch") != names.end());
}

// Base class interface
TEST_F(OnnxManagerTest, BaseClassInterface_Valid) {
  EXPECT_NO_THROW({
    const auto &obj = onnxManager->getObject("test_model");
    const auto &features = onnxManager->getFeatures("test_model");
    EXPECT_TRUE(obj != nullptr);
    EXPECT_EQ(features.size(), 3);
  });
}

TEST_F(OnnxManagerTest, BaseClassInterface_Invalid) {
  EXPECT_THROW(onnxManager->getObject("nonexistent_model"), std::runtime_error);
  EXPECT_THROW(onnxManager->getFeatures("nonexistent_model"), std::runtime_error);
}

// Apply model - Invalid case only (valid case requires complex ROOT DataFrame setup)
TEST_F(OnnxManagerTest, ApplyModel_Invalid) {
  EXPECT_ANY_THROW(onnxManager->applyModel("nonexistent_model"));
}

/**
 * @brief Test successful application of ONNX model
 *
 * Verifies that the ONNX model can be successfully applied to a dataframe and
 * that the resulting values are computed correctly based on the input features.
 */
TEST_F(OnnxManagerTest, ApplyModel_Valid) {
  dataManager->Define("feature1", [](ULong64_t i) -> float { return i == 0 ? 1.0f : 2.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature2", [](ULong64_t i) -> float { return 2.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature3", [](ULong64_t i) -> float { return 3.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("run_number", [](ULong64_t i) -> bool { return true; }, {"rdfentry_"}, *systematicManager);
  onnxManager->applyModel("test_model");
  auto df = dataManager->getDataFrame();
  auto result = df.Take<float>("test_model");
  ASSERT_EQ(result->size(), 2);
  // Just verify that we get reasonable output values (not -1, which is the default for runVar=false)
  EXPECT_NE(result->at(0), -1.0f);
  EXPECT_NE(result->at(1), -1.0f);
}

TEST_F(OnnxManagerTest, DefaultSystematicBatchPreservesExplicitVariation) {
  dataManager->DefineNominal("feature1", [] { return 1.f; });
  dataManager->DefineNominal("feature1_shift", [] { return 4.f; });
  dataManager->DefineNominal("feature2", [] { return 2.f; });
  dataManager->DefineNominal("feature3", [] { return 3.f; });
  dataManager->DefineNominal("run_number", [] { return true; });
  systematicManager->registerVariationColumn("feature1", "feature_shift", "feature1_shift");

  systematicManager->registerSystematic("weight", {"eventWeight"});
  onnxManager->applyModel("test_model");
  auto node = dataManager->getDataFrame();
  EXPECT_TRUE(node.HasColumn(makeBundleColumnName("test_model", "result")));
  EXPECT_FALSE(node.HasColumn("SystematicCounter"));
  EXPECT_FALSE(node.HasColumn("test_model_weightUp"));
  EXPECT_EQ(systematicManager->getSystematics().count("feature_shift"), 0u);
  const auto shiftedColumn =
      systematicManager->getVariationColumnName("test_model", "feature_shift");
  ASSERT_NE(shiftedColumn, "test_model");
  auto nominal = node.Take<float>("test_model");
  auto shifted = node.Take<float>(shiftedColumn);
  EXPECT_NEAR(shifted->at(0) - nominal->at(0), .7f, 1.e-6f);
}

TEST_F(OnnxManagerTest, ExplicitOffKeepsIndependentInferenceForDynamicModel) {
  dataManager->DefineNominal("feature4", [] { return 1.f; });
  dataManager->DefineNominal("feature4_shift", [] { return 4.f; });
  dataManager->DefineNominal("feature5", [] { return 2.f; });
  dataManager->DefineNominal("feature6", [] { return 3.f; });
  dataManager->DefineNominal("run_number2", [] { return true; });
  systematicManager->registerVariationColumn("feature4", "feature_shift", "feature4_shift");

  onnxManager->applyModel("test_model2");
  auto node = dataManager->getDataFrame();
  EXPECT_FALSE(node.HasColumn(makeBundleColumnName("test_model2", "result")));
  auto nominal = node.Take<float>("test_model2");
  auto shifted = node.Take<float>("test_model2_feature_shift");
  EXPECT_NE(shifted->at(0), nominal->at(0));
}

TEST_F(OnnxManagerTest, FixedBatchOfOneKeepsShiftedOrdinaryInference) {
  dataManager->DefineNominal("feature1", [] { return 1.f; });
  dataManager->DefineNominal("feature1_shift", [] { return 4.f; });
  dataManager->DefineNominal("feature2", [] { return 2.f; });
  dataManager->DefineNominal("feature3", [] { return 3.f; });
  dataManager->DefineNominal("run_number", [] { return true; });
  systematicManager->registerVariationColumn("feature1", "feature_shift", "feature1_shift");

  onnxManager->applyModel("test_model_padded");
  auto node = dataManager->getDataFrame();
  EXPECT_FALSE(node.HasColumn(makeBundleColumnName("test_model_padded", "result")));
  auto nominal = node.Take<float>("test_model_padded");
  auto shifted = node.Take<float>("test_model_padded_feature_shift");
  EXPECT_FLOAT_EQ(nominal->at(0), 6.f);
  EXPECT_FLOAT_EQ(shifted->at(0), 9.f);
}

TEST_F(OnnxManagerTest, DynamicBatchPadsEachVectorVariationIndependently) {
  using ROOT::VecOps::RVec;
  dataManager->DefineNominal("features", [] { return RVec<float>{1.f, 2.f}; });
  dataManager->DefineNominal("features_up", [] { return RVec<float>{1.f, 2.f, 3.f}; });
  dataManager->DefineNominal("features_down", [] { return RVec<float>{1.f, 2.f, 0.f}; });
  dataManager->DefineNominal("run_number", [] { return true; });
  systematicManager->registerVariationColumns("features", "JES", "features_up", "features_down");

  onnxManager->setModelFeatures("test_model", {"features"});
  onnxManager->applyModel("test_model");
  auto node = dataManager->getDataFrame();
  ASSERT_TRUE(node.HasColumn(makeBundleColumnName("test_model", "result")));
  auto nominal = node.Take<float>("test_model");
  auto up = node.Take<float>("test_model_JESUp");
  auto down = node.Take<float>("test_model_JESDown");
  EXPECT_NEAR(up->at(0) - nominal->at(0), .7f, 1.e-6f);
  EXPECT_FLOAT_EQ(down->at(0), nominal->at(0));
}

/**
 * @brief Test that model returns -1 when runVar is false
 */
TEST_F(OnnxManagerTest, ApplyModel_RunVarFalse) {
  dataManager->Define("feature1", [](ULong64_t i) -> float { return 1.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature2", [](ULong64_t i) -> float { return 2.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature3", [](ULong64_t i) -> float { return 3.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("run_number", [](ULong64_t i) -> bool { return false; }, {"rdfentry_"}, *systematicManager);
  onnxManager->applyModel("test_model");
  auto df = dataManager->getDataFrame();
  auto result = df.Take<float>("test_model");
  ASSERT_EQ(result->size(), 2);
  // Both should be -1 since runVar is false
  EXPECT_EQ(result->at(0), -1.0f);
  EXPECT_EQ(result->at(1), -1.0f);
}

// Const correctness
TEST_F(OnnxManagerTest, ConstCorrectness) {
  const OnnxManager* constManager = onnxManager.get();
  EXPECT_NO_THROW({
    auto model = constManager->getModel("test_model");
    const auto &features = constManager->getModelFeatures("test_model");
    const auto &runVar = constManager->getRunVar("test_model");
    const auto &names = constManager->getAllModelNames();
    const auto &obj = constManager->getObject("test_model");
    const auto &objFeatures = constManager->getFeatures("test_model");
    EXPECT_TRUE(model != nullptr);
    EXPECT_EQ(features.size(), 3);
    EXPECT_EQ(runVar, "run_number");
    EXPECT_EQ(names.size(), 5);
    EXPECT_TRUE(std::find(names.begin(), names.end(), "test_model") != names.end());
    EXPECT_TRUE(std::find(names.begin(), names.end(), "test_model2") != names.end());
    EXPECT_TRUE(std::find(names.begin(), names.end(), "test_model_multi") != names.end());
    EXPECT_TRUE(std::find(names.begin(), names.end(), "test_model_padded") != names.end());
    EXPECT_TRUE(std::find(names.begin(), names.end(), "test_model_fixed_batch") != names.end());
    EXPECT_TRUE(obj != nullptr);
    EXPECT_EQ(objFeatures.size(), 3);
  });
}

// Test multiple models
TEST_F(OnnxManagerTest, MultipleModels) {
  // Check both models are present
  const auto &names = onnxManager->getAllModelNames();
  EXPECT_TRUE(std::find(names.begin(), names.end(), "test_model") != names.end());
  EXPECT_TRUE(std::find(names.begin(), names.end(), "test_model2") != names.end());

  // Retrieve and check features for both
  EXPECT_NO_THROW({
    const auto &features1 = onnxManager->getModelFeatures("test_model");
    EXPECT_EQ(features1.size(), 3);
    const auto &features2 = onnxManager->getModelFeatures("test_model2");
    EXPECT_EQ(features2.size(), 3);
  });

  // Apply both models to a DataManager
  dataManager->Define("feature1", [](ULong64_t i) -> float { return i == 0 ? 1.0f : 2.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature2", [](ULong64_t i) -> float { return 2.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature3", [](ULong64_t i) -> float { return 3.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("run_number", [](ULong64_t i) -> bool { return true; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature4", [](ULong64_t i) -> float { return i == 0 ? 1.0f : 2.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature5", [](ULong64_t i) -> float { return 5.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature6", [](ULong64_t i) -> float { return 6.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("run_number2", [](ULong64_t i) -> bool { return true; }, {"rdfentry_"}, *systematicManager);
  onnxManager->applyModel("test_model");
  onnxManager->applyModel("test_model2");
  auto df = dataManager->getDataFrame();
  auto result1 = df.Take<float>("test_model");
  auto result2 = df.Take<float>("test_model2");
  ASSERT_EQ(result1->size(), 2);
  ASSERT_EQ(result2->size(), 2);
  // Verify both models produce non-default values
  EXPECT_NE(result1->at(0), -1.0f);
  EXPECT_NE(result2->at(0), -1.0f);
}

// Thread safety test using ROOT's implicit multithreading
TEST_F(OnnxManagerTest, ThreadSafetyWithROOTImplicitMT) {
  ROOT::EnableImplicitMT();
  ASSERT_TRUE(ROOT::IsImplicitMTEnabled());
  int nThreads = ROOT::GetThreadPoolSize();
  EXPECT_GT(nThreads, 1) << "ROOT ImplicitMT is enabled but only one thread is available.";
  
  // Create a new DataManager for this test
  auto testDataManager = std::make_unique<DataManager>(100);
  setContextFor(*testDataManager);
  
  testDataManager->Define("feature1", [](ULong64_t i) -> float { return i % 2 == 0 ? 1.0f : 2.0f; }, {"rdfentry_"}, *systematicManager);
  testDataManager->Define("feature2", [](ULong64_t i) -> float { return 2.0f; }, {"rdfentry_"}, *systematicManager);
  testDataManager->Define("feature3", [](ULong64_t i) -> float { return 3.0f; }, {"rdfentry_"}, *systematicManager);
  testDataManager->Define("run_number", [](ULong64_t i) -> bool { return true; }, {"rdfentry_"}, *systematicManager);
  onnxManager->applyModel("test_model");
  auto df = testDataManager->getDataFrame();
  auto result = df.Take<float>("test_model");
  ASSERT_EQ(result->size(), 100);
  // Check that all results are not the default -1 value
  for (const auto &val : *result) {
    EXPECT_NE(val, -1.0f);
  }
}

// Test multi-output model support
TEST_F(OnnxManagerTest, MultiOutputModel) {
  // Check that multi-output model is loaded
  const auto &names = onnxManager->getAllModelNames();
  EXPECT_TRUE(std::find(names.begin(), names.end(), "test_model_multi") != names.end());

  // Check that model has multiple outputs
  const auto &outputNames = onnxManager->getModelOutputNames("test_model_multi");
  EXPECT_EQ(outputNames.size(), 2);

  // Apply the model
  dataManager->Define("feature1", [](ULong64_t i) -> float { return 1.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature2", [](ULong64_t i) -> float { return 2.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature3", [](ULong64_t i) -> float { return 3.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("run_number", [](ULong64_t i) -> bool { return true; }, {"rdfentry_"}, *systematicManager);
  onnxManager->applyModel("test_model_multi");

  // Check that output columns are created
  auto df = dataManager->getDataFrame();
  auto output0 = df.Take<float>("test_model_multi_output0");
  auto output1 = df.Take<float>("test_model_multi_output1");
  
  ASSERT_EQ(output0->size(), 2);
  ASSERT_EQ(output1->size(), 2);
  
  // Verify outputs are not the default -1 value
  EXPECT_NE(output0->at(0), -1.0f);
  EXPECT_NE(output1->at(0), -1.0f);
}

// Test multi-output model with runVar=false
TEST_F(OnnxManagerTest, MultiOutputModel_RunVarFalse) {
  dataManager->Define("feature1", [](ULong64_t i) -> float { return 1.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature2", [](ULong64_t i) -> float { return 2.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature3", [](ULong64_t i) -> float { return 3.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("run_number", [](ULong64_t i) -> bool { return false; }, {"rdfentry_"}, *systematicManager);
  onnxManager->applyModel("test_model_multi");

  auto df = dataManager->getDataFrame();
  auto output0 = df.Take<float>("test_model_multi_output0");
  auto output1 = df.Take<float>("test_model_multi_output1");
  
  ASSERT_EQ(output0->size(), 2);
  ASSERT_EQ(output1->size(), 2);
  
  // Both outputs should be -1 since runVar is false
  EXPECT_EQ(output0->at(0), -1.0f);
  EXPECT_EQ(output1->at(0), -1.0f);
}

// Test getting input and output names
TEST_F(OnnxManagerTest, GetInputOutputNames) {
  const auto &inputNames = onnxManager->getModelInputNames("test_model_multi");
  const auto &outputNames = onnxManager->getModelOutputNames("test_model_multi");
  
  EXPECT_EQ(inputNames.size(), 1);
  EXPECT_EQ(outputNames.size(), 2);
  EXPECT_EQ(outputNames[0], "output_sum");
  EXPECT_EQ(outputNames[1], "output_product");
}

TEST_F(OnnxManagerTest, GetOutputShapesAndElementCounts) {
  const auto &outputShapes = onnxManager->getModelOutputShapes("test_model_multi");
  const auto &outputElementCounts = onnxManager->getModelOutputElementCounts("test_model_multi");

  ASSERT_EQ(outputShapes.size(), 2);
  ASSERT_EQ(outputElementCounts.size(), 2);

  EXPECT_FALSE(outputShapes[0].empty());
  EXPECT_FALSE(outputShapes[1].empty());
  EXPECT_EQ(outputElementCounts[0], 1);
  EXPECT_EQ(outputElementCounts[1], 1);
}

TEST_F(OnnxManagerTest, GetOutputShapesAndElementCounts_Invalid) {
  EXPECT_THROW(onnxManager->getModelOutputShapes("nonexistent_model"), std::runtime_error);
  EXPECT_THROW(onnxManager->getModelOutputElementCounts("nonexistent_model"), std::runtime_error);
}

/**
 * @brief Test that paddingSize is stored and retrieved correctly
 */
TEST_F(OnnxManagerTest, GetPaddingSize_WithPadding) {
  EXPECT_EQ(onnxManager->getPaddingSize("test_model_padded"), 5);
}

TEST_F(OnnxManagerTest, GetPaddingSize_NoPadding) {
  EXPECT_EQ(onnxManager->getPaddingSize("test_model"), 0);
}

/**
 * @brief Test that a padded model produces valid output when fewer features
 *        are provided than the configured paddingSize.
 */
TEST_F(OnnxManagerTest, ApplyModel_WithPadding) {
  // Provide only 3 features; model expects 5 - the remaining 2 are zero-padded
  dataManager->Define("feature1", [](ULong64_t i) -> float { return 1.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature2", [](ULong64_t i) -> float { return 2.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature3", [](ULong64_t i) -> float { return 3.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("run_number", [](ULong64_t i) -> bool { return true; }, {"rdfentry_"}, *systematicManager);
  onnxManager->applyModel("test_model_padded");
  auto df = dataManager->getDataFrame();
  auto result = df.Take<float>("test_model_padded");
  ASSERT_EQ(result->size(), 2);
  // The padded model sums all 5 inputs: 1+2+3+0+0 = 6
  EXPECT_FLOAT_EQ(result->at(0), 6.0f);
  EXPECT_FLOAT_EQ(result->at(1), 6.0f);
}

TEST_F(OnnxManagerTest, ApplyModel_FixedBatchSystematicBundlePadsAndMasks) {
  systematicManager->registerSystematic("JES", {"feature1", "feature2", "feature3", "sel"});

  dataManager->Define("feature1", [](ULong64_t) -> float { return 1.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature2", [](ULong64_t) -> float { return 2.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature3", [](ULong64_t) -> float { return 3.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature1_JESUp", [](ULong64_t) -> float { return 10.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature2_JESUp", [](ULong64_t) -> float { return 20.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature3_JESUp", [](ULong64_t) -> float { return 30.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature1_JESDown", [](ULong64_t) -> float { return -1.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature2_JESDown", [](ULong64_t) -> float { return -2.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature3_JESDown", [](ULong64_t) -> float { return -3.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("run_number", [](ULong64_t) -> bool { return true; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("sel", [](ULong64_t) -> bool { return true; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("sel_JESUp", [](ULong64_t) -> bool { return false; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("sel_JESDown", [](ULong64_t) -> bool { return true; }, {"rdfentry_"}, *systematicManager);

  onnxManager->applyModel("test_model_fixed_batch");

  auto df = dataManager->getDataFrame();
  auto nominal = df.Take<float>("test_model_fixed_batch");
  auto up = df.Take<float>("test_model_fixed_batch_JESUp");
  auto down = df.Take<float>("test_model_fixed_batch_JESDown");

  ASSERT_EQ(nominal->size(), 2);
  ASSERT_EQ(up->size(), 2);
  ASSERT_EQ(down->size(), 2);

  EXPECT_FLOAT_EQ(nominal->at(0), 6.0f);
  EXPECT_FLOAT_EQ(nominal->at(1), 6.0f);
  EXPECT_FLOAT_EQ(up->at(0), -1.0f);
  EXPECT_FLOAT_EQ(up->at(1), -1.0f);
  EXPECT_FLOAT_EQ(down->at(0), -6.0f);
  EXPECT_FLOAT_EQ(down->at(1), -6.0f);
}

TEST_F(OnnxManagerTest, ApplyModel_FixedBatchSystematicBundleSupportsSingleVectorInput) {
  systematicManager->registerSystematic("JES", {"packed_features", "sel"});

  dataManager->Define(
      "packed_features",
      [](ULong64_t) -> ROOT::VecOps::RVec<float> { return {1.0f, 2.0f, 3.0f}; },
      {"rdfentry_"}, *systematicManager);
  dataManager->Define(
      "packed_features_JESUp",
      [](ULong64_t) -> ROOT::VecOps::RVec<float> { return {10.0f, 20.0f, 30.0f}; },
      {"rdfentry_"}, *systematicManager);
  dataManager->Define(
      "packed_features_JESDown",
      [](ULong64_t) -> ROOT::VecOps::RVec<float> { return {-1.0f, -2.0f, -3.0f}; },
      {"rdfentry_"}, *systematicManager);
  dataManager->Define("run_number", [](ULong64_t) -> bool { return true; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("sel", [](ULong64_t) -> bool { return true; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("sel_JESUp", [](ULong64_t) -> bool { return true; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("sel_JESDown", [](ULong64_t) -> bool { return true; }, {"rdfentry_"}, *systematicManager);

  onnxManager->setModelFeatures("test_model_fixed_batch", {"packed_features"});
  onnxManager->applyModel("test_model_fixed_batch");

  auto df = dataManager->getDataFrame();
  auto nominal = df.Take<float>("test_model_fixed_batch");
  auto up = df.Take<float>("test_model_fixed_batch_JESUp");
  auto down = df.Take<float>("test_model_fixed_batch_JESDown");

  ASSERT_EQ(nominal->size(), 2);
  ASSERT_EQ(up->size(), 2);
  ASSERT_EQ(down->size(), 2);

  EXPECT_FLOAT_EQ(nominal->at(0), 6.0f);
  EXPECT_FLOAT_EQ(nominal->at(1), 6.0f);
  EXPECT_FLOAT_EQ(up->at(0), 60.0f);
  EXPECT_FLOAT_EQ(up->at(1), 60.0f);
  EXPECT_FLOAT_EQ(down->at(0), -6.0f);
  EXPECT_FLOAT_EQ(down->at(1), -6.0f);
}

/**
 * @brief Test that useCuda defaults to false for models without the useCuda config key
 */
TEST_F(OnnxManagerTest, GetUseCuda_DefaultFalse) {
  EXPECT_FALSE(onnxManager->getUseCuda("test_model"));
  EXPECT_FALSE(onnxManager->getUseCuda("test_model2"));
  EXPECT_FALSE(onnxManager->getUseCuda("test_model_multi"));
  EXPECT_FALSE(onnxManager->getUseCuda("test_model_padded"));
  EXPECT_FALSE(onnxManager->getUseCuda("test_model_fixed_batch"));
}

/**
 * @brief Test that getUseCuda returns false for an unknown model name
 */
TEST_F(OnnxManagerTest, GetUseCuda_UnknownModel) {
  EXPECT_FALSE(onnxManager->getUseCuda("nonexistent_model"));
}

/**
 * @brief Test that a padded model returns -1 when runVar is false
 */
TEST_F(OnnxManagerTest, ApplyModel_WithPadding_RunVarFalse) {
  dataManager->Define("feature1", [](ULong64_t i) -> float { return 1.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature2", [](ULong64_t i) -> float { return 2.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("feature3", [](ULong64_t i) -> float { return 3.0f; }, {"rdfentry_"}, *systematicManager);
  dataManager->Define("run_number", [](ULong64_t i) -> bool { return false; }, {"rdfentry_"}, *systematicManager);
  onnxManager->applyModel("test_model_padded");
  auto df = dataManager->getDataFrame();
  auto result = df.Take<float>("test_model_padded");
  ASSERT_EQ(result->size(), 2);
  EXPECT_EQ(result->at(0), -1.0f);
  EXPECT_EQ(result->at(1), -1.0f);
}

int main(int argc, char **argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

// ---------------------------------------------------------------------------
// Lifecycle hook tests
// ---------------------------------------------------------------------------

TEST_F(OnnxManagerTest, InitializeIsCallable) {
  EXPECT_NO_THROW(onnxManager->initialize());
}

TEST_F(OnnxManagerTest, ReportMetadataIsCallable) {
  EXPECT_NO_THROW(onnxManager->reportMetadata());
}

TEST_F(OnnxManagerTest, ExecuteAndFinalizeAreNoOps) {
  EXPECT_NO_THROW(onnxManager->execute());
  EXPECT_NO_THROW(onnxManager->finalize());
}

TEST_F(OnnxManagerTest, GetDependenciesReturnsEmpty) {
  EXPECT_TRUE(onnxManager->getDependencies().empty());
}
