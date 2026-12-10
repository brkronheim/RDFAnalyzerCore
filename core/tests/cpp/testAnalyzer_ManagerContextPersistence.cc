#include <gtest/gtest.h>

#include <analyzer.h>
#include <test_util.h>

#include <TFile.h>
#include <TH1D.h>
#include <TObjString.h>
#include <ProvenanceService.h>
#include <yaml-cpp/yaml.h>

#include <cstdio>
#include <fstream>
#include <string>

namespace {
static std::string writeConfig(const std::string& path,
                               const std::string& metaFile,
                               const std::string& skimFile) {
  std::ofstream out(path);
  out << "enableCounters: true\n";
  out << "enableSkim: true\n";
  out << "metaFile: " << metaFile << "\n";
  out << "sample: TestSample\n";
  out << "fileList: test_data_minimal/dummy.root\n";
  out << "saveTree: Events\n";
  out << "saveFile: " << skimFile << "\n";
  out.close();
  return path;
}
}

TEST(AnalyzerManagerContextPersistence, CounterServiceCtxOutlivesCaller) {
  ChangeToTestSourceDir();

  const std::string cfgPath = testWorkspacePath().string() + "/test_analyzer_managercontext_config.yaml";
  const std::string metaPath = testWorkspacePath().string() + "/test_analyzer_managercontext_meta.root";
  const std::string skimPath = testWorkspacePath().string() + "/test_analyzer_managercontext_skim.root";

  std::remove(cfgPath.c_str());
  std::remove(metaPath.c_str());
  std::remove(skimPath.c_str());

  writeConfig(cfgPath, metaPath, skimPath);

  Analyzer analyzer(cfgPath);

  // Add a pre-filter to trigger onPreFilter() behavior
  analyzer.Define("keep_event", [](Int_t dummy) { return dummy == 1; }, {"dummy"});
  analyzer.Filter("keep_event", [](bool keepEvent) { return keepEvent; }, {"keep_event"});

  // If Analyzer had passed a temporary ManagerContext to services, this would crash
  EXPECT_NO_THROW(analyzer.run());

  TFile skimFile(skimPath.c_str(), "READ");
  ASSERT_FALSE(skimFile.IsZombie());
  ASSERT_NE(skimFile.Get("Events"), nullptr);
  skimFile.Close();

  std::remove(cfgPath.c_str());
  std::remove(metaPath.c_str());
  std::remove(skimPath.c_str());
}

TEST(AnalyzerManagerContextPersistence, CompletedPlanIdentifiesThePersistedLeaf) {
    ChangeToTestSourceDir();
    const auto cfgPath = (testWorkspacePath() / "plan_leaf.yaml").string();
    const auto metaPath = (testWorkspacePath() / "plan_leaf.root").string();
    const auto sidecar = cfgPath + ".plan.json";
    for (bool persist : {true, false}) {
        std::ofstream config(cfgPath);
        config << "fileList: test_data_minimal/dummy.root\nenableSkim: false\n"
               << "observationalPlan: full\nobservationalPlanFile: " << sidecar << '\n'
               << "metadataJobId: partition7\nmetadataAttemptId: retry1\n"
               << "metadataExecutionId: execution\nrunBundleId: bundle\n";
        if (persist) config << "metaFile: " << metaPath << '\n';
        config.close();
        Analyzer analyzer(cfgPath);
        analyzer.DefineNominal("my_weight", []() { return 1.; });
        analyzer.run();
        std::ifstream input(sidecar);
        const std::string bytes{std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
        const auto plan = YAML::Load(bytes);
        ASSERT_EQ(plan["status"].as<std::string>(), "completed");
        const auto join = plan["provenance"];
        ASSERT_TRUE(join.IsMap());
        if (!persist) {
            EXPECT_EQ(join.size(), 0u);
            continue;
        }
        TFile file(metaPath.c_str(), "READ");
        auto *stored = file.Get<TObjString>("__rdf_job_metadata_v1");
        ASSERT_NE(stored, nullptr);
        const auto provenance = YAML::Load(stored->GetString().Data())["provenance"];
        for (auto key : {"job.logical_id", "job.attempt_id", "run.execution_id", "run.bundle_id",
                         "service.counter.sample", "config.hash", "filelist.hash", "observation.records_md5"}) {
            EXPECT_EQ(join[key].as<std::string>(), provenance[key].as<std::string>());
        }
        const std::string marker = ",\"records\":[";
        auto start = bytes.rfind(marker);
        ASSERT_NE(start, std::string::npos);
        start += marker.size();
        const auto end = bytes.rfind("]}");
        ASSERT_GT(end, start);
        EXPECT_EQ(join["observation.records_md5"].as<std::string>(),
                  ProvenanceService::hashString(bytes.substr(start, end - start)));
    }
    std::filesystem::remove(sidecar);
}
