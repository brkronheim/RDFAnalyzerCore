// Compare SDK builds using the existing testOnnxManager dynamic-batch model.
#include <ConfigurationManager.h>
#include <DataManager.h>
#include <DefaultLogger.h>
#include <NullOutputSink.h>
#include <OnnxManager.h>
#include <SystematicManager.h>
#include <api/ManagerContext.h>
#include <chrono>
#include <atomic>
#include <iomanip>
#include <iostream>
#include <string_view>
#include <sys/resource.h>
#include <vector>

namespace {
std::atomic<bool> track{false};
std::atomic<std::size_t> allocations{0};
std::atomic<std::size_t> allocatedBytes{0};

double cpuSeconds() {
  rusage usage{};
  getrusage(RUSAGE_SELF, &usage);
  return usage.ru_utime.tv_sec + usage.ru_stime.tv_sec +
      (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1e6;
}
}

// Link with -Wl,--wrap=_Znwm on Linux. Count references to scalar
// C++ operator new from the linked objects and delegate to the SDK allocator.
// Allocations internal to a shared runtime are outside this boundary.
extern "C" void *__real__Znwm(std::size_t size);
extern "C" void *__wrap__Znwm(std::size_t size) {
  auto *memory = __real__Znwm(size);
  if (track) {
    ++allocations;
    allocatedBytes += size;
  }
  return memory;
}

int main(int argc, char **argv) {
  if (argc != 6) {
    std::cerr << "usage: onnx-systematic-replay CONFIG EVENTS SHAPE_STATES WEIGHT_STATES TRACK_NEW\n";
    return 2;
  }
  ConfigurationManager config(argv[1]);
  const auto events = std::stoull(argv[2]);
  const auto shapes = std::stoul(argv[3]);
  const auto weights = std::stoul(argv[4]);
  DataManager data(events);
  SystematicManager systematics;
  DefaultLogger logger;
  NullOutputSink sink;
  OnnxManager onnx(config);
  ManagerContext context{config, data, systematics, logger, sink, sink};
  onnx.setContext(context);
  data.DefineNominal("feature1", [](ULong64_t i) { return static_cast<float>(i % 64); }, {"rdfentry_"});
  data.DefineNominal("feature2", [](ULong64_t i) { return static_cast<float>(i % 13); }, {"rdfentry_"});
  data.DefineNominal("feature3", [] { return 3.f; });
  data.DefineNominal("run_number", [](ULong64_t i) { return i % 5 != 0; }, {"rdfentry_"});
  data.DefineNominal("eventWeight", [] { return -1.f; });
  for (std::size_t i = 0; i < weights; ++i)
    systematics.registerSystematic("rate" + std::to_string(i), {"eventWeight"});
  for (std::size_t i = 0; i < shapes; ++i) {
    const auto name = "feature1_shift" + std::to_string(i);
    data.DefineNominal(name, [i](float nominal, ULong64_t entry) {
      return nominal + (entry % 3 ? static_cast<float>(i % 8) : 0.f);
    }, {"feature1", "rdfentry_"});
    systematics.registerVariationColumn("feature1", "shift" + std::to_string(i), name);
  }
  onnx.applyModel("test_model");
  auto frame = data.getDataFrame();
  std::vector<ROOT::RDF::RResultPtr<float>> scores;
  for (const auto &label : systematics.getVariationLabels()) {
    const auto output = systematics.getVariationColumnName("test_model", label);
    if (label.rfind("rate", 0) == 0) {
      if (output != "test_model") return 3;
    } else {
      scores.emplace_back(frame.Sum<float>(output));
    }
  }
  if (scores.size() != shapes + 1) return 4;
  const auto start = std::chrono::steady_clock::now();
  const auto cpuStarted = cpuSeconds();
  track = std::string_view(argv[5]) == "1";
  scores.front().GetValue();
  track = false;
  const auto cpu = cpuSeconds() - cpuStarted;
  const auto wall = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
  std::cout << std::setprecision(10) << "{\"wall_s\":" << wall << ",\"cpu_s\":" << cpu
            << ",\"cpp_new_calls\":" << allocations << ",\"cpp_new_bytes\":" << allocatedBytes
            << ",\"event_loops\":" << frame.GetNRuns() << ",\"score_sums\":[";
  for (std::size_t i = 0; i < scores.size(); ++i)
    std::cout << (i ? "," : "") << scores[i].GetValue();
  std::cout << "]}\n";
  return frame.GetNRuns() == 1 ? 0 : 5;
}
