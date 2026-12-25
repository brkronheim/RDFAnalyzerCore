#include <ConfigurationManager.h>
#include <DataManager.h>
#include <DefaultLogger.h>
#include <NullOutputSink.h>
#include <OnnxManager.h>
#include <SystematicManager.h>
#include <api/ManagerContext.h>
#include <ROOT/RDataFrame.hxx>
#include <atomic>
#include <chrono>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <string>
#include <sys/resource.h>
#include <vector>

namespace {
using Clock = std::chrono::steady_clock;
std::atomic<bool> track{false};
std::atomic<std::size_t> calls{0}, bytes{0};

double cpu() {
  rusage usage{};
  getrusage(RUSAGE_SELF, &usage);
  return usage.ru_utime.tv_sec + usage.ru_stime.tv_sec +
      (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1.e6;
}

std::size_t pssKiB() {
  std::ifstream status("/proc/self/smaps_rollup");
  std::string field;
  while (status >> field) {
    if (field == "Pss:") {
      std::size_t kib = 0;
      status >> kib;
      return kib;
    }
    status.ignore(4096, '\n');
  }
  return 0;
}

void execute(const char *configPath, std::size_t entries, unsigned states, bool variedRows) {
  ConfigurationManager config(configPath);
  DataManager data(entries);
  SystematicManager systematics;
  DefaultLogger logger;
  NullOutputSink sink;
  OnnxManager onnx(config);
  ManagerContext context{config, data, systematics, logger, sink, sink};
  onnx.setContext(context);

  auto features = [](unsigned state, ULong64_t entry) {
    const auto objects = entry == 0 ? 256 : 1 + entry % 83;
    ROOT::VecOps::RVec<float> values(8 * objects);
    for (std::size_t i = 0; i < values.size(); ++i)
      values[i] = static_cast<float>((i * 17 + entry) % 127) / 128.0f + state / 256.0f;
    return values;
  };
  data.DefineNominal("particles", [features](ULong64_t entry) { return features(0, entry); }, {"rdfentry_"});
  data.DefineNominal("accept", [](ULong64_t entry) { return entry % 11 != 0; }, {"rdfentry_"});
  for (unsigned index = 1; index <= states; ++index) {
    const auto label = "kinematic" + std::to_string(index);
    const auto input = "particles_" + label;
    const auto pass = "accept_" + label;
    data.DefineNominal(input, [features, index, variedRows](ULong64_t entry) {
      return features(variedRows && entry % 5 != 0 ? index : 0, entry);
    }, {"rdfentry_"});
    data.DefineNominal(pass, [index](ULong64_t entry) { return (entry + index) % 11 != 0; }, {"rdfentry_"});
    systematics.registerVariationColumn("particles", label, input);
    systematics.registerVariationColumn("accept", label, pass);
  }
  const auto labels = systematics.getVariationLabels();
  std::vector<ROOT::RDF::RResultPtr<float>> scores;
  for (const auto &model : {"particle_a", "particle_b"}) {
    onnx.applyModel(model);
    auto node = data.getDataFrame();
    for (const auto &label : labels)
      scores.emplace_back(node.Sum<float>(systematics.getVariationColumnName(model, label)));
  }
  calls = bytes = 0;
  const auto started = Clock::now();
  const auto cpuStarted = cpu();
  const auto before = pssKiB();
  track = true;
  scores.front().GetValue();
  track = false;
  const auto usedCpu = cpu() - cpuStarted;
  const auto wall = std::chrono::duration<double>(Clock::now() - started).count();
  std::cout << std::setprecision(10) << "{\"cpu_s\":" << usedCpu << ",\"wall_s\":" << wall
            << ",\"states\":" << labels.size() << ",\"linked_new_calls\":" << calls
            << ",\"linked_new_bytes\":" << bytes << ",\"pss_before_kib\":" << before
            << ",\"pss_after_kib\":" << pssKiB() << ",\"event_loops\":" << data.getDataFrame().GetNRuns()
            << ",\"sums\":[";
  for (std::size_t i = 0; i < scores.size(); ++i)
    std::cout << (i ? "," : "") << scores[i].GetValue();
  std::cout << "]}\n";
}
} // namespace

extern "C" void *__real__Znwm(std::size_t size);
extern "C" void *__wrap__Znwm(std::size_t size) {
  auto *memory = __real__Znwm(size);
  if (track) {
    ++calls;
    bytes += size;
  }
  return memory;
}

int main(int argc, char **argv) {
  if (argc != 5) {
    std::cerr << "usage: onnx-particle-replay CONFIG ENTRIES KINEMATIC_STATES THREADS\n";
    return 2;
  }
  const auto threads = std::stoul(argv[4]);
  if (threads > 1) ROOT::EnableImplicitMT(threads);
  const auto entries = std::stoull(argv[2]);
  const auto states = std::stoul(argv[3]);
  execute(argv[1], entries, states, true);
  execute(argv[1], entries, states, false);
}
