#include "FrameworkAPI.h"

#include <chrono>
#include <memory>

int main(int argc, char **argv) {
  if (argc != 6) return 2;
  const auto start = std::chrono::steady_clock::now();
  std::unique_ptr<rdf_benchmark::FrameworkJob, decltype(&rdf_benchmark::closeFramework)>
      job(rdf_benchmark::openFramework(argv[1], std::string(argv[2]) == "complex"),
          rdf_benchmark::closeFramework);
  rdf_benchmark::prepareFramework(job.get(), std::stoul(argv[3]), argv[4]);
  rdf_benchmark::defineFrameworkCandidate(job.get(), "");
  const auto graph = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
  rdf_benchmark::runFramework(job.get(), 0., 0., 0., graph, std::stoul(argv[5]));
}
