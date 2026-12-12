#pragma once

#include <string>

namespace rdf_benchmark {
class FrameworkJob;

FrameworkJob *openFramework(const std::string &config, bool complex);
void prepareFramework(FrameworkJob *job, unsigned variations, const std::string &family);
void defineFrameworkCandidate(FrameworkJob *job, const std::string &symbol);
void runFramework(FrameworkJob *job, double ready, double load, double compile,
                  double setup, unsigned warmRuns);
void closeFramework(FrameworkJob *job);
}
