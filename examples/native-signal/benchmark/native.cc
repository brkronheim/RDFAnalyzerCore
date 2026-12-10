// Thin wrappers let Python book the same compiled operations as the executable.
#include "Workload.h"

ROOT::RDF::RNode benchmarkInput(ROOT::RDF::RNode node, int variation) {
  return rdf_benchmark::input(node, variation);
}

ROOT::RDF::RNode benchmarkNative(ROOT::RDF::RNode node, bool complex) {
  return rdf_benchmark::bookNative(node, complex);
}

void benchmarkFinish(ROOT::RDF::RNode events, const rdf_benchmark::Nodes &nodes,
                     bool complex, double ready, double load, double compile, double graph,
                     unsigned warmRuns, bool flushJit, const std::string &validation) {
  rdf_benchmark::finish(events, nodes, complex, ready, load, compile, graph, warmRuns,
                        flushJit, validation);
}

// Keep the JIT expression adapter while moving only its kernel out of Cling.
double benchmarkCompiledSum(const rdf_benchmark::Floats &pt) {
  return rdf_benchmark::sumPt(pt);
}

ROOT::RVecD benchmarkCompiledCandidate(const rdf_benchmark::Floats &pt,
                                      const rdf_benchmark::Floats &eta,
                                      const rdf_benchmark::Floats &phi,
                                      const rdf_benchmark::Floats &mass) {
  return rdf_benchmark::candidate(pt, eta, phi, mass);
}
