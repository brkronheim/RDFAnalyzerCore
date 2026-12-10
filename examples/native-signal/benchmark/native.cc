// Build these wrappers into a shared library for Python orchestration.
#include "Workload.h"

ROOT::RDF::RNode benchmarkInput(ROOT::RDF::RNode node, int variation) {
  return rdf_benchmark::input(node, variation);
}

ROOT::RDF::RNode benchmarkNative(ROOT::RDF::RNode node, bool complex) {
  return rdf_benchmark::bookNative(node, complex);
}

void benchmarkChecks(ROOT::RDF::RNode node, bool complex, rdf_benchmark::Sums &checks) {
  rdf_benchmark::bookChecks(node, complex, checks);
}
