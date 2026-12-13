"""Compare frontends with the same native RDF inputs, reductions and shifts."""
import time
process_start = time.perf_counter()

import argparse
import numpy as np
from math import cos, cosh, hypot, sin, sinh, sqrt
from pathlib import Path


def sum_pt(pt):
    value = 0.
    for p in pt:
        value += p
    return value


def ranked_pair(pt, eta, phi, mass):
    vectors = np.empty((len(pt), 6))
    size = 0
    for i in range(len(pt)):
        p, a = np.float64(pt[i]), np.float64(eta[i])
        f, m = np.float64(phi[i]), np.float64(mass[i])
        if p <= 30. or abs(a) >= 2.4:
            continue
        vectors[size, 0] = p * cos(f)
        vectors[size, 1] = p * sin(f)
        vectors[size, 2] = p * sinh(a)
        vectors[size, 3] = sqrt(m * m + (p * cosh(a)) ** 2)
        vectors[size, 4] = a
        vectors[size, 5] = i
        size += 1
    result = np.full(6 + size, -1.)
    result[6:] = vectors[:size, 5]
    result[3] = size
    best = np.inf
    for i in range(size):
        for j in range(i + 1, size):
            x = vectors[i, 0] + vectors[j, 0]
            y = vectors[i, 1] + vectors[j, 1]
            z = vectors[i, 2] + vectors[j, 2]
            e = vectors[i, 3] + vectors[j, 3]
            m = sqrt(max(0., e * e - x * x - y * y - z * z))
            score = abs(m - 125.)
            if score >= best:
                continue
            best = score
            result[0] = m
            result[1] = hypot(x, y)
            result[2] = abs(vectors[i, 4] - vectors[j, 4])
            result[4] = vectors[i, 5]
            result[5] = vectors[j, 5]
    return result


def compile_kernel(ROOT, mode, complex):
    function = ""
    if mode in ("jit", "jit-o3"):
        if mode == "jit-o3":
            if not ROOT.gInterpreter.Declare("#pragma cling optimize(3)"):
                raise RuntimeError("Cling optimization pragma failed")
        # The same implementation as the standalone binary, compiled in Cling.
        header = Path(__file__).with_name("Workload.h").resolve()
        ROOT.gInterpreter.Declare(f'#define rdf_benchmark rdf_benchmark_jit\n#include "{header}"\n#undef rdf_benchmark')
        function = "rdf_benchmark_jit::candidate" if complex else "rdf_benchmark_jit::sumPt"
    if mode == "jit-native":
        function = "benchmarkCompiledCandidate" if complex else "benchmarkCompiledSum"
    if mode == "numba":
        if complex:
            ROOT.Numba.Declare(["RVec<float>"] * 4, "RVec<double>")(ranked_pair)
            function = "Numba::ranked_pair"
        else:
            ROOT.Numba.Declare(["RVec<float>"], "double")(sum_pt)
            function = "Numba::sum_pt"
    return function


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input")
    parser.add_argument("library")
    parser.add_argument("mode", choices=("native", "jit", "jit-o3", "jit-native", "numba"))
    parser.add_argument("workload", choices=("simple", "complex"))
    parser.add_argument("threads", type=int)
    parser.add_argument("warm_runs", type=int)
    parser.add_argument("probe", choices=("normal", "flush"))
    parser.add_argument("validation")
    args = parser.parse_args()
    import ROOT


    complex = args.workload == "complex"
    if args.threads > 1:
        ROOT.EnableImplicitMT(args.threads)
    frontend = time.perf_counter()
    wrapper = """
        ROOT::RDF::RNode benchmarkInput(ROOT::RDF::RNode, int);
        ROOT::RDF::RNode benchmarkNative(ROOT::RDF::RNode, bool);
        double benchmarkCompiledSum(const ROOT::RVecF &);
        ROOT::RVecD benchmarkCompiledCandidate(const ROOT::RVecF &, const ROOT::RVecF &,
                                               const ROOT::RVecF &, const ROOT::RVecF &);
        void benchmarkFinish(ROOT::RDF::RNode, const std::vector<ROOT::RDF::RNode> &,
            bool, double, double, double, double, unsigned, bool, const std::string &);
    """
    if ROOT.gSystem.Load(str(Path(args.library).resolve())) < 0:
        raise RuntimeError("Cannot load " + args.library)
    ROOT.gInterpreter.Declare('#include <ROOT/RDataFrame.hxx>\n' + wrapper)
    compile_start = time.perf_counter()
    function = compile_kernel(ROOT, args.mode, complex)
    graph = time.perf_counter()
    events = ROOT.RDataFrame("Events", args.input)
    nodes = ROOT.std.vector("ROOT::RDF::RNode")()
    for label in ([0, 1, -1, 2, -2] if complex else [0]):
        node = ROOT.benchmarkInput(ROOT.RDF.AsRNode(events), label)
        if args.mode == "native":
            node = ROOT.benchmarkNative(node, complex)
        else:
            inputs = "Jet_pt, Jet_eta, Jet_phi, Jet_mass" if complex else "Jet_pt"
            node = node.Define("summary", function + "(" + inputs + ")")
        nodes.push_back(ROOT.RDF.AsRNode(node))
    ROOT.benchmarkFinish(ROOT.RDF.AsRNode(events), nodes, complex,
                         frontend - process_start, compile_start - frontend, graph - compile_start,
                         time.perf_counter() - graph, args.warm_runs, args.probe == "flush",
                         args.validation)


if __name__ == "__main__":
    main()
