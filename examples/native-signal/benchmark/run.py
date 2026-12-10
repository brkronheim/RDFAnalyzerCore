"""Compare frontends with the same native RDF inputs, reductions and shifts."""
import argparse
import json
import numpy as np
from math import cos, cosh, hypot, sin, sinh, sqrt
from pathlib import Path
import time


def sum_pt(pt):
    value = 0.
    for p in pt:
        value += p
    return value


def ranked_pair(pt, eta, phi, mass):
    vectors = np.empty((len(pt), 5))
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
        size += 1
    result = np.full(4, -1.)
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
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input")
    parser.add_argument("library")
    parser.add_argument("mode", choices=("native", "jit", "numba"))
    parser.add_argument("workload", choices=("simple", "complex"))
    parser.add_argument("threads", type=int)
    args = parser.parse_args()
    import ROOT

    frontend = time.perf_counter()
    complex = args.workload == "complex"
    if args.threads > 1:
        ROOT.EnableImplicitMT(args.threads)
    wrapper = """
        ROOT::RDF::RNode benchmarkInput(ROOT::RDF::RNode, int);
        ROOT::RDF::RNode benchmarkNative(ROOT::RDF::RNode, bool);
        void benchmarkChecks(ROOT::RDF::RNode, bool,
            std::vector<ROOT::RDF::RResultPtr<double>> &);
    """
    if ROOT.gSystem.Load(str(Path(args.library).resolve())) < 0:
        raise RuntimeError("Cannot load " + args.library)
    ROOT.gInterpreter.Declare('#include <ROOT/RDataFrame.hxx>\n' + wrapper)
    function = ""
    if args.mode == "jit":
        # The same implementation as the standalone binary, compiled in Cling.
        header = Path(__file__).with_name("Workload.h").resolve()
        ROOT.gInterpreter.Declare(f'#define rdf_benchmark rdf_benchmark_jit\n#include "{header}"\n#undef rdf_benchmark')
        function = "rdf_benchmark_jit::candidate" if complex else "rdf_benchmark_jit::sumPt"
    if args.mode == "numba":
        if complex:
            ROOT.Numba.Declare(["RVec<float>"] * 4, "RVec<double>")(ranked_pair)
            function = "Numba::ranked_pair"
        else:
            ROOT.Numba.Declare(["RVec<float>"], "double")(sum_pt)
            function = "Numba::sum_pt"
    graph = time.perf_counter()
    events = ROOT.RDataFrame("Events", args.input)
    checks = ROOT.std.vector("ROOT::RDF::RResultPtr<double>")()
    for label in ([0, 1, -1, 2, -2] if complex else [0]):
        node = ROOT.benchmarkInput(ROOT.RDF.AsRNode(events), label)
        if args.mode == "native":
            node = ROOT.benchmarkNative(node, complex)
        else:
            inputs = "Jet_pt, Jet_eta, Jet_phi, Jet_mass" if complex else "Jet_pt"
            node = node.Define("summary", function + "(" + inputs + ")")
        ROOT.benchmarkChecks(ROOT.RDF.AsRNode(node), complex, checks)
    count = events.Count()
    running = time.perf_counter()
    n = count.GetValue()
    loop = time.perf_counter() - running
    print(json.dumps({"events": n, "frontend_s": graph - frontend,
                      "graph_s": running - graph, "loop_plus_pending_jit_s": loop,
                      "checks": [check.GetValue() for check in checks]}))


if __name__ == "__main__":
    main()
