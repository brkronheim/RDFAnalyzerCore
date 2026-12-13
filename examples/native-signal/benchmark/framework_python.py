"""Drive the Analyzer benchmarks from Python without per-event Python callbacks."""
import argparse
from pathlib import Path
import time

from run import compile_kernel, process_start


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("library", type=Path)
    parser.add_argument("config")
    parser.add_argument("workload", choices=("simple", "complex"))
    parser.add_argument("variations", type=int)
    parser.add_argument("family")
    parser.add_argument("warm_runs", type=int)
    parser.add_argument("mode", choices=("native", "jit", "jit-o3", "numba"))
    args = parser.parse_args()
    import ROOT

    ready = time.perf_counter()
    if ROOT.gSystem.Load(str(args.library.resolve())) < 0:
        raise RuntimeError(f"Cannot load {args.library}")
    header = Path(__file__).with_name("FrameworkAPI.h").resolve()
    if not ROOT.gInterpreter.Declare(f'#include "{header}"'):
        raise RuntimeError("Failed to load the benchmark declarations")
    loaded = time.perf_counter()
    complex = args.workload == "complex"
    symbol = compile_kernel(ROOT, args.mode, complex)
    graph = time.perf_counter()
    api = ROOT.rdf_benchmark
    job = api.openFramework(args.config, complex)
    try:
        api.prepareFramework(job, args.variations, args.family)
        api.defineFrameworkCandidate(job, symbol)
        api.runFramework(job, ready - process_start, loaded - ready, graph - loaded,
                         time.perf_counter() - graph, args.warm_runs)
    finally:
        api.closeFramework(job)


if __name__ == "__main__":
    main()
