# Measure native C++ and Python authoring

Run from a Core checkout with its ROOT environment activated. The benchmark
uses deterministic NanoAOD-shaped ROOT files. Python needs NumPy, Numba,
uproot and PyYAML. Linux `taskset` and GNU `time` provide affinity and
external process counters. Choose a quiet core and keep its SMT sibling
idle where possible. Use the same compiler, ROOT release, input location,
thread policy and output policy for comparisons.

## Reproduce the RDataFrame measurements

```bash
src=examples/native-signal/benchmark
out=build/frontend-benchmark
mkdir -p "$out" /tmp/rdf-perf-input
c++ -O3 -DNDEBUG -fPIC -shared "$src/native.cc" $(root-config --cflags --libs) \
  -o "$out/libRdfBenchmark.so"
c++ -O3 -DNDEBUG "$src/main.cc" $(root-config --cflags --libs) -o "$out/rdf-benchmark"
for n in 1000 50000 250000 500000 1000000 2000000; do
  python "$src/make_input.py" "/tmp/rdf-perf-input/events-$n.root" --events "$n"
done

python "$src/measure.py" "$out" /tmp/rdf-perf-input/events-1000.root \
  --workload complex --validate --repeats 1 > "$out/physics-validation.jsonl"

for workload in simple complex; do
  python "$src/measure.py" "$out" /tmp/rdf-perf-input/events-{50000,250000,500000,1000000,2000000}.root \
    --workload "$workload" --repeats 5 > "$out/$workload-fresh.jsonl"
  python "$src/measure.py" "$out" /tmp/rdf-perf-input/events-500000.root \
    --workload "$workload" --warm-runs 2 --jit-probe --repeats 5 \
    --modes cpp native jit jit-o3 jit-native numba > "$out/$workload-warm.jsonl"
done
python "$src/summarize.py" "$out"/*.jsonl > "$out/summary.json"
```

The simple workload reduces jet pT. The complex workload selects jets,
ranks dijets by distance from 125 GeV and computes mass, pT, angular
separation, multiplicity and original input indices over nominal plus four
shifted branches. All four authoring routes book typed compiled reductions of
the same record. `--validate` additionally compares each input event and
direction, including original selected indices and candidate indices. The
fixture checks an empty event, an exact tie resolved by the first pair, and
selection migration. Validation I/O runs outside the timed workloads.

Python `native` calls the same compiled graph builders as C++.
`jit` compiles the C++ kernel in Cling and invokes it from an RDF string
expression. `jit-o3` requests Cling optimization level 3 before declaring
that kernel. `jit-native` keeps the string expression adapter and calls
an out-of-line AOT kernel through it. `numba` invokes a typed JIT kernel
via ROOT.Numba. All use ordinary floating-point semantics with no
fast-math option. The Numba kernel has the same physics outputs as C++
and uses a NumPy scratch array. ROOT's numeric vector input bridge uses
pointer and size, while the returned vector is materialized in C++.

## Reproduce the full Analyzer measurements

Build the native tutorial with `-DNATIVE_SIGNAL_BENCHMARK=ON` as well as its
usual checkout-linked flags. Copy the whole `examples/native-signal` project
into your selected analysis directory so CMake can find `benchmark/`.

```bash
cmake --build build --target rdf-framework-benchmark --parallel 4
worker_dir=build/analyses/NativeSignal
python "$src/measure_framework.py" "$worker_dir" /tmp/rdf-perf-input/events-1000000.root \
  --workload simple --counts 0 > "$out/framework-simple.jsonl"
python "$src/measure_framework.py" "$worker_dir" /tmp/rdf-perf-input/events-250000.root \
  --workload complex --counts 8 > "$out/framework-complex.jsonl"
python "$src/measure_framework.py" "$worker_dir" /tmp/rdf-perf-input/events-250000.root \
  --workload complex --counts 0 8 16 32 64 --families weight kinematic --modes cpp \
  > "$out/framework-scaling.jsonl"
```

The full worker uses Analyzer, SystematicManager, WeightManager,
RegionManager and typed weighted histogram actions. It writes ROOT
histograms and framework provenance in every process. The complex worker
builds a selected physics-object collection, removes muon overlaps,
uses original indices to read the jet tags, ranks candidates and fills
four observables in each of two regions. Mock weight inputs make
differences reproducible. CMS payload performance is outside this workload.

Python steers the shared native Analyzer through PyROOT. The compiled
executable uses the same shared functions. For expression modes the
declared-input variation builder registers the actual varied dependencies.
The runner verifies the number of distinct candidate and weight columns
and compares every persisted bin, including flow bins and sumw2, across
frontends and repetitions. A complex weight-only direction uses the
nominal candidate column. Kinematic directions can alter object cleaning,
the tag weight, candidate ranking, and region membership. Counts
refer to individual up or down directions. The nominal branch is additional.

## Timing boundaries

- **External wall** runs from before process launch through process exit.
  Only the single-execution protocols publish `wall_hz`.
  User CPU, system CPU and RSS come from GNU time over the same worker,
  with RSS recorded in KiB. Minor and major page faults are also recorded.
- **Readiness** begins in worker code and ends after Python imports,
  including ROOT, or after C++ thread setup. Executable dynamic startup
  before C++ `main` is visible in external wall. Python library and
  declaration setup and the explicit kernel compilation request have
  separate timers.
- **Graph and booking** end before the first action is dereferenced.
  C++ and Python cross different language boundaries during setup.
  Reader initialization and lazy Cling work can still occur later.
- **First execution** times the first materialized reduction. In the full
  Analyzer it includes `Analyzer::run()`, its lifecycle and metadata,
  and any remaining first histogram materialization. ROOT histogram
  writing is measured separately for that worker. Neither first-execution
  interval is a warm event-loop time.
- **Warm execution** books new typed actions on the same graph after the
  first pass. Action booking has its own timer. Dereferencing the first
  new action must increment RDF `GetNRuns()` exactly once and compute
  the results again. The warm worker also checks the repeated outputs.
  This measurement includes any per-loop input-reader work. It excludes
  the initial compilation and persistent output write.
- **JIT probe** calls ROOT's `VariationsFor` before the first action.
  ROOT 6.40.04 flushes pending RDF JIT here. The isolated test uses
  explicit branches, so this probe requests only a nominal result.
  `GetNRuns()` must stay zero. This measurement includes the API's
  small bookkeeping cost. The probe does not belong in batch throughput.

All rates count input events once. The drivers record input SHA-256 and
pre-read the file before running the cohort. Page cache residency remains
subject to the host. Warm graph execution is independent of whether the
file stays in the OS page cache. The summarizer reports medians and
interquartile bounds. It fits median wall time against event count and
reports residuals, a largest-three-size slope, and a bootstrap interval
for the slope. Check these before interpreting the inverse slope as an
asymptotic throughput estimate. Independently computed timing medians
can differ from the median summed timing or total wall time.

The previous benchmark divided by the first action interval and called the
result event throughput. Use the revised warm and wall measures when
choosing an authoring route. Compiled C++ remains a first-class choice
for production graphs with substantial custom numerical work.
