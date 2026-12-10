# Compare native C++ and Python authoring

Run this focused benchmark from the Core checkout with the matching ROOT and
Python environments activated. Python needs NumPy and Numba. ROOT and a native
compiler are enough for the direct executable. The fixture is local and
NanoAOD-shaped. It needs no calibration payloads.

```bash
mkdir -p build/frontend-benchmark
src=examples/native-signal/benchmark
out=build/frontend-benchmark
c++ -O3 -DNDEBUG -fPIC -shared "$src/native.cc" $(root-config --cflags --libs) \
  -o "$out/libRdfBenchmark.so"
c++ -O3 -DNDEBUG "$src/main.cc" $(root-config --cflags --libs) -o "$out/rdf-benchmark"
python "$src/make_input.py" "$out/events.root" --events 500000
python "$src/measure.py" "$out" "$out/events.root" --threads 1 --repeats 3 \
  > "$out/measurements.jsonl"
```

The simple workload reduces jet pT with a native ROOT operation. The complex
workload selects jets, ranks pairs by distance from 125 GeV, and reduces the
candidate mass, transverse momentum, angular separation and selected multiplicity
over nominal plus four shifted kinematic branches. Shift definitions and typed
reductions are shared. Python orchestration calls the same compiled C++ graph
operations as the executable. ROOT JIT compiles the same C++ kernel in Cling.
Numba implements the same selection and ranking in a typed native kernel.
The runner checks event counts and the sum and sum of squares of every output
for each variation before accepting a measurement.

The JSON lines include front-end initialization and explicit compilation
(including Numba), graph construction, event-loop time including any pending
ROOT JIT, external wall time and peak RSS. Events/s use the event-loop interval
and count each input event once. Compilation of the ahead-of-time translation
units happens before the measured processes. Use separate runs for different
thread counts or storage. No XRootD timings are included.

## One local run

Three interleaved fresh processes per mode on a Xeon Gold 6326, pinned to one
logical CPU, using ROOT 6.40.04, GCC 11.5, Python 3.12.11 and Numba 0.68.1.
Timings are medians in seconds and RSS is peak MiB.

| Workload | Authoring | Front end | Graph | Loop + pending JIT | Wall | k events/s | RSS |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Simple | Compiled C++ | 0.00 | 0.27 | 0.49 | 0.80 | 1023 | 520 |
| Simple | Python/native operations | 0.81 | 1.38 | 0.28 | 2.70 | 1809 | 695 |
| Simple | Python/ROOT JIT | 1.41 | 1.24 | 0.48 | 3.35 | 1050 | 721 |
| Simple | Python/Numba | 1.58 | 1.43 | 0.53 | 3.91 | 938 | 828 |
| Complex | Compiled C++ | 0.00 | 0.26 | 3.03 | 3.34 | 165 | 552 |
| Complex | Python/native operations | 0.81 | 1.36 | 2.98 | 5.43 | 168 | 727 |
| Complex | Python/ROOT JIT | 1.37 | 1.21 | 7.39 | 10.23 | 68 | 755 |
| Complex | Python/Numba | 4.21 | 1.38 | 3.37 | 9.35 | 149 | 894 |

The complex event-loop interval was similar for the two routes that used the
same compiled C++ functions. Python and the compiler front ends affected
wall time and RSS. Startup placement distorts the short simple loop interval,
which includes ROOT's pending initialization. The fixture does no XRootD I/O
or CMS calibrations, and uses explicit variation branches with equivalent
downstream arithmetic. Hardware counters and allocation profiling were outside
this measurement.
