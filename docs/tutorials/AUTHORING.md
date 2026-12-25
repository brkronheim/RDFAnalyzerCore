# Choose an analysis authoring route

Choose native C++ from day one for a production analysis with substantial
custom reconstruction, many systematic variations, or tight CPU and memory
budgets. Start with the [native C++ tutorial](NATIVE_CPP.md). Choose Python
for interactive development, orchestration, or analyses expressed mostly in
existing native operations. Start with [Python signal plots](SIGNAL_PLOTS.md)
and the [Python authoring examples](#write-a-python-analysis).

| Route | Where the event code runs | Practical trade-off |
| --- | --- | --- |
| Python configuring existing operations | Compiled Core and ROOT implementations | The same native operations can give comparable event-loop cost. Python mainly builds the graph and reads results. |
| Python with C++ expressions | ROOT compiles expressions with Cling | Edit and run quickly. JIT costs time at startup, especially if many distinct expressions or shapes are generated. |
| Python with Numba kernels | A compiled machine-code kernel runs through a native bridge | Convenient for numeric loops over supported scalar and array types. Include compilation and interface costs in measurements. Some signatures or paths require conversion. |
| Python steering compiled code | A compiled executable or a registered native wrapper executes the physics | Use Python for configuration, orchestration and output checks. Rebuild the C++ component when its code changes. |
| Direct compiled C++ | Typed C++ functions and ROOT's native event loop | Control templates, indexing, ownership, inlining, temporaries, allocations and data layout. Rebuild after edits. This is often the best starting route for complex production code. |

The C++ compiler can optimize across functions and use native ROOT and
framework types directly. Numba can also generate fast numerical kernels.
Performance depends on the algorithm, amount of work at each call, data
representation, compiler settings and I/O. Small examples dominated by
startup give little information about a real production worker.

## Write a Python analysis

Start with a few direct framework calls. Run in the activated authoring
environment with `inputs/signal.root` from the signal tutorial.

```python
from rdfanalysis import Analysis, AnalysisConfig, CollectionRef

analysis = Analysis(AnalysisConfig(
    files=["inputs/signal.root"], output="my-jets.root",
    skim=False, persist_histograms=True, strict_systematics=True,
))
jets = CollectionRef("jets", {"pt": "Jet_pt", "eta": "Jet_eta"})
analysis.define("selected_pt", "Jet_pt[Jet_pt > 30.f && abs(Jet_eta) < 2.4f]",
                [jets["pt"], jets["eta"]])
analysis.define("two_jets", "selected_pt.size() >= 2", ["selected_pt"])
analysis.define("leading_pt", "selected_pt.empty() ? -1.f : Max(selected_pt)",
                ["selected_pt"])
analysis.region("inclusive", "two_jets")
weights = analysis.weights({"generator": "genWeight"})
analysis.histogram("leading_pt", "leading_pt", 25, 0., 250.,
                   weight=weights["Nominal"], region="inclusive")
analysis.run()
```

Run with `python my_analysis.py`. Read
`my-jets.metadata.root:python_histograms/leading_pt` using the [plot
request format](../PLOTTING.md). Define all predicates before declaring
the first region. Pass all column dependencies explicitly so the
framework can propagate shifts into the candidate, region and weight.
See [strict graph construction](../SYSTEMATIC_AUTHORING.md#enable-strict-graph-construction)
for registration order and how to reuse a booked column.

Use existing `RVec` operations and correction/weight helpers when they
already express the calculation. For genuinely custom numeric work,
`examples/native-signal/author.py` ranks the same dijet candidates as the
compiled example. With the optional Numba requirements installed run
`python "$RDF_CORE/examples/native-signal/author.py" inputs/signal.root`.
It calls `define_numba("candidate", ranked_mass, ..., return_type="double")`
to compile the numeric function. It reads aligned arrays and yields a
scalar. The C++ version also retains the original indices and full
candidate kinematics in a typed result. A compiled function or executable
is a natural route when the algorithm needs that richer native data model.
[Python authoring reference](../PYTHON_AUTHORING.md) ·
[Python steering of C++ executables](../COMPILED_CPP_WORKFLOWS.md).

## Combine Python configuration with compiled C++

For an independently built analysis, use
[Python steering](../COMPILED_CPP_WORKFLOWS.md) with a versioned executable and
a YAML job config. The Python controller can validate, launch and inspect a
worker without running per-event Python. Rebuild the executable when its
physics changes. For scalar and vector column definitions inside a Python
graph, use a C++ declaration and a typed callable visible to Cling. For
example, with an activated environment and a Python `Analysis` instance:

```python
import ROOT

ROOT.gInterpreter.Declare("""
namespace my_analysis {
float transverse_mass(float pt, float met, float dphi) {
    return std::sqrt(2.f * pt * met * (1.f - std::cos(dphi)));
}
}
""")
analysis.define("mt", "my_analysis::transverse_mass(lep_pt, met_pt, lep_met_dphi)",
                ["lep_pt", "met_pt", "lep_met_dphi"])
```

For code already compiled into a shared library, load the library and make
its declarations visible before booking calls. Keep the library loaded until
the event loop completes. Use types that match ROOT's column types and
declare all dependencies. For low-level native function registration and
ownership rules use the [native bindings](../PYTHON_BINDINGS.md).
Compiled C++ is a natural choice for algorithms returning custom types or
requiring precise control of allocation and threading.

## Keep production performance predictable

- Pass large input vectors or collections by const reference. Return owned
  values from definitions. Any view or reference into an event column is
  valid only for that event evaluation.
- Use indexed views or shared masks if you need only a subset of fields.
  Build a full four-vector collection when several downstream calculations
  share it. Reuse expensive candidate or inference results across outputs.
- Avoid building a vector of all pairs when you need only the best pair.
  Keep the best candidate during the loop and preserve deterministic ties.
- Book histograms and counters before execution so RDF can share the pass.
  Use invariant cuts early when safe. For varied cuts, retain events that
  enter in any relevant variation. Keep the selection predicate separate
  from expensive calculations that only selected actions demand.
- Use a Release build for CPU comparisons. Keep mutable per-event state
  local, or use the framework's slot-local facilities for resources that
  need reuse. Check results at one and several threads before increasing
  worker CPU requests.
- Reuse the framework's [ONNX](../ONNX_IMPLEMENTATION.md) or
  [compiled SOFIE](../SOFIE_IMPLEMENTATION.md) inference paths when useful.
  Validate feature ordering and avoid re-evaluating the same model score
  across observables. Measure model startup and per-event work separately.
- Profile local and representative remote ROOT input separately. Compare
  identical selections, yields, bin variances, applied systematics and
  output policies. Record graph/JIT time, event-loop time, whole-worker
  wall time, peak RSS and thread count. A JIT-heavy short run measures
  startup as well as the physics code. [Performance tuning](../PERFORMANCE_TUNING.md).
