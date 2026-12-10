# Plot the signal fixture in C++

Run the signal tutorial's `make_input.py` once in your analysis work
directory. `signal_cpp` reads the same `Events/nJet` branch and writes a
plain ROOT histogram for the same renderer. Copy this directory into
`RDFAnalyzerCore/analyses/SignalPlot`, then configure with
`-DRDF_ANALYSES=SignalPlot` and build the `signal_cpp` target. With the
core-only Analyzer SDK installed, configure this directory independently with
`cmake -S . -B build -DCMAKE_PREFIX_PATH=/path/to/sdk`, and build the
same target. See `docs/ANALYZER_SDK.md` for its build constraints.

From your run directory with `inputs/signal.root` and the ROOT environment
active, copy this directory's `config.yaml` and `plots.yaml`. Run:

```bash
/path/to/signal_cpp config.yaml
rdf-plot --config plots.yaml
```

Expect 168 entries in `signal-cpp.root` and the plot in `signal-cpp.png`.
Edit `config.yaml` for your input and `analysis.cc` for your event
selection or binning. Rebuild after changing the C++ source.
