# Apply an ONNX model and plot its systematic variations in native C++

Use the [native signal project](NATIVE_CPP.md) to compute dijet features,
run a tiny linear ONNX model, and plot one signal-region slice of a weighted
histogram. This example uses a deterministic training-free fixture and needs
no CMS extension, calibration files, credentials or Python ONNX package.
PyROOT is used to generate the input. ONNX Runtime and a compatible ROOT
installation are needed to build and run the analysis.

## Build and run

Set `core` to your RDFAnalyzerCore checkout and activate its environment as in
[installation](../GETTING_STARTED.md). These commands assume the Core SDK is
already installed, `sdk` points to its install prefix, and `plotter` is the absolute
path to the separate `rdf-plot` executable from the Core build. Set the prefix using
[the SDK instructions](../ANALYZER_SDK.md) if you have only built Core.

```bash
mkdir -p ~/rdf-inference
cd ~/rdf-inference
cp -R "$core/examples/native-signal/." .
cp inference/*.yaml .
cp "$core/core/tests/cpp/cfg/test_model.onnx" linear.onnx
cmake -S . -B build -DCMAKE_PREFIX_PATH="$sdk" -DNATIVE_SIGNAL_INFERENCE=ON
cmake --build build --target native_inference --parallel 4
python "$core/examples/signal-analysis/make_input.py"
./build/native_inference inference.yaml
python inference/verify.py
"$plotter" --config plots.yaml
```

With a checkout build, copy the project into `analyses/NativeSignal` and set
`-DRDF_ANALYSES=NativeSignal -DNATIVE_SIGNAL_INFERENCE=ON` at Core configuration
time. Build the `native_inference` and `rdf-plot` targets. From the run
directory with the same model, YAML and inputs, run
`$core/build/core/analyses/NativeSignal/native_inference inference.yaml`
and `$core/build/core/core/rdf-plot --config plots.yaml` for a build directory
named `build/core`. Use the actual CMake build directory if yours differs.

Expect `score.root` with mergeable histograms and metadata, and
`sr-score.png` and `sr-score.pdf` with a nominal signal-region prediction.
`readSystematics: true` reads the two `jetPt` directions for the uncertainty
band. The input contains 168 events with signed generator-weight sum 120.
The geometric overlap removal drops the second jet in 16 events, leaving
a signed sum of 110 in SR+CR. Both directions move events around the 100 GeV
boundary. Set `channel: [cr]` to inspect the other region.
Modify the plot filenames before rendering multiple versions.

The numerical check calculates the dijet and linear model independently
and compares the weighted bin contents and sumw2. Expected signed yields:

| Direction | SR | CR |
| --- | ---: | ---: |
| Nominal | 64 | 46 |
| jetPtUp | 73 | 37 |
| jetPtDown | 53 | 57 |

![Signal-region ONNX score with statistical and systematic bands](assets/native-inference-sr.png)

## Follow the data through the graph

Read [inference.cc](https://github.com/brkronheim/RDFAnalyzerCore/blob/main/examples/native-signal/inference.cc)
in your checkout. `Analyzer::Define` takes a typed callable and the actual
column dependencies. `selectJets` selects and sorts the assigned kinematics.
The selected muon and jet collections feed `removeOverlap`. The geometric
thresholds in `object-selection.yaml` become typed per-sample columns.
`bestDijet` returns one structured result so the selected pair and observables
can be reused. The float features are leading jet pT divided by 100 GeV,
candidate mass divided by 100 GeV, and the pair's dimensionless ΔR, in that
order. The linear model consumes a single `[N, 3]` float tensor and returns one
score per row. Its approximate output is
`0.233333 * (pt_feature + mass_feature + dr_feature) - 1.266667`.
The model is for checking data flow.

`runVar: two_jets` skips ineligible events and fills the model's sentinel
output. The same pair requirement in both region predicates keeps sentinel
scores out of this plot. The `jetPt` pair was registered before the objects,
features, inference and predicates were declared. Core recomputes the affected
chain and categorizes the varied event with the varied predicate. Generator
weights are reused. The histogram stores one physics axis and the systematic,
channel, control and sample-category axes. The latter two have one default bin
in this example.

Python users can configure the same model through the
[native bindings](../PYTHON_BINDINGS.md#onnx-manager). With
`rdf.Analyzer(...)`, define your feature and gate columns, call
`AddPlugin("onnx", "OnnxManager")` and `applyOnnxModel("onnx", "score")`,
then book outputs. Use the [compiled runner](../COMPILED_CPP_WORKFLOWS.md)
if your feature construction lives in the executable. See
[model formats, tensor shapes and diagnostics](../ONNX_IMPLEMENTATION.md)
before adapting the example to a trained model.
