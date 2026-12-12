# Make your first signal plot

Start in the work directory created in [Getting started](../GETTING_STARTED.md),
with the RDFAnalyzer Python environment active and `rdf-plot` on `PATH`.
The first exercise reads one existing branch from `Events`. The next adds
selected jets and derived kinematics.

## Create your own analysis

Copy the small project to any directory with write access. Git is optional.

```bash
mkdir -p "$HOME/my-signal-analysis"
cd "$HOME/my-signal-analysis"
cp "$RDF_CORE"/examples/signal-analysis/{analysis.py,make_input.py,README.md} .
python make_input.py
```

Put your physics definitions and histogram binning in `analysis.py`. Keep
your analysis code and reviewed sample settings in your own Git repository.
`make_input.py` generates transparent fixtures with two jets per event and
signed generator weights. These inputs are for learning and regression checks.
When using your own NanoAOD, go directly to the next command with its file path.

## Plot a branch

```bash
python analysis.py inputs/signal.root --inspect
python analysis.py inputs/signal.root --sample "Tutorial signal" --output signal
rdf-plot --config signal/plots.yaml --report signal/plots/report.yaml
```

The first command lists available columns without running the analysis. Set
`--tree` if the tree has a different name. The second command uses `nJet`,
books one histogram with 12 bins over [0, 12), fills it and writes
`signal/events.metadata.root`. The third reads
`python_histograms/n_jet` from that file and renders `signal/plots/n_jet.png`,
`n_jet.pdf`, and versions with `_log` before the extension. The report lists
integrals and output files. For this sample, all 168 entries are in bin
[2, 3), with variance 168. `Events / bin` is a raw event count here.

```bash
rootls -l signal/events.metadata.root:python_histograms
```

For CMS simulation, pass a local ROOT file or accessible XRootD URL as the
first argument. Try one public CMS 2016 NanoAODv9 ZH → bbbb simulation file:

```bash
public_signal='root://eospublic.cern.ch//eos/opendata/cms/mc/RunIISummer20UL16NanoAODv9/ZH_HToBB_ZToBB_M-125_TuneCP5_13TeV-powheg-pythia8/NANOAODSIM/106X_mcRun2_asymptotic_v17-v2/50000/C573831F-4662-CE44-AD5D-8C20122397A5.root'
python analysis.py "$public_signal" --stage objects --weight gen \
  --sample "CMS Open Data ZH" --output public-zh
rdf-plot --config public-zh/plots.yaml
```

Expect 44 input events and 34 events with two selected jets. This one-file
example demonstrates the input format and uses signed generator weights.
Its yields have no luminosity normalization.
[CERN Open Data record, files and provenance](https://opendata.cern.ch/record/74114).

### Try a larger public sample

The same CERN Open Data record has a 25.8 MB file with 12,830 events.
It provides a broader jet pT and multiplicity sample for educational plots.
Set its path in the Python command or as `fileList` in the native
project YAML. It remains a single slice of the published simulation.

```bash
public_signal='root://eospublic.cern.ch//eos/opendata/cms/mc/RunIISummer20UL16NanoAODv9/ZH_HToBB_ZToBB_M-125_TuneCP5_13TeV-powheg-pythia8/NANOAODSIM/106X_mcRun2_asymptotic_v17-v2/50000/B571BACC-60CE-4D41-BE9A-5B61AC352318.root'
python analysis.py "$public_signal" --stage objects --weight gen \
  --sample "CMS Open Data ZH" --output public-zh-larger
rdf-plot --config public-zh-larger/plots.yaml
```

For the native correction example set `era: 2016post`, `dtype: mc`,
and `tutorialNormalization: 1` for generator-weighted shapes. For an
internal Run 3 input substitute its true campaign and check the
NanoAOD schema and effective cross section. The synthetic fixtures
are for deterministic tests. These public files illustrate workflows
with realistic kinematics and have no tutorial measurement claim.
[CERN Open Data record and complete sample](https://opendata.cern.ch/record/74114).

## Select jets and plot their kinematics

```bash
python analysis.py inputs/signal.root --stage objects --output jets
rdf-plot --config jets/plots.yaml --report jets/plots/report.yaml
```

Open `jets/plots/leading_jet_pt.png` and `dijet_mass.pdf`. In
`book_objects()`, a single mask selects jets above 30 GeV with
`|eta| < 2.4`. Apply the same mask to pT, eta, phi and mass, then sort their
shared indices by pT. The four-vector sum of the leading two jets gives the
invariant mass. The histograms use the two-jet region, so events with fewer
than two selected jets never fill the sentinel value. For a lepton selection
or overlap removal, see the [cookbook](../COOKBOOK.md).

To plot a different branch, change the second argument of
`analysis.histogram(name, variable, bins, low, high)` and update the
axis label. For derived variables use `analysis.define()` with the names of
its input columns. Those dependencies allow the framework to re-evaluate
the expression for systematic variations. Change binning and selections in the
analysis, rerun with a fresh output directory, and render the new histograms.
For colors, labels, ratio panels or axis scaling, edit the generated
`plots.yaml` and rerender without reading the events again. Use `--shape`
to scale each curve to unit in-range integral at plot time.
[Plot configuration reference](../PLOTTING.md).

## Raw, weighted and normalized

Pass `--weight gen` when you want signed generator-weighted yields. The
plotter uses saved sum of squared weights for the MC statistical uncertainty.
Pass `--normalization` only when you know the luminosity in pb⁻¹, the
effective cross section in pb, and the signed sum of generator weights over
the corresponding generated sample. Keep those values and their provenance
with the sample. Plot weights and normalization are explained in
[weights and regions](WEIGHTS_AND_REGIONS.md).

## Compiled C++

For the full [native project and CMS workflow](NATIVE_CPP.md), start on that route.
The minimal C++ counterpart uses the same ROOT environment and synthetic input. It reads
the same `Events/nJet` branch, uses the Analyzer's RDataFrame node to book a
histogram and writes a flat TH1 for the same renderer.

From your project directory, keep its location in `RDF_SIGNAL_PROJECT`.
Then copy the starter into Core and build the selected target:

```bash
export RDF_SIGNAL_PROJECT="$PWD"
cd "$RDF_CORE"
cp -r examples/signal-analysis/cpp analyses/SignalPlot
cmake -S . -B build -DRDF_ANALYSES=SignalPlot
cmake --build build --target signal_cpp --parallel 4
cd "$RDF_SIGNAL_PROJECT"
cp "$RDF_CORE"/examples/signal-analysis/cpp/{config.yaml,plots.yaml} .
"$RDF_CORE/build/analyses/SignalPlot/signal_cpp" config.yaml
rdf-plot --config plots.yaml
```

Expect `signal-cpp.root`, `signal-cpp.png` and `signal-cpp.pdf`. Point the
YAML at new inputs or edit `analysis.cc` and rebuild. Put the C++ project
under its own Git repository and clone it under `analyses/` for Core-linked
builds. The same starter also supports a stand-alone CMake build with an
installed, core-only Analyzer SDK. For Python steering of a compiled
executable, see the native workflow guide.
[Analyzer SDK](../ANALYZER_SDK.md) ·
[Compiled C++ with Python steering](../COMPILED_CPP_WORKFLOWS.md).

Next, apply [CMS object corrections](CMS_OBJECTS.md) or continue with the
[local weights and systematics checkpoint](WEIGHTS_AND_REGIONS.md).
