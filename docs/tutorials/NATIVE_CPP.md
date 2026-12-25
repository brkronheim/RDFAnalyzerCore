# Develop a native C++ analysis

Use this route for a compiled analysis you can extend with your own physics
algorithms. Start with ROOT, a C++ compiler and CMake from
[installation](../GETTING_STARTED.md). This path uses the C++ runtime and
`rdf-plot`. Python authoring packages are optional. The fixture generator
uses PyROOT from the same ROOT installation.

## Create an independent project

Keep `CMakeLists.txt`, `analysis.cc`, `Physics.h` and your versioned YAML
settings in your own Git repository. Keep datasets, ROOT output, plots and
build files in a run or build directory. Add headers for reusable
calculations, and move out-of-line implementations into ordinary CMake
target sources as the project grows.

For a larger project, keep `src/` and `include/` for analysis algorithms and
typed reusable results. Put job defaults, histogram axes and per-era correction
choices in `config/`. Version dataset manifests and statistical model configs
separately from generated run configurations. Keep model artifacts and calibration
asset identities in a versioned manifest, with checksums or a sealed run bundle.
Add small deterministic fixtures and expected counts or shapes under `tests/`.
Store outputs in per-campaign directories outside version control.

Use ordinary CMake sources, for example
`target_sources(native_signal PRIVATE src/Candidates.cc src/Selections.cc)`,
and `target_include_directories(native_signal PRIVATE include)`. Rebuild after
changing a callable, source or header. You can change files, sample normalizations,
configured histograms and plot style through their YAML or manifests. A new
object definition or change to a compiled threshold requires a rebuild unless
the executable already reads that setting. Pin Core and CMS revisions alongside
the compiler/ROOT release. Test a fresh build and a representative worker
before changing a production pin.

### Checkout-linked build with CMS support

From the Core checkout, with the pinned CMS extension available:

```bash
export RDF_CORE="$PWD"
export RDF_CVMFS_ROOT_RELEASE=6.40.04
source env.sh
cp -r examples/native-signal analyses/NativeSignal
cmake -S . -B build/native -DBUILD_TESTS=OFF -DRDF_REQUIRED_EXTENSIONS=cms \
  -DRDF_ANALYSES=NativeSignal -DNATIVE_SIGNAL_CMS=ON
cmake --build build/native --target native_signal native_corrections rdf-plot --parallel 4
```

Your analysis repository can be cloned to `analyses/NativeSignal` instead
of copied. The starter links to `coreAll` so the enabled CMS targets are
available. Set `RDF_BUILD_EXTENSIONS=OFF` and `NATIVE_SIGNAL_CMS=OFF` for a
checkout-linked Core-only build. Select your target by name. The build
does not compile the Python authoring module when you request only these
native targets. PyROOT and the matching CVMFS Python interpreter are
available from `env.sh`.

### Standalone build with the installed Core SDK

Use this option when your project lives outside Core and needs only
Core tools. Run from Core with the same ROOT and compiler environment:

```bash
cmake -S . -B build/sdk -DBUILD_TESTS=OFF -DRDF_BUILD_EXTENSIONS=OFF \
  -DRDF_ENABLE_XRD_ADAPTOR=OFF -DRDF_BUILD_ANALYZER_SDK=ON \
  -DRDF_ANALYSES=ExampleAnalysis
cmake --build build/sdk --target core corePlugins rdf-plot --parallel 4
cmake --install build/sdk --prefix "$RDF_CORE/build/sdk/install" --component AnalyzerSDK
```

In your project directory, copy the native starter and use the imported
`RDFAnalyzer::Core` target supplied by `find_package(RDFAnalyzerCore)`.

```bash
cp -r "$RDF_CORE/examples/native-signal" project
cmake -S project -B build -DCMAKE_PREFIX_PATH="$RDF_CORE/build/sdk/install"
cmake --build build --target native_signal --parallel 4
```

The installed SDK is qualified for the documented Core-only CPU build.
Use the checkout-linked route for CMS or the standalone XrdAdaptor.
[SDK scope and ABI requirements](../ANALYZER_SDK.md).

## Run and plot

Run outside the framework source tree. Set `native_signal` and `plotter`
to the paths from the route you built. For the checkout-linked build:

```bash
native_signal="$RDF_CORE/build/native/analyses/NativeSignal/native_signal"
plotter="$RDF_CORE/build/native/core/rdf-plot"
cp "$RDF_CORE"/examples/native-signal/{config.yaml,plots.yaml} .
python "$RDF_CORE/examples/signal-analysis/make_input.py"
"$native_signal" config.yaml
"$plotter" --config plots.yaml
```

The SDK build uses `$PWD/build/native_signal` and
`$RDF_CORE/build/sdk/core/rdf-plot`. Expect `native-signal.root`,
`candidate_mass.png` and `candidate_mass.pdf`. The input tree is
`Events`; `fileList` accepts one file or a comma-separated list. The
default config uses signed `genWeight` and an explicit 0.5 sample scale.
Change it using the [sample normalization convention](WEIGHTS_AND_REGIONS.md).

For the smallest possible compiled example, see
`examples/signal-analysis/cpp`. It reads `Events/nJet`, books a single
native histogram and uses the same plot renderer.

## Write a physics definition

Construct `Analyzer analysis(argv[1]);` from the same YAML. Define
columns with typed functions and their input names. Here is the core
of the candidate graph in `examples/native-signal/analysis.cc`:

```cpp
#include <analyzer.h>
#include "Physics.h"

Analyzer analysis("config.yaml");
analysis.Define("jets", tutorial::selectJets,
                {"Jet_pt", "Jet_eta", "Jet_phi", "Jet_mass"});
analysis.Define("dijet", tutorial::bestDijet, {"jets"});
analysis.Define("candidate_mass",
                [](const tutorial::Dijet &pair) { return pair.mass; },
                {"dijet"});
```

`Physics.h` shows how to accept aligned `RVec<float>` by const reference,
sort original indices by descending pT, and construct a selected
`PhysicsObjectCollection`. The pair loop adds the two ROOT Lorentz
vectors, ranks pairs by distance from a teaching 125 GeV mass, and
returns invariant mass, pT, angular separation, and original indices.
Events with fewer than two jets have no candidate. The histogram's
selection excludes those events. To add a new observable, project its
field in another typed `Define` and book it alongside the mass before
`analysis.run()`.

For overlap removal, build each selected collection and define an
output that uses both as inputs. Here `loose_photons` is an
analysis-defined photon collection:

```cpp
analysis.Define("clean_jets",
    [](const PhysicsObjectCollection &jets, const PhysicsObjectCollection &photons) {
      return jets.removeOverlap(photons, 0.4f);
    }, {"jets", "loose_photons"});
```

Use `clean_jets` as the dependency of the candidate when applying
this selection. The [runnable inference example](NATIVE_INFERENCE.md) applies
the same pattern to selected muons and checks the resulting acceptance.
Use `index(i)` or `getValue(branch)` to recover an
aligned tagger score or flavor. See the [physics object inventory](../OBJECT_CATALOG.md)
for photons, taus and generator-level collections.

## Weights, variations and regions

`WeightManager::create(analysis)` builds the product of named factors
and the sample normalization. The native example adds pileup with
explicit up/down replacements in CMS mode. It defines all bool region
predicates before calling `RegionManager::declareRegion`.

Define or apply a shifted input before adding downstream definitions:

```cpp
analysis.DefineNominal("jet_pt_up", [](const tutorial::Floats &pt) { return pt * 1.02f; }, {"Jet_pt"});
analysis.DefineNominal("jet_pt_down", [](const tutorial::Floats &pt) { return pt * 0.98f; }, {"Jet_pt"});
analysis.getSystematicManager().registerVariationColumns(
    "Jet_pt", "teachingScale", "jet_pt_up", "jet_pt_down");
```

The CMS stack registers its own variations. Use the appropriate
corrected pT and mass as inputs to your jet definition. The candidate
and region columns then inherit the enabled shifts. Book the region on
the inclusive node so a jet crossing 100 GeV can enter the varied selection.

```cpp
auto srTemplates = rdf::BookHistogramVariations(analysis,
    {"fit_pt_sr", "Leading jet p_{T}", 3, 100., 250.},
    "leading_pt", "event_weight", "sr");
```

Include `HistogramVariations.h`. The function books lazy typed TH1D slices
with the appropriate weight, region predicate and cumulative filter mask.
Keep the results until after `analysis.run()` and write them as in the example.
For many observables and regions, use the [ND histogram manager and region binding](../REGION_BINDING.md)
to book the systematic axis together. Use the [strict graph settings](../SYSTEMATIC_AUTHORING.md#enable-strict-graph-construction)
when developing a new analysis.

Rebuild when C++ changes. For Python steering, use
[`CppAnalysisSpec`](../COMPILED_CPP_WORKFLOWS.md) with the executable,
YAML and working directory. For production, set `exe` in the
[production spec](../BATCH_SUBMISSION.md) and preserve the staged
config's input, sample identifiers and output paths. The native signal
tutorial was run in two local partitions. The merged bin contents and
sumw2 matched the direct run, and each leaf's CMS revision and payload
SHA-256 values were retained in the merge sidecar.

Continue with [native CMS recipes](CMS_NATIVE_RECIPES.md) and a
[two-channel fit using actual JES and pileup variations](CORRECTED_FIT.md).
