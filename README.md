# RDFAnalyzerCore

RDFAnalyzerCore is a C++ and Python framework for analyzing ROOT event trees,
including CMS NanoAOD. Write typed physics algorithms and let the framework
propagate registered input shifts through derived quantities, model scores,
regions and weighted histograms. Core adds reusable correction evaluators,
event-local reuse of identical inference inputs for eligible models, and
Snakemake production with reproducible splitting and provenance. The same
histograms feed the plotter and statistical templates. CMS campaign recipes
ship in the optional extension.

**Start on x86-64 EL9 with CERN CVMFS, Git and CMake**, or use the
[EL9 Apptainer procedure](docs/CONTAINER.md). The
[installation and verification guide](docs/GETTING_STARTED.md) selects ROOT
6.40.04, GCC 11.5 and matching Python 3.12. It starts with a local input that
requires no CMS credentials. CMS analysts can enable the pinned
[RDFAnalyzerCMS extension](docs/CMS_EXTENSION.md) during the same build if they
have CERN GitLab access. See the [public CMS coverage inventory](docs/releases/v1.1.1/CMS_CAPABILITIES.md)
for campaign and payload scope.

| What you want to do | Start here |
| --- | --- |
| Install RDFAnalyzerCore and verify it | [Getting started](docs/GETTING_STARTED.md) |
| Build a native C++ analysis | [Native C++ tutorial](docs/tutorials/NATIVE_CPP.md) |
| Write an analysis in Python | [Python authoring](docs/tutorials/AUTHORING.md#write-a-python-analysis) |
| Plot your signal sample | [Make your first signal plot](docs/tutorials/SIGNAL_PLOTS.md) |
| Create your own repository | [Create an analysis](docs/tutorials/SIGNAL_PLOTS.md#create-your-own-analysis) |
| Find a physics object or correction | [Object catalog](docs/OBJECT_CATALOG.md) and [correction matrix](docs/CORRECTION_CATALOG.md) |
| Apply CMS calibrations and event weights | [Native C++ recipes](docs/tutorials/CMS_NATIVE_RECIPES.md) and [Python recipes](docs/tutorials/CMS_OBJECTS.md) |
| Apply a model and plot its varied predictions | [Native ONNX and multidimensional histograms](docs/tutorials/NATIVE_INFERENCE.md) |
| Find an analysis operation | [Physics task index](docs/INDEX.md) |
| Add weights, systematics and regions | [From one plot to an analysis](docs/tutorials/WEIGHTS_AND_REGIONS.md) |
| Scale to many files and samples | [Production](docs/tutorials/PRODUCTION.md) |
| Fit a signal strength | [Prepare templates and fit with Combine or Rabbit](docs/tutorials/FIRST_FIT.md) |
| Evaluate externally specified CMS and ATLAS workloads | [Analysis Grand Challenge reference analysis](docs/REFERENCE_ANALYSES.md#analysis-grand-challenge) |
| Look up a specific operation | [Cookbook](docs/COOKBOOK.md) |

## Choose Python or C++

**Choose native compiled C++** for complex production analyses with custom
reconstruction, numerous systematic variations, or tight CPU and memory
budgets. The [native tutorial](docs/tutorials/NATIVE_CPP.md) covers an
independent CMake project, typed object and candidate calculations, CMS
corrections and the shared path to a fit.

**Choose Python** for interactive development, orchestration and composition
of native operations. ROOT executes native operations and Cling-compiled
C++ expressions. Use Numba for suitable typed kernels or add a compiled C++
extension for structured reconstruction. A Coffea/Awkward analysis uses a
different data model. Bring over the physics logic and express its dependencies
as RDataFrame columns. See the [authoring comparison](docs/tutorials/AUTHORING.md).

A first weighted histogram from the generated tutorial input:

```python
from rdfanalysis import Analysis, AnalysisConfig

analysis = Analysis(AnalysisConfig(
    files=["inputs/signal.root"], tree="Events", output="events.root",
    skim=False, persist_histograms=True, strict_systematics=True,
))
analysis.define("leading_pt", "Jet_pt.empty() ? -1.f : Jet_pt[0]", ["Jet_pt"])
analysis.histogram("leading_pt", "leading_pt", 20, 0, 250, weight="genWeight")
analysis.run()
```

The histogram is in `events.metadata.root`. The tutorial writes a plotting
request for `rdf-plot`, which reads the histogram and writes PNG and PDF files.

The native starter builds the same first plot from `Events/nJet` and also
contains a typed dijet-ranking example. Both routes share the plotter and
statistical tools. The [joint corrected fit](docs/tutorials/CORRECTED_FIT.md)
follows actual JES and pileup variations into a two-channel likelihood.

![Tutorial signal-region score with a propagated jet pT shift](docs/tutorials/assets/native-inference-sr.png)

The [native ONNX tutorial](docs/tutorials/NATIVE_INFERENCE.md) produces this
plot and checks the score bins, region migrations, and sumw2 with an independent
calculation on the generated input.

## Documentation

- [Tutorials in order](docs/tutorials/HOME.md) and [troubleshooting](docs/TROUBLESHOOTING.md)
- [Analysis guide](docs/ANALYSIS_GUIDE.md), [configuration reference](docs/CONFIG_REFERENCE.md) and [API reference](docs/API_REFERENCE.md)
- [Advanced workflows and framework development](docs/index.md)
- [v1.1.1 release notes and migration](docs/releases/v1.1.1/RELEASE_NOTES.md)
- [Compatibility](docs/COMPATIBILITY.md), [reference analyses](docs/REFERENCE_ANALYSES.md), and [contributing](CONTRIBUTING.md)

RDFAnalyzerCore is distributed under the [MIT License](LICENSE). Use the
[citation record](CITATION.cff) and identify the release or commit used.
