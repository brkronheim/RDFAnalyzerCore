# RDFAnalyzerCore

RDFAnalyzerCore is a C++ and Python framework for analyzing ROOT event trees,
including CMS NanoAOD. It adds weighted histograms, systematic propagation,
sample and region configuration, and production tools to ROOT RDataFrame.
Choose it if you want to keep your physics code in RDataFrame and use the same
analysis outputs for plots and statistical fits. A Coffea analysis uses
Awkward Array and a Python processor workflow. Here you describe a graph of
columns and selections that runs in ROOT's native event loop.

**Start on an x86-64 EL9 machine with CERN CVMFS, Git and CMake.** The
[installation and verification guide](docs/GETTING_STARTED.md) selects ROOT
6.40.04, GCC 11.5 and matching Python 3.12. It starts with a local input that
requires no CMS credentials. CMS analysts can enable the pinned
[RDFAnalyzerCMS extension](docs/CMS_EXTENSION.md) during the same build if they
have CERN GitLab access.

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
| Look up a specific operation | [Cookbook](docs/COOKBOOK.md) |

## Choose Python or C++

**Choose native compiled C++** for complex production analyses with custom
reconstruction, numerous systematic variations, or tight CPU and memory
budgets. The [native tutorial](docs/tutorials/NATIVE_CPP.md) covers an
independent CMake project, typed object and candidate calculations, CMS
corrections and the shared path to a fit.

**Choose Python** for interactive development, orchestration and analyses
that mainly compose existing native operations. ROOT executes the graph
natively, including C++ expressions compiled by Cling. Add Numba for
suitable numerical kernels or steer a compiled executable from Python.
The [authoring comparison](docs/tutorials/AUTHORING.md) explains the choices.

A first histogram in Python needs three calls after installation.

```python
from rdfanalysis import Analysis, AnalysisConfig

analysis = Analysis(AnalysisConfig(
    files=["signal.root"], tree="Events", output="events.root",
    skim=False, persist_histograms=True, systematics=False,
))
analysis.histogram("n_jet", "nJet", 12, 0, 12)
analysis.run()
```

The histogram is in `events.metadata.root`. The tutorial writes a plotting
request for `rdf-plot`, which reads the histogram and writes PNG and PDF files.

The native starter builds the same first plot from `Events/nJet` and also
contains a typed dijet-ranking example. Both routes share the plotter and
statistical tools. The [joint corrected fit](docs/tutorials/CORRECTED_FIT.md)
follows actual JES and pileup variations into a two-channel likelihood.

## Documentation

- [Tutorials in order](docs/tutorials/HOME.md) and [troubleshooting](docs/TROUBLESHOOTING.md)
- [Analysis guide](docs/ANALYSIS_GUIDE.md), [configuration reference](docs/CONFIG_REFERENCE.md) and [API reference](docs/API_REFERENCE.md)
- [Advanced workflows and framework development](docs/index.md)
- [v1.1.0 release notes and migration](docs/releases/v1.1.0/RELEASE_NOTES.md)

RDFAnalyzerCore is distributed under the [MIT License](LICENSE).
