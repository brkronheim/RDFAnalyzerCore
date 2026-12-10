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
| Plot your signal sample | [Make your first signal plot](docs/tutorials/SIGNAL_PLOTS.md) |
| Create your own repository | [Create an analysis](docs/tutorials/SIGNAL_PLOTS.md#create-your-own-analysis) |
| Apply JEC, JER and Type-1 MET | [CMS object corrections](docs/tutorials/CMS_OBJECTS.md) |
| Add weights, systematics and regions | [From one plot to an analysis](docs/tutorials/WEIGHTS_AND_REGIONS.md) |
| Scale to many files and samples | [Production](docs/tutorials/PRODUCTION.md) |
| Fit a signal strength | [Prepare templates and fit with Combine or Rabbit](docs/tutorials/FIRST_FIT.md) |
| Look up a specific operation | [Cookbook](docs/COOKBOOK.md) |

## Choose Python or C++

Use Python to configure an analysis and write short C++ expressions for
RDataFrame, with no rebuild when you edit your analysis. The
[signal tutorial](docs/tutorials/SIGNAL_PLOTS.md) starts with three calls after
installation. Here is its smallest histogram:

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

Use [compiled C++](docs/tutorials/SIGNAL_PLOTS.md#compiled-c) if you prefer
typed C++ functions, already have C++ analysis code, or want a standalone
analysis executable. You can also [steer a compiled executable from Python](docs/COMPILED_CPP_WORKFLOWS.md).
Both routes use ROOT and the same framework plotting and statistical tools.

## Documentation

- [Tutorials in order](docs/tutorials/HOME.md) and [troubleshooting](docs/TROUBLESHOOTING.md)
- [Analysis guide](docs/ANALYSIS_GUIDE.md), [configuration reference](docs/CONFIG_REFERENCE.md) and [API reference](docs/API_REFERENCE.md)
- [Advanced workflows and framework development](docs/index.md)
- [Release notes and migration](docs/RELEASE_NOTES.md)

RDFAnalyzerCore is distributed under the [MIT License](LICENSE).
