# Native signal analysis starter

Build `native_signal` in a Core checkout or from a Core-only Analyzer SDK.
Use the [native C++ tutorial](https://brkronheim.github.io/RDFAnalyzerCore/tutorials/NATIVE_CPP.html)
for setup, compilation and a complete plot. The project uses standard
CMake targets and can live under its own Git repository.

- `Physics.h` selects and ranks dijet candidates with native, typed functions.
- `analysis.cc` connects the calculation to weights, regions and histograms.
- `CmsRecipes.h` and `corrections.cc` are enabled in a CMS checkout build.
- `author.py` shows a Python-authored numerical kernel for the same ranking.
- `model-cms.yaml` takes the native ROOT templates into the shared fit workflow.

From a run directory with the input fixture and this project's YAML files,
execute your compiled `native_signal config.yaml` and then
`rdf-plot --config plots.yaml`. Edit the physics definitions or add an
observable in `analysis.cc` and rebuild the target.
