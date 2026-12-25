---
layout: documentation
search_in_content: true
---

# RDFAnalyzerCore documentation

Analyze ROOT event trees with RDataFrame in Python or C++. Use one event
processing graph to produce weighted histograms and systematic variations
for plots, production and statistical fits.

{% include documentation-search.html %}

## Getting started

- [Install and verify RDFAnalyzerCore](GETTING_STARTED.md)
- [Evaluate in an EL9 container](CONTAINER.md)
- [Make your first signal plot and create a project](tutorials/SIGNAL_PLOTS.md)
- [Create a native C++ project](tutorials/NATIVE_CPP.md) or [author in Python](tutorials/AUTHORING.md)
- [Find physics objects and operations](OBJECT_CATALOG.md) and [check CMS compatibility](releases/v1.2.0/COMPATIBILITY.md#cms-source-and-api)

## Beginner tutorials

Follow the [NanoAOD-to-fit series](tutorials/HOME.md) using one local signal
analysis. Start with a branch, build a jet selection, add CMS corrections, and
[produce weighted systematic histograms for multiple samples](tutorials/WEIGHTS_AND_REGIONS.md).

## Common analysis tasks

- [Find a physics operation](INDEX.md)
- [Compile and run a model with systematic histogram output](tutorials/NATIVE_INFERENCE.md)
- [Generator and theory weights](THEORY_WEIGHTS.md)
- [Cookbook](COOKBOOK.md)
- [Troubleshooting](TROUBLESHOOTING.md)
- [Python authoring](PYTHON_AUTHORING.md)
- [Compiled C++ and Python steering](COMPILED_CPP_WORKFLOWS.md)
- [Analysis Guide](ANALYSIS_GUIDE.md)

## Production workflows

- [Run the tutorial on multiple files](tutorials/PRODUCTION.md)
- [Batch and scheduler setup](BATCH_SUBMISSION.md)
- [Dataset manifests](DATASET_MANIFEST.md) and [production status](PRODUCTION_OBSERVABILITY.md)

## Statistical inference

- [Prepare templates and fit with Combine or Rabbit](tutorials/FIRST_FIT.md)
- [Fit joint SR/CR with native CMS shapes and render prefit/postfit plots](tutorials/CORRECTED_FIT.md)
- [Datacard generator](DATACARD_GENERATOR.md) and [nuisance groups](NUISANCE_GROUPS.md)
- [Combine integration](COMBINE_INTEGRATION.md) and [Rabbit integration](RABBIT_INTEGRATION.md)

## API and configuration reference

- [API reference](API_REFERENCE.md), [function catalog](FUNCTION_CATALOG.md) and [Doxygen](doxygen/index.html)
- [Configuration](CONFIG_REFERENCE.md), [histogram configuration](CONFIG_HISTOGRAMS.md) and [validation](CONFIGURATION_VALIDATION.md)
- [Physics objects](PHYSICS_OBJECTS.md), [systematic authoring](SYSTEMATIC_AUTHORING.md) and [region binding](REGION_BINDING.md)
- [Plotting](PLOTTING.md), [output format](OUTPUT_SCHEMA.md) and [metadata](METADATA.md)

## Advanced functionality

- [CMS extension](CMS_EXTENSION.md), [CMS stack reference](CMS_STANDARD_STACK.md) and [tagger working points](TAGGER_WORKING_POINTS.md)
- [Run bundles](RUN_BUNDLES.md), [stitching](STITCHING.md) and [portable statistical models](PORTABLE_STATISTICAL_MODELS.md)
- [Analyzer SDK](ANALYZER_SDK.md), [authoring compatibility](AUTHORING_COMPATIBILITY.md), and [native bindings](PYTHON_BINDINGS.md)
- [ONNX Runtime](ONNX_IMPLEMENTATION.md), [SOFIE](SOFIE_IMPLEMENTATION.md) and [tag and probe](TAG_AND_PROBE.md)
- [v1.2.0 release notes](releases/v1.2.0/RELEASE_NOTES.md) and [migration](releases/v1.2.0/MIGRATION.md)
- [Benchmark and validation reports](performance/README.md)
- [Reference analyses and comparisons](REFERENCE_ANALYSES.md)

## Framework development

Use [Architecture](ARCHITECTURE.md), [Plugin Development](PLUGIN_DEVELOPMENT.md)
and [Compatibility](COMPATIBILITY.md). Find further references in the
[documentation index](INDEX.md) or [search](SEARCH.md).
