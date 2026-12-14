# RDFAnalyzerCore v1.2.0

This release covers all changes since [public v1.1.0](https://github.com/brkronheim/RDFAnalyzerCore/releases/tag/v1.1.0). It adds opt-in strict systematic graphs, expands the installed native SDK, and improves histogram booking, inference and remote processing.

## Systematics and histograms

Enable `strictSystematics: true` in native configuration or `strict_systematics=True` in Python to reject duplicate producers, missing shifted physical inputs and remapping after a consumer has bound an input. Strict correction booking validates argument shapes, reuses compatible scalar and vector input packs, and rejects conflicting output bindings. Existing legacy authoring is supported under its documented binding rules. [Systematic authoring](../../SYSTEMATIC_AUTHORING.md)

Native histogram helpers book ordered nominal and varied actions with signed weights, flows and sumw2. Equivalent filters share selection nodes on the same frame. `rdf::BookHistogramVariationBank` lets an analysis batch related requests once the graph and variation-specific masks are complete. [Histogram authoring](../../CONFIG_HISTOGRAMS.md)

## Inference and remote input

FastForest can emit raw margins alongside probabilities. Probability-based ranking remains the default. Packed-node and folded-model scoring are workload choices. ONNX reuses eligible systematic inference inputs with fewer intermediate row allocations. [BDT contracts](../../BDT_PROVENANCE.md) · [Native inference](../../tutorials/NATIVE_INFERENCE.md)

Standard ROOT remains the default transport. The optional installed XrdAdaptor includes its ROOT dictionary, bounded read and lookahead improvements, and replica recovery. Adaptor IMT uses ROOT slot-owned basket buffers. Next-file lookahead remains serial. Failed reads reject incomplete input coverage, and interrupted opens release their ownership through controlled cleanup. [Adaptor configuration](../../xrd-adaptor.md)

## Authoring, deployment and production

The native C++ tutorials cover standalone analysis projects, calibrated objects, inference, and production. Core-only CPU installs expose `RDFAnalyzer::Core` through CMake and matching Python bindings through the `Python` component. The installed binding and doctor report the build revision and toolchain. Serial Python sessions can recycle at age and RSS admission limits and report per-job process CPU. Sealed analysis provenance and transport telemetry help diagnose staged-worker failures. [Installation](INSTALLATION.md) · [Upgrade guide](MIGRATION.md) · [Production observability](../../PRODUCTION_OBSERVABILITY.md)

Rebuild native executables, extensions, dictionaries and bindings with a matching compiler, ROOT and Python environment. RDFAnalyzerCMS is independently versioned. Core retains the v1.1.0 companion lock and extension API level 1. Coordinated support for the exact lock is pending qualification. [Compatibility](COMPATIBILITY.md)

## Benchmark evidence

The Analysis Grand Challenge exercises reconstruction, inference, histogram variations and statistical agreement across 940 million events on the qualified development runtime. The independent CMS Integration Challenge exercises a selective, systematic-heavy analysis and verified distributed production on 6.83 billion entries using an earlier pinned runtime. The benchmark documentation gives the measured configurations and validation scope. [Analysis Grand Challenge](../../performance/AGC.md) · [CMS Integration Challenge](../../performance/CMS_INTEGRATION_CHALLENGE.md)
