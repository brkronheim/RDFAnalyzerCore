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

Rebuild native executables, extensions, dictionaries and bindings with a matching compiler, ROOT and Python environment. RDFAnalyzerCMS is independently versioned. Core retains the v1.1.0 companion lock and extension API level 1. The exact locked extension built successfully with the 1.2 runtime and passed the configured CPU regression tests. [Compatibility](COMPATIBILITY.md)

## Benchmark evidence

Two companion repositories are being prepared for publication on GitHub. They include the analysis code, updated Coffea implementations and reproduction instructions.

- **`brkronheim/RDFAnalyzerAGC`** benchmarks top-quark-pair reconstruction, BDT inference, and systematic histograms on CMS Open Data. On the same 1.37 million local events, Core 1.2 C++ took 18.08 seconds median wall time and Coffea took 34.08 seconds. Both matched the event counts and all 242 weighted histogram slices. A separate full Core 1.2 run verified 940.2 million events and reproduced the 1,342 merged histogram slices and the fit. [AGC benchmark](../../performance/AGC.md)
- **`brkronheim/RDFAnalyzerCMSIntegrationChallenge`** covers grouped Core and optimized packed Coffea on the full 6.83-billion-entry TTree workload. Both campaigns verified 1,252 weighted histogram slices, including flows and sumw2. The campaigns used 11.68 and 42.87 Condor source CPU-hours, respectively, on heterogeneous hosts with different allocations. The native campaign used the qualified Core 1.2 development runtime. [CMS Integration Challenge benchmark](../../performance/CMS_INTEGRATION_CHALLENGE.md)
