# RDFAnalyzerCore v1.2.0 candidate

Runtime pin `08117ac48ab63f5b2ae21485c8a06dc1f330a3f1`. The comparison baseline is v1.1.1 at `423daba36b6ac02c39800c140e787e36ffc2845a`. The tested CMake package still reports `1.1.1`. Use the exact Git pin to identify this SDK.

## Systematics and histograms

The native histogram helpers reuse resolved selection filters within a booking frame. `rdf::BookHistogramVariationBank` books checked requests on a completed graph and returns actions in request order, then variation-label order. Register physical shifts and variation-specific masks before booking when events can migrate into or out of a selection. Existing interleaved booking and legacy graph definitions remain supported. The bank preserves signed weights, flows and sumw2. [Histogram configuration](../../CONFIG_HISTOGRAMS.md) · [Systematic authoring](../../SYSTEMATIC_AUTHORING.md)

A 5,330-action, 64-variation booking stress workload went from 12.69 to 8.40 child CPU seconds. On the official medium AGC graph, the bank alone had no repeatable whole-worker gain. The local extended kinematic test exercised shifted acceptance and inference at 16, 32 and 64 states. [Stage-two measurements](../../performance/v1.1.2-stage2.md) · [Qualification](QUALIFICATION.md)

## Native and Python compatibility

Rebuild downstream native executables and plugins when upgrading. Header and class layout changes affect the C++ ABI. Build and load analysis code, dictionaries, and Python bindings against one SDK with its compatible compiler, ROOT version and C++ standard. Keep deployment libraries and rootmaps together. Python consumers need the matching Python SOABI and the Numba/llvmlite pair for native CFunc authoring. [Build and installation](INSTALLATION.md)

The Python `AnalysisSession` adds serial job-admission controls for age and resident memory. It reuses process-local compiled signatures and can recycle a worker at job boundaries. Each job owns a new graph and its metadata and result paths. Sealed deployment configs can carry verified analysis provenance. Use the existing acceptance and retry machinery to commit source coverage once. The longer native jobs showed too little benefit to promote the persistent native prototype. [Python production diagnostics](../../PRODUCTION_OBSERVABILITY.md)

## Remote input

Standard ROOT remains the default. The Analyzer SDK can include the XrdAdaptor and its ROOT dictionary, or be built without an XrdCl dependency in the SDK link closure. The adaptor uses bounded read windows, cached prefixes and private payload admission. It can recover a failed or stalled request using an equivalent replica. Demand-read failure propagates as incomplete source coverage before the ROOT reader decodes an invalid basket. The latest cleanup fix closes interrupted opens while the ROOT handle still owns the transport and preserves slot-specific registration.

Serial adaptor next-file lookahead can help sequential remote jobs. Under IMT, adaptor input uses ROOT-owned per-slot basket buffers. Master-chain optimizations and next-file lookahead are serial. At 80 ms RTT on the private 6.95-million-event fixture, the fixed eight-thread adaptor took approximately 68–69 seconds in the clean combined comparison, versus 664–673 seconds for the earlier adaptor. Standard ROOT took 60–65 seconds. Physics outputs agreed. In the 30.3-million-event WAN matrix, the serial lookahead lane took 82–94 seconds versus 97–101 for standard ROOT at similar CPU. The equally configured adaptor lane without lookahead took 99–100 seconds. [Transport options](../../xrd-adaptor.md) · [Qualification](QUALIFICATION.md)

## Inference

Use `BDTManager::applyBDTWithMargin(model, marginColumn)` to emit a distinct raw-margin column alongside the existing probability column. The AGC analysis selects this contract with `agcRawRanking=true`. Probability ranking remains the compatibility default. Carry the same contract through model gates, candidate reduction, and the reference implementation. Disabled margins are negative infinity. Rank an exact raw tie by the first candidate in the canonical input order. A rounded probability can collapse two distinct margins and change the selected candidate.

Packed model layout and folded inference remain workload choices. The official 1.33-million-event local AGC test held the graph and histogram bank fixed and measured 29.48 seconds of whole-worker CPU with separate scoring, 26.78 with packing alone, 25.10 with folding alone and 23.13 with both. The combined reduction was 21.5%. The separately measured packed scoring kernel improved by 8–9%. Packed scoring places each split's feature, cut and branch indices together and preserves the existing tree and float accumulation order. `applyFoldedBDT` uses one shared row matrix, selects the enabled model, and produces one probability vector. It removes the disabled model's intermediate score vector and the fold-selection step. The integrated trials include those reductions in projection and allocation work. Results for shallow and truncated models varied.

Systematic ONNX reuse reduces intermediate row transport and allocations. In a two-model, 64-state particle fixture, linked C++ allocation calls fell from about 25,000 to 2,300. CPU improved in the one-thread high-uniqueness fixture and was effectively flat in the four-thread counterpart. Model output order, masks, and shifted rows are exercised by the inference regressions. [Qualification and limits](QUALIFICATION.md)

## Full-inventory validation

Each matched AGC lane processed 787 files and 940,160,174 events. All 1,342 merged slices and the common profile-likelihood results passed their validation. The standard-ROOT native candidate used 11.79% less child CPU than frozen v1.1.1. Fully accounted persistent Python used 2.59% less child CPU. The serial adaptor saved 6.42% elapsed time relative to the standard-ROOT candidate with essentially equal CPU and higher observed peak memory. [Full measurements and receipts](QUALIFICATION.md)
