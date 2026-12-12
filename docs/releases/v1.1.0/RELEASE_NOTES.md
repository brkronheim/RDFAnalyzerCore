# RDFAnalyzerCore v1.1.0

These notes cover the changes since Core `v1.0.0`. Core v1.1.0 pairs with
RDFAnalyzerCMS 1.1.0 at the exact commit recorded in
[the extension lock](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/extensions/cms.lock.json). See
[installation](INSTALLATION.md), [migration](MIGRATION.md) and the
[CMS changes since its v1.0.0 tag](https://gitlab.cern.ch/bkronhei/RDFAnalyzerCMS/-/blob/rdfanalyzer-v1.1.0/docs/RELEASE_NOTES_v1.1.0.md).

## Inference and systematic histograms

- Ordinary ONNX evaluation now packs the actual feature columns for each
  registered variation. A feature-only shift reaches the score even
  when the run gate stays nominal. Varied gates still control whether
  inference runs for their respective score columns.
- Eligible ONNX models now batch enabled variations of one event by
  default. The default path requires dynamic leading tensor axes and
  a scalar score per output tensor per row. Packed inputs that match
  bit for bit share a result. Each variation retains its gate, sentinel
  and score column. Weight-only variations that leave model inputs and
  gates unchanged add zero inference rows. Set `systematicBundle: off`
  to compare with independent inference or use a batch-sensitive export.
  An explicit bundle mode remains available for compatible fixed batches.
  See [ONNX inference](../../ONNX_IMPLEMENTATION.md#same-event-systematic-inference).
- SOFIE accepts a batch callable alongside the compiled scalar callable.
  Batch-capable registrations use the same grouping, exact-input reuse
  and gate behavior. Existing scalar registrations still evaluate each
  enabled variation independently. See
  [SOFIE systematic inference](../../SOFIE_IMPLEMENTATION.md#systematic-variations).
- Region-bound ND histograms now use the varied region predicate for
  each systematic fill. Observable-only shifts fill their own bins
  when the event weight and membership stay nominal. Previous results
  can differ in both visible yields and underflow or overflow. The
  native inference tutorial exercises varied scores, migration between
  selection regions and weighted variances with one and two threads.

## Calibration validation and weights

- `calibrationFailurePolicy` defaults to `error`. Covered correctionlib
  evaluation failures and invalid fixed-working-point efficiency or
  scale-factor ratios stop the worker. Use `warn-unity` explicitly to
  reproduce historical fallback for covered cases. Valid payload
  defaults and clamping remain available. An empty collection retains a
  neutral weight product. The effective policy is recorded in provenance.
- A correction binding can require exact category keys even when the
  JSON supplies a category default. This catches mismatches such as a
  variation or working-point label falling through to an unrelated
  default. Correction provenance records resolved paths, SHA-256
  identities, keys and inputs. Output merges check those identities for
  compatibility. See [correctionlib bindings](../../CORRECTION_BATCHES.md).
- `genWeightFailurePolicy: error` is an opt-in check for enabled LHE
  scale, PDF and parton-shower families. It rejects required missing
  inputs and invalid evaluated members for the configured layouts.
  The legacy behavior remains the default. Choose the generator-weight
  convention and the matching normalization denominator for the sample.
- The efficiency workflow measures pass and fail populations, exports a
  correctionlib efficiency map and applies fixed-WP event weights to
  passing and failing objects. Export validates axis compatibility.
  The worked native example verifies a controlled efficiency and its
  use in a weight. See [tagger working points and weights](../../TAGGER_WORKING_POINTS.md).

## Input and production reliability

- Optimized ROOT tree caching is enabled by default where supported.
  Sequential XRootD-adaptor reads can use next-file lookahead on the
  compatible shared transport. The input guard detects recognized
  foreground basket and file-open failures before a job reports
  successful completion. The migration guide lists the cache controls
  for comparisons with v1.0.0.
- Production handles recognized Condor holds before checking output
  integrity. Metadata validation reads multiple counters through one
  file open. `rdfproduction prune-inputs` can produce a new manifest
  from reviewed whole-input exclusions and a verified output index.
  Keep the original manifest and coverage evidence with the campaign.
- Discover Rucio DAS entries, XRootD directories and explicit file lists
  in one production. When `options.file_source` is omitted and a dataset
  needs a DAS lookup or directory listing, the controller selects mixed
  discovery. File-only specs keep direct preparation by default.
  Rucio file groups and replica hints remain available to partition
  planning. A private sample with known file URLs can skip directory
  listing. See [mixed discovery](../../DATASET_MANIFEST.md#mix-discovery-sources-in-one-production).
- These changes extend the existing Snakemake production workflow.
  See [production configuration and operation](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/examples/snakemake/README.md)
  and [input caching](../../INPUT_CACHE.md).

## Authoring, plotting and fits

- The onboarding path runs from a credential-free first ROOT plot to
  analysis authoring, production and fits. It includes a Core SDK
  native C++ starter, a checkout-linked CMS starter and Python routes
  for graph orchestration, compiled steering, JIT and Numba. The
  generic object, correction and weight guides link to the owning CMS
  documentation for campaign-specific recipes.
- The native inference example produces systematic ND histograms and
  renders selected projections in PNG and PDF. The frontend benchmark
  compares matched ROOT workloads and separates startup, deferred
  compilation, first execution and repeated loops. The same-event
  inference changes were tested for correctness. Production throughput
  was not remeasured for this release candidate.
- Combine and Rabbit tutorials cover a shared joint signal/control-region
  model with signed weights, varied templates and expected-data checks.
  Fit plots support per-process predictions and a correlated total
  uncertainty. The Rabbit reader can use saved compatible per-process
  predictions alongside the inclusive fit summary without refitting.
  Matched-likelihood configurations are explicit in the examples.
- Core now exposes the release version in package and runtime metadata,
  including `rdfanalyzer.__version__` and `rdf-plot --version`. The
  supported installation path and qualification runtime are documented
  in the [source and runtime pins](SOURCE-PINS.json).

## CMS companion and compatibility

The companion adds campaign-specific EGM and DeepTau coverage, object
propagation into the opt-in raw Type-1 PUPPI MET reconstruction, stricter
tagging and trigger setup, and corrected selected-jet or muon inputs to
covered weights. The campaign matrix, payload and working-point limits,
and remaining analysis choices live in the CMS repository. See the
[CMS release notes](https://gitlab.cern.ch/bkronhei/RDFAnalyzerCMS/-/blob/rdfanalyzer-v1.1.0/docs/RELEASE_NOTES_v1.1.0.md)
and [CMS physics scope](PHYSICS_REVIEW.md).

The integration API remains at level 1. Rebuild native analyses and
extensions against the matched pair. The expanded CMS configuration
structs retain the v1.0.0 field order with new members appended. Recheck
systematic histograms, calibration identities and fit inputs before
mixing v1.0.0 and v1.1.0 results. See [migration](MIGRATION.md).
