# RDFAnalyzerCore v1.1.0

These notes cover the changes since Core `v1.0.0`. Core v1.1.0 pairs with
RDFAnalyzerCMS 1.1.0 at the exact commit recorded in
[the extension lock](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/extensions/cms.lock.json). See
[installation](INSTALLATION.md), [migration](MIGRATION.md) and the
[CMS changes since its v1.0.0 tag](https://gitlab.cern.ch/bkronhei/RDFAnalyzerCMS/-/blob/rdfanalyzer-v1.1.0/docs/RELEASE_NOTES_v1.1.0.md).

The v1.0.0 baseline already provided Snakemake, sealed run bundles, split
and retry coverage checks, and optional CMS discovery. v1.1.0 adds
per-dataset discovery, changes how eligible inference and input I/O run by
default, and fixes systematic propagation that can change analysis outputs.
See the [v1.0.0 notes](../v1.0.0/RELEASE_NOTES.md) for the earlier production
qualification.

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

## Sample discovery and partition planning

In v1.0.0, the production spec selected one discovery backend for the run.
In v1.1.0, leave `options.file_source` unset for a manifest that includes
DAS datasets or XRootD directories. The controller selects mixed discovery
when a lookup is needed. Each dataset supplies its own input.

| Dataset entry | v1.1.0 discovery behavior |
| --- | --- |
| Nonempty `files` | Use the listed files directly, including private URLs for files whose directory cannot be listed. This takes precedence over discovery fields. |
| `xrdfs_path` | List the remote directory. The dataset's `xrdfs_server` can override the production default. The spec controls the listing pattern and recursion. |
| `das` dataset path | Query Rucio through the registered provider. Retain replica hints and file groups for partition planning. |

With a file-only manifest, the default remains direct preparation.
Use `file_source: manifest` for partitioning a prelisted inventory.
Explicit `file_source` settings take precedence, including `opendata`
for Open Data record lookup and single-source modes for existing named
inventories. Mixed mode also supports named inventory reuse when each
dataset's discovery inputs match. A failed source lookup stops
preparation before the pending inventories are published. Histogram
refills use the verified skim files as their input.
See the [mixed-manifest example](../../DATASET_MANIFEST.md#mix-discovery-sources-in-one-production)
and [production guide](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/examples/snakemake/README.md).

## Input and production reliability

- Optimized ROOT tree caching defaults to enabled for eligible
  single-threaded primary chains. Sequential reads through the XRootD
  adaptor can warm up the next file on the compatible shared transport.
  The input guard detects recognized foreground basket and file-open
  failures before a job reports successful completion. See
  [input caching](../../INPUT_CACHE.md).
- Production handles recognized Condor holds before checking output
  integrity. Metadata validation reads multiple counters through one
  file open. `rdfproduction prune-inputs` can write a new manifest for
  reviewed whole-input exclusions using a verified output index. The
  original manifest and coverage evidence identify the input change.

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
  compilation, first execution and repeated loops.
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

## Local release verification

- The combined Core/CMS build passed all 158 CTest entries at executable
  candidate `00f9c9b56cff`, with CMS pinned to `3f4712aea1bb`.
- The default-discovery regression prepared four job configs for one
  manifest with a Rucio sample, an XRootD directory and an explicit file
  URL. It checked the final file lists, Rucio grouping and replica hints.
  Catalogue queries and remote listings were mocked. Tests also
  exercised explicit mode selection, matching named inventories and
  refill input binding.
- The inference checks cover varied scores, the scalar fallback, and
  SOFIE reuse of duplicate input rows. The native histogram tutorial
  checked results at one and two threads. This qualification measured
  correctness. Production throughput for the new inference path remains
  unmeasured.
- The Python module and the plotting CLI reported version 1.1.0. A fresh
  local checkout materialized the exact CMS commit from the lock.
