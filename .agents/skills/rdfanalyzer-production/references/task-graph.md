# Production task graph and staging

The [Snakemake production workflow](../../../../examples/snakemake/README.md)
accepts a sealed era collection or explicit per-era specs.
[campaign.py](../../../../core/python/rdfproduction/campaign.py)
validates the selected era inputs and output ownership before preflight.
The [Python source map](../../../../core/python/README.md) links to the
individual production stages. The [jobs package](../../../../core/python/rdfproduction/jobs/)
separates preparation, staging, submission, monitoring and output validation.
[discovery.py](../../../../core/python/rdfproduction/discovery.py) materializes
input inventories and [executors.py](../../../../core/python/rdfproduction/executors.py)
runs local jobs and dispatches branches to Dask.
[cli.py](../../../../core/python/rdfproduction/cli.py) provides
`inspect`, `preflight`, `prepare`, `smoke`, `submit`, `execute`, `status`, `merge`
and `verify`. Native build receipt checks are in
[build.py](../../../../core/python/rdfproduction/build.py), and
Python launchers are prepared in
[python_runtime.py](../../../../core/python/rdfproduction/python_runtime.py).
Use `plan` for offline inspection, `preflight` for runtime validation and
`prepare` for discovery and staging. Use `smoke` for local representative
jobs when the spec has no Condor sizing pilots. Calibration-enabled specs run pilots
with `submit` or `execute`. Use `verify` to check existing output and merge
receipts. See the [batch-stage contract](../../../../docs/BATCH_SUBMISSION.md#standalone-production-stages)
for initial submission recovery and the supported resume scope.

With `options.file_source` omitted, the production controller selects
mixed discovery when a dataset needs a Rucio DAS lookup or XRootD listing.
Each entry can also provide explicit files. A manifest containing only
explicit files retains direct preparation by default. See the
[mixed manifest example](../../../../docs/DATASET_MANIFEST.md#mix-discovery-sources-in-one-production).

Use `backend: local` to run every prepared partition through the local skim
executor and publish the same verified index used by merge. The
[stitching composition](stitching.md) chains counter production, derivation,
application production, and validation using the verified indexes.
Use [`backend: dask`](../../../../examples/snakemake/README.md#dask-production)
for the same output contract over a shared filesystem. The local cluster
uses the rule's available cores. A configured Dask scheduler manages
its own workers.

The [downstream Snakemake stages](../../../../examples/snakemake/README.md#downstream-analysis)
bind histogram refills to the verified skim files, publish job manifests,
and hand those manifests to the shared merge, plot, datacard and fit services.
The `fit_diagnostics` rule checks the fit receipt and renders the saved
backend diagnostics through
[diagnostic_plots.py](../../../../core/python/statistical_inference/diagnostic_plots.py).
Start the standalone workflow at a [completed product](../../../../examples/snakemake/README.md#starting-from-completed-products), including verified skim indexes, native histogram inputs, a datacard, or a fit receipt.

For completed-output partial merges, `partial_merge.py --sparse-only` skips
legacy TH1 expansion while retaining the shared metadata merge, physical-axis
validation and companion artifacts. The generic compatibility default still
extracts TH1s; the vjet `mergeResults.sh` wrapper chooses sparse-only by default
and accepts `--extract-histograms` for compatibility. An explicit
`--sparse-only` cannot be combined with `--nominal-only`.

For sealed analysis inputs use [run bundles](../../../../docs/RUN_BUNDLES.md):
[run_bundle.py](../../../../core/python/run_bundle.py) owns publication,
asset closure, verification and execution identities;
[run_collection.py](../../../../core/python/run_collection.py) owns isolated
child names and bounded concurrent launches. Collections are not job bundles.
Sealed staging uses declared assets, not a live ancestor `aux/` directory.
Changed execution identities require a new run name; never bypass the check
by deleting identity records from an active run.

[partial_merge.py](../../../../core/python/partial_merge.py) adapts completed
monitor entries to the shared metadata merger and records snapshot membership.
[analysis_inputs.py](../../../../core/python/analysis_inputs.py) resolves one
dataset representation and normalization from the consumed input counters.

Inspect whole-workflow readiness and scheduler lineage with the
[production observability CLI](../../../../docs/PRODUCTION_OBSERVABILITY.md).
