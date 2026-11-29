# Prepared V+jets joint-row collections

Use the [installed Boundary D workflow and preflight](../../../docs/PERSISTED_PRODUCTS.md)
to plan whole-source capture and replay. The per-file NanoAOD source and
each prepared partition retain their own identities within the accepted shard.

## Prepare each source once

Import the file once with
*python3 -m rdfproduction.prepared_input import-source FILE STORE SCOPE SCOPE_ID*.
Retain its source attestation pin. Run
*python3 -m rdfproduction.prepared_input bind-range STORE SOURCE_PIN RANGE_SCOPE RANGE_SCOPE_ID LEASE.json*
to write a compact range lease. The controller's *ledger_inputs* helper
derives the scopes from one independently pinned ledger snapshot. Every
range belongs to a sealed controller root.

A work request uses *rdf-vjet-joint-request-v2* and carries absolute
*stage*, *worker*, *template*, *scope*, *store* and *lease* paths, the
template's *source_locator*, and the independent *scope_id* and *lease_id*
pins. The worker template supplies the sample, era, Events tree and matching
half-open bounds. Capture reads through the held file descriptor. Reimport
restored bytes to mint a new local source proof after relocation or reboot.
Content-identical copies retain the scientific source ID.

[PreparedSource.snakefile](PreparedSource.snakefile) illustrates preparing
request files. The plan has *root*, optional *source_root*, *sources* and
*partitions*. Key source declarations by prepared source ID with *replica*,
*scope* and *scope_id*. Key each partition by controller partition ID with
*source*, *scope*, *scope_id*, *stage*, *worker* and *template*. For a
plan revision retain the source declarations and write a fresh request
generation. Reimport a changed physical store instead of editing its proof.

A current exceptional range request captures a
*rdf-vjet-joint-rows-v2* product. The whole-source workflow can admit a
mixture of current whole-source and exact prepared ranges. The newly
accepted index carries the complete coverage and independent generation
pins. Join physical event keys using the witness's shard ID and prepared
source identity.

## Historical studies

The copy-per-range corpus, warm sequences, shared-graph capture and
per-interval qualification DAG are preserved in the
[historical qualification reports](../README.md#historical-studies).
Use their pinned revisions or sealed readers to reproduce them.
Optional verified transport grouping remains available for qualified
prepared-range archives.
[Transport measurements](../../../docs/reviews/joint-row-product-20261128/TRANSPORT-POLICY.md)

## Run terminal replay in batches

Use [ReplayBatches.snakefile](ReplayBatches.snakefile) for local parallel replay of a
single accepted sample. Supply a JSON or YAML config with:

- `index` and externally pinned `index_id`
- `products_root`, `projector`, and its pinned `projector_sha256`
- `edit`, using the same terminal-edit syntax as aggregate replay
- new `plan` and `output` directories for each terminal request, and a `partials` directory
- optional `max_shards` and `target_bytes`, defaulting to 5 and 6,000,000

```bash
snakemake --cores 2 --snakefile examples/persisted-boundaries/partition-set/ReplayBatches.snakefile \
  --configfile replay.yaml
```

The checkpoint verifies the pinned index and greedily packs its accepted
partitions in canonical source/range order. An oversized shard runs alone.
A batch may cross source files within a sample. Each task verifies just its own
product bytes and emits ordered edited contributions. Rerunning an interrupted
workflow with the same config retains valid completed batches. The final replay
checks the task pins and reduces in canonical partition, event and lane order.
The replay science ID is stable under batch layout changes. The execution plan
and partial receipts identify the concrete batches.

Ordered contributions reproduce sequential signed bin contents and sumw2 exactly.
Their size follows selected fills and can exceed the input size for broad edits.
Use direct dataset replay for a small local dataset when one task is sufficient.
See the [shard sizing and replay qualification](REPLAY-GRANULARITY-REPORT.md).

## Plan and capture production shards from whole sources

Use [WholeSources.snakefile](WholeSources.snakefile) to group complete immutable
prepared files for one sample and era. Each capture builds one single-slot
graph over its accepted source chain and publishes one independently attested
TTree. The scientific shard lists every accepted file and controller range.
A file already covered by several accepted controller intervals can still
enter one whole-source shard. Explicit exceptional ranges use the existing
range capture path.

The workflow config supplies:

- `controller` and `controller_plan_id` for the accepted SQLite interval plan.
- `inventory` and `inventory_id` for the path-independent source inventory.
- `requests` and `requests_id` for the map from accepted controller partition
  ID to `{request, request_id}`. Use the existing prepared-source requests.
- `upstream_id` from the current verified request lock, computed by
  `joint_rows_whole.upstream_id(lock)`.
- `policy`, a fresh `run` directory, and a persistent `products_root`.
- Optional `previous_plan` and `previous_dataset` records with `path` and
  independently retained `id`. Stable membership keeps unchanged accepted
  generations. Supply `recapture_shards` to rebuild named shards in a new run.

A hard interruption can leave the original destination's publication lock.
Keep that incomplete generation separate. Retry its pinned task with
`python3 -m rdfproduction.joint_rows_whole capture TASK TASK_ID NEW_GENERATION`,
then publish an explicit generation selection with the completed siblings
and the newly verified product.

```bash
snakemake --cores 2 --snakefile examples/persisted-boundaries/partition-set/WholeSources.snakefile \
  --configfile whole-sources.yaml
```

Use the published index pin for direct replay with
`python3 -m rdfproduction.joint_rows_whole_dataset replay INDEX INDEX_ID PRODUCTS PROJECTOR PROJECTOR_SHA256 EDIT DESTINATION`,
or supply that same accepted index to [ReplayBatches.snakefile](ReplayBatches.snakefile)
for parallel tasks. Direct replay is preferred for a small local dataset.
The scientific reduction order is the sealed shard order, then file digest
and entry order within each shard. Operational replay batching preserves
that order. Compare a revised scientific packing plan with fresh execution in
its declared order to preserve exact binary64 arithmetic.

See the [planner contract](WHOLE-FILE-SHARD-PLANNING.md) and
[whole-source production qualification](WHOLE-SOURCE-PRODUCTION-REPORT.md).
