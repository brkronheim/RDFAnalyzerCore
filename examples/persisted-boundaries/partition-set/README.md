# Prepared partition sets for V+jets joint rows

Use this opt-in workflow when the terminal edit is expressible in stored coordinates, lanes, weight components, or event keys. Each accepted prepared interval contributes one ordinary Boundary D TTree and its v1 product evidence. The supported aggregate replays those TTrees into a single terminal bank without reopening NanoAOD.

## Capture and publish

Prepare and seal controller root intervals for one sample. Plan each per-interval capture with the controller's prepared input scope and a single RDF slot. Keep a JSON Lines file in controller root order (`sample, file_id, start`). Each row contains `partition_id`, an absolute `request` locator, and the SHA-256 `request_id` of the resolved scope and upstream lock. Retain both the controller plan digest and the independently prepared request-table digest. The Python helper `joint_rows_dataset.request_set_digest` computes the latter over the ordered partition and request pins.

The controller owns dispatch and attempts. Run `rdfproduction.joint_rows capture` for each selected interval or use [Dataset.snakefile](Dataset.snakefile). Candidate receipts have the three request fields and add `attempt_id`, an absolute `product` directory, and the `product_id`. Pin the candidate list at intake. The adapter checks the dispatched attempt, exact source and interval, product bytes, plan authority, and current request before accepting it.

```bash
python3 -m rdfproduction.joint_rows_dataset admit "$ledger" candidates.jsonl \
  --expect-plan "$plan_id" --expect-candidates "$candidate_sha"

python3 -m rdfproduction.joint_rows_dataset publish "$ledger" requests.jsonl index-v1 \
  --expect-plan "$plan_id" --expect-requests "$request_table_sha" --products-root "$products"

python3 -m rdfproduction.joint_rows_dataset verify index-v1 \
  --expect "$index_id" --products-root "$products"

python3 -m rdfproduction.joint_rows_dataset replay index-v1 replay-v1 \
  --expect "$index_id" --products-root "$products" --projector "$vjet_joint_projector" \
  --expect-projector "$projector_sha" --edit '2,1,1,*,3' --witness
```

Use the `index_id` returned by publication as an external pin for later reuse. The operator supplies the product root once, independent of the shard locators in the index. Publication fully verifies each accepted product and its live request. The optional standalone audit re-derives each semantic proof. Replay checks the external index pin and digests of all product members, including the captured dependency evidence, then checks TTree bytes again after use. The published index carries the result of the full semantic verification, so replay can avoid rebuilding the plan for each shard. Treat the product root and the projector as immutable during the run.

The Snakemake example accepts configuration keys `ledger`, `plan_id`, `requests`, `requests_sha256`, `products_root`, `projector`, `projector_sha256`, `index`, `projection`, and optional `edit`, `approval` and `dispatch`. The dispatch JSONL has the `partition_id` and `attempt_id` pairs assigned by the controller. Give each accepted generation set a fresh index and projection path. Snakemake schedules the supplied captures and the downstream scientific rules. It does not reserve attempts or decide which generation is accepted. Fulfilled candidates can be re-admitted idempotently after a publication failure. Treat the sealed request input and snapshots as immutable DAG inputs. Reuse an already published index through the pinned replay command.

## Identity, coverage and reduction

- The controller partition ID binds sample, immutable input bytes, tree, half-open range and scientific campaign. The existing D product ID binds the prepared scope, physical lane order, dependency closure, schema and capture bytes. On-disk paths, submission order and scheduler attempt IDs have no effect on the dataset's scientific ID.
- Publication streams the controller's sealed roots in canonical order. It rejects ambiguous claims, overlaps, changed scopes, incompatible schema/lanes or physics contracts, and missing required roots. A deliberately disjoint prepared set is supported within the pinned declared scope. A missing interval inside that scope can be published only once it is terminal and has an explicit approval binding the controller's exact omission digest and reason. The receipt preserves the omission. It applies no renormalization.
- The dataset ID includes the pinned plan, request pins, canonical scientific membership, accepted product IDs, coverage and reduction contract. The transport index ID additionally protects member order, relative locators and accepted attempt evidence. Copying an unchanged directory layout to a new product root preserves both.
- The projector visits each file once in canonical file/entry-range order, reads its rows in capture order and accumulates count, signed sum and sumw2 per fill into one bank. This avoids rounding from independently reduced shard histograms. The optional witness exposes physical `(run,lumi,event)` keys with their partition identity. The default replay retains one open TTree and the accumulated cells. The native reader retains linear-sized file-index metadata. Event witness mode additionally retains event keys for the audit.
- Split descendants are refused until prepared-input authority exists for them. Multiple files require a common `post_job` normalization contract and a separate sample denominator. Real qualification covered multiple ranges across two source files, using deferred normalization. The captured scope sets `sample_complete` to unknown. No conclusion about full sample coverage follows from a complete prepared subset.

## Recapture and release

Withdraw the exact accepted product with `joint_rows_dataset withdraw "$ledger" "$partition_id" --expect-plan "$plan_id" --expect-product "$old_product_id" --reason "$reason"`. This keeps the old acceptance and reason as history and reopens that partition. Dispatch, capture and publish a new immutable generation. An old accepted attempt or withdrawn artifact cannot come back through re-delivery. Other accepted generations remain unchanged. A global physics dependency change invalidates all consuming products. A different sealed plan (including a replaced source or range) needs new authority. Cross-plan carry-forward is outside this version.

Seal release intermediates by archiving the index, accepted product members, executable and runtime identities, terminal edit, replay receipt, and its independent reference. An index may identify read-only recovery copies elsewhere. It does not make a mutable URL an archive. Development captures can be evicted and repaired. For the first release, use one TTree per accepted partition on local storage. CERN EOS distinct-object measurements are a separate transport qualification. See the [qualification report](REPORT.md).

## Reuse verified sources across ranges

Import the file once with `python3 -m rdfproduction.prepared_input import-source FILE STORE SCOPE SCOPE_ID`.
Retain the returned source attestation pin. `bind-range STORE SOURCE_PIN RANGE_SCOPE RANGE_SCOPE_ID LEASE.json`
checks the live file and writes a compact lease. Use the controller's `ledger_inputs` helper to derive
all range scopes in two streaming passes over one pinned ledger snapshot. The scope for an individual
lease must be an independently pinned, sealed controller root. A shared capture request uses
`rdf-vjet-joint-request-v2` and replaces `store_id` with the absolute `lease` path and its `lease_id`.
The source path and attestations remain local to one boot and filesystem. Reimport a restored source to
mint new local attestation pins. Content-identical copies keep the same scientific source ID.

[PreparedSource.snakefile](PreparedSource.snakefile) accepts a `prepare_plan` with `root`, optional
`source_root`, `sources` and `partitions`. Key sources by prepared source ID with the source replica,
a scope file, and its SHA pin (`replica`, `scope`, `scope_id`). Use a stable file-level declaration for
each source. Key partitions by controller partition ID with `source`, `scope`, `scope_id`, `stage`,
`worker`, and `template`. The workflow emits requests for the existing dataset capture workflow.
For a revised plan, change the request output `root` and keep the pinned `source_root` and its
source declarations. A missing or changed physical store fails validation. Import a new immutable
store and pin instead of editing the existing proof.

A shared-source artifact can be carried into a revised plan within the same controller campaign
when the partition ID, source, range, and live dependencies match. Accept the artifact in the new
controller ledger and publish the revised index. The artifact still records its original plan, and
the revised index binds the checked request. Partition IDs stay source-scoped. Join physical event
keys via the witness's partition ID and the index's `file_id` (`SHA256#tree`) or prepared source ID.
Do not infer global uniqueness from a bare event triple.

For a bounded group of disjoint captures using the same shared source and one-slot `post_job`
settings, use the V+jets worker with sequence support:

```bash
python3 -m rdfproduction.joint_rows_batch requests.json result.json
```

Supply a JSON array of `request`, independently computed `request_id`, and `destination` records.
The runner sorts the ranges for processing and verifies each completed capture. A failure leaves
verified earlier outputs available. Use the per-member report to admit successful attempts and retry
failed or unfinished ones. Run single-piece repairs through the ordinary capture command. The batch
limit is ten, with one RDF graph and one exact output per range. The controller continues to own
attempts and acceptance.

For repeated remote full-set replay, the [verified transport package](../../../docs/reviews/joint-row-product-20261128/TRANSPORT-POLICY.md)
can carry unchanged partition TTrees in ZIP_STORED objects. Keep scientific products and their
attestations independently addressable. See the [shared-source qualification](SHARED-SOURCE-REPORT.md).

## Capture compatible ranges in one graph

Set `shared_capture: true` in the dataset workflow to use the V+jets worker
built with `--capture-shared` support. The workflow groups its existing
dispatched requests by prepared source, sample, era, worker, staged resources,
and physics settings. Every request still pins its exact range and full
dependency lock. Only groups of two to ten adjacent, single-slot,
post-job ranges share a graph. Gapped compatible groups use bounded process
reuse. A single range uses the ordinary independent path. Each workflow
receipt records the mode and reason.

The shared worker books the original joint physics action, one executable
half-open entry gate for each partition, and the corresponding lazy TTree
Snapshot, count and signed moment aggregation. A leaf independently binds
the requested partition to that Snapshot's actual action, its gate and
operator inputs, and the original physics producer. Capture checks the
physical event keys at the recorded absolute entry positions and the number
of saved rows against the completed gated count. The scoped histogram is
produced on that same gate. The common span's configuration and metadata
are kept with the execution proof. The per-range worker configuration
records the effective independent request.

Replay verifies the partition's scientific closure, byte inventory and
recorded execution proof. The immutable product ID identifies the exact
files including operational evidence. The decoded scientific ID binds the
source, partition, range, scoped dependency digest, schema and decoded rows
without the execution grouping. Source and dependency changes still invalidate
the affected partition. The common compressed plan and execution metadata
can share a physical inode. Each product owns a reference for independent
restoration and a campaign stores identical objects once.

If the shared event loop fails, none of its outputs qualify. If an output
fails after the loop completed, other independently validated leaves can be
admitted. Snakemake tracks the group receipt and avoids owning the individual
output directories as disposable outputs of that job. Resume via the controller
with a fresh attempt for each missing or rejected leaf. Existing accepted
partitions remain addressable.

For directed local qualification the same wrapper is available as
`python3 -m rdfproduction.joint_rows_shared REQUESTS.json REPORT.json`.
The input uses the same records as bounded process capture. The
`--allow-sparse` investigation switches on a diagnostic span scan.
It emits timings and publishes no product.

See the [shared-graph qualification](SHARED-GRAPH-REPORT.md).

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
