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
- Split descendants are refused until prepared-input authority exists for them. Multiple files require a common `post_job` normalization contract and a separate sample denominator. Real qualification covered multiple ranges of one file, using deferred normalization. The captured scope sets `sample_complete` to unknown. No conclusion about full sample coverage follows from a complete prepared subset.

## Recapture and release

Withdraw the exact accepted product with `joint_rows_dataset withdraw "$ledger" "$partition_id" --expect-plan "$plan_id" --expect-product "$old_product_id" --reason "$reason"`. This keeps the old acceptance and reason as history and reopens that partition. Dispatch, capture and publish a new immutable generation. An old accepted attempt or withdrawn artifact cannot come back through re-delivery. Other accepted generations remain unchanged. A global physics dependency change invalidates all consuming products. A different sealed plan (including a replaced source or range) needs new authority. Cross-plan carry-forward is outside this version.

Seal release intermediates by archiving the index, accepted product members, executable and runtime identities, terminal edit, replay receipt, and its independent reference. An index may identify read-only recovery copies elsewhere. It does not make a mutable URL an archive. Development captures can be evicted and repaired. For the first release, use one TTree per accepted partition on local storage. CERN EOS distinct-object measurements are a separate transport qualification. See the [qualification report](REPORT.md).
