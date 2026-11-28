# Persist admitted V+jets joint-response rows

Use the optional joint-row product when you expect at least two terminal projections from stable object definitions, admission and reconstruction. The product stores one row per admitted physical event in a ROOT TTree. Each row carries the run, lumisection and event, and an ordered packet of existing lane, row and component coordinates and signed weights. The capture records coverage, ROOT worker metadata and the full structural plan. An RDF entry token is retained for diagnostics.

The supported v1 scope is one staged local Events file and one contiguous prepared interval, with unique physical event tuples for admitted rows. The qualified path uses the compact V+jets joint campaign, ordinary skimming disabled, pinned Core/CMS/analysis code, and a stage with its CMS and analysis resources. The release qualification uses ROOT 6.40.04. Build the V+jets `vjet_joint_projector` target, or use the installed executable. Capture also needs PyROOT, uproot, NumPy, Awkward and PyYAML in the resolved worker environment. Portable product verification uses Python without those packages. Projection uses the native project executable.

## Prepare and capture

Obtain the input scope from an independently accepted campaign release or controller plan. The documented operator pin is also available for explicitly identified development inputs. Import the source once into a private local store. See the [prepared-input trust contract](../../docs/INPUT_SCHEMA_PREFLIGHT.md) for how the store, descriptor lease and receipt distinguish trust in a local inode from trust in the scientific input identity.

```bash
scope_id=$(python3 -m rdfproduction.prepared_input campaign-scope \
  "$PARENT_CAMPAIGN" "$PARENT_ID" "$DATA_MEMBER" "$SCOPE_JSON" --range 0 20000)
store_id=$(python3 -m rdfproduction.prepared_input import "$NANOAOD" "$STORE" "$SCOPE_JSON" "$scope_id")
```

Use this request shape with absolute host paths. The resolved JSON worker template supplies the sample, era, Events tree and matching half-open interval. `source_locator` is the source named by that template. The worker receives the verified imported file through a held descriptor. Any resource resolved by the worker must be staged. Trigger recipe paths are resolved from the worker's bundle directory, including paths outside its usual assets directory.

```json
{
  "schema": "rdf-vjet-joint-request-v1",
  "stage": "/absolute/resolved/stage",
  "worker": "/absolute/bin/vjet_njetpt",
  "template": "/absolute/fully-resolved-worker.json",
  "source_locator": "/absolute/original-input.root",
  "scope": "/absolute/scope.json",
  "scope_id": "<independently accepted scope SHA-256>",
  "store": "/absolute/imported/input/store",
  "store_id": "<prepared-import receipt SHA-256>"
}
```

```bash
python3 -m rdfproduction.joint_rows capture "$REQUEST" "$PRODUCT"
python3 -m rdfproduction.joint_rows verify "$PRODUCT" --expect "$PRODUCT_ID" --request "$REQUEST"
python3 -m rdfproduction.joint_rows replay "$PRODUCT" "$PROJECTION" \
  --expect "$PRODUCT_ID" --request "$REQUEST" --projector "$PROJECTOR" \
  --slots 1 --edit='2,1,1,*,3'
```

Capture prints the product ID. Keep that pin independently, for example in a release manifest. Validation with `--request` compares the product against the actual upstream settings, staged resources, worker and runtime for the proposed run. An explicit archived replay with an external product pin needs neither the current worker nor the source data. It verifies the exact scientific members and emits a new joint ROOT bank and replay receipt. Diagnostic logs are outside the scientific member inventory. The provenance in `attestation/plan.json.gz` is readable with `python3 -m rdfplan`.

## Valid downstream edits

The projector accepts comma-separated minimum jets, fit-bin grouping, weight multiplier, stored lane selection, and optional event fold. For example `2,1,1,*,3` selects the existing all-lane event holdout `event % 4 == 3`. The default is the original terminal projection. Edit support includes tighter cuts on encoded coordinates, regrouping, selecting existing lanes, and constant weight edits of stored yields. Readback carries the existing nominal, shape and weight lanes without rerunning physics. Use the weight members already stored for new downstream replica prescriptions. Adding a missing member or an unrecorded variable requires fresh work.

A new input, era, range, upstream admission, altered coordinates, active settings, correction, reconstruction implementation, or shifted physical mapping requires a new capture or ordinary NanoAOD execution. Opaque native code is conservatively bound to executable and runtime bytes plus the staged resource set. Keep unrelated plotting and statistical-correlation settings downstream. Template-level iteration remains the shorter path for likelihood-only changes.

## Workflow and releases

Use the scientific Snakemake example with absolute paths in this configuration:

```yaml
request: /absolute/capture-request.json
projector: /absolute/bin/vjet_joint_projector
slots: 1
edit: 2,1,1,*,3
```

```bash
snakemake --snakefile examples/persisted-boundaries/Product.snakefile \
  --directory "$WORKFLOW" --configfile "$CONFIG" --cores 1
```

Verified existing products become inputs to the workflow. A stale product emits the invalidation reason and is replaced by a fresh sibling generation. The rules pin the planned request and projector identity at execution. Vary the workflow `force_generation` string to explicitly recapture a valid product or run the ordinary worker directly for full recomputation. Set the workflow core budget at least as high as the native and replay slot counts.

For a development run, the directory can be evicted and regenerated. For a sealed result, archive all members enumerated in `product.json`, retain the external product pin, and seal the chosen terminal request, executable/runtime requirements, final joint bank and replay receipt through campaign closure. The capture-time source scope remains part of the release evidence even for source-free replay.

For a periodic smoke check, use a small prepared fixture with the capture/verify/replay benchmark. It records row bytes and phase CPU, wall and RSS. The optional limits file accepts `capture_cpu_s`, `verify_cpu_s`, `replay_cpu_s` and `rows_bytes` maximums. The benchmark exits nonzero if a recorded value is above its limit.

```bash
python3 examples/persisted-boundaries/benchmark_product.py \
  --request "$FIXTURE_REQUEST" --projector "$PROJECTOR" --work "$NEW_BENCHMARK_DIR" \
  --edit='2,1,1,*,3' --limits "$FIXTURE_LIMITS"
```

Compare the output's axes, counts, signed contents and sumw2 with an independent fresh joint bank when qualifying a new fixture. The facility runner is a separate opt-in qualification.

The earlier `Capture.snakefile` and pilot scripts remain available for reproducing the original measurements.

For an opt-in dataset composed of several independently prepared Boundary D products, see [prepared partition sets](partition-set/README.md). The per-partition capture format remains the same.
