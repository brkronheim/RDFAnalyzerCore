# Inspect a worker's analysis plan

Add these settings to the resolved worker YAML and run the usual analysis executable with that YAML. The worker books and executes its ordinary RDataFrame. Each simultaneously running worker needs its own local sidecar path.

```yaml
observationalPlan: full
observationalPlanFile: /path/to/job-17/plan.json
```

`disabled` is the default. `summary` writes booking counts, sample context when available, and the completed loop/slot counts. `full` adds booking records, physical histogram inputs per label where instrumented, and the product inventory in the existing ROOT job metadata. A construction or execution failure can leave a diagnostic with status `interrupted` or `incomplete`. Unknown loop and slot counts are JSON null. A hard-killed process may leave no new sidecar. Reusing a path can leave an earlier attempt's sidecar after a kill; use unique paths for retries that need separate evidence. The ordinary workflow transfers of ROOT products preserve embedded per-leaf inventories. Retaining the full sidecar on a batch system requires staging it explicitly.

With the installed controller's Python modules on `PYTHONPATH` (or `export PYTHONPATH="$PWD/core/python:${PYTHONPATH:-}"` in a source checkout):

```sh
python -m rdfplan job-17/plan.json
python -m rdfplan job-17/plan.json --output DimuonMass_ --label Nominal
python -m rdfplan job-17/plan.json --column Jet_pt_corr_nominal --json
python -m rdfplan job-17/plan.json --stats
python -m rdfplan job-17/plan.json --metadata merged.root --output DimuonMass_
python -m rdfplan merged.root --products --json
```

Inspecting the sidecar by itself needs only Python's standard library. Reading ROOT metadata uses the normal `metadata_io` verifier and its ROOT environment, installed with the Snakemake controller. `--limit` controls rows per section of text. JSON retains every input and label. The V+jets joint-response sink accepts keys such as `vjet_joint_sumw` and records the lane routes for scalar packed layouts.

## Follow a recorded execution booking

```sh
python -m rdfplan plan.json --metadata joint-merged.root --output vjet_joint_sumw --label AbsoluteUp
python -m rdfplan plan.json --lane l1
python -m rdfplan plan.json --producer p1
python -m rdfplan plan.json --branch b1
```

An output lookup finds the action by its writer key. The inspector follows ordered IDs on the actual ROOT action and its producers. Each packed role has an integer path through those input arrays. The reader checks its endpoint against the serialized producer. Look at the row kind to see which weight the emitter uses. A producer shared with nominal means the two lanes reference the same booked column on that branch. Event-level decisions and call counts require separate measurements. The RDF branch's row filters (including union gates) are reported separately from the selected lane's row gate and weights.

A captured `BranchHandle` holds the RDF node and a snapshot of its physical column bindings. Use it within the owning provider's lifetime. Restore it to book a sibling. Filters create child branches. Writes to a saved scope fork its binding namespace. Returning through `setDataFrame(rawNode)` creates an opaque root. A preconfigured raw source or unsupported provider cannot attest to earlier operations. Structural IDs are local to one recorded plan. An identical booking sequence can reproduce them. Never use their numeric values as semantic identifiers across software, configurations or samples.

For custom actions use the branch-owned [`rdf::BookAction` helper](PRODUCERS.md#branches-cuts-and-histogram-actions) with the actual operands and writer keys. Record lane paths on the returned action only for a layout provided by the executing packer. Record unknown routing explicitly. Earlier provider-only action observations retain names with unproven branch ownership. Scalar RDF expressions can own outputs with unknown dependencies. Native callable bodies, payload bytes not reported by the recipe, and unevaluated event decisions remain outside the recorder.

## Reading a result

- A `define` or `mask` is an observed booking. A `mapping` or `mask_mapping` binds a logical label to a physical name. It can reference a previously booked column. Repeated names on different RDF branches do not establish equivalence.
- The ND histogram manager records its pretransport requests for the observable, weight, sample category, control region, channel and selection mask. Grouped labels use the same physical input for that axis of that action. A matching name alone says nothing about how often ROOT evaluated a callable. For v2 and v3 records, action input IDs identify the actual transport columns. A per-label request by itself cannot attest to the contents of a reused or opaque transport.
- For v1 sidecars the inspector follows unique earlier producer-name matches. Multiple earlier producers yield an ambiguous boundary. An unmatched input could be an input-tree branch or unobserved code. The displayed row-filter candidates precede the requested booking; applicability to the selected branch is unresolved. A default per-lane mask can coexist with ordinary row filtering.
- A product record is a decision at setup, with the role, reason and available payload attributes. An `applied` correction can itself evaluate to one. A deliberately `disabled` identity, an `inapplicable` data weight, a compatibility `fallback`, and a `missing_required` guard are different decisions. A v2 or v3 decision can reference the producer bound at the instrumented recipe call. A v1 candidate matched by name has weaker ownership evidence. The absence of a row provides no evidence about an uninstrumented recipe.
- `--metadata` checks the sidecar's job/config identity and all available provenance fields against a unique worker or merged leaf. Available fields include sample, existing file-list fingerprint (path, plus size/mtime when local), workflow run and attempt. For full plans it also checks the MD5 of the original serialized booking records against the ROOT leaf. Preserve the worker-generated JSON bytes for this check. Gzip-compressed sidecars can be inspected directly. The digest binds record contents for matching across artifacts; it does not authenticate the publisher or the rest of the sidecar.
- The per-leaf ROOT provenance key `observation.products.v1` contains a JSON array. An empty array means the full recorder saw no product resolutions. A missing key means inventory unavailable. An interrupted worker can record a missing requirement in its diagnostic without producing a physics artifact.
- Graph `coverage: partial` describes instrumentation. Dataset completeness comes separately from the verified output index. A `completed` worker can belong to a partial campaign. The merge, plot and card receipts that consume a verified manifest carry the planned/surviving partition coverage and missing terminal entries. Standalone ROOT input alone cannot establish planned dataset coverage.

The v1 sidecar is booking evidence. Its ordering and names are useful within the worker. They are insufficient as stable cross-version producer IDs or a proof that two arbitrary nodes can be merged. Current workers emit v3. The inspector retains v1 and v2 readers at their original evidence strength. See the [implementation and qualification report](reviews/observational-plan-20261127/README.md).

## Count calls to selected producers

Use `rdf::DefineMeasured(analyzer, name, callable, inputs)` from `MeasuredDefine.h` to make a typed Define eligible. This uses the ordinary systematic expansion and declared inputs. Exact physical column selectors apply only to bookings made through this API. For example:

```yaml
observationalPlan: full
observationalPlanFile: worker-plan.json
observationalPlanEvaluate: "vjet_ttbar_reco,vjet_ttbar_reco_AbsoluteUp,vjet_ttbar_reco_jerUp"
observationalPlanEvaluationTiming: "true"
```

The worker wraps each selected callable in a typed `DefineSlot`, incrementing one counter for its ROOT slot on entry. Distinct bookings with the same physical name have separate rows and structural producer IDs. The result is cumulative for the worker's completed loops. Two actions can demand the same value, and an entirely unused booked producer can have zero calls. `evaluation_unmatched` lists selectors with no eligible booking. Unselected and ineligible producers use ordinary RDF callables. With no selectors the worker omits the evaluation inventory.

Read the top-level `evaluations` array on a completed full plan. Each row records physical name, logical producer, systematic label, branch ID, producer ID and per-slot and aggregate calls. With timing enabled the row includes cumulative `elapsed_ns` from a monotonic clock around the callable body. This includes time spent descheduled and two clock reads per call. It excludes upstream RDF input resolution. Summed elapsed time across slots can exceed wall time. Count-only mode omits the timer calls. In either mode there is no global entry log and no additional action demanding the selected producer. Interrupted or incomplete sidecars do not publish totals.

The existing structural-record digest remains independent of the measurements. A separate `observation.evaluations_md5` binds the two execution fields to the completed worker's ROOT provenance. `rdfplan --metadata` verifies both digests for measured runs. Retain the native sidecar and matching ROOT metadata together.

Start from the name used in the analysis. For V+jets, for example:

```sh
python -m rdfplan plan.json --metadata meta.root --demand vjet_ttbar_reco
python -m rdfplan plan.json --metadata meta.root --demand vjet_ttbar_reco --label AbsoluteUp
python -m rdfplan plan.json --metadata meta.root --output vjet_joint_sumw --label pileupUp
```

Demand reports the resolved physical booking, its inputs and known consumers.
Select an exact physical name or recorded producer ID if more than one branch
owns the matching booking. The label lookup uses recorded mappings. The output
query follows the actual packed lane and compares its endpoints to nominal.

Use `python -m rdfplan plan.json --metadata meta.root --demand p3641` to inspect a selected producer's direct consumer operations and operand positions, transitive action dependencies, branch gates and known packed labels alongside its measured calls. A booked operand can belong to an unused producer. A gate can demand a value on an entry subsequently rejected by the action. Unrequested instrumentation is shown as unmeasured; a selected callable that ROOT never invoked reports zero. The [real DY demand study](reviews/evaluation-demand-20261127/README.md) includes a matching worker file and sidecar.

## Inspect booked resources

Use a full plan and select an output, column, or producer if you need its
dependency closure. Add a logical label to resolve the corresponding
physical binding.

```sh
python -m rdfplan plan.json.gz --column vjet_met_pt --label jerUp --resources=cms.met.xy
python -m rdfplan plan.json.gz --column vjet_ttbar_reco --label AbsoluteUp --resources=vjet.top_fit
```

The resource view shows ordered physical operands and separates value
dependencies, additional union-admission dependencies, and records with no
structural producer binding. Unbound records describe worker-level evidence.
Byte-identical files are grouped by kind and recorded digest. Paths are
operational locators. SHA-256 and older MD5 evidence are labelled separately.
Compiled recipes can carry a logical identity without a file digest.
A match describes booked dependencies and policy. Use measured producer
calls or event outputs to establish what actually ran.
