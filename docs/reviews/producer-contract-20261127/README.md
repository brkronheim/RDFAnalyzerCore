# Producer contracts and physics provenance

A V+jets reviewer can now start with `vjet_joint_sumw`, select a systematic lane, follow the actual jet selection, fit and weight operands, and check the denominator used to turn that ROOT bank into a normalized NPZ. A model reviewer can select a persisted fold-score histogram, identify the bytes consumed by each FastForest instance and recover the exact ordered feature producers. These are two different actual outputs. The DY response bank has no trained model in its ancestry. [DY evidence](evidence/wide-qualification.json) · [FastForest evidence](MODEL.md) · [Normalization](NORMALIZATION.md)

## What an author books

| Author task | New interface | What qualifies the result |
|---|---|---|
| Define a scalar, vector or native physics object | `rdf::DefineProducer(an, name, callable, inputs)` | One native RDF Define per physical state. Callable argument/return types, ordered physical operands, producer and owning branch are recorded at successful booking. |
| Add a shape-dependent producer or a weight-only nuisance | Use the same Define with the existing systematic mappings. A Python Stage can register the varied physical weight and request it on a histogram. | The resolver hands the same physical input vector to execution and observation. Nominal reuse is visible by producer ID. |
| Book a correction or an inference | The recipe books `DefineProduct` on its chosen path, or the model owner books the managed FastForest operation. | The recipe decision is attached at booking. The model loader and executor own model identity and feature layout. Ordinary authors have no need to manufacture these fields. |
| Select a sibling scope and sink | Capture a `BranchHandle`, call its `Filter`, then `BookAction` on the returned handle. The returned object owns the RDF result and action handle. | The action and its actual arguments come from the given branch. The V+jets sink uses its existing routing table and persistence keys for lane inspection. |

The C++ call validates the callable arity even with observation disabled. Type strings and resource details for supported typed bookings are produced at construction. Full mode records them in the existing structural records. Summary and disabled modes continue to use ordinary RDF callables. Native function bodies remain opaque. An optional module or symbol is a human-facing identifier and carries no assertion about determinism or equivalent code. C++ gets its operand type evidence from the callable signature. Python Stage expressions and compiled calls go through the native booking interface and record their physical RDF column types. The fields indicate their respective type basis. No second systematic registry or optimizer consumes these records. [Public API](../../../core/interface/Producer.h) · [Author guide](../../PRODUCERS.md)

The V+jets changes preserve its arbitrary reconstruction kernel, selection code, variation expansion, packet layout and action helper. A supported product recipe can distinguish applied, disabled, inapplicable, intentional identity, allowed fallback, missing optional and missing required. A failed booking has no fabricated producer. A CMS unit factor that actually ran can still be applied. The compatibility jet-ID recipe records either its actual stored input or the actual fallback bit mask from the branch that supplied it. CMS owns era resolution, policy and payload knowledge. Core owns booking, structural references and the decision vocabulary. Legacy CMS observers can identify a configured payload and its filesystem fingerprint. A path reopened to compute a digest provides weaker evidence than hashing the actual input buffer used by FastForest. [Inspector](../../../core/python/rdfplan_physics.py)

## One real DY template

The worker read 281,121 2022 preEE DY+2-jets events. Its persisted `vjet_joint_sumw` belongs to action `a2` on branch `b64`. The IDs below refer to the archived plan for this worker. The fit takes both the selected jets and their shifted physical kinematics. The joint action consumes a bin derived from that fit.

| Label | Lane | Fit-bin producer | Top reconstruction | Selected jets | Jet multiplicity selection operand | Standard weight |
|---|---|---|---|---|---|---|
| Nominal | l1 | p7066 | p3641 | p1276 | p7194 | p12265 |
| AbsoluteUp | l2 | p6972 | p3547 | p1244 | p7162 | p12169 |
| jerUp | l108 | p7064 | p3639 | p1274 | p7192 | p12263 |
| pileupUp | l114 | p7066 | p3641 | p1276 | p7194 | p12266 |

For AbsoluteUp, `p3547` on `b50` consumes `p1244` on `b44` and `Jet_pt_jes_Absolute_up` from `p291` on `b13`. The attached applied JES decision identifies `Summer22_22Sep2023_V4_MC_Regrouped_Absolute_AK4PFPuppi` and payload MD5 `7c1c76a8d63217c457ad0b6b237a1ec2`. Nominal `eventWeight` consumes the generator, pileup, trigger, event scale factor and LHE jet factors. The nominal lane has seven decisions on value ancestry. Branch/union-filter inputs are displayed separately. IDs show actual dependencies, including shared nominal components. They do not count how often any kernel ran. [Compressed native plan](evidence/wide-plan.json.gz) · [Verified endpoints](evidence/wide-qualification.json)

The raw ROOT bank used deferred normalization. The reducer used **368 pb × 7.99 fb⁻¹ × 1000 / 758,371,776**, with filter efficiency, k-factor and extra scale each equal to one. Its denominator was the inclusive sum of full generator weights. The inclusive sign sum was 85,369. The normalized bank's 2,982,609 fills include many lanes and cells per event. The worker has no verified sample partition index, so its dataset coverage is **unknown**. The receipt checks the final output hash, selected ROOT key, source ROOT hash, sample and leaf. An independent two-leaf range merge and a separate Runs-based replay qualify the other denominator pathway. Existing sign-mode V+jets reduction had always used the full counter. It now uses the sign counter when sign mode is selected. That intentional numerical correction matters for previously produced sign-mode reductions. [Final DY reduction](evidence/final-dy-reduction.json) · [Coverage and release policy](NORMALIZATION.md)

To inspect the qualified local products, put the feature branch's `core/python` on `PYTHONPATH` and use the following queries. The compressed plans can be inspected directly.

```sh
proof=docs/reviews/producer-contract-20261127/evidence
python -m rdfplan "$proof/wide-plan.json.gz" --output vjet_joint_sumw --label AbsoluteUp --decisions
python -m rdfplan "$proof/wide-plan.json.gz" --metadata /tmp/rdf-contract/release/wide/meta.root --output vjet_joint_sumw --normalization /tmp/rdf-contract/release/reduced/receipt/DYto2L-2Jets_MLL-50_2J_FxFx_2022_preEE.normalization.json
python -m rdfplan "$proof/agc-model-plan.json.gz" --metadata "$proof/agc-model-meta.root" --column score_even --models
python -m rdfplan "$proof/double-plan.json.gz" --metadata "$proof/double-meta.root" --output DimuonMass_
```

## Independent consumers and physics checks

- DoubleMuon books five operations through the typed API. `DimuonMass_` belongs to `a1`, with `p29 DimuonMass` consuming `p25 goodMuons`. All 83 ID-bearing bookings and the compared ROOT products agreed with baseline on 2,315,223 events, in one loop. Its config recorded sample identity as `unknown`. [DoubleMuon proof](evidence/double-qualification.json)
- V+jets retained all 16,183 ID-bearing structures, ordered inputs, scope and lane routes under the compared fields. The new schema contributed 441 typed booking records. The oracle compared the inventory, axes, labels, signed cells, squared errors and flows. A separate selected-event replay checked 484 candidate rows, original jet indices and winners, with 318 positive and 166 negative weights, two JES migrations and one JER migration. A deliberately conflicting legacy route continued to expose 129 opaque lanes. [Migration checks](evidence/migration-oracle.json)
- Two real trained FastForest folds and the ordinary legacy worker gave bit-identical score and gate outputs on 47,004 CMS Analysis Grand Challenge candidate rows with 20 features. The persisted score histogram, including variances and flows, also agreed. The inspector distinguishes an individual projected model from another fold sharing the same vector booking. For externally supplied flat-row matrices it exposes the model's expected order and leaves unobserved component order unknown. [Model qualification](MODEL.md)
- An independent reviewer used the Python Stage API to add a derived multiplicity, cut, weight variation and two histograms on 1,000 real DY entries. Both persisted with the expected ratio of 1.1. Review led to a runnable weight-only recipe, direct action-label matching, readable filter operands, scoped model selection, generator/counter column consistency checks and binding more header fields to ROOT. [Analyst exercise and original findings](ANALYST-REVIEW.md)

## Serialization and trust boundaries

The v3 writer adds optional booking attributes. Legacy operations can coexist on the same graph. Native branches that escape via arbitrary RNode transformations remain explicitly opaque when reimported. Source identities are plan-local. The v1 and v2 readers retain their respective evidence strength. A new full v3 worker binds the serialized booking records and schema/mode/loop/slot summary to its ROOT leaf. Earlier plans without that summary remain inspectable with `run_summary_bound=false`. Worker record MD5 is a booking fingerprint, with additional fields for measured evaluations where present. A SHA-256 over the full external sidecar is available in the committed qualification evidence. The ROOT leaf does not attest every free-standing sidecar header field. The wide worker's pre-existing flat product inventory occupies 23,203 bytes of provenance JSON. The full 7.76 MB graph remains outside ROOT. [Reader](../../../core/python/rdfplan.py) · [Worker writer](../../../core/src/ObservationPlan.cc)

A supported inference record identifies the consumed bytes, float precision, CPU provider, actual gate and output interpretation. Verification against a supplied sealed bundle establishes recoverability from that bundle at inspection time. The BDT accessor now returns a const forest to keep that identity valid. Native clients that mutate forests, name the previous mutable pointer/base specialization, or link a previous binary must migrate and rebuild. ONNX external model data, SOFIE generated code, arbitrarily packed feature matrices, random native kernels and possible preprocessing outside a recorded graph remain outside this proof. Local type names and plan IDs do not provide cross-build ABI guarantees.

## Performance guard

Two fresh processes per cell, interleaved on one pinned CPU per workload, using ROOT 6.40.04 and GCC 11.5. Values are medians. Booking excludes Analyzer construction. Whole CPU includes construction, booking, event loop and finalization. All 16 outputs passed physics comparison. These small samples test for a large regression and do not resolve small percentage differences. [All measurements, including phase times, affinity and ELF identities](evidence/worker-guard.json)

| Worker / plan | Path | Booking s | Loop wall s | Whole wall s | Whole CPU s | Peak RSS MiB | Plan bytes |
|---|---|---:|---:|---:|---:|---:|---:|
| DY disabled | Legacy | 8.87 | 51.74 | 62.04 | 61.56 | 924 | 0 |
| DY disabled | Typed | 9.30 | 51.99 | 62.84 | 62.00 | 932 | 0 |
| DY full | Legacy | 9.58 | 52.14 | 63.71 | 62.14 | 915 | 7,414,992 |
| DY full | Typed | 8.97 | 51.45 | 61.72 | 61.36 | 915 | 7,759,691 |
| DoubleMuon disabled | Legacy | 0.78 | 15.36 | 17.10 | 17.01 | 632 | 0 |
| DoubleMuon disabled | Typed | 0.78 | 15.41 | 17.16 | 17.08 | 633 | 0 |
| DoubleMuon full | Legacy | 0.79 | 15.46 | 17.25 | 17.12 | 632 | 46,054 |
| DoubleMuon full | Typed | 0.78 | 15.48 | 17.24 | 17.13 | 633 | 47,960 |

## Handoff for campaign closure

The next project should **restore one complete sample from a sealed campaign on a clean host**, replay the reduction and compare the released fit inputs. Archive these dependencies as a set:

1. Core, CMS and analysis source at exact revisions, required local patches, generated sources, configuration and input manifests.
2. Worker and plugin binaries, build options, compiler/standard library, ROOT and external runtime. Capture hashes or recoverable image/bundle identities. Rebuilds must requalify callable and payload compatibility.
3. Dataset identity, files, checksums and ranges, Runs metadata, era assignments, lumi masks, cross sections, lumis, generator convention, stitching inputs and denominator receipts.
4. Actual correction payloads and model bytes, including external model tensors or generated backend code when used. Package preprocessing and feature definitions with those resources.
5. Sidecar bytes and ROOT worker leaves, binding keys, flow-aware raw and normalized outputs, merge recipes, partition/attempt receipts, verified coverage and quarantine records, explicit partial approvals, final shape/card/workspace bytes.

A standalone file hash, a CVMFS `latest` pathname or a completed worker is insufficient evidence of an archived dependency or complete campaign. Keep the legacy path during incremental migration. Promote another backend or recipe only when its implementation can attest the actual execution inputs. [Git and validation ledger](GIT.md)
