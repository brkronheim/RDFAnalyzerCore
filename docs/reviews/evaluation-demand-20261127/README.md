# What ROOT evaluated in the V+jets joint bank

**Decision: the measured top reconstruction is already shared once per demanded entry in a single RDF loop.** Nominal ran **60,846** times for 35 logical labels. Adding a second production sink, inclusive and selected ordinary histograms, and a sibling branch produced zero extra nominal invocations. A separate measurement of **all 95 physical states** of the main fit family found only **0.613 s** inside their callable bodies in a worker using **62.044 s CPU**. The evidence supports keeping ordinary RDF execution. This pass implements selective counters and validation controls. [Physical input and action audit](evidence/prediction.json) · [Working data and counter definitions](../../../core/interface/MeasuredDefine.h)

## The production measurement

The input was the same locally staged 281,121-event 2022 preEE DY+2 jets sample used for structural qualification (SHA-256 `07976e27b0bb2d4c5a6af468c83cafbb712e423354057bd4c276a7e42b67a0c1`). The joint bank had 129 lanes. The primary comparisons ran in one RDF loop with one slot. The eligible count was an independently booked RDF Count at the pre-union scope. Its value was unchanged when diagnostics were added. Direct consumers below count other booked operations referencing a producer ID; logical labels count mapped lanes in the joint action. Eligibility counts and actual invocations are runtime results.

| Main producer (branch b50) | Direct consumers | Mapped joint labels | Eligible entries / ideal shared calls | Calls if per label | Observed calls | Solver entrances |
|---|---:|---:|---:|---:|---:|---:|
| p3641, nominal | 9 | 35 | 60,846 | 2,129,610 | 60,846 | 295 |
| p3547, JES AbsoluteUp | 9 | 1 | 60,846 | 60,846 | 60,846 | 304 |
| p3639, jerUp | 9 | 1 | 60,846 | 60,846 | 60,846 | 304 |

The shifted fits have their own jet and selection inputs. The separate solver-entrance experiment used the existing V+jets probe with matched ordered physical operands. It counts entries reaching the combinatorial solver after channel, object and validity checks. Each successful fit call can return early. The reported callable timings include those returns. The three main/W/zero-lepton families have 285 bookings with 285 distinct ordered physical input ID tuples; identical callable code alone cannot establish equal physics. [Solver counts](evidence/solver-entrances.json) · [Structural prediction](evidence/prediction.json)

### Logical labels, independent actions and branch demand

| Execution | Measured scope | Calls to each main state | Interpretation |
|---|---|---:|---|
| Isolated joint action | 129 lanes, only `vjet_joint` booked as an observed sink | 60,846 | Packed inputs alone request each main state once per eligible event |
| Normal worker | TnP, joint and validation booked | 60,846 | TnP has no observed route to these fits; joint and validation have value and gate dependencies |
| Normal plus three Counts | Inclusive 60,846; even-entry sibling 30,485; after union 24,727 | 60,846 | Counters establish the sizes of the actual scopes |
| Normal plus Counts and nine ordinary TH1Ds | Each state drives one histogram on each of those three scopes | 60,846 | Every eligible entry supplies a value to the inclusive TH1D; sibling and accepted actions reuse the ancestor booking |
| Winner skim, first 2,400 input entries | 484 selected candidate entries | 484 | Explicitly requesting six otherwise unused W/zero-lepton fits causes each to run 484 times |

In production all **six W/zero-lepton nominal/JES/JER bookings measured exactly zero** invocations despite having booked consumers. These are resolved and measured zeroes. An unmatched selector is recorded separately. For a single main state the three extra ordinary histograms consumed **116,058 values** across their scopes. Their addition increased producer calls by zero. The 24,727 post-union entries are insufficient as a prediction of fit calls: the union predicate can demand the fits before the action obtains an accepted row. The validation action can read the transport and union gate; the plan does not assign individual validation lanes to that producer. [Single-sink control](evidence/single-sink-proof.json) · [Ordinary histogram parity](evidence/ordinary-histogram-parity.json) · [Worker receipts](evidence/qualification.json)

### Migration, signed weights and winners

A tiny diagnostic replayed each migration-in event on its own, retaining the real source entry, event ID, weight, selected rows and all winner elements. Every replay counted one nominal, one JES and one JER main callable invocation. The negative nominal row denotes rejection. The shifted rows persisted even when nominal failed.

| Shift | Input entry | Run / lumi / event | Signed generator weight | Nominal → shifted row |
|---|---:|---|---:|---|
| AbsoluteUp | 238 | 1 / 23048 / 155637839 | −8883.4561 | −1 → 1920 |
| AbsoluteUp | 396 | 1 / 23048 / 155638681 | −8883.4561 | −1 → 1950 |
| jerUp | 58 | 1 / 23048 / 155636763 | +8883.4561 | −1 → 1538 |

The 484-event skim preserved event ordering, all nine winner vectors and the original jet-index slots, including 318 positive and 166 negative signed entries. The packed-bank oracle compared persisted histogram keys, axes, cells, signed sums, variances, counters and flows. The ordinary oracle compared all nine TH1Ds with their uninstrumented diagnostic counterparts. The native signed-cancellation test retained nominal (sumw, sumw2) = (0, 2) and migrating JES (1, 3). The production structural digest remained `456da64ddbcde9aab5e6af6fa2ed4805` before and after observation, including the booked CMS payload decisions. [Three migration replays and winners](evidence/migrations.json) · [Physics and counter regression tests](../../../core/tests/cpp/testSystematicPropagation.cc)

## Cost and the next measured bottleneck

The following are medians of three timed runs on CPU 21. Per-call time is total measured body elapsed divided by invocations.

| Physical producer | Calls | ns/call | Body ms/worker | Share of whole CPU |
|---|---:|---:|---:|---:|
| vjet_ttbar_reco (p3641) | 60,846 | 220.0 | 13.386 | 0.022% |
| vjet_ttbar_reco_AbsoluteUp (p3547) | 60,846 | 118.6 | 7.216 | 0.012% |
| vjet_ttbar_reco_jerUp (p3639) | 60,846 | 103.9 | 6.321 | 0.010% |

| Full structural observation | Pre-loop s | Loop s | Post-loop s | Wall s | CPU s | Peak RSS MiB |
|---|---:|---:|---:|---:|---:|---:|
| No selected counters | 10.142 | 51.836 | 0.421 | 62.267 | 61.765 | 914.355 |
| Nine count-only bookings | 9.890 | 51.424 | 0.421 | 62.013 | 61.442 | 912.973 |
| Nine timed bookings | 9.918 | 51.291 | 0.423 | 61.632 | 61.152 | 913.754 |

The mode orders were off/count/timed, count/timed/off, and timed/off/count. All nine runs used the same executable, local input, one slot and CPU affinity; each passed exact physics parity at the worker output. Shared-host variation exceeds any clear mode-level effect at nine selected bookings. The lower timed median is insufficient evidence of acceleration. Pre-loop includes launch and booking; post-loop includes output and serialization.

Across the whole main family, the 95-state run counted **5,780,370 invocations**, all 60,846 per physical state. The solver probe recorded **27,966** solver entrances, about **0.48%** of those calls. Summing the slot-local body timers gave 0.613 s, or about **0.99%** of whole-worker CPU on one slot. This is elapsed time inside the selected bodies. It includes clock noise and excludes evaluating the RDF operands, retrieving the returned vectors and filling downstream histograms. It bounds the scale of a body-only speedup for this worker; restructuring upstream corrections would require its own demand and physics study. [Timed family and matched mode trials](evidence/worker-trials.json)

A separate ordinary worker with phase markers was sampled at 97 Hz on CPU 25. The perf report was restricted to the ROOT loop and the resulting ROOT products matched. The two leading individual flat symbols were the specialized `ZeroReader::GetImpl` (306 samples, 6.04%) and `RDefineReader::GetImpl` (158, 3.12%). Correctionlib bin lookup was another 1.99%. Retrieving a column can cost CPU even when ROOT has cached its value. These samples identify a better next measurement: count reader lookups and cache hits around the packed row consumers, then compare their whole-worker cost with the ordinary reader at fixed inputs. They do not establish that a lookup can be removed. [Loop-only sample profile](evidence/profile.json)

## How to use the counters

Make the supported analysis booking with `rdf::DefineMeasured`. The unselected path books the existing typed RDF Define and automatic systematic expansion. For the names selected at graph construction the worker books a typed `DefineSlot` wrapper with the same operands and original callable. It increments one cache-line-separated slot counter on entry. Timing is an additional opt-in. Slot identity is supplied by ROOT. The plan binds the counter to the producer and branch at the successful physical booking. Name collisions on different branches yield separate measured IDs.

```yaml
observationalPlan: full
observationalPlanFile: plan.json
observationalPlanEvaluate: "vjet_ttbar_reco,vjet_ttbar_reco_AbsoluteUp,vjet_ttbar_reco_jerUp"
observationalPlanEvaluationTiming: "true"
```

The measurements represent completed worker loops. Runtime data has its own ROOT-bound digest; timing changes cannot invalidate the deterministic structural digest. Missing selectors, eligible-but-unused producers, and unmeasured operations remain distinguishable. A raw or ineligible callable acquires no event hook. The reader checks producer ownership, unique measurement, per-slot layout and totals before displaying an invocation count. Use a physical name to select a booking for a worker run, then its local ID for inspection.

```sh
export PYTHONPATH="$PWD/core/python:$PWD/scripts:${PYTHONPATH:-}"
e=docs/reviews/evaluation-demand-20261127/evidence
python -m rdfplan "$e/production-plan.json.gz" --metadata "$e/production-meta.root" --demand p3641
python -m rdfplan "$e/production-plan.json.gz" --demand p13139 --json
```

The cheap integer control measured **18.35 ns/call** inside an effectively empty timer bracket. Its two-million-entry loop cost 18.39 ns/entry with ordinary RDF, 20.19 ns with count-only and 57.62 ns with timing. Timing every cheap callable can distort execution. These selected counters add no global per-event tracing. [Timer calibration and source](evidence/counter-clock-floor.json) · [API and completion semantics](../../OBSERVATIONAL_PLAN.md)

## Independent ROOT and unrelated analysis controls

An ordinary standalone ROOT program booked sums and a histogram on overlapping even/third-entry branches of a 60,000-entry frame. Their common Define ran 40,000 times (the union), a separate callable with the same numerical output ran its own 30,000 times, and a shape-specific producer ran 20,000 times. A late-booked action triggered a second loop and another 30,000 calls. One and four slots agreed. This is consistent with the installed ROOT 6.40.04 `RDefine::Update` guard on the most recently evaluated entry for a slot, and illustrates the same-loop boundary. The framework instrumentation uses public construction APIs. [Standalone control](evidence/root-sharing.cxx) · [Counts](evidence/root-sharing.jsonl)

The 2,315,223-event DoubleMuon worker matched the frozen histograms with one loop in every mode. Its full plan bound `DimuonMass_` to the same ROOT leaf records digest and action `a1`; it contained no evaluation inventory. For three paired disabled runs median wall was **17.257 s before / 17.077 s after**, loop **15.445 / 15.382 s**, CPU **17.144 / 16.998 s**, and RSS **630.0 / 631.8 MiB**. These fresh single-core runs show no disabled-mode regression at this precision. [DoubleMuon receipts](evidence/double-control.json)

Four-slot qualification reproduced all nine production totals. Each of the three active physical bookings ran 16,787 / 16,058 / 13,956 / 14,045 times on the four slots. All 2,982,609 joint fills, histogram axes, coordinates, counts and flows agreed. The maximum single-slot versus four-slot signed-content difference was 1.20×10⁻¹⁴ of the reference bin standard deviation; the largest relative variance difference was 6.01×10⁻¹⁵. The original full-file [0, 281121) Range was rejected by ROOT under IMT. Omitting the redundant range after checking the exact tree length made the same physical input runnable. The four-slot run used ordinary reduction order and preserved signed yields. [Worker and bin-level comparison](evidence/vjet-imt.json)

## Local input and release scope

The separate reliability qualification ran **64/64** six-file local HT10 workers to completion with exact physics and no ROOT read errors, covering **320 verified file transitions**. Ordinary and specialized readers both reported zero asynchronous foreground reads and zero prefetched blocks on plain local TFiles. Keep the synchronous local guard. Remote XRootD behavior and the exact cause of the earlier failure remain unqualified. [File policy and stress-test results](LOCAL-IO.md)

No new purity declaration, producer merging, scheduling change or optimization flag was introduced. The selected physical bookings already share their evaluations, their total body cost is small here, and neither equal names nor similar numerical outputs would justify merging the remaining distinct states. [Commits, commands, fixture compositions and limitations](GIT.md)
