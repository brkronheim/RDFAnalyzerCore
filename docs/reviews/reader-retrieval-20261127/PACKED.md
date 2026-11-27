# V+jets action controls and packed operand demand

The joint bank received 2,982,609 fills covering 267,971 occupied sparse cells. Its RDF action retrieved seven inputs on each of 24,727 accepted events, for **173,089 direct reader calls**. The row builder did real work for 60,846 eligible events, including those that failed the variation-union cut. All six booking configurations below read the same 281,121 entries using one slot and one loop.

## Separating actions from the physics they demand

| Active analysis actions | ZeroReader | RDefineReader | Nominal fit gets / callable evaluations | Joint bank fills |
|---|---:|---:|---:|---:|
| Three scope Counts | 668,351,120 | 188,252,867 | 182,538 / 60,846 | 0 |
| Counts + nine ordinary histograms | 668,699,294 | 188,252,867 | 182,538 / 60,846 | 0 |
| Joint bank | 1,004,269,491 | 232,019,657 | 182,538 / 60,846 | 2,982,609 |
| Joint bank + Counts + nine ordinary histograms | 1,004,678,511 | 232,019,657 | 182,538 / 60,846 | 2,982,609 |
| Production (joint, validation, tag/probe) | 1,015,685,216 | 236,670,611 | 182,538 / 60,846 | 2,982,609 |
| Production + Counts + nine ordinary histograms | 1,016,094,236 | 236,670,611 | 182,538 / 60,846 | 2,982,609 |

“Counts” includes the actual row-union filter, its ancestors and the framework's mandatory bookkeeping. “Ordinary” books one histogram for each of three mean-top-pt columns (nominal, AbsoluteUp, jerUp) in three scopes. The 60,846 eligible, 30,485 even-source-entry sibling and 24,727 accepted entries give precisely **348,174** additional reader calls on adding the nine histograms to Counts. Adding both Counts and histograms to a bank introduces another 60,846 calls for the even-entry filter's `rdfentry_`. The three mean-pt columns each acquire 116,058 external calls. Nominal, AbsoluteUp and jerUp top fits each have the same 182,538 reader calls and 60,846 actual callable invocations across **every** control. The three independent consuming Defines are the mean pt, mass proxy and pretag fit-channel projections.

Holding Counts and all ordinary histograms fixed, adding the joint action demands **379,746,007** additional reader calls. Its direct ports account for 173,089 (0.046% of the increment). The additional activity feeds the bank's per-lane weights, origin and component classification. For example, grouping nearest updating Define names by unique plan logical names, the selected-lepton weight-components family alone acquires 54,028,495 child reader calls. The six lepton pt/eta/absolute-eta projection families each acquire 16,443,455. This action removal changes which physics products the job computes. It measures incremental demand rather than the relative speed of filling equivalent outputs with ordinary and packed APIs.

Uncounted-worker timings below are in seconds, one run on each physical core. Both runs kept full plan booking and the same selected fit counters. The wide-bank workers differed by as much as 12.4 s in whole CPU between pins. The stable exact access counts are the basis for attributing demand. Timings here are unsuitable for pricing a single cached argument.

| Actions | Whole CPU (24 / 25) | RDF-loop CPU (24 / 25) | Peak RSS MiB (24 / 25) |
|---|---:|---:|---:|
| Counts | 49.66 / 49.29 | 39.27 / 38.99 | 840 / 840 |
| Counts + ordinary | 50.17 / 48.61 | 39.85 / 38.67 | 843 / 834 |
| Joint | 68.10 / 61.48 | 57.52 / 51.16 | 913 / 913 |
| Joint + Counts + ordinary | 72.68 / 60.29 | 61.99 / 50.16 | 913 / 904 |
| Production | 76.54 / 64.57 | 65.32 / 54.20 | 916 / 918 |
| Production + Counts + ordinary | 71.32 / 63.25 | 60.56 / 52.84 | 915 / 913 |

## Seven input positions

Production action `a2`, branch `b64`, reads the following values. Each port is referenced by all 129 lane descriptions. Which scalar a successful fill uses depends on its row kind and component. Vector indexing in that conditional kernel produces no additional RDF reader calls.

| Position, column (producer in production) | Source positions / distinct input columns | Joint-only calls | Production calls | Entry updates in either |
|---|---:|---:|---:|---:|
| 0 `joint_hist_component` (p15984) | 4 / 4 | 24,727 | 49,454 | 24,727 |
| 1 `joint_hist_rows` (p15982) | 13 / 13 | 85,573 | 110,300 | 60,846 |
| 2 `bkg_packet_row` (p15938) | 129 / 95 | 85,573 | 110,300 | 60,846 |
| 3 `bkg_packet_origin` (p15940) | 129 / 9 | 24,727 | 49,454 | 24,727 |
| 4 `bkg_packet_event_weight` (p15945) | 129 / 129 | 24,727 | 49,454 | 24,727 |
| 5 `bkg_packet_weight` (p15939) | 129 / 43 | 24,727 | 49,454 | 24,727 |
| 6 `bkg_packet_zero_weight` (p15954) | 129 / 35 | 24,727 | 49,454 | 24,727 |

The 24,727-call change at each port upon restoring the two production banks is attributed to the observed parent `rdfvjet_first_joint_fill_`, which feeds the separate validation action. The two row quantities also participate in the union decision. On 60,846 entries the filter gets `joint_hist_rows`, and constructing those rows gets `bkg_packet_row`. The controls with the joint booking removed retain both edges. Non-Define consumers share the recorder’s external category, so their disaggregation above uses the booking differential. Per-entry stale stamps for these seven ordinary Defines denote first value updates. Direct fit invocation counters independently test this interpretation for the top fits. A stale stamp has different meaning for per-sample columns.

The fit-bin packet contains 129 positions from 95 distinct columns. In the joint-only run, the nominal `vjet_reco_pt_bin` is retrieved **60,846** times by `bkg_packet_fitbin` across the 35 labels sharing it. Even adding production and ordinary actions leaves that edge at 60,846. Core interns repeated physical column names while assembling the generated packer's parameter list; the emitted kernel references a bound argument at each required output position. See Core `core/src/RDFColumnPacker.cc` and consumer `src/JointHistogram.h`, `src/ResponseAction.h`, `src/JointDemandProbe.h`. Changing the sink to “fetch once per physical port” would reproduce its existing behavior.

## Genuine repeated argument access

The paired production diagnostic records 31,903,717 accesses with the same entry as the previous access on the same reader/consumer edge. The largest group is upstream of packet assembly. In `src/analysis.cc` the nominal lepton weight booking supplies six triples of identical physical argument names to `selectedLeptonWeightComponents` to reuse its 23-input interface. These are four SF vectors and two scalar W-muon factors. Each of the 95 physical states executes on 24,727 accepted events, giving **28,188,780 = 95 × 24,727 × 12** repeated same-edge accesses. This is 2.25% of the two symbols’ combined **call count**. It is not a 2.25% whole-worker speed estimate. The remaining major groups are empty-vector arguments in good-jet selection (3,629,868) and tag/probe jet selection (60,342), and 24,727 row accesses on the combined external filter/action edge. Values are already current on ordinary same-Define repeats. A narrower arity could remove some positional reads, but the packed sink offers no evidence for a new routing mechanism.

## Qualification and reproduction

Both counted and uncounted workers include the same nine producer-diagnostic selectors (three main fits active, six dormant alternative-channel fits). Reader counting is separately compiled and its runtimes are excluded from action-control performance comparisons. The summary joins native columns to structural IDs only for singly-defined names and checks the graph digest, evaluation receipt and number of loops. ROOT persisted counts are taken from `vjet_joint_count` entries. The reference comparator checks the key/class inventory, axes, populated sparse coordinates, contents, Sumw2 and counters. The ordinary probe checks all TH1 cell contents and errors including flow cells, axes, entry counts and three scope Counts against the preceding pass. Worker product and independent ordinary output parity are recorded by control in [packed_matrix.json](packed_matrix.json).

Source inputs for the isolated fixture are V+jets `81bdc48325b67557ac9c25410601b481188f3c8e`, Core `2313f40e81400e78fcccedd6059fba0bfd3f4331` plus the reader-count build, CMS `a53b42914702b85c06804ef22c5853a38f60afe4` and the linked local objects identified in the main ledger. No V+jets or CMS repository changes are required. The scratch area is `/tmp/rdf-reader-study/packed`. To reproduce against the retained local qualification commands, source `/tmp/rdf-release-coreonly-env.sh` and run from Core:

```bash
d=docs/reviews/reader-retrieval-20261127
python "$d/build_action_control.py" --src /tmp/rdf-plan-vjet/src \
  --background-compile /tmp/rdf-demand-study/BackgroundStudy.cc.cmd \
  --tag-compile /tmp/rdf-observe-workers/structural-final/TagProbeStudy.cc.log \
  --link /tmp/rdf-demand-study/link.cmd \
  --build-directory /tmp/rdf-plan-build/analyses/CMS_Run2016_DoubleMuon \
  --output /tmp/new-ordinary-control --omit-joint
```

Omit `--omit-joint` to produce the joint-only binary. Replacing the three reader objects in these link commands builds the corresponding counter controls using the same consumer object files. The scratch driver `matrix.py` calls V+jets `scripts/measure_top_demand.py` with `--mode production` (no probe), `scopes` (Counts), or `actions` (Counts and histograms), the local staged DY input YAML `/tmp/vjet-dy2-profile.pQNleD/base.yaml`, 2022_preEE bundle and the existing phase probe. `RDF_READER_COUNTS=/absolute/output/counts` selects the instrumented worker's receipt. With Core and V+jets scripts on `PYTHONPATH`, run `python "$d/packed_matrix.py" /tmp/rdf-reader-study/packed --verify-products` to regenerate the machine-readable evidence. Each entry carries raw per-role/port counts, exact scope and fit counts, and timed CPU/wall/phase/RSS receipts. Uncounted-worker performance trials cross over CPUs 24 and 25 between repeats. Their purpose is to describe full action configurations; the two runs do not establish a sub-percent action cost.
