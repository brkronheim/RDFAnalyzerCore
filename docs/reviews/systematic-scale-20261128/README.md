# Systematic-variation scale qualification

**Decision: architecture scales with targeted changes.** The tested packed worker represents 5,000 logical weight labels with one reconstruction/selection state. It processes 100 separately booked synthetic states and, in the real DY worker, 127 distinct reconstruction/selection states on the same 20,000 input entries. The first practical limits are graph and JIT startup for many real shifts, and event fills plus shape persistence/decoding when many replica members are requested as separate products. The evidence supports keeping the current structural planner and RDF execution model.

## What was counted

- **L** includes nominal and is the number of logical variation labels exposed to the tested action.
- **P** counts nominal plus distinct physical reconstruction/selection tuples proven by their bound column/producer identity. It excludes different weight elements applied to the same reconstruction. The synthetic fixture independently reports **W**, the number of generator-weight vector elements.
- **O** counts the qualified logical lanes or separately persisted shapes. The per-output native fixture writes one TH1 per lane. V+jets stores many lanes in packed sparse axes with a constant ROOT key inventory. NDHistogramManager has a similar lane/key distinction. W50 card rows measure actual referenced TH1D shapes, with no event-graph P.
- A fill is work for one accepted event/lane. A sink Get is one top-level argument fetch. Nested reader calls, booked mapping edges, evaluation of an upstream callable, and output fills have different units.

## Synthetic execution at controlled L, P and O

ROOT 6.40.04 and GCC 11.5 optimized build. Three fresh pinned processes per case; tables show component-wise medians. There were 180 baseline cases across the matrix. Each loop used 8,192 events and ran once. Timers report CPU and wall separately. The loop timer includes ROOT's deferred filter expression JIT; its zero-entry match below estimates that cost. The full fixture supplies axes, signed sums, variances and flow oracles per output. RSS is peak process MiB at the end of the event loop, including ROOT/Cling. The exact raw data reports RSS at setup, seed, propagation, booking, loop, writing and observation, action/Define/filter counts, and producer/selection mapping counts.

| Synthetic scenario | L | P | O | Defines / actions | Booking wall / CPU s | Loop wall / CPU s | RSS MiB | Plan MB | ROOT MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Weight vector | 1 | 1 | 1 | 12 / 3 | 1.195 / 0.937 | .0022 / .0022 | 585 | 0 | .004 |
| Weight vector | 10 | 1 | 10 | 12 / 3 | 1.089 / .927 | .0028 / .0028 | 587 | 0 | .008 |
| Weight vector | 100 | 1 | 100 | 12 / 3 | 1.127 / .944 | .0077 / .0076 | 589 | 0 | .045 |
| Weight vector | 1,000 | 1 | 1,000 | 12 / 3 | 1.097 / .936 | .0588 / .0584 | 587 | 0 | .421 |
| Weight vector | 5,000 | 1 | 5,000 | 12 / 3 | 1.102 / .933 | .308 / .307 | 591 | 0 | 2.113 |
| L-only control | 5,000 | 1 | 1 | 12 / 3 | 1.106 / .937 | .194 / .193 | 591 | 0 | .004 |
| O-only control | 1 | 1 | 5,000 | 12 / 3 | 1.101 / .955 | .106 / .106 | 586 | 0 | 2.122 |
| Shape | 5 | 5 | 5 | 52 / 3 | 1.096 / .928 | .269 / .266 | 593 | 0 | .006 |
| Shape | 10 | 10 | 10 | 102 / 3 | 1.091 / .933 | .276 / .274 | 593 | 0 | .008 |
| Shape | 25 | 25 | 25 | 252 / 3 | 1.118 / .956 | .313 / .307 | 594 | 0 | .014 |
| Shape | 50 | 50 | 50 | 502 / 3 | 1.122 / .986 | .374 / .372 | 596 | 0 | .024 |
| Shape | 100 | 100 | 100 | 1,002 / 3 | 1.196 / 1.059 | .496 / .492 | 603 | 0 | .045 |
| Mixed, full observation | 1,000 | 25 | 1,000 | 252 / 3 | 1.102 / .966 | .383 / .378 | 596 | 1.050 | .421 |

Each row has one filter. Two actions are the Counts, leaving one packed sink in these rows. W=5,000 computation in this synthetic fixture calculates every generator vector member, even when only nominal is consumed. O-only leaves W=1 and repeats a requested output with the same bound state. Comparing the independent controls, about 0.193 s is associated with eagerly synthesizing the vector at L=5,000 and about 0.106 s with writing the per-event output values to accumulators at O=5,000, compared with 0.307 s for both. These operands are measurement controls, not a fitted additive cost model or a claim about NanoAOD I/O. The 5,000-lane weight case executed 31.72M fills but only 12,688 direct sink Gets and three distinct physical bound packet inputs. The processor does not reconstruct every replica.

Zero-entry matched P=5/25/50/100 jobs used .270/.271/.285/.306 s loop CPU on pinned CPU18. Comparing the 8,192-entry jobs leaves about .037/.088/.186 s for P=25/50/100 and differences near timing noise for P=5. Each physical chain has its own input, Defines and mask. Per-element routing reads track P while top-level packet fetches track accepted entries. At P=100 the fixture saw 264 migration-in and 265 migration-out events.

For L=1,000 and P=1, ordinary per-lane histogram actions used 1,011 Defines and 1,002 actions versus 12 and three packed. Ordinary loop CPU was .296 s versus .058 s packed, with approximately 12.69M versus 12,688 top-level sink accesses. Ordinary booking took .125 s CPU and peaked around 265 MiB, versus .936 s and 587 MiB packed. Thus ordinary was cheaper end-to-end for 8,192 tiny events. At 1,000 total lanes, group widths 10/100/1000 yielded .070/.059/.058 s loop CPU with 102/12/3 actions. Grouped booking softens action count while preserving output work. The cold generic transport JIT adds about .8 s here even for a small number of inputs. There is no reason to redirect short ordinary analyses automatically.

For L=5,000 at 1/4/8 slots, loop CPU was .307/.338/.366 s and wall .308/.086/.063 s. Loop RSS was 591/593/598 MiB. At P=100, 1/4/8 occupied about 603/601/602 MiB in these small-data fixtures. Incremental per-slot storage is small in this particular binning; histogram accumulators and physical cached values still scale with slots and histogram dimensions. The ND benchmark separately exposes its dense-slot costs.

## Production-API accounting and targeted Core change

The baseline booking microbenchmark uses the actual Define expansion, systematic manager and ROOT booking with 250 requested producers. At P=1, 2/1,001/5,001 total labels took .0005/.0120/.0573 s wall and produced the same 251 Defines. At P=26, 101/1,001/5,001 labels took .171/.189/.278 s and booked the same 6,526 Defines. Copying and resolving the global explicit label list for each producer is real O(L times requested producers times input width) work. The sampled gprof run attributed about 10% each to copying explicit labels and resolving column names, of samples attributed inside the executable. Shared libraries and the probe's teardown limit that attribution. This overhead did not justify a new lookup/registration contract in this pass. A selective candidate would also have to preserve paired/explicit collision and bare-family behavior.

The NDHistogramManager benchmark uses the normal public booking API. Its compatibility counter namespace currently creates one scalar Define per label even when downstream consumes the constant counter vector; this explains 13 to 5,012 Defines at L=1→5,000 in a P=1, two-weight-column case. These are booked metadata constants, separate from event reconstruction. Per-histogram routing also processes L label positions, and its action materializes an O(L) vector even if only one mask value is read. Removing the public counter namespace was out of scope for the measured issue.

**Retained Core change.** For a wide numeric scalar pack (at least 128 requested positions) whose actual bindings use just one physical column, pass the width to a broadcast factory. The code cache binds the source and target types. The node receives its exact input column name and width at execution setup. It converts the one numeric value and constructs the requested RVec in order. In generic setup, query the type once per distinct column. Mixed inputs, custom numeric conversions, reductions, selection and physical shifts still follow the existing path.

Three fresh interleaved trials, packing only, GCC/ROOT as above, CPU35:

| Pack dimensions | Cold booking CPU before → after | Loop CPU before → after |
|---|---:|---:|
| 128 lanes, one scalar | .767 → .758 s | .034 → .031 s |
| 1,000 lanes, one scalar | .814 → .759 s | .205 → .191 s |
| 5,000 lanes, one scalar | 1.802 → .769 s | .202 → .184 s |
| 5,000 lanes, eight physical inputs and eight consumers | 1.703 → 1.691 s | 1.653 → 1.661 s |
| 100 physical inputs, 100 lanes | .804 → .805 s | .032 → .033 s |

The first broader candidate compiled a general runtime index loop for repeated multi-input packs. Its 5,000×8 loop regressed from ~1.65 to ~6.36 s CPU. It was discarded. In the normal ND manager fixture at L=5,000, one THnSparse key contains 5,000 lanes. Median booking CPU fell 3.640→2.529 s across three fresh interleaved runs while loop CPU stayed 1.158→1.153 s. Peak loop RSS fell 631→622 MiB. The roughly 186 kB file took 0.022 s to write and 0.019 s for two-member reduction. The fixture independently validated every occupied bin coordinate, signed sum, variance and flow for both original and reduced products. With 1,000 labels across eight histogram actions (8,000 lanes), four slots reduced wall time from 1.77 to .484 s at about 17 MiB additional peak memory. The default mask genuinely broadcasts in this fixture. It does not affect the measured real V+jets packed worker: no booked Define in the real plans met the broadcast criteria. Native nonbroadcast controls across L/P and four slots reproduced all selected counts, axes, flows, signed values and variances. Full plan records were exact. The regression checks real native numeric conversion, width 127/128/257 and relinking with a different input on the cached factory. An independent mapping audit found no rule that combines shifted columns, multiplies selection weights differently, or changes lane ordering.

## Real V+jets and CMS corrections

Same verified preEE DY+2jets NanoAOD file and 20,000-event range through the real worker, CPU21. The sealed executable used Core 0e61f12f24f (event-graph sources unchanged at the task baseline), V+jets e81b02d, pinned CMS/resources, ROOT 6.40.04. The local analysis statistics branch also leaves those event graph sources unchanged. ROOT shape axes, projection/receipt semantics and correction identities were preserved.

| Real case | L | P | O joint | Defines | Setup CPU s | Loop wall / CPU s | Peak MiB | Full plan MB | ROOT MB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Nominal | 1 | 1 | 1 | 590 | 3.59 | 1.98 / 1.98 | 723 | .265 | .146 |
| No central JES/JER test additions | 105 | 71 | 105 | 11,010 | 7.41 | 3.37 / 3.36 | 790 | 5.606 | .547 |
| Total JES + JER | 109 | 75 | 109 | 11,808 | 8.11 | 3.64 / 3.61 | 803 | 5.961 | .565 |
| Production reduced JES + JER | 129 | 95 | 129 | 15,728 | 9.45 | 4.30 / 4.28 | 810 | 7.759 | .609 |
| Full JES + JER | 161 | 127 | 161 | 22,000 | 12.22 | 5.32 / 5.29 | 829 | 10.851 | .665 |
| Reduced JES + JER with 103 native PDF members | 232 | 95 | 232 | 16,243 | 9.87 | 4.54 / 4.52 | 836 | 8.394 | 1.009 |

The real plan emitted three observed action and ten filter records in each arm. Its structural producer counts were 831/11,259/12,067/15,987/22,259/16,503 in the table order. Variation mapping records were 0/1,336/1,408/1,768/2,344/2,283, plus 0/50/58/98/162/304 mask mapping records. These are recording counts, not a claim that unobserved ROOT internals and native calls emit separate records. Distinct physical jet-pT bindings were 1/1/5/25/57/25. Booking CPU here includes worker configuration parsing and native graph setup. Standalone C++ propagation and deferred Cling work are isolated in the fixture. Python campaign-generation cost and build-time C++ template compilation were outside the real-worker timer.

Main timing uses the observation-disabled paired trials except nominal, with one trial. Full plans, summary and evaluation counts are separate controls. Total persisted ROOT keys remain 12. Core JES/JER-family labels in nominal/no, total, reduced and full arms are 1/1, 5, 25 and 57 including nominal. Other object variations remain active in the non-nominal controls. Unique jet-state and per-action details are in the [real qualification report](/data/users/bkronhei/rdf-systematics-scale-20261128/real/README.md).

| Producer or access | Logical consumers or lanes | Physical bindings | Calls / denominator |
|---|---:|---:|---:|
| Synthetic L=5,000 reconstruction | 5,000 | 1 | 8,192 / 8,192 |
| Synthetic L=5,000 selected-feature and mask | 5,000 each | 1 each | 8,192 each / 8,192 |
| Synthetic L=5,000 generator | 5,000 weight indices | 1 vector producer | 6,344 / 6,344 demanded |
| Synthetic P=100 reconstruction and mask | one per state | 100 each | 8,192 per state / 8,192 |
| Real nominal top fit, reduced | 35 | 1 | 4,215 / 20,000 input, once per demanded event |
| Real nominal top fit, enlarged PDF | 138 | 1 | 4,215 / 20,000 input, once per demanded event |
| Real AbsoluteUp and jerUp top fits, reduced/PDF | shifted consumer per state | 2 | 4,215 per state / 20,000 input |

The enlarged PDF comparison added 515 cheap scalar Defines across the generator, base weight and downstream products. It did not add a fit or selection state. In the counted read diagnostic, ZeroReader calls grew 70.34M→72.29M, RDefineReader stayed at 16.39M, and direct sink input ports stayed at seven on 1,715 entries. Fills grew 205,471→369,447. The logical increase therefore costs real weights, reader traffic and fills, while sharing the same fit and mask computations. Weights have a physically vector-valued NanoAOD source and scalar extractions in the worker. There are no inferences about CPU for a new vector-native V+jets weight stack. The previous sealed real migration fixture supplies both nominal-pass/shift-fail and nominal-fail/shift-pass evidence, with signed weights, winners and original indices. This pass checked those witnesses and independently compared the new one- and four-slot histogram products.

## Observation and classification

The full synthetic L=5,000 plan is 4.45 MB, versus 358 B for summary. The full breakdown is about 1.79 MB lane references, 1.39 MB variation mappings and 1.26 MB selection mapping records. Full/summary/disabled loop CPU medians are .309/.305/.307 s. At synthetic P=100 they are .491/.483/.492 s. The enabled output is an opt-in serialization of exact mappings. Repeated physical ancestry is already linked by references. A compact mapping table could shrink repeated labels/masks further, with a new schema and oracle, but the current qualification shows no need.

Real disabled/summary/full loop CPU for reduced JES was 4.28/4.25/4.30 s and full increased RSS by about 21 MiB. The full real 161-lane case was 10.85 MB because the many physical structural producers dominate. These timings distinguish instrumentation modes from deliberately instrumented count runs. Resource decisions and payload identifiers stayed bound to the graph. The candidate-relinked real baseline and enlarged PDF workers reproduced exact bins, axes, variances and full plan records. The recorded real RSS just before loop → loop high water in the reduced/PDF/full cases was 759→800, 763→809 and 771→813 MiB. Output finalization accounts for a separate high water.

Classification is action-relative: a label is weight-only for that action if the resolved observable and selection bindings match nominal while the weight binding or member differs; changed masks make the label selection-affecting. Distinct reconstruction/calibration bindings identify genuine shifts independently of their names. Normalization-only and statistical/meta nuisances belong to the statistical contract. No event-graph classification claims a new equivalence of callable semantics.

## Statistical-model and replica boundaries

The archived W50 model reprojected all 66 sample banks and reproduced the sealed card, shape TSV and normalization/coverage receipts byte for byte. Synthetic card expansion runs the actual writer, ROOT shape parser, applicability and signed-bin validation, including intentionally nominal and inactive cells. The same-shape normalization-only control isolates nuisance count from output count.

| Fit nuisances | Processes / channels | Referenced TH1D shapes | Card build s | ROOT decode + bin/effect checks s | ROOT bytes |
|---:|---:|---:|---:|---:|---:|
| 6 | 3 / 2 | 50 | .0002 | .054 | 36,341 |
| 106 | 3 / 2 | 260 | .0004 | .197 | 176,437 |
| 1,006 | 3 / 2 | 2,150 | .0025 | 1.646 | 1,437,032 |
| 5,006 shape-heavy | 3 / 2 | 10,550 | .0061 | 8.556 | 7,039,614 |
| 5,006 mostly normalization-only | 3 / 2 | 50 | .0222 | .120 | 36,341 |

The downstream changes replace prior shape-endpoint alias scans with set membership and repeated physical/requested label searches with exact order-preserving index maps. Card parsing fell 837→75 ms at 10,550 shapes, and packed-bank projection fell 472→29 ms CPU at 5,000 lanes and 130,000 signed moments. An independent audit exercised malformed duplicate/empty/nonstrings and axis mismatch; the boundary is fail-closed. The allowed nominal identity, not-applicable, varied and normalization-only distinctions remain explicit. No statistically meaningful nuisance was collapsed. At six process/channel columns, dense formatting is negligible. ROOT object decoding is the quantified bottleneck. A sparse format across much larger process/category width and fit minimizer scaling were outside this run. See [statistical details](STATISTICS.md).

Replica/envelope reduction should run after merging signed member histograms with the intended correlation axes, before writing the released statistical model. A maximum per partition cannot be merged to recover a maximum of global member sums. Store compact merged signed contents and variance for the raw members and record the reduction prescription, correlated groups and member inventory. The experiment does not certify a new PDF physics prescription.

## Qualified bounds and next work

| Dimension | Observed bound | First practical limit |
|---|---|---|
| Logical labels | 5,000 synthetic packed; 232 real including 103 PDF members | Eager per-event weight formation and requested fills; no growth of the nominal reconstruction calls |
| Physical states | 100 synthetic; 127 real job-slice states | Real graph startup and additional correction, reconstruction and mask work; increasing multiplicity from 95→127 raised pre-loop CPU from 9.45 to 12.22 s and loop CPU from 4.28 to 5.29 s |
| Persisted outputs | 5,000 standalone keys, 5,000 ND lanes, 10,550 downstream shape objects | Fill/output cardinality, shape decoding and per-slot accumulators |
| Statistical nuisances | 5,006 across three processes and two channels | Thousands of required shapes are measurable; numerical workspace/fit behavior at that dimension was not tested |

The next project is selective persisted analysis boundaries and iteration economics. The most informative candidates separate costly stable calibration/reconstruction from frequent downstream choices and preserve immutable data, variations and signed moments.

## Independent checks and remaining asymptotics

The source audit found the old O(L × producer-inputs) propagation scan, an O(L) freeze of compatibility counter columns per namespace, and a per-action pass over every axis position (O(L × axes × histograms)). V+jets also has a redundant membership scan over unique labels in BackgroundStudy when building its inventory. The real 232-lane test leaves that cost small, and the real compiler and per-fill costs dominate. The packed bank visits valid lane/row combinations and retains per-slot occupied cells. Its small key count does not cap those cells. The statistical indexing changes remove measured quadratic work while preserving ordered bindings.

The separate physics audit checked that component, shift, branch, reduction inputs and cuts cannot be combined through the new scalar broadcast. It reproduced a pre-existing statistical error with unequal moment slots both named X and a public request containing the same name twice. The malformed cases now fail with explicit validation before ROOT projection; intentional shared effects still form one ordered request for their input labels. Core packing tests passed eight cases. The downstream run passed 18 adversarial models, five baseline unit tests plus three subtests, and eight combined tests after lane validation. The revised statistical code independently reprojected all 66 real W50 inputs with exact parity.

## Git ledger

Core branch `feature/systematic-scale` at /tmp/rdfsyst-core starts at `9e682198de5b1d566ac774a5b48510e214fea404`. V+jets branch `feature/systematic-scale-statistics` at /tmp/rdfsyst-vjets-statistics starts at `d8556f1f8134e2bc09db13768c54c0e823510f78`, final `a0caf441a6b6283c066dc8da34d105b4772439f2` (shape lookup `323677e`, lane lookup `829fdfe`, malformed lane rejection `a0caf44`). CMS discovery branch at /tmp/rdfscale-cms stayed at `ae7c432ace77c1c5e54fabc9472843e4af8d6fa8`. Real DY runs used the existing pinned sealed native build with ROOT 6.40.04 and the campaign's on-disk payloads. The real-run harness is separately committed at `9eeee6e01e5f195f63e8e803873c5e9240ff0817` on V+jets `feature/systematics-scale` in /tmp/rdfsyst-vjet, also from `d8556f1`. Neither V+jets branch changed the consumer's native physics worker. The original Core, CMS and V+jets roots remained at `53d56227a3a6838`, `fc9996895eea222` and `18e2e1b839672a1`. No changes in dirty original trees were used in the qualified builds.

## Reproduction and artifacts

Use the Core worktree `/tmp/rdfsyst-core` and [native fixture instructions](../../../examples/systematic-scale/NATIVE.md). Reproduce the standalone probes from the same SDK build with `rdf-systematic-scale-booking 5000 0 250 5`, `rdf-systematic-scale-broadcast 5000 1 20000 1`, and `rdf-systematic-scale-nd 5000 1 1 8192 core/tests/cpp/cfg/test_data_config_minimal.yaml /path/to/result.root`. Launch fresh processes and pin matched comparisons. Complete commands, native objects' link recipes, evidence and tests are under the corresponding directories in `/data/users/bkronhei/rdf-systematics-scale-20261128`. Large products and binaries are intentionally uncommitted. Source was built with the archived matching ROOT and gcc releases, not with HEAD from dirty primary checkout. No commits were pushed and the gated Condor archive retained its recorded SHA-256.
