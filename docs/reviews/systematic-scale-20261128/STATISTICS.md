# Statistical nuisance scaling

## Real W50 restoration control

The sealed 2022 preEE W50 model uses 66 input sample banks, two channels, three fitted processes plus observed data, six nuisance parameters and 50 ROOT TH1D shapes. The benchmark reprojected original bank inputs, wrote the Combine ROOT shape file with the original native writer and ran the independent release verifier. Projection took 13.89 s wall / 3.07 s CPU, native writing 0.28 s / 0.19 s, and verification 8.83 s / 2.11 s. These are one observed host run and include process startup, backend initialization, sample coverage, digests and independent production anchors. Projection peak RSS was 832.7 MiB. The wrapper used CPU 27, ROOT 6.40.04, Python 3.12.11, NumPy 2.5.5 and uproot 5.7.7.

The candidate emitted byte-identical card, shape table and per-sample normalization/coverage receipts. The independent verifier still certified scientific model `8260de9ad8c94267501539463981e75f7020b681655ee08cffad29ce70518ae1` and rejected all 18 adversarial models. Those cases include Up/Down swaps, variation-to-nominal substitutions, intentional nominal changed to a variation, denominator swaps, signed convention changes, sumw2, flow and sample coverage. Five card tests and three subtests passed. The original sealed release files are read-only inputs to this study.

## Synthetic statistical scale on the actual W50 path

The archived W50 card contract and its independently produced shapes seed the test. Synthetic extra shape effects each vary one channel/process column. Every twentieth also intentionally supplies nominal Up/Down in a second column. Other columns are explicitly inactive. A separate control changes nuisance count with purely normalization-only effects and holds actual shape count fixed. The benchmark runs the real W50 text generator, ROOT writer, parser, binding validator, flow/variance verifier and statistical model digest. Timing the synthetic cases excludes historical input sample projection, original evidence validation and reconstruction. These extra effects have no inference interpretation.

| Nuisances | Processes / channels | TH1D shapes | Build card s | Build TSV / write ROOT s | ROOT decode / validate bins / verify effect states s | Card bytes | ROOT bytes |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 6 | 3 / 2 | 50 | 0.0002 | 0.004 / 0.24 | 0.053 / 0.001 / 0.0002 | 524 | 36,341 |
| 106 | 3 / 2 | 260 | 0.0004 | 0.018 / 0.24 | 0.190 / 0.005 / 0.002 | 3,424 | 176,437 |
| 1,006 | 3 / 2 | 2,150 | 0.0025 | 0.122 / 0.36 | 1.590 / 0.039 / 0.017 | 29,524 | 1,437,032 |
| 5,006 | 3 / 2 | 10,550 | 0.0061 | 0.536 / 0.90 | 8.213 / 0.199 / 0.144 | 145,524 | 7,039,614 |
| 5,006, mostly lnN | 3 / 2 | 50 | 0.0222 | 0.004 / 0.24 | 0.044 / 0.001 / 0.075 | 252,920 | 36,341 |

Single end-to-end samples in this table establish approximate cost. Repeated parser benchmarks interleaved seven trials for each mode with the same card bytes. At 2,150 shapes the parser median fell from 46.7 ms to 15.0 ms, and at 10,550 shapes it fell from 837 ms to 75 ms. The original parser scanned every previous binding to reject two statistical shapes referencing the same ROOT key, an O(O²) term. The candidate tracks membership with a set and retains the original ordered semantic map. Unique endpoint aliases still fail; the new test aliases Up/Down to the same physical key to exercise the guard. Semantic hashes, bin values, rates and edges matched across all before/after runs. Construction and verification remain dominated by TH1 deserialization. A cProfile run at 2,150 shapes attributed 4.49 of 6.39 profiled seconds to uproot object model reads, including 4.34 s within TH1 member reads. These profiled times carry profiler overhead.

The Combine table requires a card column for every process/category pair even where the token is `-`. This bounded contract also retains explicit applicability and correlation entries for all six columns. At 5,006 shape-heavy nuisances the tested matrix had 5,019 varied, 252 intentional nominal, 24,759 inactive, and six normalization-only cells. A sparse intermediate with an explicit inactive default could help a model with many more channel/process columns. The measured six-column case favors keeping the auditable representation. Workspaces, profiling the fit, and higher channel/process widths are outside this measurement.

## Packed-bank projection before statistical reduction

A separate ROOT TMemFile fixture generates a real sparse bank with 26 projected rows per lane and signed contents filled from one negative and one positive weight. It exercises actual W50 sparse projection, including requested reverse order, missing requested labels, omitted physical labels and exact independent sumw/sumw2. No RDF loop or physical state count is associated with this downstream-only fixture.

| Raw replica lanes | Projected moments pairs | Baseline CPU median s | Candidate CPU median s |
|---:|---:|---:|---:|
| 1 | 26 | 0.00044 | 0.00044 |
| 100 | 2,600 | 0.00116 | 0.00107 |
| 1,000 | 26,000 | 0.02493 | 0.00599 |
| 5,000 | 130,000 | 0.47214 | 0.02940 |

Each process makes one warmup projection before five or seven scored measurements. The Python setup and first Cling compile are excluded. The old code linearly searched the physical labels for each requested label and searched the requested list up to twice per physical slot. The candidate keeps selected-order output, indexes requested names and looks up the slot map in expected O(L) time. The archived physical schema still exactly matches the input inventory. Mapping never identifies nuisances as equivalent and leaves actual signed projections, payload provenance, shape/statistical directives and reduction order as before.

For PDF replicas and scale members, accumulate labeled signed sums and variances in the compact event output. Merge by member before fitting an envelope, covariance or a chosen eigensystem. For example, two partitions with replica yields (7,1) and (1,7) give a combined upper envelope of 8, whereas summing the two local maxima gives 14. An eigenbasis also depends on the collection of bins and correlated process/era groups used to build it. Preserve sufficient merged replica evidence to rederive a changed fitting prescription, and retain per-member signed/variance convention, collection identity, process correlation and recipe in the statistical release. This study does not qualify a new PDF prescription. Existing V+jets fit code marks raw PDF treatment unresolved.

## Reproduce

Use the sealed W50 stage and its recorded Python/runtime paths. In the source host's replay environment the three entry points are:

```bash
python3 examples/systematic-scale/statistical_scale.py "$STAGE" "$OUT" --extra 5000
python3 examples/systematic-scale/statistical_scale.py "$STAGE" "$NORM_OUT" --extra 5000 --kind normalization
python3 examples/systematic-scale/statistical_scale.py "$STAGE" "$CANDIDATE_OUT" --extra 5000 --model-code "$VJETS/workflows/statistical_release"
python3 examples/systematic-scale/statistical_parse_compare.py "$STAGE/model" "$VJETS/workflows/statistical_release" "$OUT/card.txt"
python3 examples/systematic-scale/replica_projection_scale.py "$VJETS/workflows/statistical_release" 5000 --repeat 7
```

Pinned stage on this host is `/home/bkronhei/rdf-campaign-releases/multisite-20261127/stage`. The reproduction wrapper, raw timings, ROOT/TSV/cards, parity and adversarial receipts are under `/data/users/bkronhei/rdf-systematics-scale-20261128/statistics` outside Git. Consumer worktree is `/tmp/rdfsyst-vjets-statistics`, branch `feature/systematic-scale-statistics` from `d8556f1f8134e2bc09db13768c54c0e823510f78` to `829fdfe4415e9d758fee6c20233d42fa14ceb88d`. The two changes are `323677e2de10c08ca6b9b47c9ec0ab7501a3fffd` and `829fdfe4415e9d758fee6c20233d42fa14ceb88d`. Core fixture commit is `e2eb91c45e`. No pushes or real scheduler jobs.
