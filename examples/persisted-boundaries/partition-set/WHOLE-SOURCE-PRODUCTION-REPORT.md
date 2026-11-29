# Boundary D production shards from whole NanoAOD sources

**Historical qualification.** This early policy study used the measured four-file fixture. The current qualified production policy uses a 600-second target and a 64-file cap. [Current release workflow](../../../docs/PERSISTED_PRODUCTS.md)

**Start with whole prepared files and pack by estimated capture work.** For the
qualified DY conditions use a 65,000 ms capture-work target with a four-file
cap as an initial policy. This selected the measured two-and-two layout
without knowing future D bytes. Treat the target as a planning estimate and
retain a stable prior recipe when the inventory changes. Split one file into
ranges only when its measured or conservatively estimated single-file capture
would exceed the operational retry budget, about 120 CPU seconds for a first
local tuning threshold, or when a hard job or storage limit requires it. The
largest measured file took 71.18 CPU seconds and stays whole. Existing
range captures remain available for explicit exceptional cases.

Use direct replay when the complete dataset is near the measured 12 MB
scope and one local task meets latency needs. For local parallel work at
larger scope start with one or two whole D shards per task and a roughly
12–16 MB initial payload budget. An oversized shard runs alone. Use that
as a calibration point for larger workloads. The earlier 6 MB rule was for
range-sized shards. These data support local/Snakemake tasks. They do not
establish a standalone grid task size, a hundreds-of-MB D shard policy, or
large-dataset concurrent XRootD behavior.

## Inputs and calibration

Rubin `/data`, ROOT 6.40.04, one RDF slot per worker. Capture wall for multiple
shards used at most two local physical cores. Files are real unmodified
NanoAOD sources. The full DY-like primary sample used distinct files from
`DYto2L-2Jets_MLL-50_2J_FxFx`, 2022 preEE, with 129 lanes. Three were already
prepared locally. A 136,159,824-byte fourth file was staged read-only from
the CMS federation and checked against the saved catalogue size, entry count,
Adler-32 and a recorded SHA-256. A subsequent inbound copy timed out and its
incomplete bytes were discarded. No remote replay load was generated.
The lower-retention sample is one full Summer22 inclusive Z→νν file, also
129 lanes. The subset excludes full sample production normalization.

| Sample | Measured source files | Median source MB | Median entries | Retention | Median D contribution |
|---|---:|---:|---:|---:|---:|
| DY+2 jets, 2022 preEE | 4 | 70.37 | 37,562 | 8.80% | 1.274 MB |
| Z→νν inclusive, 2022 preEE | 1 | 185.87 | 204,621 | 0.217% | 0.172 MB |

DY files span 4.55–506.18 MB and 912–281,121 entries, 74–24,727
admissions, 0.036–9.437 MB persisted per singleton and 14.69–71.18
CPU seconds for one-worker capture (median 22.21). Individual retention
was 7.90–8.85%. The group retains 31,447 of 357,157 inputs. The 721-file DY
catalogue provides context independent of the bounded test. Approximate
10th/50th/90th percentiles are 8.4/199.9/364.8 MB and 2,929/109,975/202,250
entries. The four-file fixture underrepresents typical catalogue file size.
The full Z file retained 445 events and took 21.59 capture CPU seconds. This
measures density contrast; a multi-source sparse cohort remains unqualified.

## Capture sizing and provenance

| Policy | Sources/shard | Input GB/shard | Admitted/shard | D MB/shard | Capture CPU, whole cohort | One-source repair capture CPU |
|---|---:|---:|---:|---:|---:|---:|
| One source each | 1 | 0.0045–0.506 | 74–24,727 | 0.036–9.437 | 130.28 s | 14.69–71.18 s from singleton captures |
| Fixed two, retained prior 10 MB, or calibrated 65 s capture prior | 2 | 0.141–0.511 | 6,646–24,801 | 2.540–9.466 | 103.13 s | 32.30 s measured for the smaller pair; ~72.36 s for the larger from initial capture |
| Capture prior 60 s | 1 / 3 | 0.145–0.506 | 6,720–24,727 | 2.568–9.437 | 119.63 s, composed from measured singleton and tail | 48.45 or 71.18 s from individual captures |
| One shard for the cohort | 4 | 0.651 | 31,447 | 11.996 | 93.80 s | ~93.80 s from initial capture |

Historical input-entry work was enough to reproduce the two-and-two
membership at 65 seconds, as did the 10 MB expected-retention rule on this
cohort. The 60-second prior left the big source alone and left three inputs
in the tail. Its CPU total combines separately measured runs. On sparse inputs
a retained-byte-only target can accept substantial upstream work. In a separate
1,000-source heterogeneous planning fixture, fixed four files and a retained
payload target produced estimated p90 capture times of 528 and 498 seconds.
The capture-work cap held p90 at 352 seconds under a 360-second target.
That is planner sensitivity evidence. It does not establish a production
job length. Record sample historical throughput with the inventory so the
planner can use capture cost, with source entries as the inexpensive predictor.

| D shards | Source files | Graphs | Event loops | Capture CPU | Wall | Peak worker RSS (KiB) | Total D bytes |
|---|---:|---:|---:|---:|---:|---:|---:|
| DY 4 | 4 | 4 | 4 | 130.28 s | 101.54 s | 943,128 | 12,020,967 |
| DY 2 | 4 | 2 | 2 | 103.13 s | 72.92 s | 947,560 | 12,005,690 |
| DY 1 | 4 | 1 | 1 | 93.80 s | 95.05 s | 1,008,308 | 11,996,148 |
| Z→νν 1 | 1 | 1 | 1 | 21.59 s | 21.95 s | 862,676 | 172,068 |

For DY, booking CPU fell from 36.89 to 18.19 to 8.95 s. All layouts visited
357,157 entries. Native ROOT counters show 12 opens for each layout across
inputs and other ROOT objects; the corresponding file switches within
individual capture graphs were 0, 2 and 3. Native ROOT I/O was
199.68, 200.81 and 234.33 MB. The wider chain requested more bytes on this
fixture, even while startup fell. Scoped attestation also opens source
descriptors and reads physical event-key columns. It does not rehash NanoAOD.
Independently measured local source preparation cost 3.88 DY and 0.93 Z CPU
seconds, copying and hashing each accepted file once. DY two-shard request
planning cost 0.50 CPU seconds and index publication 1.05, bringing setup to
108.56 CPU seconds. Z setup was 23.50 seconds. Reported capture CPU already
includes per-shard attestation.

The worker holds one descriptor per immutable whole source and records its
actual TChain transition, first and last physical keys, node/action identity,
and every admitted row's source ordinal and file-local entry. Portable
publication checks exact coverage of the externally pinned controller
roots, verifies each selected generation, and binds the source identities,
ordered lanes, upstream capsule and resulting TTree bytes. Event identity is
source plus file-local entry and `(run,lumi,event)`. The numeric reduction
uses canonical shard order, then source, row and lane order. Changing task
completion or batch boundaries does not change that order. When scientific
packing changes, a fresh bitwise reference must use the new declared source
traversal. This matters for signed binary64 reductions after inventory
updates can interleave source digest order across stable shards.

Independent raw comparison found all 129 lanes and every signed weight
packet bit identical to separate captures for the audited real two-file
shard, including JES AbsoluteUp, JER Up and pileup Up. For the 74,187-entry
file, JES showed 94 shift-only and six nominal-only admissions and JER
showed 38 and 27. The full four-source holdout retained 7,818 events with
939,282 signed fills and 137,561 occupied cells, matching fresh execution for
contents, sumw2, axes and flows. A mixed dataset of a two-source whole shard
plus two explicit exceptional ranges also passed direct and reversed
batched replay. The independent same-plan tamper suite rejected omitted,
extra, swapped and stale source/receipt/generation evidence. An actual
changed-JER request was rejected before reuse with an old upstream pin.

## Replay task economics

| Replay policy | Shards/task | D MB/task | Tasks | Makespan | Total CPU | Partial bytes | Physics |
|---|---:|---:|---:|---:|---:|---:|---|
| Four singleton D artifacts, one task each | 1 | 0.036–9.437 | 4 | 2.61 s | 3.72 s | 4.17 MB | Exact |
| Four singleton artifacts, pairwise tasks | 2 | 2.55 / 9.47 | 2 | 1.74 s | 2.35 s | 4.15 MB | Exact |
| Two two-source D shards, direct | 2 | 12.01 | 1 | 1.33 s | 0.98 s | none | Exact |
| Two two-source D shards, parallel tasks | 1 | 2.54 / 9.47 | 2 | 2.55 s | 3.14 s | 4.15 MB | Exact |
| Two two-source D shards, 16 MB target | 2 | 12.01 | 1 | 1.72 s | 1.56 s | 4.14 MB | Exact |
| One four-source D shard, direct | 1 | 12.00 | 1 | 0.95 s | 0.92 s | none | Exact |
| Sparse Z source, direct | 1 | 0.172 | 1 | 0.70 s | 0.66 s | none | Exact |

Repeated local batch runs include process startup, local byte verification,
output writing and canonical reduction. Timing includes host jitter; an
independent two-shard direct control measured 1.50 wall and 1.46 CPU
seconds. One worker holds one TTree open at a time. The two-source tasks
each open one D shard. They admit 6,646 or 24,801 rows before the edit.
The holdout partials total about 4.15 MB. Regrouping retains all 3,795,579
fills and creates 15.92 MB of exact-order partials. The final holdout
histogram product is 1.27 MB. The reducer in the two-task runs used about
0.8 CPU seconds for holdout and regrouping. Reduction streams terminal cell keys and
original binary64 weights, without keeping source event rows. Preserving
the serial association makes that output proportional to retained fills.
Direct replay avoids partial materialization. No new lossy summation or
reduction format was introduced.

Local whole-source capture reduces D opens to two in the recommended
layout. Physical grouping is unnecessary for ordinary local execution.
It remains optional for archival or replay-heavy remote workloads with
measured open overhead. The previous serial tiny-object EOS experiment
and same-object concurrency study remain separate evidence. This phase
does not establish XRootD performance for a much larger set of multi-file
D shards. A repeat at this small file count would add little to that
decision. The prior EOS replay gate remains prepared and unrun.

## Repair and stable inventory changes

| Change | Sources affected | D shards invalidated | Fraction recaptured | Capture CPU | Final parity |
|---|---:|---:|---:|---:|---|
| Replace one small DY source's bytes | 1 of 4 | 1 of 2 | 21.0% of entries | 32.30 s | Exact |
| Replace one DY source in each pair | 2 of 4 | 2 of 2 | 100% | 106.28 s | Exact |
| Disable JER in DY and Z | 5 of 5 | 3 of 3 | 100% | 119.64 s | Exact to the changed fresh references |

The source replacement control used immutable copies with modified ROOT file
metadata and the same Events physics. Each replacement has a changed SHA-256
and prepared identity. The one-source repair rewrote 2,539,932 D bytes and
processed 75,099 entries. The changed file originally contributed 37,530
singleton D bytes and 912 entries. This is genuine shard-level repair
amplification. The other accepted generation stayed intact. Under a
four-source monolith even that small change would recapture the entire
cohort. An interrupted two-source task was absent, prevented complete
publication and was retried independently in 28.97 CPU seconds. The accepted
sibling was retained. A hard termination left the unfinished generation's
publication lock. Recovery used a new generation directory for that shard.

| Inventory change (1,000-file structural fixture) | Sources changed | Existing D shards changed | New shard identities | Unnecessary churn |
|---|---:|---:|---:|---:|
| Add | 1 | 0 of 309 | 1 | 0 |
| Remove | 1 | 1 of 309 | 1 revision | 0 |
| Replace using stable catalogue key | 1 | 1 of 309 | 1 revision | 0 |
| Reorder enumeration | 0 | 0 | 0 | 0 |

Planning sealed 100 / 1,000 / 10,000 synthetic controller sources in
0.009 / 0.085 / 0.912 seconds. Offline verification took 0.004 / 0.035 /
0.362 seconds. The 10k plan was 6.73 MB and peak process memory was ~71
MiB. This is a structural planning stress, with no event capture or scheduler
activity at those scales.

## Iteration economics and decision

| Strategy | Initial prep/capture | Three edits | Five edits | Ten edits | One DY source repair | Global JER fallback |
|---|---:|---:|---:|---:|---:|---:|
| Fresh all | 0 | 261.57 s | 435.95 s | 871.90 s | 71.48 s | 81.60 s |
| Boundary D, both | 132.06 s | 137.22 s | 140.66 s | 149.26 s | 35.73 s | 81.60 s |
| Selective Boundary D, DY | 108.56 s | 158.87 s | 192.41 s | 276.26 s | 35.73 s | 81.60 s |

All numbers are CPU seconds. Three stable edits are the measured holdout,
tighter stored cut and bin regrouping. Five and ten repeat that measured
mean. Charges include local source import, requests, capture, attestation,
publication, and verified replay. The bounded inbound CMS placement is a
fixture acquisition cost, outside the local prepared-file workflow. With
DY repair and one fresh global fallback added to the three-edit sequence,
totals are about 414.65 s fresh, 254.55 s with both persisted, and 276.20 s
with DY persisted. Rebuilding both D datasets after global JER instead of
falling back costs about 124 CPU seconds including publication and one replay.
Restart the amortization period if choosing to rebuild then.

DY averaged 71.48 fresh and 1.06 direct-replay CPU seconds per edit. Z
averaged 15.71 and 0.66. Both break even on the second stable terminal edit
for this cohort, including all preparation. DY accounts for about 98.6% of
persisted bytes, 62% of replay CPU and 64% of summed replay wall. The retained
population strongly predicts bytes; fixed startup keeps the sparse sample's
wall contribution material. The experiment does not settle the case of a
sparse sample with many more source files. Keep persistence explicitly
enabled by the analyst, starting with expensive upstream samples whose
terminal edits are likely to repeat. Stable cheap samples can still repay
the cost. There is no retention cutoff in the workflow.

The four-source/two-shard campaign restored cleanly with the original host
paths absent, verifying archived source bytes and all 31,447 source-scoped
retained rows. It reran the exact fresh holdout in direct mode and with
reversed two-task completion in 46.61 seconds end to end, including staging
and runtime/source verification. The campaign ID is
`df6e145ee2fe19027a29c38716aae309a4216784c419ab778c12513388c4570e`.
Validation includes 72 focused Python tests, native ordered/reversed/
malformed input tests, a local Snakemake reuse and stale-request test, and
the independent real physics and repair checks.

Benchmark products, local prepared sources, planner receipts, replay
measurements, restoration archives and the Git ledger are under
`/data/users/bkronhei/rdf-boundary-product-qualification/whole-file-shards`.
Large files remain outside Git. The 10k Condor qualification remains
prepared and unrun. `UMD_XROOTD_QUALIFICATION = BLOCKED_SITE_ACCESS`.
