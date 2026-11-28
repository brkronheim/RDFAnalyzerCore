# Boundary D policy for the V+jets njet/pt inventory

See the [bounded-concurrency follow-up](NJETPT-CAPTURE-WAVES.md) for the
current campaign capture default. The 65-second policy below records the
earlier pilot decision and its replay evidence.

**Release recommendation.** Keep the 65 CPU-second planned capture target and
a four-source default cap for qualified profiles. Estimate fixed setup once
per shard and deduct it from the additive per-source work budget when fitting
that profile. Allow a larger cap explicitly for a measured small-file tail.
Preserve prior shard membership when the inventory changes. Keep whole
sources as inputs and review a source above the soft target as a singleton.
Use ranges only when a measured singleton would violate a retry or execution
limit. The exploratory 2 GB input and 64 MB predicted D ceilings are available
as configured limits. The study favors leaving them unset by default.

Keep Boundary D opt-in. Recommend it first for stable, expensive terminal
work such as DY+2 jets and representative binned Z→νν. Prioritize measuring
the high-fill W bins rather than applying the very sparse 1J pilot across W.
TTbar and diboson are candidates when terminal development will repeat.
Keep inexpensive, empty, and short-lived units fresh by default; the measured
sparse W and gamma fixtures can still pay back on the second stable edit.
Historical QCD fill counts justify low replay priority but provide no current
D-capture rate.

Use one direct replay for small local sample datasets. It remained fastest
up to the tested 12.19 MB and 3.85 million emitted fills. When parallel replay
is warranted, start with one or two scientific shards per task. Group more
small shards within the same sample if needed to get at least about 2 CPU
seconds of useful task work. Startup was about 0.65 seconds on Rubin, so
sub-second tasks are too fine for a production default. Within the available
counters, selected fills are the best work signal to validate next; use
retained rows and measured lane/edit rates when fills must be estimated.
Use bytes to control I/O and intermediate volume. The earlier 12–16 MB
rule gives way to this work-based guidance. Larger online task sizes need
pilot timing. Physical transport grouping stays an optional remote or
archival optimization.

## Actual campaign and evidence levels

The input scope is the archived five-era W50 no-PDF njet/pt manifest
`run_cfg_run3_w50_nopdf_20261119`. It contains **341 sample-era units,
119,305 unique LFNs, 40.64 billion Events entries and 71.19 TB** of
catalogue file bytes. The local controller records and authenticated DBS
metadata joined on exact LFN. Size, entry count and Adler-32 are available for
all files, with zero disagreements in overlapping evidence. The catalogue
does not certify prepared source SHA-256 for unmaterialized objects. The
offline planner uses tagged catalogue identities and LFN order, so its
shard assignments are projections. Scientific preparation continues to use
pinned source bytes and the accepted controller ranges.

The 18,433 historical worker timings cover 66.65% of catalogue entries.
There are 126 units with no verified timing observation. For CPU-only
sensitivity, exact sample or explicitly transferred category/era rates cover
109,887 files in 285 units. That model measures historical worker work;
the current D-capture model has bounded profiles for seven units, 2,243
files, with D size projected for six units. The archive contains all 341
historical joint histogram banks. Their 54.894 billion integer lane fills
and nominal selections give campaign-scale work and retention evidence.
One event may fill several lanes. The maximum single-lane count is a lower
bound on the distinct event union, and capped summed lane counts give an
upper bound. D bytes and current replay wall cannot be recovered exactly
from the archived banks.

| Class | Input entries | Historical nominal retention | Raw lane fills | Fill share | Historical worker median ms/entry |
|---|---:|---:|---:|---:|---:|
| DY | 5.446B | 2.244% | 15.767B | 28.72% | 1.368 |
| Configured binned Z→νν | 1.999B | 6.082% | 15.682B | 28.57% | 1.262 |
| W+jets | 6.794B | 1.718% | 15.059B | 27.43% | 1.363 |
| TTbar | 2.550B | 2.546% | 4.480B | 8.16% | 1.225 |
| Diboson | 1.894B | 2.369% | 3.096B | 5.64% | 0.717 |
| Single top | 0.470B | 1.728% | 0.560B | 1.02% | 1.016 |
| Gamma+jets | 2.691B | 0.0628% | 0.218B | 0.397% | 0.339 |
| Data | 15.990B | 0.173% | 27.604M | 0.050% | 0.119 |
| QCD | 2.809B | 0.00195% | 3.785M | 0.0069% | 0.261 |

DY, Z→νν and W account for 84.72% of historical lane work. The highest
sample nominal retentions are 54.05% for Z→νν, 42.25% for W and 14.23% for
DY. Each class has sparse tails. The earlier 0.217% inclusive Z fixture is
outside this configured binned Z workload and would hide substantial
production retention. The complete checked per-sample file, bytes, entry,
lanes, historical retention and timing tables are in the evidence directory.

## Whole-source planning

The following aggregates apply the current 65-second/four-file policy to
actual catalogue file records, with local pilot estimates. Capture values
include the modeled one-time work per shard and exclude source import. The
retention column is measured on the named local pilot. The projections share
the pilot rate across the corresponding sample and era, so a small input
slice can bias the full-unit estimate. The empty data pilot provides no D
size model for data.

| Profile unit, 2022 preEE | Files | Source GB | Events | Pilot retention | Est. capture CPU s | Est. D GB |
|---|---:|---:|---:|---:|---:|---:|
| DY+2 jets | 721 | 141.24 | 77,695,706 | 8.80% | 21,614 | 2.615 |
| W+1 jet | 1,145 | 178.79 | 141,406,789 | 0.070% | 32,350 | 0.045 |
| Z→νν 200–400, 1 jet | 22 | 1.77 | 1,317,201 | 3.63% | 314 | 0.017 |
| WW→ℓνqq | 70 | 42.23 | 27,258,240 | 3.11% | 5,102 | 0.258 |
| Semileptonic TTbar | 125 | 115.31 | 49,771,670 | 3.38% | 17,025 | 0.511 |
| Gamma+jets HT 200–400, photon pT 100–200 | 148 | 23.06 | 12,160,692 | 0.092% | 2,851 | 0.006 |
| DoubleMuon | 12 | 4.12 | 4,646,904 | Empty pilot | 599 | — |

| Profile unit | D shards | Median files/shard | Median CPU s | Median D MB | Min/max D MB |
|---|---:|---:|---:|---:|---:|
| DY+2 jets | 411 | 1 | 53.38 | 6.49 | 1.12 / 12.11 |
| W+1 jet | 646 | 1 | 48.00 | 0.066 | 0.0004 / 0.107 |
| Z→νν 200–400, 1 jet | 7 | 4 | 31.17 | 1.36 | 0.105 / 8.98 |
| WW→ℓνqq | 56 | 1 | 80.39 | 4.01 | 0.014 / 11.86 |
| Semileptonic TTbar | 116 | 1 | 173.37 | 5.26 | 0.021 / 10.49 |
| Gamma+jets | 64 | 2 | 43.03 | 0.093 | 0.005 / 0.160 |
| DoubleMuon | 10 | 1 | 56.17 | — | — |

Very small projected payloads omit fixed TTree overhead. All 646 W and
64 gamma shards in this projection are below 1 MB. Multi-source capture
therefore does not eliminate the sparse tail. Conversely 176 sources in
these seven units exceed the soft target by themselves. The broad archive
CPU proxy flags 89,318 such inputs, so it is a sensitivity to older worker
rates and an indication to calibrate before splitting. It is not a range
split recommendation.

| Policy | Modeled sources | Projected shards | Under 1 MB, known D model | Indivisible over 65 s | Stable churn | Decision |
|---|---:|---:|---:|---:|---|---|
| A, 65 s and cap 4 | 2,243 | 1,310 | 741 | 176 | Scoped | Default |
| B, 65 s and cap 8 | 2,243 | 1,283 | 719 | 176 | Scoped | Explicit measured tail |
| B, cap 16 or unlimited | 2,243 | 1,279 | 716 | 176 | Scoped | Small incremental effect |
| C, cap 16 plus 2 GB source | 2,243 | 1,279 | 716 | 176 | Scoped | Optional explicit limit |
| C, also 64 MB D | 2,231 | 1,269 | 716 | 173 | Scoped | Optional; matches B on same six units |

Projected CPU falls only 0.52% from A to the loosest B. The wider
historical proxy moves from 105,083 to 104,974 shards when lifting the
cap from four to sixteen. A 2 GB input ceiling flags 6,092 of the 119,305
actual source files across 67 units. No global splitting threshold follows
from those advertised sizes. Explicit hybrid limits prevent newly expanded
groups from exceeding configured limits. Individually over-limit files
remain visible for review.

Stable addition and batch append retired no existing D-shard recipes.
A removal or replacement revised only the owning shard, and reversing
metadata order changed none. There was zero unnecessary invalidation of
unrelated D bytes under the stable policy. For the modeled DY cohort a cold
repack after one insertion instead retired two existing shards and would
reread 816 MB of unaffected source data. The per-policy churn comparison and
positive-slowdown sensitivity are included with the full planning report.

## Actual capture, profile error, and repair

Ten catalogue-verified DY sources cover 679 MB and 362,804 entries.
Two files contain about 98% of entries. Six additional small whole files
were acquired through bounded serial CMS input staging. Capture traversed
every expected file, recorded the chain transition and input identity,
and verified physical event keys on saved rows. The work-selected plan
assigned one large file and a nine-file tail. Together they retained
31,913 rows and reproduced the fresh event holdout, signed bins, sumw2 and flows.
All usual 129 lanes were present; the smaller TT and WW cases had 69
and the data pilot had one.

| Layout or shard | Sources | Input entries | Admitted | D MB | Graphs / transitions | Capture CPU | Wall | Peak RSS KiB |
|---|---:|---:|---:|---:|---|---:|---:|---:|
| One shard | 10 | 362,804 | 31,913 | 12.181 | 1 / 9 | 95.05 s | 95.69 s | 998,668 |
| Equal count, larger shard | 5 | 358,125 | 31,523 | 12.029 | 1 / 4 | 88.56 s | ~89 s | ≤1,002,172 |
| Equal count, smaller shard | 5 | 4,679 | 390 | 0.159 | 1 / 4 | 19.29 s | ~20 s | ≤1,002,172 |
| Work-selected singleton and tail | 1 + 9 | 362,804 | 31,913 | 12.192 | 2 / 8 | 105.44 s | 67.67 s | 967,736 |
| Work-selected tail only | 9 | 81,683 | 7,186 | ~2.75 | 1 / 8 | 38.51 s | — | ≤967,736 |

The equal-count captures ran serially (109.24 s total wall). The
work-selected wall uses two distinct physical cores and includes both
shards. CPU comparisons are independent of that difference in concurrent
execution. All capture CPU includes attestation. One-source setup on the
small current fixtures ranged from ~5 to 13.5 CPU seconds excluding the
timed native loop. The six prediction checks, five DY shard layouts
and an independent larger Z→νν file, gave absolute relative error p50
11.5%, p90 19.3%, p95 19.3%, and max 19.4%. The DY nine-file tail was the
largest relative miss (31.04 predicted versus 38.51 actual). The held-back
Z file retained 1,670/48,039; capture was 18.51 s versus 21.31 predicted.
The other one-file class profiles are calibrations without independent
large-file validation. The extra W holdback transfer timed out and was
excluded.

Replacing one small source with a byte-distinct ROOT metadata fixture kept
the independent singleton and rebuilt the nine-file tail. It processed
22.5% of input entries, rewrote 2.75 MB, and cost 41.40 CPU seconds including
import, plan, publication and replay. It matched the new independent fresh
chain exactly. A changed unclustered-MET setting on WW rebuilt only that
sample, changed 69 to 67 lanes, and matched its fresh result. Source import
stayed reused. A scoped JER-off Z control changed 129 to 127 lanes and
matched fresh physics. The prior multi-source DY JER-off reference also
qualified global dependency invalidation. The fresh global fallback in
the economics table is a model informed by these measurements.

## Replay and iteration economics

| Sample | D input MB/task | Shards/task | Direct or task-plus-reduction wall | CPU | Remote opens in local test | Physics |
|---|---:|---:|---:|---:|---|---|
| Work-selected DY, direct holdout | 12.192 | 2 | 0.95 s | 0.91 s | 0, two local opens | Exact |
| Work-selected DY, two parallel tasks, holdout | ~9.44 / 2.75 | 1 | 1.58 s | 2.21 s | 0, one local per task | Exact |
| Work-selected DY, one operational batch, holdout | 12.192 | 2 | 1.64 s | 1.56 s | 0, two local | Exact |
| Work-selected DY, direct regroup | 12.192 | 2 | 1.19 s | 1.12 s | 0, two local | Exact |
| Work-selected DY, two parallel tasks, regroup | ~9.44 / 2.75 | 1 | 2.64 s | 3.39 s | 0, one local per task | Exact |
| Larger Z→νν, direct, mean | 0.592 | 1 | 0.69 s | 0.64 s | 0, one local | Exact |
| Remaining single-file pilots, direct | 0.006–0.125 | 1 | 0.66–0.71 s | 0.62–0.67 s | 0, one local | Exact |

DY storage and admissions were fixed when holdout emitted 953,089 fills
and regrouping emitted 3,852,458. The extra fill work increased direct CPU
by 0.21 s and parallel task-plus-reduction CPU by 1.18 s. Fixed startup
obscures the relationship at tiny payloads. The exact-order partials were
4.21 MB (holdout) and 16.17 MB (regroup) for the parallel layout. Final
products were 1.28 MB and 2.61 MB. Broad projection can therefore make
intermediates exceed input bytes while the final histograms remain small.
The measured absolute local cost favors direct replay. This phase retains
the existing exact floating-point reduction. Reverse-completed batches in
the isolated restoration produced the same result as direct replay.

| Local sample | Fresh/edit CPU | D capture CPU | Fully charged setup CPU | D replay/edit CPU | Break-even edits | Replay wall share | Release priority |
|---|---:|---:|---:|---:|---:|---:|---|
| DY, ten sources | 72.81 s | 105.44 s | 113.83 s | 1.03 s | 2 | 21.4% | Recommended |
| W+1 jet, sparse pilot | 10.86 s | 15.42 s | 17.19 s | 0.63 s | 2 | 12.9% | Optional; measure high-fill bins |
| Binned Z→νν | 10.31 s | 14.80 s | 16.58 s | 0.63 s | 2 | 13.1% | Recommended for stable edits |
| Gamma+jets | 10.15 s | 14.24 s | 15.99 s | 0.64 s | 2 | 13.2% | Optional |
| WW | 7.86 s | 10.93 s | 12.32 s | 0.67 s | 2 | 13.8% | Optional |
| TTbar | 7.72 s | 11.28 s | 12.65 s | 0.63 s | 2 | 12.8% | Optional |
| DoubleMuon empty pilot | 3.48 s | 5.56 s | 6.57 s | 0.62 s | 3 | 12.8% | Fresh preferred for short work |

Ranked by fresh CPU in the measured slice, DY leads with 59.1%, followed
by W (8.8%), Z (8.4%), gamma (8.2%), WW (6.4%), top (6.3%) and data (2.8%).
DY holds 97.5% of D bytes. Z (1.0%), WW (0.8%) and top (0.5%) follow.
Replay CPU and wall rank DY first, followed by WW and gamma. The four
remaining pilot times cluster within roughly 0.02 seconds of one another.
The archived fill ranking gives a better campaign-scale work priority
than extrapolating the startup-heavy local mix. It still leaves complete
current replay wall and D storage unmeasured.

| Strategy | Initial prep/capture | One edit | Three edits | Five edits | Ten edits | One DY source repair | JER fallback estimate |
|---|---:|---:|---:|---:|---:|---:|---:|
| All fresh | 0 | 123.19 s | 369.58 s | 615.97 s | 1,231.93 s | 64.84 s | ~119.54 s |
| Persist all seven | 195.13 s | 199.97 s | 209.65 s | 219.33 s | 243.53 s | 41.40 s | ~119.54 s |
| Persist DY/Z/WW/top | 155.38 s | 182.82 s | 237.71 s | 292.60 s | 429.81 s | 41.40 s | ~119.54 s |

All table entries are CPU seconds. Initial charges include local source
preparation, request planning, capture, attestation and publication. Edit
costs measure holdout, a tighter stored cut and regrouping. Five and ten
repeat their mean. Source and global repair columns are additional one-off
costs. The global JER estimate uses the observed changed Z control and
other MC fresh edit costs, leaving unaffected data out. The targeted WW
setting change cost 7.42 s fresh or 12.29 s to rebuild and verify D with
the source already prepared. Both D strategies break even on the second
stable edit for the seven-unit slice. Whole-campaign break-even remains
unqualified because the current measured profiles cover seven of the
341 units.

## Workflow, closure and bounded remote plan

The njet/pt `workflows/boundary_d/Snakefile` takes an explicit sample opt-in
list from the resolved manifest, runs Core's stable whole-source workflow,
and checks sample/era, request, upstream and projector pins. It writes a
sample-level receipt and a protected terminal output. Direct and batched
real replay passed, and empty opt-in selected no Boundary D tasks.
The ordinary production DAG keeps its existing behavior.

The ten-source DY release campaign
`80fa06c238aca41929653af716c427d6e78d88bcaa64967a79e2766c8faa9156`
restored in 39.11 s, revalidated all 31,913 source-scoped rows from
relocated and reimported NanoAOD, and reproduced the 7,933-event holdout
through direct replay and reverse task completion. No correctness
comparison mixed sample physics or changed reduction order.

A separate [CERN EOS gate](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-policy/eos-ten-source/HANDOFF.md)
is prepared for the ten-source DY physics using the measured five-plus-five
layout. The two D objects contain 12.03 MB and 0.159 MB. The gate therefore
tests a real skewed workload. It cannot establish payload-balanced remote
scaling or performance of the work-selected one-plus-nine layout. Up to
two concurrent readers and 48.75 MB of expected application payload are
planned, including placement and readback. The exact plan ID
`95d9e6bbdbc55afaf245a8105cb0ac4341a7d85b02177d7ff0693e1947409841`
has an explicit approval token, independently checked dry-run, scoped
abort and checksummed packaging. No EOS replay was run.

`CERN_EOS_BATCHED_REPLAY_QUALIFICATION = PREPARED_NOT_RUN`.

`UMD_XROOTD_QUALIFICATION = BLOCKED_SITE_ACCESS`. The prepared 10k Condor
qualification remains unrun. Benchmark products, complete per-sample
tables, planning receipts and the Git ledger are under
`/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-policy`.
