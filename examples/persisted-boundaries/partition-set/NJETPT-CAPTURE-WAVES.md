# Boundary D capture under bounded concurrency

The [dispatch and target-scale follow-up](NJETPT-TARGET-SCALE.md)
distinguishes operational order from scientific shard formation. At 256
slots the headline table used longest-first dispatch (2.87 h at ten minutes
and 2.82 h at thirty). The catalogue-order stress case used the same shards
and gave 2.90 h and 3.06 h.

## Production decision

Use **600 seconds of estimated useful CPU per shard** and a **64-source
safety cap** for newly planned njet/pt Boundary D work. Set the
`capture_ms` budget to 600000, excluding fixed per-shard setup. Whole files
remain the default. Keep accepted products at their existing memberships.
Apply the new policy to new/open work and regenerate all affected work
with the new policy only if an intentional migration is already due.
Boundary D activation stays opt-in.

A 15-minute budget is reasonable for sustained captures with hundreds of
jobs remaining, a smaller slot pool, and low source-replacement exposure.
For a small opted-in cohort, check the remaining queue depth at the
available slot count. When 10-minute shards give fewer than two to four
jobs per effective slot, compare a 5-minute plan or use the 10-minute
plan with fewer slots. More parallelism can matter for that smaller run.
The historical 65-second policy is a diagnostic or interactive override.

Use actual scratch availability as an input-byte guard only if the runner
copies complete files into allocated scratch. The current capture path holds
verified source descriptors and opens the source for edge-key/row
attestation. The D witness is decoded in chunks. Input bytes, D bytes, and
resident memory are distinct constraints. Use 64 files as a conservative
open-descriptor and source-transition guard. Today there is no measured
memory limit for 64-file or 10-minute jobs. If a single source is above
target, report it and keep it as a whole-file singleton. Subdivide it only
after its measured runtime/range repair violates the execution budget.
Review jobs whose conservative occupied-wall estimate exceeds 30 minutes
before bulk dispatch. That is an operational review threshold. The generic
archive launcher requested 7200 seconds, with 3000 MB RAM and a 20,000 MB
disk request for the inspected DY submission. Those requests do not
establish a guaranteed site limit.

The njet/pt wrapper supplies this planner policy for an opted-in sample
without an explicit override. Its execution path is currently local.
The study estimates a hypothetical bounded pool for the same work and
does not deploy a Boundary D HTCondor executor.

## Scope and calibration

The pinned five-era W50 no-PDF njet/pt catalogue provides 341 sample-era
units, 119,305 whole NanoAOD files, 40.64 billion Events entries, and
71.19 TB of advertised input. The main selective scenario models DY, W,
and binned Z→νν as a shared queue (96 units, 61,811 files, 14.24 billion
entries, 84.72% of archived lane fills). A narrower DY/Z scenario and
all enabled units are also modeled. These cohorts test concurrency.
Enablement remains a per-sample economics decision. An independent
selection of the 30 highest-fill units covers 80.51% of historical fills
and includes three TTbar units and one diboson unit.

The rate model uses seven exact current preEE profiles. For the other
units, it subtracts a 14-second setup scenario from historical worker
CPU and uses the median per-entry rate of at least five jobs in the
closest available same-sample, class/era, or class evidence. The main
`local-scaled` model multiplies these priors by the matched current/old
rate ratio for the class. Classes without a direct ratio use the median
of the measured MC ratios. The independent `archive` stress model uses
the historical priors at their original scale for all 334 unmeasured
units. Both preserve file-level entry counts and class variation. Exact
rates in the two models differ by multiples for some samples. Coverage is seven current profiles, 177 direct historical sample priors,
102 class/era priors and 55 cross-era class priors. Neither model measures
campaign CPU. The JSON retains per-sample provenance,
source size quantiles, work estimates, and explicit conditional D size
estimates. Archived maximum lane counts and capped fill totals bound the
historical union. For size scenarios, use the maximum lane count times a
bounded per-row size proxy, or exact-class pilot density where supported.
These are operational estimates and say nothing about current scientific
identity or exact D bytes.

### Measured setup anchors

| Local worker | Source opening/input CPU | Graph booking CPU | Event loop CPU | Other invocation CPU | Whole capture CPU / wall |
|---|---:|---:|---:|---:|---:|
| Z→νν holdback, 48,039 entries | 0.25 s | 8.98 s | 4.96 s | 4.32 s | 18.51 / 18.83 s |
| DY, ten sources, 362,804 entries | 0.33 s | 9.19 s | 71.45 s | 14.08 s | 95.05 / 95.69 s |

Other invocation CPU includes startup, execution/attestation around the
native stages, and product verification. It is partly dependent on
sources and admitted rows. The Z index publication was another 0.67 CPU
seconds. Its one-time prepared-source import took 0.56 CPU and 1.04
elapsed seconds. Seven pilot setup estimates span 4.94–14.65 CPU seconds.
Use each measured intercept where available and 14 seconds elsewhere.
Do not charge prepared-source import per attempt or multiply campaign
index publication by scheduler waves. Those costs, shared flow control,
and a campaign launch lead time are outside the modeled capture queue.

### Observed scheduler anchors

Five archived njet/pt monitoring states recorded 39,497 completed jobs,
with 11 retry increments in nine jobs. Retained HTCondor event logs show
39,502 executions, 39,497 zero-exit terminations, and separate hold/remove
evidence. Neither count determines the failure probability for future
D workers. Peak observed successful overlap ranged from 196 to 296.
All 18,433 previously archived CPU timings matched one execute-to-exit
interval. Wall/CPU p50 was 1.033, p90 1.091, and p95 1.119. The summed
wall/CPU ratio was 1.030. Use 1.05 as a rounded scenario and 1.50 as a
stress value. Among 39,199 adjacent starts on the same named slot with a
previously submitted next job, the gap p50/p75/p90/p95 was 1/8/40/52 s.
This gap can include site dispatch and other users. The model tests
0/5/15/30/60 s of rematch spacing independently. Much larger first
submit-to-execute waits measure queue delay for the entire archived
campaign and are not charged to each model job.

We pack deterministically in catalogue LFN order and never merge distinct
sample-era units. The real scientific packer orders by prepared identity,
so catalogue job membership is projected. A list scheduler processes
these heterogeneous jobs using a ready queue. The main model starts
with longest estimated jobs to limit the final tail. Alternate scenarios
use catalogue order, slow slots, total launch throttling, and lower
effective concurrency. Rematch spaces launches on the same slot after
completion and is not charged as CPU. All inputs are assumed ready.
Time-varying supply, cohort release delays, transfers, and concurrent
remote storage are unqualified. Reported times are modeled capture
makespans from a ready queue, with elapsed wall distinguished from CPU.

## Results from the full inventory

The 65-second baseline spends its per-shard CPU setup within the target, as in the earlier study. The other targets are event-work budgets before setup. File caps are 64 unless shown otherwise. The full comparison JSON also contains caps 4, 16, 32, and unlimited for each target.

| Target | All units jobs | Selective jobs | DY/Z jobs | Median/p95 files | Median useful CPU s | p95 useful CPU s | p95 input GB | All / selective D GB estimate |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 65 s / 4, baseline | 89,564 | 47,288 | 19,722 | 1/3 | 43 | 91 | 1.70 | 197.6 / 149.0 |
| 1 min | 82,750 | 43,638 | 17,509 | 1/3 | 47 | 92 | 1.82 | 197.6 / 149.0 |
| 5 min | 27,337 | 8,567 | 3,419 | 6/15 | 278 | 299 | 8.48 | 197.6 / 149.0 |
| 10 min | 12,834 | 4,231 | 1,670 | 13/31 | 575 | 598 | 17.24 | 197.6 / 149.0 |
| 15 min | 8,393 | 2,841 | 1,140 | 20/53 | 872 | 897 | 24.20 | 197.6 / 149.0 |
| 30 min | 4,336 | 1,498 | 655 | 42/64 | 1762 | 1797 | 44.60 | 197.6 / 149.0 |
| 45 min | 3,218 | 1,181 | 553 | 64/64 | 2269 | 2689 | 63.97 | 197.6 / 149.0 |
| 60 min | 2,749 | 1,087 | 525 | 64/64 | 2154 | 3579 | 63.97 | 197.6 / 149.0 |

Projected stored row payload excludes per-artifact format/runtime evidence and is largely invariant under repacking. The wide archived row-union bounds in the raw model are more informative than the decimal places in the estimates. Larger shards can decrease fixed TTree and verification artifacts. This study does not measure that saving at campaign scale.

| Selective target | Jobs | @16 h | @32 h | @64 h | @128 h | @256 h | Fixed CPU h | Fixed CPU share | Median elapsed s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 65 s / 4, baseline | 47,288 | 67.21 | 33.60 | 16.80 | 8.40 | 4.20 | 183.88 | 21.98% | 59 |
| 1 min | 43,638 | 65.33 | 32.66 | 16.33 | 8.16 | 4.08 | 169.70 | 20.64% | 64 |
| 5 min | 8,567 | 47.24 | 23.62 | 11.81 | 5.91 | 2.97 | 33.31 | 4.86% | 307 |
| 10 min | 4,231 | 45.01 | 22.51 | 11.27 | 5.64 | 2.87 | 16.45 | 2.46% | 618 |
| 15 min | 2,841 | 44.30 | 22.15 | 11.08 | 5.56 | 2.79 | 11.05 | 1.66% | 930 |
| 30 min | 1,498 | 43.60 | 21.84 | 10.94 | 5.49 | 2.82 | 5.83 | 0.88% | 1865 |
| 45 min | 1,181 | 43.44 | 21.76 | 10.92 | 5.50 | 2.77 | 4.59 | 0.70% | 2397 |
| 60 min | 1,087 | 43.39 | 21.74 | 10.88 | 5.49 | 2.82 | 4.23 | 0.64% | 2276 |

| Scope and rate calibration | 65 s @64 / @256 h | 10 min @64 / @256 h | 15 min @64 / @256 h | 30 min @64 / @256 h |
| --- | --- | --- | --- | --- |
| all, local-scaled | 42.16 / 10.54 | 32.28 / 8.08 | 31.71 / 7.98 | 31.19 / 7.84 |
| selective, local-scaled | 16.80 / 4.20 | 11.27 / 2.87 | 11.08 / 2.79 | 10.94 / 2.82 |
| dy-z, local-scaled | 6.72 / 1.68 | 4.41 / 1.17 | 4.37 / 1.17 | 4.28 / 1.14 |
| all, archive stress | 123.61 / 30.90 | 115.07 / 28.77 | 113.22 / 28.31 | 111.33 / 27.89 |
| selective, archive stress | 79.98 / 20.00 | 76.21 / 19.05 | 74.85 / 18.72 | 73.57 / 18.44 |
| dy-z, archive stress | 40.19 / 10.05 | 38.38 / 9.61 | 37.78 / 9.48 | 37.20 / 9.37 |

| Selective target | Jobs/slot @32 / 64 / 128 / 256 | Waves @64 / 128 | Utilization @64 / 256 | Last-use idle tail @256 | p95 / max wall min |
| --- | --- | --- | --- | --- | --- |
| 65 s / 4, baseline | 1477.8 / 738.9 / 369.4 / 184.7 | 739 / 370 | 81.69% / 81.74% | 3 s (0.02%) | 1.84 / 13.71 |
| 1 min | 1363.7 / 681.8 / 340.9 / 170.5 | 682 / 341 | 82.62% / 82.63% | 10 s (0.07%) | 1.86 / 13.71 |
| 5 min | 267.7 / 133.9 / 66.9 / 33.5 | 134 / 67 | 95.24% / 94.70% | 80 s (0.75%) | 5.48 / 13.71 |
| 10 min | 132.2 / 66.1 / 33.1 / 16.5 | 67 / 34 | 97.41% / 95.71% | 210 s (2.04%) | 10.71 / 13.71 |
| 15 min | 88.8 / 44.4 / 22.2 / 11.1 | 45 / 23 | 98.23% / 97.62% | 87 s (0.87%) | 15.95 / 15.99 |
| 30 min | 46.8 / 23.4 / 11.7 / 5.9 | 24 / 12 | 98.73% / 95.71% | 362 s (3.57%) | 31.69 / 31.74 |
| 45 min | 36.9 / 18.5 / 9.2 / 4.6 | 19 / 10 | 98.76% / 97.20% | 225 s (2.25%) | 47.30 / 47.49 |
| 60 min | 34.0 / 17.0 / 8.5 / 4.2 | 17 / 9 | 99.08% / 95.37% | 423 s (4.16%) | 62.87 / 63.24 |

Idle tail is the mean per-slot idle interval after that slot’s final completion. Utilization also includes the impact of rematch and any other gaps. The 10- and 15-minute selective plans still have 16.5 and 11.1 jobs per slot even at 256 slots. At 30 minutes the pool still has 5.9 jobs per slot, but less flexibility when fewer expensive samples are enabled. Individual sample boundaries need no minimum parallelism. The single studied DY preEE unit makes a single wave at 256 slots under 5/10/15/30 minutes in this projection, making tail and effective allocation materially different from the complete pool.

| Selective target | Jobs | +0 s h | +5 s h | +15 s h | +30 s h | +60 s h | Catalogue-order @256 h | Quarter slow slots @256 h | Half launch/s @256 h |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 65 s / 4, baseline | 47,288 | 6.86 | 7.38 | 8.40 | 9.94 | 13.01 | 4.24 | 4.53 | 26.32 |
| 1 min | 43,638 | 6.75 | 7.22 | 8.16 | 9.58 | 12.41 | 4.12 | 4.40 | 24.29 |
| 5 min | 8,567 | 5.64 | 5.73 | 5.91 | 6.19 | 6.74 | 2.99 | 3.23 | 4.81 |
| 10 min | 4,231 | 5.51 | 5.55 | 5.64 | 5.77 | 6.04 | 2.90 | 3.08 | 2.94 |
| 15 min | 2,841 | 5.47 | 5.50 | 5.56 | 5.65 | 5.82 | 2.88 | 3.06 | 2.89 |
| 30 min | 1,498 | 5.45 | 5.46 | 5.49 | 5.54 | 5.63 | 3.06 | 3.06 | 2.97 |
| 45 min | 1,181 | 5.46 | 5.48 | 5.50 | 5.54 | 5.61 | 3.29 | 3.08 | 2.93 |
| 60 min | 1,087 | 5.46 | 5.47 | 5.49 | 5.53 | 5.59 | 3.47 | 3.10 | 2.98 |

The five-minute plan captures most of the makespan savings, and ten minutes approximately halves its job count again. In the selective central case at 128 slots, 10 minutes cuts modeled wall from 8.40 to 5.64 hours and reduces starts over elevenfold. The 15-minute plan takes 5.56 hours and the 30-minute plan takes 5.49 hours. At 256 slots the main table reports longest-estimated-job-first dispatch. For the 10-, 15-, and 30-minute targets it gives 2.87, 2.79, and 2.82 hours. The separate catalogue-dispatch sensitivity gives 2.90, 2.88, and 3.06 hours. Thus the 30-minute target is faster than 10 minutes in the main table and slower in the catalogue sensitivity. Catalogue order is used to form projected scientific shards. A dispatch order is a separate simulation input and cannot be inferred from that source order. The single-site rematch stress can favor larger jobs, and the historical CPU stress projects a more modest 65-second to 10-minute improvement. Neither scenario changes the size of the one-source repair.

| Cap or input guard | Select jobs | All jobs | p95 Select files | p95 Select input GB | Select @128 h |
| --- | --- | --- | --- | --- | --- |
| 600/4 | 15,726 | 31,781 | 4 | 4.86 | 6.36 |
| 600/16 | 5,035 | 14,518 | 16 | 14.57 | 5.69 |
| 600/32 | 4,355 | 13,128 | 32 | 14.86 | 5.64 |
| 600/64 | 4,231 | 12,834 | 31 | 17.24 | 5.64 |
| 600/none | 4,216 | 12,801 | 30 | 17.21 | 5.65 |
| 900/64 | 2,841 | 8,393 | 53 | 24.20 | 5.56 |
| 900/64/16GB | 3,077 | 9,043 | 44 | 15.71 | 5.56 |
| 1800/64 | 1,498 | 4,336 | 64 | 44.60 | 5.49 |
| 1800/64/16GB | 1,857 | 5,479 | 64 | 15.90 | 5.51 |

The 64-file cap avoids most of the cap-driven proliferation without leaving the number of held source descriptors unbounded. At 10 minutes its selective projected 4,231 jobs are close to 4,216 uncapped. The 32-file cap is a reasonable explicit resource guard where worker limits warrant it. At 10 minutes, 68 whole sources across the all-enabled model exceed the soft target by themselves, including 51 in the selective queue. This flags work for review without requiring automatic splitting. The 16 GB illustration limits active-scratch requirements where relevant; it is not a universal byte cap. A 30-minute target drives p95 input to about 45 GB in the local-scaled selective case, which is material for any runner that copies full sources. The 45- and 60-minute targets routinely hit the 64-file cap and put hundreds of jobs beyond 60 minutes in the 1.5× runtime stress.

## Retries, repairs, and the decision

| Target | Median whole retry CPU min | Extra CPU h @0.5% | @1% | @2% | Expected retry wall allowance¹ @1% | Model median wall at 1% @128 h |
| --- | --- | --- | --- | --- | --- | --- |
| 65 s / 4, baseline | 0.94 | 4.20 | 8.45 | 17.07 | 4.16 | 8.53 |
| 1 min | 1.02 | 4.13 | 8.31 | 16.78 | 4.09 | 8.29 |
| 5 min | 4.87 | 3.45 | 6.93 | 14.00 | 3.41 | 6.08 |
| 10 min | 9.82 | 3.36 | 6.76 | 13.65 | 3.33 | 5.79 |
| 15 min | 14.76 | 3.33 | 6.70 | 13.54 | 3.30 | 5.78 |
| 30 min | 29.60 | 3.31 | 6.65 | 13.44 | 3.27 | 5.93 |
| 45 min | 38.05 | 3.30 | 6.64 | 13.41 | 3.27 | 6.19 |
| 60 min | 36.13 | 3.30 | 6.63 | 13.40 | 3.27 | 6.42 |

¹ Capacity-only allowance on 128 slots before rematch, post-failure discovery, and extra tail. The retry simulation uses eight deterministic seeds, a failed job loses a complete attempt, and it becomes eligible after the failure. These are hypothetical failure rates. A fixed independent probability increases expected job CPU by p/(1−p) regardless of target, while long lost attempts increase individual exposure. Under 128-slot capacity accounting, if 65-second jobs fail 1% of the time, 10-minute jobs would need roughly a 34% full-job failure probability to consume the same modeled capacity with 15-second rematches. With no rematch cost the crossover is around 21%. Under a constant hazard with 5% probability of loss in one job-hour, modeled extra CPU is only a small single-digit percentage over the target band. Actual eviction timing and storage failure can be correlated.

| Target | Median files | Median/p95 one-source repair CPU min | Median sample entries recaptured | Median D MB rewritten | Repair CPU h, one/source per sample | 0.1% sources | 1% sources |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 65 s / 4, baseline | 1 | 0.91 / 1.66 | 0.07% | 0.37 | 1.95 | 1.04 | 10.35 |
| 1 min | 1 | 1.07 / 1.66 | 0.08% | 0.39 | 2.20 | 1.14 | 11.37 |
| 5 min | 6 | 4.96 / 5.21 | 0.45% | 2.92 | 7.53 | 4.99 | 47.63 |
| 10 min | 13 | 9.90 / 10.21 | 0.93% | 6.05 | 14.16 | 9.84 | 89.98 |
| 15 min | 20 | 14.83 / 15.20 | 1.40% | 9.18 | 20.19 | 14.30 | 126.73 |
| 30 min | 42 | 29.62 / 30.19 | 2.74% | 16.51 | 34.24 | 26.05 | 213.38 |
| 45 min | 64 | 35.26 / 45.03 | 3.24% | 16.85 | 43.13 | 32.85 | 258.99 |
| 60 min | 64 | 35.28 / 59.81 | 3.61% | 16.85 | 48.69 | 35.90 | 278.93 |

The one-source repair statistic samples a source uniformly from the active queue. The one-per-sample scenario chooses one source uniformly in each enabled unit. Independent replacement probabilities coalesce changes to the same shard. Zero changed sources gives zero repair work. Data preparation and index publication are separate from these CPU estimates. At 1% source churn the 10-minute policy spends roughly 90 CPU hours on repair versus 10 hours for the baseline. Its initial fixed CPU saving is about 167 hours. Repeated repair cycles could change the decision, and there is no measured source replacement frequency. Global JER/JEC/fitter invalidation recomputes all affected useful work and regains the campaign-level startup and rematch savings.

| Target | Selective @128 h | Median repair CPU min | Tail @256 | Fixed CPU h | Verdict |
| --- | --- | --- | --- | --- | --- |
| 65 s / 4, baseline | 8.40 | 0.91 | 3 s | 183.88 | Interactive override |
| 5 min | 5.91 | 4.96 | 80 s | 33.31 | Small active queue |
| 10 min | 5.64 | 9.90 | 210 s | 16.45 | Production default |
| 15 min | 5.56 | 14.83 | 87 s | 11.05 | Sustained-campaign option |
| 30 min | 5.49 | 29.62 | 362 s | 5.83 | Exceptional throughput option |
| 45 min | 5.50 | 35.26 | 225 s | 4.59 | Reject as default |
| 60 min | 5.49 | 35.28 | 423 s | 4.23 | Reject as default |

Existing products should survive rollout. Repacking accepted shards solely to reach a new target spends the full capture work again. In the local-scaled selective model this represents about 653 useful CPU hours plus the new fixed charge and 149 GB of estimated row output. Preserve prior plan and dataset pins when extending a prepared inventory. Apply the new default when creating genuinely new shards or replacing products after an already required global invalidation. Explicit old planner configurations remain supported.

## Operational implications and validation

Keep the scientific unit separate from replay batching. This model leaves
TTrees, direct/replay batching, and optional transport grouping as
previously qualified. Reviewing all 341 units with the larger rule
establishes planning behavior. Local physics fixtures and existing
capture timings cover ten files and approximately 95 CPU seconds per
longest tested graph. The new wrapper's bounded cold case ran those ten
sources through one graph and one event loop. Native CPU was 81.00 seconds
including 9.00 for booking and 71.60 for the loop. The full local Snakemake
path took 138.76 CPU and 114.91 elapsed seconds, with peak RSS 1,008,964 KiB.
The same prepared ten-source sample kept both old products and the exact
129-lane holdout when reopened under the new default, without recapture.
The cold shape also reproduced the exact holdout. The dataset index has a
separate per-sample publication barrier, including serial verification
of chosen products, beyond the capture queue model. Target-scale live
Condor worker RSS, staging, publication throughput and tail are open. Prospective use should benchmark a handful of
representative prepared whole-source jobs of increasing planned work
before requesting a production pool. No 10k controller job, EOS replay,
or live scheduler experiment was launched.

Run the model with the exact previous qualification inputs:

```bash
P=/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-policy
python3 examples/persisted-boundaries/partition-set/model_njetpt_capture_waves.py \
  --catalogue "$P/inventory/catalogue.json" \
  --prior-study "$P/planning/release-evidence/policy-study.json" \
  --timings "$P/inventory/archived-job-timing.tsv.gz" \
  --archived-counts "$P/inventory/archived-bank-counts-by-sample.tsv" \
  --output /data/users/bkronhei/rdf-boundary-product-qualification/njetpt-capture-waves/model.json
```

See the [study artifacts](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-capture-waves/GIT.txt),
[Condor history audit](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-capture-waves/scheduler-history/summary.json),
and [independent workload review](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-capture-waves/independent-workload/REVIEW.md).
