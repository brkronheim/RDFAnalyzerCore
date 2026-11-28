# Boundary D capture policy audit and local qualification

## Operating policy

Use **10 minutes of estimated useful capture CPU** per newly planned njet/pt
Boundary D shard. Keep the **64-source safety cap** and the whole-file unit.
Preserve old accepted groups and honor explicit overrides. A 15-minute
override is reasonable for a sustained, deep queue with low repair exposure.
Reserve 30 minutes for a deliberate throughput experiment with a constrained
pool. Use a 65-second policy for interactive and short-cohort diagnostics.
The policy is still explicitly opt-in.

Capture CPU is a planning quantity. It does not include the initial input
import or a Condor launch delay. If a single whole source exceeds the work
target, keep it in a singleton and measure it before requesting a range
split. Configure hard wall or scratch limits for the actual worker
environment. The selected capture policy introduces no universal byte or
output ceiling and does not change the replay policy.

## Dispatch model correction and robustness

The former headline table used longest estimated occupied job first. Its
10-, 15-, and 30-minute results at 256 slots were 2.867, 2.788, and 2.821
hours. The catalogue-order stress case on the same plans gave 2.898, 2.884,
and 3.061 hours. The prior prose compared the separate stress case without
printing its values next to the headline numbers. Both scenarios reproduce
from the four pinned input snapshots. The old headline numbers do not
describe catalogue dispatch.

Source ordering forms scientific shards. Accepted membership is immutable
until its inputs change. Dispatch order, placement, and the sequence in
which completed shards are admitted are operational. The audit feeds the
same plans into reverse, longest-useful-work-first, shortest-useful-work-
first and 256 deterministic shuffled queues, in addition to catalogue
order. Random shuffles measure sensitivity to order. They give neither a
model for the negotiator nor sampling confidence intervals for real wall
time. In alternating-capacity runs extra slots stop admitting work in the
low window and finish already running work. They are not preempted.

| Target | Selective random median at 64 | At 128 | At 256 | Fixed CPU h | Median / p95 one-source repair CPU |
|---|---:|---:|---:|---:|---:|
| 10 min | 11.339 h | 5.715 h | 2.910 h | 16.45 | 9.90 / 10.21 min |
| 15 min | 11.204 h | 5.670 h | 2.891 h | 11.05 | 14.83 / 15.20 min |
| 30 min | 11.167 h | 5.722 h | 3.031 h | 5.83 | 29.62 / 30.19 min |

The catalogue ordering was noticeable but did not change the policy
decision. At 256 slots, it was outside the low end of the shuffled trials
for 10 minutes and at percentile 99.6 for 30 minutes. It widened the
30-vs-10 comparison by about three minutes, but the shuffled queue still
favored 10 or 15 minutes at that slot count. At 64 slots, the 10-to-15
minute improvement is about 8 minutes out of 11 hours. At 256 slots it is
about 1 minute. The full shuffle ranges overlap, and their central 90% intervals are separated by about 18 seconds. Thirty minutes can
gain further at low effective availability. It loses relative to 10/15
in the steady 256-slot selective scenario and in the narrower DY/Z queue.
Treat 10–15 minutes as the ordinary plateau and 30 minutes as sensitive to
capacity and the active cohort.

The audited historical evidence includes 18,433 joined W50 job CPU and
execute-to-exit intervals, a summed wall/CPU ratio of 1.030, and 39,199
eligible same-slot adjacent gaps with p50/p95 1/52 seconds. A separate
archive replay examined 39,226 starts in 311 almost-simultaneously
submitted clusters. Its pair-weighted ProcId/start inversion rate was
about 0.093% when second-resolution ties were excluded. These were old
njet/pt arrays. Their ProcId ordering does not identify order across
samples in the future Boundary D queue. W50 also recorded nine logical
jobs with retry increments and five holds/removals in scheduler logs.
The model uses a 1.05 elapsed multiplier and 0–60 second rematch scenarios.
A one-hour failure hazard and independent per-job loss are separate
sensitivity cases. Neither hazard is estimated for future D jobs by
these logs. Source replacements are unmeasured in frequency and use
explicit 0.1% and 1% scenarios.

| Target, cap 64 | Selective jobs | Work binds | File cap binds | Byte caps active | Oversized whole source |
|---|---:|---:|---:|---:|---:|
| 10 min | 4,231 | 4,082 | 57 | 0 | 51 |
| 15 min | 2,841 | 2,637 | 110 | 0 | 0 |
| 30 min | 1,498 | 1,105 | 310 | 0 | 0 |

Counts allow simultaneous blockers. Some shards end at the sample
boundary. The 64-file cap adds only 15 jobs relative to uncapped at 10
minutes. The 128 and 256 caps do not improve on uncapped at that target.
At 30 minutes, the corresponding 64/128/256/uncapped counts are
1,498/1,404/1,384/1,383. That makes high cap comparisons relevant for a
future deliberately longer override. No current native worker evidence
establishes memory and resource behavior for 64 or more simultaneously
held source leases. An unconditional 16 GB input ceiling has a meaningful
planner effect, taking the baseline selective 10-minute count from 4,231
to 4,373. Use such a ceiling only when source copies consume that worker's
scratch allocation.

Under fixed 1% independent per-attempt failure, the expected extra capture
CPU is about 6.8 hours at 10 minutes and 6.7 hours at 30 minutes for the
selective queue. Each individual long lost attempt costs more. At one
changed source per 1,000, expected repair CPU rises from about 9.8 to 26
hours from 10 to 30 minutes. A global correction change invalidates all
affected shards under either policy.

## Local measurements

| Sample | Whole sources | Input GB | Events | Admitted | Retention | Useful CPU s | Capture CPU s | Wall s | Max RSS MiB | D MB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| DY target | 18 | 5.007 | 2,769,494 | 242,557 | 8.758% | 568.52 | 606.02 | 609.06 | 1167 | 81.333 |
| DY target sibling | 1 | 0.444 | 246,460 | 21,523 | 8.733% | 53.05 | 69.38 | 70.11 | 928 | 8.249 |
| DY intermediate | 17 | 4.577 | 2,530,594 | 221,646 | 8.759% | 522.87 | 563.88 | 566.89 | 1155 | 74.723 |
| W+jets comparison | 4 | 1.271 | 1,015,147 | 863 | 0.085% | 103.95 | 121.38 | 122.44 | 899 | 0.311 |
| Gamma+jets sparse | 1 | 0.017 | 7,629 | 7 | 0.092% | 1.28 | 14.32 | 14.60 | 822 | 0.010 |

| Shard | Estimated CPU s | Actual useful CPU s | Error | Booking CPU s | Input CPU s | Transitions | ROOT opens | ROOT-read MB | Peak output scratch MB | Wall s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| DY target | 555.80 | 568.52 | +2.3% | 9.27 | 0.34 | 17 | 54 | 1853.153 | 101.27 | 609.06 |
| DY target sibling | 49.46 | 53.05 | +7.3% | 10.32 | 0.30 | 0 | 3 | 137.482 | 19.26 | 70.11 |
| DY intermediate | 507.85 | 522.87 | +3.0% | 8.87 | 0.31 | 16 | 51 | 1686.486 | 94.22 | 566.89 |
| W+jets comparison | 169.57 | 103.95 | -38.7% | 9.35 | 0.32 | 3 | 12 | 443.364 | 9.23 | 122.44 |
| Gamma+jets sparse | 1.27 | 1.28 | +1.3% | 8.62 | 0.25 | 0 | 3 | 4.643 | 0.61 | 14.60 |

| Campaign | Fresh CPU s | Capture CPU s | Index CPU s | Replay CPU s | Stable-edit savings CPU s | Holdout events | Physics |
| --- | --- | --- | --- | --- | --- | --- | --- |
| DY target | 499.31 | 675.40 | 1.26 | 2.48 | 496.83 | 66052 | Exact |
| DY intermediate | 410.42 | 563.88 | 0.68 | 2.38 | 408.04 | 55454 | Exact |
| W+jets comparison | 107.41 | 121.38 | 0.57 | 0.72 | 106.69 | 201 | Exact |
| Gamma+jets sparse | 10.31 | 14.32 | 0.57 | 0.66 | 9.65 | 1 | Exact |

| Scenario | Reprocessed sources | Reprocessed entries | Capture CPU s | Capture wall s | Input GB scoped | Native ROOT read GB | D MB rewritten | Parity |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Injected failure, retry only | 18 | 2,769,494 | 606.02 | 609.06 | 5.007 | 1.853 | 81.333 | Exact |
| One-source replacement | 18 | 2,769,494 | 611.46 | 614.29 | 5.007 | 1.853 | 81.328 | Exact |
| Global JER invalidation | 19 | 3,015,954 | 660.72 | 664.27 | 5.452 | 1.991 | 88.902 | Exact |

The DY fixtures used distinct official 2022 preEE NanoAOD files. The
17- and 18-source cases share files and are independent executions of
overlapping membership. W and Gamma+jets are shorter comparisons.
Nine new DY files added 4.773 GB of verified physical input. Three new W
files added 1.254 GB. The single-stream authenticated imports checked
catalogue bytes and Adler-32, then sealed local prepared SHA-256 and entry
coverage. Failed replica requests were excluded. Capture used the
prepared stores on Rubin ext4 and did not copy source bytes into a new
per-job scratch directory. Input opening CPU is the native opening
stage. ROOT-read bytes are logical application reads, including ROOT I/O
within the native process. Kernel process-tree samples were mostly
warm-cache, so they are not a cold-storage or transfer benchmark.

The 18-source primary used 17 file transitions, had a 1,167 MiB GNU time
peak RSS, and sampled a 101.27 MB maximum of its temporary and final
output files. It published a 94.06 MB product of which 81.33 MB were D
rows. Sampled early and late process-lineage RSS medians increased from
roughly 1.00 to 1.10 decimal GB. This is bounded growth in the observed
run. It does not establish a memory bound at 64 sources or 30 minutes.
Graph booking was 8.87–9.27 CPU seconds across 17–18 sources. File count
changed alongside input coverage, so these runs do not isolate a
transition-only cost per file.

Fresh physics used the same native build but the ordinary source-chain
entry point. All 129 lanes passed, including nominal, JES AbsoluteUp, JER
Up and weight variations. The held-out DY terminal sum had 66,052
physical events, and agreed exactly on both histogram banks, signed
fills, sumw2, coordinates, axes, and flows. The independent, unedited
ordinary source-chain row oracle also matched all 264,080 admitted rows
and 31,898,575 fill tuples,
with binary64 event weights and verified source-chain entry order.

The interrupted large attempt lost 75.54 native CPU seconds and 76.11
total CPU seconds. It left no product or temporary generation. Retry
captured only that shard and retained the already accepted sibling.
The source-replacement fixture changed the bytes of one constituent
without changing its physics events. It invalidated only the owner,
which held 91.8% of this bounded two-shard sample. It took an additional
1.77 CPU seconds for source preparation, 1.33 for index publication,
and 2.59 for verified replay. Turning JER off rejected both stale
generations under the new upstream identity, and the newly captured
127-lane result reproduced the independent JER-off reference.

At target scale a large replay partial exposed duplicate TTree key
cycles from ROOT autosave. The old reducer properly refused to reduce
it. The writer now disables autosave for private, atomically published
partials that have a single explicit final write. The strict reader
still rejects duplicate keys. The new native test exercises a partial
over the autosave threshold. Core also reports the bounded native error
tail before deleting a failed transaction. With the fixed projector,
two tasks with one shard each and one task with both shards independently
reproduced the original direct physics. Local makespans were 7.08 and
8.83 seconds, versus 2.56 seconds for direct replay over 89.58 MB. No
replay planning policy change is justified by this sample.

Clean restoration passed with the fixed projector in campaign
`57bf52fd707e54beeca13ada22f2847f3713d62e3a5e3f6943fe61442f3c377d`.
The loopback-only relocated environment took 145.37 seconds to
reimport and verify 19 prepared source identities, attest two
independent shard products, and compare direct replay and reverse-
completion batched reduction against fresh. It checked all 264,080
admitted rows and retained dataset science identity
`dc4845e04ce5848bd2176b469e07a4ffab9f24e4b6f82f02a56e9f5504992a27`.
The older projector also reproduced the duplicate-member failure in an
isolated restoration, before the fix. Only the fixed campaign is
qualified.

## Inventory after local calibration

| Class | Files | Planned shards | Median files | Median work CPU s | D GB estimate |
|---|---:|---:|---:|---:|---:|
| DY | 20,902 | 1,343 | 15 | 574 | 43.64 |
| Data | 19,107 | 5,000 | 3 | 525 | 9.54 |
| Diboson | 4,466 | 512 | 5 | 545 | 14.06 |
| GammaJets | 13,576 | 825 | 10 | 567 | 1.25 |
| QCD | 9,439 | 251 | 35 | 583 | 0.02 |
| SingleTop | 4,769 | 174 | 26 | 571 | 2.88 |
| TTbar | 6,137 | 1,797 | 2 | 497 | 20.05 |
| WJets | 32,053 | 1,562 | 20 | 584 | 44.49 |
| ZNuNu | 8,856 | 360 | 15 | 569 | 43.59 |

The DY+W fit uses 0.20609 ms per entry for exact DY and 0.10240 for exact
W. Previous anchors were 0.20069 and 0.16704. The matched 18-file DY
point was 2.3% above its original estimate. W was 38.7% below its
original estimate and has only a four-file, 104-CPU-second check.
Applying that W profile through the inherited class scaling makes the
main forecast a calibration scenario, especially outside the measured
sample. The DY-only sensitivity retains the old W rate.

| Forecast | All / selected jobs | Selected useful CPU h | Fixed CPU h | Projected D GB | Random median / p95 at 256 |
|---|---:|---:|---:|---:|---:|
| DY+W | 11,824 / 3,265 | 503.9 | 12.8 | 131.7 | 2.265 / 2.270 h |
| DY only | 12,867 / 4,264 | 658.0 | 16.7 | 143.5 | 2.933 / 2.955 h |

The main queue has 102.0, 51.0, 25.5 and 12.8 jobs per slot at 32,
64, 128 and 256 slots. Median / p95 hours at those counts are
17.464 / 17.478, 8.776 / 8.788, 4.432 / 4.439 and 2.265 / 2.270.
With the updated rates, 10 minutes also wins the 256-slot median over
15 and 30 minutes (2.290 and 2.403 hours). The rate-calibration spread
is substantially larger than the random-order spread at fixed rates.
The cap binds in 61 of 3,265 groups, and lifting it removes only 15 jobs.
This projection uses catalogue ordering as deterministic input to
packing. Actual accepted plans use pinned prepared identities.
The projected inventory covers all 341 units and 119,305 source
records once, and includes source-size and D payload estimates for
each planned shard. It does not activate persistence.

DY, W and Z retain 84.72% of archived lane-fill work and all three
rank at the top of projected retained storage. W and DY lead that
selective queue's projected capture CPU. Data has the largest all-unit
capture proxy and little archived lane-fill work, an example of why
enablement remains selective. The bounded matched DY edit saved
496.83 CPU seconds and W saved 106.69 CPU seconds. Projected
sample rankings of runtime, D bytes, lane work, and paired savings
are recorded with their calibration limits.

[Dispatch and constraint tables](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-target-scale/audit/tables-final.md)
give the baseline reproduction and full uncertainty distributions.
[Final planner forecasts and rankings](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-target-scale/audit/recalibrated/comparison.md)
compare both calibrated scenarios, with exact catalogue coverage evidence.

## Release integration

Core retains the generic prepared-source, immutable plan, verifier, and
deterministic replay interfaces. V+jets owns the selected capture budget,
explicit sample opt-in, joint observable definitions, and lane physics.
The separate njet/pt workflow reports the planned useful work and target,
source and shard counts, and accepted generations reused or changed since
a pinned prior dataset. The integration test reopened a two-shard
accepted product, retained both products with zero recapture, and
reproduced the terminal bank. The site qualification remains separate
from ordinary release activation and existing products.

**Readiness verdict.** The ten-minute policy is qualified for the
measured local DY topology. Scheduler qualification is required before
a shared-pool production recommendation. The W and sparse Gamma runs
inform the work model and scientific checks. They do not qualify
target-length memory or wall for those classes. Fifteen- and
thirty-minute jobs, the 64-source physical envelope and cross-host
staging remain outside the measured scope. The local release-facing
opt-in, artifact reuse diagnostics and replay fix are ready in their
feature worktrees.

## GATED HTCONDOR BOUNDARY-D CAPTURE QUALIFICATION

Executable gate pin **54dcd9b3642ec4df7d813d134af55ecb9b52e8ffbe8c2cf1f55aa11c836cec16**. Exact file paths, Events entries, SHA-256 source descriptors, capture task pins and independent local physics reference identities are in plan.json. The official NanoAOD LFNs for each job are also listed in sources.tsv.

| Job | Sample | Exact shard | Files | Useful CPU s | Capture CPU s | Input bytes | Output bytes |
|---:|---|---|---:|---:|---:|---:|---:|
| 1 | DYto2L-2Jets_MLL-50_2J_FxFx_2022_preEE | 8d46c6b0699f2acb31c532052b03edd739b4d470e922e20a5d50710024d7e333 | 17 | 522.87 | 563.88 | 4,576,574,118 | 86,929,915 |
| 2 | DYto2L-2Jets_MLL-50_2J_FxFx_2022_preEE | d5aeae5e9ab65e525f0982230ebed4bdbe82bc54161932fcdfecbbdcee8cd8fc | 18 | 568.52 | 606.02 | 5,007,379,490 | 94,058,966 |
| 3 | DYto2L-2Jets_MLL-50_2J_FxFx_2022_preEE | 8d46c6b0699f2acb31c532052b03edd739b4d470e922e20a5d50710024d7e333 | 17 | 522.87 | 563.88 | 4,576,574,118 | 86,929,915 |
| 4 | DYto2L-2Jets_MLL-50_2J_FxFx_2022_preEE | d5aeae5e9ab65e525f0982230ebed4bdbe82bc54161932fcdfecbbdcee8cd8fc | 18 | 568.52 | 606.02 | 5,007,379,490 | 94,058,966 |

The 4 logical dispatches use 2 independently measured scientific recipes. Repeated shard IDs identify separate workload repetitions. Use them only to test scheduler starts and resource use.

Across the chosen recipes there are 18 unique source identities and 17 common to all jobs. This is a repeat-access, potentially warm-cache trial.

Two active one-CPU jobs, 3,000 MB requested memory and 4,096 MiB starter scratch per attempt. Initial executions budget approximately 2,182.77 useful CPU s and 2,339.80 CPU s through the capture publication. Each eligible worker does one additional verification after publication. Modeled ready-two-slot completion is 21.0 minutes based on local elapsed measurements and a 20-second poll allowance. Actual matchmaking and queue wait are unqualified. The optional retry can add at most one attempt; the run fence is 14400 s.

The initial jobs address 19,167,907,216 prepared source bytes including repetitions, with 7,079,276,514 summed native ROOT bytes based on the prior local measurements. The planned source size bound with one optional retry is 24,175,286,706 bytes. These figures are local reads. There is no Condor file transfer. Initial output is about 361,977,762 bytes, plus one job if retried. The trial writes products and temporary siblings beneath this private directory only. The largest local sampled transient was 101,270,207 bytes.

Collector hepcms-ce2.privnet, schedd and execution machine hepcms-rubin.umd.edu. A Rubin-local source lease binds mount, boot and inode. Re-preflight after reboot or runtime changes and re-import through the verified preparation path if the lease is stale. This gate measures matching, slot turnover and capture behavior on Rubin. Input and runtime caches remain in their ordinary site state. Cross-host staging and a shared production pool need separate evidence.

    Q=/tmp/rdfproduct-target-scale/examples/persisted-boundaries/partition-set/qualify_njetpt_condor_capture.py
    D=/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-target-scale/condor/rubin-real-pilot
    ID=54dcd9b3642ec4df7d813d134af55ecb9b52e8ffbe8c2cf1f55aa11c836cec16
    q() { local operation=$1; shift; /usr/bin/python3 "$Q" "$operation" "$D" --expect "$ID" "$@"; }

Offline preflight and submit-ad validation passed. Neither contacted the scheduler.

    q preflight
    q dry-run
    q status

Launch only after separate user approval of the exact token.

    q launch --approve "RUN-HTCONDOR-BOUNDARY-D-CAPTURE/$ID"

Monitor local state and the per-attempt events.log, stdout.txt, stderr.txt and receipt.json. Use the same definitions in a second terminal. Stop drains in-flight work. Abort removes only matching owner and run-tag jobs. Drain reconciles positive terminal records without dispatch.

    q status
    q stop
    q abort
    q drain

After positive terminal reconciliation package and checksum evidence before local cleanup.

    q package | tee "$D/evidence.sha256"
    sha256sum -c "$D/evidence.sha256"
    read -r DIGEST ARCHIVE < "$D/evidence.sha256"
    q cleanup --sha256 "$DIGEST"

Success markers are HTCONDOR_BOUNDARY_D_CAPTURE_VERIFIED and HTCONDOR_BOUNDARY_D_CAPTURE_OUTPUTS_CLEANED.

HTCONDOR_BOUNDARY_D_CAPTURE_QUALIFICATION = PREPARED_NOT_RUN
