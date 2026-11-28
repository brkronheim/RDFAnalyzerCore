# Boundary D scientific shards and replay tasks

Use source-file shards when a whole-file retry fits the development budget. On
the measured higher-retention DY source, use ranges around 70,000 entries when
a roughly 30 CPU-second one-range recapture is worth the finer repair scope.
Each range retained around 6,200 events and produced a 2.3–2.4 MB TTree. Use
prepared source entry ranges or historical per-sample capture CPU to place
boundaries before capture. Retention and lane count govern the resulting bytes,
so a common entry count cannot guarantee a common payload. Tiny whole files can
already be the right scientific granularity.

For local/Snakemake parallel replay, pack in canonical source/range order to
6 MB with a cap of five shards, letting an oversized shard run alone. On the
four-range DY dataset this produces two tasks of two shards. Direct replay
is the fastest path for a local dataset of this size when independent retries
or multiple tasks are unimportant. Leave persistence opt-in based on expected
terminal edits and upstream stability. Leave physical grouping optional for
remote workloads with measured open penalties.

## Workload and shard sizing

The benchmark ran on Rubin `/data` with ROOT 6.40.04, one slot per task and
two distinct physical CPU cores (23 and 31) for parallel replay. Warm local
iteration was measured without cache flushing. Mixture economics use the
separate V+jets terminal banks for each sample. This is a full higher-retention
input file and a bounded lower-retention real TTbar fixture, so the mixture
weights and timing are not a measurement of the full production catalog.

| Input | Source entries (tested) | Source bytes | D rows / physical admissions | Retention | Lanes | TTree bytes | B/input | B/admitted | Capture ms/input | Verified direct holdout µs/admitted |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| DY+2 jets, 2022 preEE, whole NanoAOD | 281,121 | 506,177,171 | 24,727 | 8.80% | 129 | 9,407,779 | 33.47 | 380.47 | 0.259 | 36 |
| TTToSemiLeptonic, 2023 postBPix, preselected 5,000-entry NanoAOD fixture | 5,000 | 23,634,280 | 169 | 3.38% | 69 | 59,746 | 11.95 | 353.53 | 2.164 | 3,314 |
| Z→νν inclusive, 2022 Summer22, screening only | 12,000 of 204,621 | 185,869,202 (whole file) | 31 | 0.26% | 129 | 18,795 | 1.57 | 606.29 | 1.913 | — |

One D row is one admitted event. Across all lanes the DY file held 2,982,609
nonempty fills, and the TTbar fixture held 11,167. TTbar's replay per retained
event is dominated by fixed process work. The Z→νν observation is a retention
screen and lacks a paired fresh economics measurement.

| Sample / regime | Input entries/shard | Admitted per shard | D bytes/shard | Capture CPU, all shards | One-shard replay task CPU | Capture-only repair CPU | Recapture fraction |
|---|---:|---:|---:|---:|---:|---:|---:|
| DY whole file | 281,121 | 24,727 | 9,407,779 | 72.75 s | 0.88 s direct | 72.75 s benchmark capture | 100% |
| DY four ranges | 70,280–70,281 | 6,031–6,263 | 2,294,727–2,391,452 | 75.19 s | ~0.75 s partial task | 28.04 s | 25% |
| DY ten ranges | 28,112–28,113 | 2,396–2,532 | 916,025–974,583 | 81.58 s | ~0.72 s partial task | 19.05 s | 10% |
| TTbar one bounded source | 5,000 | 169 | 59,746 | 10.82 s | 0.56 s direct | 10.82 s benchmark capture | 100% |

| Layout | Event loops | Booking CPU | Loop/run CPU | Worker CPU | Capture CPU incl. attestation | Admit & publish CPU | Peak RSS (KiB) | Cold setup CPU incl. source import |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| DY whole | 1 | — | — | 67.23 s | 72.75 s | 2.62 s | 943,080 | 84.00 s |
| DY four | 1 | 8.96 s | 56.11 s | 65.93 s | 75.19 s | 7.93 s | 990,672 | 92.76 s |
| DY ten | 1 | 8.89 s | 53.71 s | 63.66 s | 81.58 s | 17.52 s | 1,019,388 | 110.86 s |
| TTbar | 1 | — | — | 7.85 s | 10.82 s | 1.78 s | 792,576 | 15.03 s |

The shared worker visited and processed exactly 281,121 entries for either split.
Shared-four and shared-ten native ROOT traffic was 156.73 and 156.77 MB,
including worker output-related ROOT operations. No capture rehashed the source.
The independently captured whole-file and TTbar times do not split the
phases. A separate single-partition sequence diagnostic measured booking/run
CPU of 8.84/52.50 s for DY and 5.85/1.32 s for TTbar. The
full DY setup is charged the measured 8.05 CPU-second one-time import of the
same 506 MB source, plus new range preparation. TTbar import and its scope digest
cost 0.96 CPU seconds. The decoded physics of all three DY layouts was identical.
Splitting four ways added 15,095 bytes of TTree storage and about 8.8 CPU seconds
of initial setup over one shard. Ten shards mainly added per-leaf attestation
and publication work. A four-way range repair recaptured 70,280 entries and
wrote 2,294,678 row bytes. Withdrawal, readmission, index republication and
verified replay brought the full repair to 33.53 CPU seconds, with three accepted
products unchanged and exact post-repair physics. The separately measured
ten-way repair processed 28,112 entries and wrote 932,436 bytes.

## Replay granularity and numeric contract

The holdout retains 6,149 of the admitted DY rows and 739,173 signed fills. Each
partial has one ordered terminal contribution stream per scientific partition.
Each accepted original binary64 weight and its terminal bin key is sufficient
to preserve the original addition order, including the order used for sumw2.
The reducer checks exact membership and native batch identity, then consumes
canonical partition/event/lane order. A rounded per-task histogram would lose
information needed for that result. The science ID and dataset ID stay invariant
across task layouts. The plan ID, partial IDs and serialized ROOT hash describe
one execution.

| Scientific shards | Shards/task | D bytes/task | Admitted/task | Held fills/task | Opens/task | Task CPU | Task wall | Shards repeated if task fails |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| DY ten | 1 | 0.92–0.97 MB | 2,396–2,532 | ~70k–77k | 1 | ~0.72 s | ~0.76 s | 1 |
| DY ten | 2 | 1.85–1.94 MB | ~4,840–5,020 | ~146k–150k | 2 | ~0.75 s | ~0.82 s | 2 |
| DY ten | 5 | 4.70–4.76 MB | 12,289–12,438 | 366,194–372,979 | 5 | ~0.86 s | ~0.91 s | 5 |
| DY ten | 10 | 9.46 MB | 24,727 | 739,173 | 10 | 1.05 s | ~1.11 s | 10 |
| DY four | 2 | 4.68–4.74 MB | 12,289–12,438 | 366,194–372,979 | 2 | 0.78–0.79 s | 0.84–0.87 s | 2 |
| TTbar one | 1 | 0.060 MB | 169 | 2,828 | 1 | 0.56 s direct | 0.59 s direct | 1 |

| Replay strategy | Tasks | Total source / reduction opens | Makespan | Total CPU | Reduction CPU | Physics |
|---|---:|---:|---:|---:|---:|---|
| DY ten, per shard | 10 | 10 / 10 | 4.58 s | 7.69 s | 0.52 s | Exact |
| DY ten, two shards/task | 5 | 10 / 5 | 3.05 s | 4.24 s | 0.51 s | Exact |
| DY ten, five shards/task | 2 | 10 / 2 | 1.54 s | 2.23 s | 0.52 s | Exact |
| DY ten, one partial task | 1 | 10 / 1 | 1.72 s | 1.57 s | 0.52 s | Exact |
| DY ten, direct full fan-in | 1 | 10 / 0 | 0.97 s | 0.92 s | included | Exact |
| DY four, per shard | 4 | 4 / 4 | 2.69 s | 3.50 s | 0.51 s | Exact |
| DY four, two shards/task | 2 | 4 / 2 | 1.53 s | 2.20 s | 0.52 s | Exact |
| DY four, one partial task | 1 | 4 / 1 | 2.15 s | 1.53 s | 0.52 s | Exact |
| DY four, direct full fan-in | 1 | 4 / 0 | 0.93 s | 0.89 s | included | Exact |
| DY whole, direct | 1 | 1 / 0 | 0.92 s | 0.88 s | included | Exact |

Strategy measurements include process startup, verification, writing and
reduction. Times are rounded medians, with some host jitter. Direct controls
used one process. The final native binary reproduced the recommended layout
with 1.46 s makespan for holdout. Its task wall included ~23 ms verification,
~65 ms native open phase, ~420 ms read/decode/project/partial-fill loop and
~8 ms postcheck per task. Native write timing was ~20–50 ms for these partials.
Process startup, schema setup and other finalization are included in the full
task times. The plan cost ~5–20 ms. Each task used ~510–515 MiB peak RSS. The
holdout tasks reported ~9.44 MB total ROOT payload. Local integrity checking
also reads the D bytes before and after the task, so ROOT payload excludes
roughly another 18.8 MB plus attestation reads. Each task holds at most one
input TTree open. The reducer holds one partial open and its sparse terminal
bank. Its metadata is linear in shards/tasks.

The two holdout partials total ~3.25 MB. In the bin regrouping edit the same
two tasks produce 12.53 MB of partials from 9.42 MB of inputs because all
2.98 million fills survive. The reducer takes 0.47 CPU seconds for the
holdout and 0.71 for regrouping on the final binary. Ordered contributions
scale with terminal fills. The current single canonical reducer should be
measured again if a substantially larger or broader production scope makes
its serialized work material. These measured task durations fit local
multiprocessing. They are too short to justify individual grid submissions
on this evidence.

The independently audited full-file holdout tested task widths 1, 3 and 10,
reverse completion order, and arbitrary interleaved membership in the native
reducer. Source membership and all 129 lanes matched. JES AbsoluteUp
showed 106 shifted-only admits and seven nominal-only admits in the compared
selected population. JER Up showed 45 and 28, respectively. The pileup
weight lane changed weights without changing the audited coordinates.
Nominal, the shifted lanes and the weight lane all reproduced the fresh
bank exactly, including the axes, flows, signed weights and sumw2. The final
binary also passed paired fresh tighter-cut and bin-regrouping tests.

A torn native output was rejected before task publication. The reduction
refused incomplete coverage. Rerunning the one missing three-shard task
restored the exact result while other committed tasks stayed byte-identical.
Copied receipts, swapped and truncated partials, duplicate or omitted members,
wrong edits, and a valid ROOT partial stamped for another batch were rejected.
The local Snakemake run created two tasks from an independently published
two-source DY index, batched across file boundaries and matched the matching
fresh bank. A dry-run with a changed edit refused to write the protected
prior plan. Use a new output and plan directory for the new edit.

## Two-sample economics

The measured three-edit sequence includes holdout, tighter cut and regrouping.
Times below sum CPU across separate per-sample jobs. The larger projections
lengthen DY replay even with unchanged D payload. These results bound a local
V+jets mixture, with one strong higher-retention file and a deliberately smaller
TTbar fixture. They do not determine which samples dominate a full campaign.

| Sample | Retention | D payload | Fresh CPU/edit | D CPU/edit | Share of summed replay wall | Persistence |
|---|---:|---:|---:|---:|---:|---|
| DY four shards | 8.80% | 9.42 MB | 61.83 s | 2.44 s, batched | ~75% | Enable for two or more stable eligible edits on this scope |
| TTbar bounded input | 3.38% | 0.060 MB | 7.76 s | 0.56 s, direct | ~25% | Enable for three or more stable edits here; fresh is inexpensive for one or two |

Wall shares use summed observed per-sample replay wall, with separate
within-DY two-task scheduling. DY dominated the local mixture's D bytes
(99.4%) and batched replay CPU (about 81%). Cheap sparse samples can still
amortize if their upstream stays stable. One 5,000-event fixture cannot
establish a TTbar campaign-wide enablement threshold.

| Strategy | Initial prep/capture | 3 edits | 5 edits | 10 edits | DY range-local repair | TTbar source-local refresh | Global fallback |
|---|---:|---:|---:|---:|---:|---:|---:|
| Fresh all | 0 | 208.75 s | 347.92 s | 695.83 s | 61.83 s | 7.76 s | 60.80 s |
| D all | 107.79 s | 116.78 s | 122.77 s | 137.76 s | 33.53 s | ~14.4 s | 60.80 s |
| Selective D (DY) | 92.76 s | 123.35 s | 143.74 s | 194.73 s | 33.53 s | 7.76 s | 60.80 s |

Three-edit totals use the actual three edit costs. Five- and ten-edit totals
repeat the three-edit average. Repair columns are additional one-off costs at
the affected sample scope. The one-range repair is measured including the
accepted publication and verified replay. A fresh range-local development
iteration here uses a full fresh sample projection. The bounded TTbar
source was reimported from identical bytes and recaptured, with exact physics.
The cost includes renewed local evidence, publication and verification. A
changed source digest invalidates consuming partitions under the previously
qualified multi-file rule. Disabling JER changed all four DY request pins and
the TTbar pin. Recaptured products matched the fresh changed-JER reference.
The table uses the cheaper one-time changed-JER fresh fallback. Recapture of
both datasets, with source imports reused and one direct replay per sample,
was 92.97 CPU seconds. That recapture starts a new amortization period. The local stable case breaks even on edit two for DY and the
combined mixture; persisting TTbar marginally beats DY-only at edit three.
Charging the additional source-local refresh moves that marginal threshold to
edit four. The stable three-edit totals plus all three one-off events are
about 339 s fresh and 225 s with either persistence strategy. For a short or unstable
development window, selectively persist samples with measured upstream cost,
sufficient retained work and repeated terminal edits.

## Scope and evidence

The qualified representation is still one TTree per accepted scientific
partition. Replay batches are independently retriable operations. This phase
used no physical grouping locally. The existing optional remote transport
policy (groups of five, ten by explicit stable/replay-heavy override) remains
available for workloads with measured open overhead. The previous same-object
EOS concurrency and tiny-distinct-file results answer different questions.
The old 10k Condor qualification remains prepared and unrun.
`UMD_XROOTD_QUALIFICATION = BLOCKED_SITE_ACCESS`.

Local evidence is under
`/data/users/bkronhei/rdf-boundary-product-qualification/replay-granularity`.
The `samples/` tree contains the source pins, requests, partition captures,
accepted indexes, independent fresh results and repair evidence. `dy-holdout/`,
`dy-split4/`, `dy-whole/` and `tt-whole/` contain local strategy measurements.
`final-*`, `audit/`, `native-final/` and `snakemake-final/` hold final runtime
and independent audit records. `GIT.txt` links the revisions and evidence
archive. Large sources, captured TTrees, partial products and raw logs stay
outside Git.

## GATED CERN EOS BATCHED-REPLAY QUALIFICATION

The remaining question is whether parallel replay of two realistic shards per
task offsets distinct-object open latency once both tasks and the local ordered
reducer are charged. This compares one serial four-shard worker with two
simultaneous two-shard workers, all one-slot, on physical Rubin CPUs 30/31.
Each arm applies the same event-ID holdout and compares the complete bank to
the same fresh reference. Serial runs first after placement/readback. This is
a warm repeated-read comparison, with possible ordering effects.

The scope is DY dataset
`0a01546892597de327191179e7cd880e5e2ee44ec596b90aba7742366cc57d72`
with index `fcb2c7e083d3ce0e85825a22427a217a2b959e7371c56e9e8ca9f2dd9cdae627`.
The four shard sizes are 2,294,727, 2,387,098, 2,349,597 and 2,391,452 bytes.
They contain 24,727 admitted rows; 6,149 are in the holdout with 739,173
signed fills. The 6 MB plan yields two batches of two shards. The single
serial worker is a control. The test requests eight timed ROOT remote opens.
Expected XrdCl payload is 18,845,748 bytes across the two arms, plus
9,422,874 bytes uploaded once and 9,422,874 read back once for SHA-256
verification. Combined expected application bytes are 37.69 MB, excluding
protocol overhead. The 28,268,622-byte observed timed-payload acceptance
threshold is checked after transfer. With placement and readback it
corresponds to 47.11 MB of application data at acceptance, before protocol
overhead. It is not an in-flight traffic limiter. The plan bounds workers and
requests. Estimate 3.5 worker CPU seconds, 20–60 seconds total wall, and under
100 MB of local temporary/evidence storage. Each worker has a 45-second timeout.
The 240-second session target stops new phases; an active placement operation
can run to its own timeout.

Endpoint `eoshome-b.cern.ch:1094`, dedicated namespace
`/eos/user/b/bkronhei/rdf-boundary-d-batched-70bfae8740df651c19e9`.
Each object name contains its partition and byte hash. Preflight lists the
exact four URLs and validates the local plan and fixture without network
calls. The approved launch requires a valid CERN EOS proxy with at least
seven minutes remaining. It creates the dedicated namespace, transfers the
four TTrees, verifies them, measures both arms and writes local evidence
under `$D/eos-batched/run`. No NanoAOD is transferred. Both preflight and
dry-run passed locally with zero remote calls and zero workers. A local
transport stub passed the end-to-end protocol. The true remote run remains
pending approval.

```bash
P=/data/users/bkronhei/rdf-boundary-product-qualification
D="$P/replay-granularity"
Q=/tmp/rdfproduct-replay/examples/persisted-boundaries/partition-set/qualify_eos_replay_batches.py
ID=70bfae8740df651c19e9c13f6615724be6b334f1a0ab35629ef0d44e59ef444d
q() { /usr/bin/python3 "$P/facility/env.py" python3 "$Q" "$@"; }

# The pinned plan already exists. The one-time 'prepare' command creates a new local area.
q preflight --expect "$ID"
q dry-run --expect "$ID"

# Approved launch only.
q launch --expect "$ID" --approve "RUN-CERN-EOS-BATCHED/$ID"

# In a second terminal, with the same variables and function declared.
q status --expect "$ID"
q stop --expect "$ID"       # Finish the active cohort, skip later phases.
q abort --expect "$ID"      # Signal only this run's verified active workers.

# After the run finishes, package evidence before cleanup.
q package --expect "$ID" | tee "$D/eos-batched/evidence.sha256"
sha256sum -c "$D/eos-batched/evidence.sha256"
read -r DIGEST ARCHIVE < "$D/eos-batched/evidence.sha256"
q cleanup --expect "$ID" --approve "CLEAN-CERN-EOS-BATCHED/$ID" --sha256 "$DIGEST"
```

Expect `CERN_EOS_BATCHED_REPLAY_VERIFIED` with exact event and bank
comparisons, and `CERN_EOS_BATCHED_REPLAY_OUTPUTS_CLEANED` after archive
verification and cleanup. If interruption races creation of the EOS directory
before its ownership receipt is written, inspect that exact directory before
manual cleanup. Other EOS paths remain outside this gate.

`CERN_EOS_BATCHED_REPLAY_QUALIFICATION = PREPARED_NOT_RUN`
