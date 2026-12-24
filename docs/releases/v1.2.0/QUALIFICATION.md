# Historical v1.2 development runtime qualification

This report records the actual runtime used for the development and full-inventory runs. See the [source review](REVIEW.md) for evidence applicability and the [compatibility matrix](COMPATIBILITY.md) for the release scope.

The frozen development baseline checkout is `423daba36b6ac02c39800c140e787e36ffc2845a`. The development checkout and exact detached runtime started at `08117ac48ab63f5b2ae21485c8a06dc1f330a3f1`. Its last runtime change closes interrupted ROOT opens before releasing adaptor ownership. Qualification changes after that commit belong to the harness and documentation. The AGC checkout is independent at `5b62b8e9c21265d3c18c307b67b53d9f1c1c62b1`. The independent CMS Integration Challenge checkout was observed at `6c3285156e563977bd391815f7bc5a45bd99d3a4` with active Condor work. Each retains its own working tree, deployment and campaign records.

## Recovered campaign state

At recovery, the prepared standard-ROOT pair had neither a live controller
nor an accepted full-inventory receipt under its two intended lane paths.
The historical stage-two native receipts included an incomplete attempt
with zero accepted files and a separate completed 787-file run. The
latest detached build had failed at configure time. The previous close
probe had finished four lanes and retained exhaustion diagnostics without
a terminal receipt. Raw-reference subprocesses survived their controller
and supplied recoverable finalized outputs. Those states justified
provisioning the clean SDK, revalidating the completed raw outputs, and
starting only the unfulfilled full-inventory comparisons.

## Build and regression

The previous detached configure failed on missing correctionlib, GoogleTest, pybind11 and yaml-cpp sources. The isolated build checked out every top-level and nested gitlink from existing local Git objects. The CMake-verified source was clean. Both SDKs use GCC 11.5.0, ROOT 6.40.04, Python 3.12.11, mimalloc and CPU ONNX Runtime 1.24.1. See [installation](INSTALLATION.md), [source pins](SOURCE-PINS.json) and [local evidence checksums](ARTIFACTS.sha256).

| Exact candidate check | Result |
| --- | --- |
| Core-only CTest with adaptor | 141/141 passed |
| Core-only CTest without adaptor | 137/137 passed |
| Full Python directory, both SDK variants | 1,869 passed, 320 subtests passed, 16 skipped in each variant |
| Relocated Snakemake and native BDT saved-skim workflow | 11 passed and two subtests passed against the adaptor-free installation |
| Independent relocated C++ and Python, both SDK variants | Passed native scalar and weighted histogram/flow agreement. Python ran two graphs with one compilation and a cache hit. |
| Installed native inference, both SDK variants | Passed one- and two-thread ONNX and ND histogram oracle. |
| Link and dictionary resolution | The enabled relocated consumer loaded the installed adaptor and dictionary. The adaptor-free native executable and binding link closures contained neither the adaptor nor XrdCl. |

The four additional configured tests are `XrdOpenRetryTest`, `XrdSiteRankingTest`, `XrdReadMemoryTest` and `XrdSharedFileTest`. An earlier 141/137 report used `3190ea02aeb7a907eb08041574658cc2ced49091`. The latest inventory includes strict and legacy graph behavior, histogram selection and moments, BDT and ONNX, Python lifecycle, native input failure, and production partition, merge and retry contracts. The initial matrix runs each exposed a child interpreter without PyYAML in a staged-worker fixture. Activating the qualification virtualenv resolved that environment issue. The first broad pytest sweep placed the prepared-input store on NFS, which its test correctly rejected. A full sweep on local scratch passed.

The broad pytest skips include ten optional Rabbit/Combine runtime checks, three CMS-dependent checks, two installed Snakemake checks, and one execute-visible private-mount fixture. The two Snakemake skips passed in the separate installed run. The historical development baseline Python matrix and the 158-test CMS-enabled matrix cover different configurations. GPU inference, Combine, Rabbit native-fit runtime and the pinned CMS extension remain separately qualified.

## Remote cleanup

The earlier four-thread close probe used a replacement adaptor DSO built from the same `XrdTFile.cc` as the committed fix. Its receipt covers the normal ROOT, ranked, hedge and single-source-replacement lanes. Both recovery lanes matched the physics oracle and drained all tracked reads and reservations. The simultaneous exhaustion lane logged incomplete coverage, a transport-acquired interrupted ROOT open, zero outstanding reads and zero reservations. Its enclosing command was terminated before it wrote an exhaustion exit status, so that attempt alone cannot establish process shutdown.

The exact installed candidate was replayed on the verified seven-file private replicas. The one-thread worker rejected a failed basket through `InputReadGuard` and ROOT's `TBranch::GetBasket` path. Its first affected entry was zero on the `genWeight` branch. It exited with status 1, produced no result, and the audit ended with zero reads or reservations. The four-thread worker reported an adaptor foreground read failure, rejected coverage and exited 1 without producing a result. Its audit also reached zero reads and reservations. The no-fault ROOT runs matched the historical physics. The original harness only recognized the direct adaptor error in this case, so its one-thread receipt marked the lane failed even though the condition and controlled exit are present. The qualification harness now recognizes the supported ROOT guard and requires both independently identified fixture replicas to be unavailable, the absence of a result, and the final zero resource audit. The exact one-, two- and four-thread modes passed under these stricter conditions. The eight-thread standard ROOT and adaptor no-fault lanes matched the physics oracle. A targeted four-thread replay exhausted both sources during a metadata read on a later file. Its receipt contains three failing ROOT initializations after successful transport acquisition. The worker rejected coverage, exited 1 in 62.38 seconds, emitted no result, and ended with zero outstanding reads and zero reserved transport bytes. This replay verifies the constructor cleanup path that the interrupted probe had exposed.

`RDFXrdFile` passes the registration policy to ROOT during base construction and closes interrupted initialization before marking the handle a zombie and unwinding its transport reference. ROOT file handles may share a live read-only source manager while retaining their own cursors. Pending XrdCl callbacks hold their source, read-race state and private buffers until their terminal response. The process audit checks the independent outstanding-read and payload counters. `InputReadGuard` rejects the file/reader failure before a failed basket can supply analysis data. [ROOT branch reader](https://root.cern.ch/doc/master/TBranch_8cxx_source.html)

Both local shared-file and IMT unit cases passed functionally under Memcheck. Memcheck reported ROOT initialization and bookkeeping diagnostics, including an invalid read in `ROOT::Internal::DeleteChangesMemoryImpl` also reproduced by the stock-ROOT-only control. These runs do not constitute a clean memory-sanitizer result on interrupted opens.

## Raw-margin ranking

The full affected inventory is 27 shards, 211 official input files and 239,013,761 entries. Nineteen controller receipts and eight finalized outputs from its interrupted run were recovered. Every recovered payload was validated against the original whole-file ranges and exact expected chunk coverage. Counts including shifted selections, generator bookkeeping, reconstruction and integrated BDT moments agree on every shard and in the four merged affected sample groups, with flows and sumw2 at the established `rtol=1e-10`, `atol=1e-8`. No shard was rerun.

The same-feature audit evaluated 795,046,788 candidate rows across nominal, jet scale and jet resolution shapes. There were 188 margin bit differences and zero winner changes. Exact ties use the first candidate in canonical order. The shared-tensor audit measures scorer ordering on the same rows. The separately implemented feature builders are compared directly on bounded saved-row fixtures. The full fresh run compares coverage, selection counts and reconstructed physics products across implementations. It does not retain a separate event-by-event row dump for all 239 million inputs.

The raw-ranked Core outputs are from `ca6b793010b00c2d502aed96470d5232542939c1`. Scoring and histogram logic for these paths is unchanged at the latest transport-cleanup pin. The fresh XGBoost 3.0.5 oracle uses the same raw-margin contract. In contrast, comparing the existing probability-ranked results to this raw oracle produces BDT moment differences in the affected groups. Probability ranking remains the default.

## Production qualification

The official manifest is pinned to 787 files, 940,160,174 events, nine samples, 102 whole-file shards, and 1,342 merged slices. The completed historical native campaign at `ca6b793010` matched all slices and the development baseline profile-likelihood interval within `1.1e-9`. Its timing is historical evidence. The existing persistent Python run passed physics validation for the same inventory. Its summary had SHA-256 `e574a1c15cf8f7c57a168512135c47e1e6a01ccf5b3a49530793b0350d3e745a`. Its accounting recovered work from 31 jobs in interrupted batches, so it cannot supply the uninterrupted CPU baseline.

| Current comparison | Scope and acceptance |
| --- | --- |
| Exact native standard ROOT | Both SDKs passed a local, shifted-physics native comparison with 2,000 events. The two preceding full-controller attempts returned zero accepted shards because the staged frozen SDK lacked the archived driver's required binding, then because the driver rejected explicit ROOT settings. Their logs are preserved. The corrected controller staged the exact frozen binding and matching ROOT settings, then completed both full native lanes after the Python pair. Both native lanes passed full physics and profile validation. |
| Exact persistent Python | The frozen and candidate installed-worker preflights each completed 8,000 local events across two jobs in a single session. The full pair uses the same ordered file ranges, four jobs maximum per worker, eight CPU slots and standard ROOT. Both full lanes passed the archived full-native source and histogram oracle and independent per-partition checks. |
| Full adaptor WAN | Completed on the exact candidate SDK after private cleanup qualification and the standard ROOT pair. The serial lookahead lane passed all source, physics, workspace, and terminal resource checks. |
| Statistical workspace | Fresh workspaces and profiles passed for the native pair, persistent Python pair, and adaptor versus the same-runtime standard ROOT lane. Historical receipts are retained alongside them. |

The fresh frozen persistent Python lane passed all 787 files, 940,160,174 entries and
1,342 merged slices, including all reconstruction fill counters and weights on all 102
partitions in the independent native comparison. It launched 30 workers with 297 compiled
kernels and 684 cache hits. It used 11,718.88 reaped child CPU seconds across 2,252.51
elapsed seconds and 18,020.04 allocated CPU-slot seconds. No attempts failed and no
accepted jobs were recovered from interrupted CPU accounting. The highest sampled worker
RSS was 1,189.70 MiB and the largest measured post-job PSS was 643.81 MiB. The regenerated
workspace exactly reproduced the archived frozen best twice-NLL and profile crossings
for `ttbar_norm` (central 0.94509946, interval [0.86595396, 1.02597782]).

The built candidate paired on the same CPU slots and completed the same 102 jobs in
30 worker processes. It used 11,415.11 child CPU seconds, 2,176.30 elapsed seconds
and 17,410.38 allocated CPU-slot seconds. Both lanes recorded 297 compiled kernels,
684 cache hits, zero retries and zero recovered CPU gaps. The candidate's summed job
compilation intervals were 503.73 seconds versus 537.38 for the frozen lane. These
intervals can overlap between workers. Maximum observed single-worker RSS was
1,185.90 MiB and maximum post-job PSS was 1,019.41 MiB. Sampled concurrent RSS/PSS
peaked at 8,771.67/4,622.64 MiB for candidate and 8,725.79/4,396.24 MiB for frozen.
The concurrent sampler attached after the frozen lane started.

The matched persistent run shows 2.59% lower actual child CPU and 3.38% lower
elapsed time on this workload. Both lanes passed every source partition,
all 1,342 merged histogram slices, generator sums and reconstruction fills. The
fresh profile comparison produced identical crossings, best twice-NLL, parameter
values and fit covariance. This is one fully accounted pair on a shared host.

The exact native pair completed 102 shards and 787 files per lane with no failed
attempts. The independent validator checked source identities and all 23,760
shard-level slices, including reconstruction fill counts. It also verified
the candidate Python outputs against the exact native candidate. The two
native reductions passed all 1,342 merged slices including flows and sumw2.

| Native metric | Frozen development baseline | Candidate |
| --- | ---: | ---: |
| Reaped worker CPU (s) | 10,591.61 | 9,342.79 |
| Whole-attempt CPU including inspection and staging (s) | 11,154.78 | 9,919.17 |
| Campaign elapsed through worker coverage (s) | 2,219.63 | 2,079.32 |
| Allocated CPU-slot seconds | 17,757.00 | 16,634.58 |
| Summed initialization wall (s) | 323.55 | 350.87 |
| Summed graph booking wall (s) | 24.76 | 22.71 |
| Summed RDF event-loop wall (s) | 14,793.14 | 13,723.11 |
| Peak sampled worker RSS (MiB) | 780.52 | 777.09 |
| Sampled concurrent RSS/PSS (MiB) | 5,524.09/2,479.74 | 5,593.90/2,549.09 |
| ROOT bytes / read calls | 112,854,104,035 / 18,784 | 112,854,373,723 / 19,396 |
| Merge wall (s) | 3.05 | 2.31 |

Worker CPU improved by 11.79%, whole-attempt CPU by 11.08%, and elapsed time
by 6.32% in this pair. The actual CPU reduction establishes a benefit for
these AGC settings. Both lanes used the same eight physical CPU slots, ROOT
version, compiler, allocator and partition plan. Campaign phases were ordered
to avoid overlap with the other qualification lanes. The host and WAN
remained shared.

Both common statistical workspaces meet the existing workspace tolerances.
The native `ttbar_norm` profile crossings differ by at most `2.11e-10`,
and the best twice-NLL differs by `1.08e-9` in the shared-start check.
The optimizer central value differs by `1.28e-6` and the numerical Hessian
covariance differs as well. The fit receipt preserves both estimates.
The candidate native and persistent Python workspaces also agree at the
existing workspace tolerances.

The paired native campaign uses standard ROOT to isolate computation. It preserves probability ranking while exercising candidate bank booking, packed FastForest and folded scoring. The archived longer native prototype used 75.89 child CPU seconds against 79.51 for fresh workers while elapsed time increased from 47.45 to 53.54 seconds. The matched small persistent Python comparison had 127.44 versus 131.55 child CPU seconds for frozen and candidate, with similar elapsed time. The roughly 2× startup CPU benefit against fresh Python is independent of a version-to-version gain. Whole-campaign elapsed and allocated slot time are distinct from actual reaped child CPU.

## Full serial adaptor confirmation

The exact candidate used the same 102 partitions, eight serial worker slots,
official input identities, strict graph and probability ranking as its
standard ROOT lane. The adaptor used the sequential lookahead recipe from
the representative WAN study. Public inputs were read normally after the
private cleanup gate passed.

| Candidate metric | Standard ROOT | XrdAdaptor lookahead |
| --- | ---: | ---: |
| Reaped worker CPU (s) | 9,342.79 | 9,337.33 |
| Whole-attempt CPU including inspection and staging (s) | 9,919.17 | 9,911.90 |
| Campaign elapsed through worker coverage (s) | 2,079.32 | 1,945.85 |
| Allocated CPU-slot seconds | 16,634.58 | 15,566.77 |
| Summed initialization / RDF event-loop wall (s) | 350.87 / 13,723.11 | 403.48 / 12,621.86 |
| Peak sampled worker RSS (MiB) | 777.09 | 889.21 |
| Sampled concurrent RSS/PSS (MiB) | 5,593.90/2,549.09 | 6,422.62/3,383.21 |
| Failed attempts | 0 | 0 |

The adaptor saved 6.42% elapsed time with a 0.06% change in worker CPU and
0.07% in whole-attempt CPU. It used more peak memory in this pair. The
campaign logged 787 primary opens, 23,870 completed full transport requests,
121.04 GB of completed payload and 14.24 GB of handoff hits. Time summed
over ROOT handles was 229.03 seconds for transport acquisition and
4,013.77 seconds for ROOT initialization. Those intervals can overlap.
There were no replica opens, replacements, hedge wins or failed responses
in this normal access run. All 102 worker audits ended with zero
outstanding reads and zero reserved bytes. The raw accounting keeps ROOT
and adaptor payload counters separately because the counting boundaries differ.

Every adaptor partition matched the standard ROOT candidate, including
reconstruction fill counts, weights, flows and sumw2. The nine merged
groups contain 1,342 matching slices. The maximum workspace bin difference
was `3.64e-12` and the profile crossings agreed within `1.18e-9`.
Reduction, export and likelihood validation took 40.52 seconds after
worker coverage. The accepted adaptor workers wrote 23,362,413 bytes
of result JSON and 285,986 bytes of ROOT metadata.

## Release boundaries

The pinned Core-only candidate passes the exact regressions, independent SDK installations, and requested AGC full-inventory comparisons. Standard ROOT remains the default. The optional adaptor passes the exercised private cleanup, supported IMT and serial full-inventory acceptance gates. The historical CMS tests used `3f4712aea1bb43844d0c7131337a6eeae563594d`. The exact locked extension was qualified later, as recorded below.

The archived evidence includes the build and test inventories, source and toolchain pins, installed SDK checks, and per-shard histogram and coverage records. The source pins and artifact checksums identify the measured configurations.

## Exact CMS pair regression

The refreshed local CMS checkout provided the locked companion
`00409759f0f7f901f5a4dd18734c2ddcfdd80b69`. It built against Core
`03ff59218234562562dd5d5022ba316410eea196` with ROOT 6.40.04, GCC 11.5,
Python 3.12.11 and the standard ROOT transport. The CMS source lock and API
level are the same as in Core v1.1.0.

The CMS-enabled build passed 152 of 153 CTest entries on its initial run,
including all CMS-specific entries. The submission worker test passed on a
targeted CTest rerun with the test virtual environment on `PATH`, which
supplies PyYAML to the worker subprocess. The first run's subprocess selected
a Python installation without PyYAML. This check covers the local paired
build and regression fixtures. Analyst HTTPS installation and a new CMS
production campaign are separate verification steps.

## Versioned AGC replay

The installed Core 1.2.0 SDK at `03ff59218234562562dd5d5022ba316410eea196` processed
all 940,160,174 events in the pinned 787-file inventory. The comparison
verified 23,760 shard-level histogram slices
and 1,342 merged slices, including flows and sumw2, alongside source
coverage, selection counts, and signed generator sums. The common fit
reproduced the profile interval. [Run conditions and results](../../performance/AGC.md)
