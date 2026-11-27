# Current-branch AGC benchmark refresh

## Results that change an engineering decision

On HT10 the clean development build is within the spread of bare RDataFrame on six real files. The development build plus the starting local I/O edits ran 3.8% faster than the frozen RDFAnalyzer worker on the 37-pass replay and 1.7% slower than bare RDF. Compiled bamboo and both native frameworks occupy a narrow band. The observed 37-pass difference between current dirty Core and compiled bamboo was 3.9% on this host. Calling RDFAnalyzer universally faster would be unjustified.

The matched integrated reconstruction and BDT run showed no improvement in native worker throughput. A weight-only family shared one feature evaluation per accepted lepton event in both the historical design and the current measured worker. Each independent jet shape demanded another physical feature evaluation. The large difference from the tested Coffea processor remains specific to these kernels, model, representation and executor.

### Historical and fresh rates

Both numbers in each cell are input kHz, whole process / backend processing interval. The historical HT10 points are medians of six accepted forward/reverse trials per backend. Current 37-pass entries are individual sustained workers, backed by repeated interleaved six-file trials. BDT calibration uses one pass over the same six inputs on both hosts. The older 11-pass BDT campaign is shown separately in the text.

| Workload | Build or backend | Published campaign | This host |
|---|---|---:|---:|
| HT10, 37 passes | archived Core ELF | 684.32 / 691.23 | 519.92 / 520.62 |
| HT10, 37 passes | current Core + frozen local edits | 684.32 / 691.23 | 539.59 / 540.07 |
| HT10, 37 passes | bare | 736.57 / 740.08 | 548.72 / 549.21 |
| HT10, 37 passes | bamboo-compiled | 693.91 / 696.50 | 519.48 / 519.89 |
| Integrated all, six files | core (dirty) | 81.98 / 83.46 | 61.57 / 61.88 |
| Integrated all, six files | core (old) | 81.98 / 83.46 | 62.13 / 62.47 |
| Integrated all, six files | python (numba) | 62.56 / 70.09 | 45.16 / 49.87 |
| Integrated all, six files | coffea (cf) | 41.64 / 41.95 | 10.97 / 11.01 |

The HT10 row labelled old repeats the archived native executable. The row labelled dirty uses the fresh snapshot. Both rows have the same historical comparator. The original archive measured HT10 Coffea at 610.98 whole-process kHz, Numba at 522.81, columnflow at 348.38 and bamboo’s Python-driven path at 524.50. Only compiled bamboo, native RDFAnalyzer and bare RDF were rerun with all 37 passes. The six-file Numba and Coffea points below include startup and do not define a new 37-pass ranking. Published sustained BDT execution rates were 84.06 kHz native, 71.14 Numba and 42.52 Coffea over 70,690,972 logical events. The prior platform exposed CPU 81 and SMT sibling 25. This host has logical CPUs 0–63. The same archived native executables run slower here across both workloads.

## Builds and controls

- Committed Core was `53d56227a3a683829608a16789f7e083eebaee1a`. CMS was `fc9996895eea2229e34547f5431f43f6fa54bbc1`. The independent AGC checkout was `5b62b8e9c21265d3c18c307b67b53d9f1c1c62b1`. The native dirty trial uses the tracked working-copy diff frozen before edits, SHA-256 `5e74055e53d25644eaff6405cecb51c328efca82beb78132fcb5ff1b2a8c963c`. The clean worker links the previously compiled clean dev archives with the identical analysis source. The fresh dirty build has optional CMS disabled. These AGC workers use Core managers and no CMS extension code. The observational-plan modifications are evaluated separately with the real CMS worker.
- The old integrated executable SHA-256 is `4003499ab7d57e4f00a4a1701276a073e2198ace9c6cec04e09e69f200641956`. Its archived source context identifies `b13662d2e015245381103786d4f9598f74649199` **dirty**. The old HT10 executable is `a39bf6e2cbe12b3f7ec441141d176ed8332bb27273ca68692fda425c92ec8a12`. Its build receipts record captured manager/core/plugin objects plus freshly compiled benchmark kernels. No single known clean Git SHA recreates those assemblies. We ran the actual frozen binaries and rechecked the loader paths. This permits a same-host and same-ROOT runtime comparison. The pristine historical object build remains unrecoverable from Git alone.
- Host hepcms-rubin.umd.edu, two Xeon Gold 6326 sockets, AlmaLinux 9.9 x86-64, GCC 11.5.0, ROOT 6.40.04 CVMFS x86_64-almalinux9.8-gcc115-opt, CMake Release `-O3 -DNDEBUG`, Linux one CPU affinity, ROOT one slot, BLAS/OpenMP limited to one. Input is NFS through the ordinary local ROOT file path. Dirty Core includes the XrdAdaptor build target, with zero remote-site requests here. The separate perf/modern-cpp-rdf branch is outside the dev ancestry.
- The archived HT10 `private-v3/native` receipt, compiled bamboo executable and dependencies, local current bare worker, and frozen calibration-all integrated sources and model were used. For Python the lock was restored from cached exact-version wheels in an isolated Python 3.12.11 environment. Coffea 2026.9.0, Awkward 2.14.0, Uproot 5.7.7, Numba 0.68.1, llvmlite 0.50.0, NumPy 2.5.4, XGBoost CPU 3.0.5. The integrated code verified upstream AGC revision `c37bf595519089fb1f20272721c705a20cd34d24` and SHA-256 of feature/config assets. Explicit input files, models, corrections, all command lines, backend versions and executable hashes are in the evidence.
- Six CMS Open Data ttbar ROOT files, 15,876,140,320 bytes, independently SHA-256 checked versus the historical manifest. Input count 6,426,452. The 37-pass replay uses six ordered file aliases for each pass, 222 logical files, 237,778,724 events. We pre-read input for verification. These are repeated-access NFS measurements. OS/client/server cache eviction, dedicated CPU sockets and locked CPU frequency were unavailable. Every started trial with an exit receipt is retained, including the crash and slow first old worker.

## Full-worker and backend intervals

Here execute includes lazy JIT, the event loop and any work inside the worker’s own run interval. Other is the median per-trial wall remainder after setup and execute, including imports, process startup, serialization and exit according to each harness. Setup boundaries differ for Python, bare RDF and each native harness. RSS uses Linux wait4 maximum RSS of the worker in MiB. CPU is user plus system seconds. Throughputs and times are medians of the per-trial values. Reported range covers all repetitions.

| Cohort | Build | n | Whole / execute kHz | Wall s [min, max] | CPU s | Setup s | Execute s | Other s | RSS MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| ht | old | 4 | 498.7 / 515.1 | 12.89 [12.86, 23.32] | 12.81 | 0.34 | 12.48 | 0.08 | 578 |
| ht | clean | 4 | 523.0 / 540.0 | 12.29 [12.24, 12.50] | 12.24 | 0.31 | 11.90 | 0.07 | 588 |
| ht | dirty | 4 | 515.6 / 534.9 | 12.46 [12.37, 12.83] | 12.36 | 0.37 | 12.01 | 0.08 | 673 |
| ht | bare | 4 | 521.8 / 538.3 | 12.32 [12.30, 12.36] | 12.27 | 0.33 | 11.94 | 0.05 | 563 |
| ht-bamboo | dirty | 4 | 515.4 / 532.4 | 12.47 [12.45, 12.60] | 12.42 | 0.32 | 12.07 | 0.08 | 674 |
| ht-bamboo | bamboo | 4 | 501.1 / 515.9 | 12.83 [12.80, 12.85] | 12.78 | 0.30 | 12.46 | 0.07 | 564 |
| ht-python | cf | 3 | 182.4 / 188.0 | 35.23 [22.55, 35.71] | 25.28 | 0.73 | 34.18 | 0.31 | 602 |
| ht-python | numba | 3 | 266.8 / 366.9 | 24.09 [23.98, 24.43] | 23.83 | 6.07 | 17.51 | 0.54 | 1020 |
| ht37-old | old | 1 | 519.9 / 520.6 | 457.33 [457.33, 457.33] | 456.01 | 0.52 | 456.72 | 0.10 | 575 |
| ht37-dirty | dirty | 1 | 539.6 / 540.1 | 440.67 [440.67, 440.67] | 439.46 | 0.31 | 440.27 | 0.08 | 672 |
| ht37-bare | bare | 1 | 548.7 / 549.2 | 433.33 [433.33, 433.33] | 432.12 | 0.32 | 432.95 | 0.06 | 562 |
| ht37-bamboo | bamboo | 1 | 519.5 / 519.9 | 457.73 [457.73, 457.73] | 456.21 | 0.30 | 457.36 | 0.07 | 563 |
| bdt | old | 3 | 62.1 / 62.5 | 103.44 [103.23, 115.01] | 103.12 | 0.50 | 102.87 | 0.08 | 583 |
| bdt | dirty | 3 | 61.6 / 61.9 | 104.38 [104.07, 104.71] | 104.07 | 0.44 | 103.86 | 0.09 | 653 |
| bdt-python | cf | 2 | 11.0 / 11.0 | 585.80 [575.50, 596.09] | 580.77 | 1.41 | 584.01 | 0.38 | 3012 |
| bdt-python | numba | 2 | 45.4 / 50.0 | 141.53 [140.86, 142.20] | 141.07 | 12.24 | 128.46 | 0.83 | 1054 |
| bdt-python-numba | numba | 2 | 45.2 / 49.9 | 142.30 [141.54, 143.06] | 141.68 | 12.59 | 128.88 | 0.83 | 1059 |

Native HT10 interleaved old/current/bare/clean across 16 runs on CPU 10. The first old worker took 23.32 s and is included. Dirty/compiled bamboo ran four times each on CPU 12 in balanced forward/reverse order. The four long workers ran on CPUs 8, 9, 11 and 13 concurrently, each with more than 99% CPU/wall. Native BDT used CPU 14, old/dirty/dirty/old/old/dirty. Separate Python comparisons used CPUs 10, 12 and 14, with a fresh interpreter, and an empty Numba cache per trial. The two Numba cohorts are shown individually. The short Coffea HT10 runs varied from 22.55 to 35.71 s. These timings establish costs for these workers on this machine, with weaker precision across unlike kernels and concurrent memory/system activity. No PSS or hardware counter sampling was introduced into the timed workers.

## Attributing the changes

| Isolated HT10 ablation | Build | n | Whole / execute kHz | Wall s [min, max] | CPU s | Setup s | Execute s | Other s | RSS MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| ht-cache-confirm | dirty | 3 | 513.2 / 530.9 | 12.52 [12.48, 12.56] | 12.47 | 0.32 | 12.10 | 0.08 | 674 |
| ht-cache-confirm | old-cache | 3 | 522.7 / 541.2 | 12.30 [12.19, 12.34] | 12.22 | 0.33 | 11.88 | 0.08 | 591 |
| ht-reader | clean | 3 | 523.0 / 544.2 | 12.29 [12.21, 12.31] | 12.16 | 0.34 | 11.81 | 0.08 | 590 |
| ht-reader | stock-readers | 3 | 518.2 / 535.4 | 12.40 [12.38, 12.45] | 12.35 | 0.32 | 12.00 | 0.07 | 592 |
| ht-allocator | clean | 3 | 522.8 / 539.9 | 12.29 [12.27, 12.30] | 12.23 | 0.32 | 11.90 | 0.07 | 590 |
| ht-allocator | system-alloc | 3 | 504.0 / 520.2 | 12.75 [12.63, 12.85] | 12.70 | 0.33 | 12.35 | 0.07 | 578 |

On the same dirty executable, overriding treeCacheEnabled and treeCachePrefetchNextFile to false restored the former default policy. Six-file median framework reader traffic changed from 614,471,361 bytes / 10,674 calls in the new default to 611,887,430 / 10,593. Its peak RSS was 83 MiB higher and median wall time 1.8% longer. The old and clean committed workers showed identical input-byte and read-call totals. Local files had no remote sites or speculative remote reads to amortize. The two cache flags were changed together. Remote XRootD speed or safety cannot be inferred here.

One additional dirty default trial exited 139 after an input-file transition and before producing a result. Its captured stack was in rdfbench::oneLepton via ZeroReader::GetImpl. The same dirty executable and inputs completed three further default trials and three explicitly former-policy trials. Its first eight primary repetitions and long replay also completed. Neither the cache policy nor a reader was isolated as the cause of the crash. The evidence file embeds the entire stderr stack, stdout including the last input transition, loader paths and exact analysis.txt. To replay, build the recorded snapshot, copy the embedded config into a fresh temporary directory, and point saveFile and metaFile there. Leave the remaining settings intact and run the recorded executable under taskset -c 15. Its final two arguments are an output JSON path and the one-pass input manifest SHA-256. A successful repetition is an expected possible outcome. Resolving this occurrence under instrumented ROOT with repeated multi-file transitions is a release-qualification issue for this uncommitted snapshot.

The clean reader ablation removed RootDefineReader and Root640PackedReader at link time and rebuilt Root640Registry without its packed single-slot define layout. The allocator ablation removed the embedded RDFMimalloc object from the same clean link. These controls preserve the benchmark translation unit and every other worker object. nm confirms that the old frozen HT10 executable lacks the specialized ZeroReader and embedded mi_malloc symbols. The embedded allocator reduced median wall from 12.75 to 12.29 s (3.6%) at a cost of about 12 MiB RSS. Specialized readers reduced it from 12.40 to 12.29 s (0.9%). Most of the approximately 4.7% clean-dev versus frozen-old six-file improvement is thus compatible with allocator behavior on this host. These are single-feature interventions and their effects need not add. Input cache and allocator behavior, reader code and framework history together limit attribution to a single commit. BDT’s small native old/dirty difference is consistent with ordinary worker variability.

Diagnostic ht-phase used independent ROOT event-loop start/finish hooks. Observed elapsed/CPU seconds were old 24.51/12.35, dirty 23.81/12.13, bare 21.05/11.88, clean 11.87/11.84.

Diagnostic bdt-phase used independent ROOT event-loop start/finish hooks. Observed elapsed/CPU seconds were old 102.14/101.90, dirty 102.77/102.53.

The short phase controls shared their logical CPU with competing work during the first three runs. Their doubled wall time measures scheduling interference. These are retained as diagnostics, separately from the repeated performance cohorts.

## Physics and cost qualification

- HT10 requires the same 25-bin HT axis spanning 50–550 GeV, one nominal template, one pT shape and eight b-tag weight variations. We checked the contract digest, ordered manifest where emitted, one ROOT event loop (or Coffea chunk accounting), input count, nominal and shifted selections, inclusive generator sums, and every sumw and sumw2 including under/overflow. The counts were 61,260 and 63,830. Aggregate 37-pass values were checked against the independent six-file bare result multiplied by 37. Numeric tolerance was rel 1e-10, abs 1e-8, with counts exact. Generator sign sum equalled the full input count in this sample. The separate signed-cancellation fixture is needed for negative-weight coverage.
- The all-mode BDT worker checks 242 histogram keys with counts and all flow-inclusive bin arrays/variances against both the archived native and independent Coffea result. It requires exactly 136,365 nominal selected events, 142,937 scale-shifted, 135,993 resolution-shifted and 7,587,132 nominal permutation rows. The Numba result additionally reports edges, checked against the frozen axis definitions. A separately booked snapshot validates 144,641 migration-union rows with identical source_entry/event IDs, masks, feature matrices and individual candidate scores across three kinematic states, including jagged lengths. This validates reconstruction winners even in a tied-score event under the same winner rule.
- Two untimed full-sample call-audit workers recorded 536,131 one-lepton events. Nominal plus eight b-tag weight labels gave exactly 536,131 feature evaluations for 198 histograms. Adding both jet shapes gave 1,608,393 calls for 242 histograms. The same weight-only and all-mode outputs match the old calibration bins exactly. This is a direct occurrence count from the existing opt-in counter. These figures do not imply equal cost per call.
- Current native and current Numba avoid rebuilding candidate matrices for weight-only changes. The tested Coffea processor builds jagged arrays and uses XGBoost with the upstream AGC features, also sharing its nominal feature matrix for weights. Both have the same physics. The relative native advantage here cannot be assigned solely to sharing. The native model, per-event feature kernel, materialization and array/reduction path all differ. On this host the tested integrated Coffea path reads 1,105,916,397 bytes in six chunks and the archived path read the same amount. Expensive reconstruction remained slower and much more memory-intensive than native on both machines. The marked cross-host change in Coffea CPU is unexplained. The installed wheel versions and input-byte totals match, although historical wheels, system libraries, allocator, hardware and machine load are not byte-for-byte controlled. Price deployment decisions with a matched site-specific run.
- The existing harnesses measure a completed analysis process. Fresh native whole-worker overhead relative to bare is workload-dependent and small in HT10. Numba had an explicit compilation and startup cost and a different event-loop gap on HT versus integrated reconstruction. The evidence favors keeping the ordinary RDF executor and observing physical demand before adding graph transformations. The measured calls put a clear ceiling on further optimization of weight-label reuse in this integrated path.

## Reproducing and auditing

The [archived benchmark evidence](evidence/agc-trials.json) contains the individual results, distributions, hashes, input inventory, historical medians and feature/row checks. The key historical paths relative to the independent analyses/AGC checkout are results/20261107-ht-systematics-preparation/sustained-real-v1/blocks and workers, private-v3/native build receipt, compiled-bamboo-v1, results/20261106-systematics-background-v1/calibration-all and sustained-all, and results/20261105-integrated-systematics-six-row-audit. The HT10 engine and contract live in systematics_ht/core.cc, bare.cc and Workload.h. The frozen BDT driver, kernels, contract, both model folds and corrections live in calibration-all/runtime.

Raw stdout/stderr, loader maps, original run configs, results, direct commands, linking controls and scripts remain in /tmp/rdf-plan-perf on the measurement host. freeze.sh, prepare.py and repeat.py reconstruct the fresh source snapshot and manifests from that host's dependencies. replay.py selects existing executables, sets affinity and collects wait4 metrics. pyreplay.py runs pinned Python workers. reader-control.py and allocator-control.py produce the matching single-feature ablations. summarize.py and qualify.py re-read every completed worker result, and rows.py verifies jagged candidate output. Re-run these in a fresh scratch directory with adjusted prefixes to preserve the original evidence.
