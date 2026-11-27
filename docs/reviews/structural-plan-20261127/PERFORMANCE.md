# Cost of structural observation

These are single-slot measurements on local input, with a fresh comparison against the saved v1 executable for each workload. The phase probe counted exactly one ROOT loop in every main trial. Every timed result passed the canonical physics comparison outside the timing interval. Independent phase medians need not add to the median whole process. [Per-trial measurements](evidence/worker-trials.json) · [Physics comparison implementation](../../../scripts/compare_worker_products.py)

| Worker / mode | Constructor s | User booking s | All pre-loop s | Loop s | Post-loop s | Wall s | CPU s | Peak RSS MiB | Sidecar bytes |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| DoubleMuon, v1 disabled | 0.864 | 0.772 | 1.680 | 15.428 | 0.045 | 17.166 | 17.062 | 630.1 | 0 |
| DoubleMuon, v2 disabled | 0.855 | 0.772 | 1.672 | 15.443 | 0.045 | 17.152 | 17.073 | 631.9 | 0 |
| DoubleMuon, v2 summary | 0.886 | 0.777 | 1.741 | 15.429 | 0.046 | 17.215 | 17.113 | 630.0 | 520 |
| DoubleMuon, v2 full | 0.857 | 0.774 | 1.676 | 15.448 | 0.045 | 17.166 | 17.076 | 630.8 | 46,054 |
| V+jets, v1 disabled | — | — | 9.923 | 52.351 | 0.460 | 63.140 | 62.251 | 928.5 | 0 |
| V+jets, v2 disabled | 0.863 | 8.710 | 9.619 | 51.500 | 0.398 | 61.445 | 61.141 | 897.0 | 0 |
| V+jets, v2 summary | 0.882 | 8.784 | 9.629 | 51.985 | 0.398 | 62.010 | 61.713 | 897.3 | 790 |
| V+jets, v2 full | 0.892 | 9.143 | 10.016 | 52.450 | 0.435 | 62.867 | 62.376 | 910.7 | 7,414,992 |

**DoubleMuon.** The full/disabled difference in median booking was 2 ms and in median loop time was 5 ms. The data readily support effectively unchanged event processing on this control. Over the three full repeats the native booking digest was always `3c0514ad785fd01dcdfc0ea504d701f4`.

**Wide DY.** Full capture added 0.43 s of analysis booking, 0.037 s after the loop, and about 14 MiB of peak RSS over disabled. The 7.41 MB sidecar compresses to about 0.41 MB. The median whole-worker difference was 1.42 s. Individual full loop times were 51.99, 54.75 and 52.45 s. Disabled was 51.50, 51.12 and 53.02 s. The observed loop-median difference (+0.95 s, 1.8%) falls within the per-mode spread. All three full record digests were `456da64ddbcde9aab5e6af6fa2ed4805`. Summary retains booking counts and does not allocate the full structural tables. Full mode checks packet ownership at graph construction, resolves scoped operands, keeps producer references in memory and serializes the records. Production has no event-level recording in any mode. Cache residency, host clock rate or allocator state can still affect the event loop.

## Controls

The wide v1 and v2 executions both reported an actual plain local TFile. In the original configuration v1 used the foreground asynchronous basket cache, whereas v2 applied the new local guard. In round zero both reported 156,620,647 input bytes and 1,462 file read calls. The v1 cache snapshot reported 9.96 s accumulated prefetch wait, while v2 reported zero. The observed 31.5 MiB lower peak RSS of v2 disabled is consistent with suppressing one extra 32 MiB cache buffer. These counters describe one file and do not establish a WAN speedup or isolate the lane changes. The additional synchronous and mode-crossover trials below address these confounders. [Local cache qualification](LOCAL-IO.md)

**Matched local policy.** Three additional reversed-order pairs pinned to CPU 24 set `treeCacheAsyncPrefetch=0` on both the old and new disabled workers. The v1/v2 medians were 64.734/65.064 s wall, 54.511/54.656 s loop, 64.254/64.565 s CPU and 897.0/900.5 MiB peak RSS. The three within-pair loop differences (v2 minus v1) were +0.145, +0.197 and −0.232 s. There is no practically significant change in steady execution on this control. This tests the delivered lane and provider changes together. Equalizing the cache also removes the roughly 32 MiB RSS advantage seen in the main v1/v2 comparison.

**Paired mode crossover.** Four additional rounds ran the same v2 executable and DY input concurrently on physical cores 20 and 22. Core 20 ran full/disabled/disabled/full, and core 22 ran the opposite mode. Every run passed the physics comparison. Full minus disabled loop differences per round were +0.730, −0.852, −0.576 and +0.476 s. The four-round mean was −0.055 s (about −0.1% of a 54 s loop), with both positive differences occurring when full used core 20. Mean whole-worker wall difference was +0.058 s, post-loop difference +0.027 s and peak RSS difference +14.4 MiB. The crossover supports effectively unchanged event processing at the precision of this host; it cannot set a sub-percent universal bound. Full diagnostics consistently require more memory and output work.

## Environment and reproduction

- Host `hepcms-rubin.umd.edu`, Intel Xeon Gold 6326, x86-64, GCC 11.5.0, CMake Release `-O3 -DNDEBUG`, ROOT 6.40.04 from CVMFS. Inputs were already locally available; OS cache was not flushed. Workers used the normal allocator and release reader configuration. These are pinned shared-host measurements without exclusive control of turbo, NUMA placement, or unrelated processes.
- DoubleMuon used 2,315,223 events from `DoubleMuon.root` (SHA-256 `996593a0908048ded7ee998ad149977c504f87f0bc4e28368c99a32e77074259`). Wide used all 281,121 entries from `DYto2L-2Jets_MLL-50_2J_2022pre_large.root` (SHA-256 `07976e27b0bb2d4c5a6af468c83cafbb712e423354057bd4c276a7e42b67a0c1`), 2022 preEE DY+2 jets with 129 labels, the production bundle and post-job normalization. The same inputs, physics configuration, key set, schemas, bin contents, variance/counters and flows were compared in every trial. The candidate/winner check used a separate reduced input range to allow full intermediate inspection.
- The main cohorts used one worker process at a time per assigned CPU. CPU 20 ran DoubleMuon and CPU 22 ran V+jets. Trial orders were v1/full/summary/disabled, disabled/summary/full/v1, and summary/v1/disabled/full. The first wide v1 control ran while the final binary was being built, with a gap before its first full trial. The other cohorts used runnable binaries throughout. All observations remain in the results. The earlier development DoubleMuon timing run used a pre-final worker and is excluded from the tables; the receipt identifies this cohort separately.
- The constructor and user-booking columns are two chrono spans around the real analysis entry point's Analyzer construction and graph definition. All pre-loop time also includes process launch, framework booking and work before ROOT's loop marker. ROOT JIT can occur inside the loop span. Post-loop includes writing, provenance, sidecar serialization and process exit. Timing serialization alone was not attempted. RSS is the kernel child high-water mark from `wait4`. The archived v1 wide binary has no constructor/booking markers. [Phase probe](../../../core/tests/cpp/benchmarkWorkerPhases.cc) · [Phase parser](../../../scripts/benchmark_worker.py)
- The v1 workers were retained from Core `b28f7dd`, CMS `8efce93`, V+jets `9673d1b`. The timed v2 executables link the final native Core/CMS code and consumer `b1052c9`. Subsequent consumer and Core commits cover qualification, inspection and documentation. Per-binary and configuration hashes are in the receipts.
- Local invocation after sourcing `/tmp/rdf-release-coreonly-env.sh` and adding Core `core/python` and `scripts` to `PYTHONPATH`:

```sh
RDF_BENCH_DIR=/tmp/rdf-struct/final taskset -c 20 python /tmp/rdf-struct/bench.py double
taskset -c 22 python /tmp/rdf-struct/bench.py wide
taskset -c 24 python /tmp/rdf-struct/sync-wide.py wide
taskset -c 20,22 python /tmp/rdf-struct/crossover.py
```

The trial drivers require a fresh output directory and use `LD_PRELOAD` only for the phase probe. Equivalent runs on another host can use `scripts/benchmark_worker.py` with the staged YAML, `--phase-probe`, `--variant` and `--check-products`. The real consumer qualification command and its arguments are documented in V+jets `src/README.md`. A separate bootstrap receipt records the first DoubleMuon measurements and avoids mixing the two builds. The scope of these timings is local single-slot event processing. No competitor, remote I/O or multi-slot scaling claim follows from them.
