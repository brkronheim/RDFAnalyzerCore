# Multi-file worker reliability

The previous report recorded a local six-file HT10 job that exited 139 in `rdfbench::oneLepton` via the specialized reader. The new trials reproduced a corrupted basket followed by exit 139 using the **ordinary ROOT reader**. Another worker with the specialized reader reported a bad basket and exited 1 even with the next-file warmer disabled. Both failures occurred with foreground asynchronous basket prefetch enabled. The original message and the new stock-reader message identified entries well inside a file (local entries 1,022,156 and 1,035,668 respectively). Running across a file transition is established. Failure on the first entry of a new file is unsubstantiated.

## Controlled observations

The workload read 6,426,452 events per successful run from the six archived AGC ttbar files. All six file checksums matched. The success oracle checked the input manifest and contract digests, file list, counts, signed histograms including variance, bookkeeping and one event loop. A successful exit with a ROOT read error would also fail validation. The first cohort interleaved eight concurrent affinity-pinned workers across settings. A second cohort corrected the synchronous setting. These stress trials characterize reliability and should not be used to compare small throughput differences. [Input identity](../observational-plan-20261127/evidence/agc-files.json) · [Per-attempt receipts](evidence/local-io-trials.json)

| Foreground policy in the original dirty build | Specialized reader | Ordinary ROOT reader |
|---|---:|---:|
| Dirty cache defaults, including next-file warmup | 12/12 passed | 11/12 passed, one exit 139 |
| Same foreground async, next-file warmup disabled | 11/12 passed, one exit 1 | 12/12 passed |
| Framework cache optimization disabled | 12/12 passed | 12/12 passed |
| Numeric synchronous foreground, warmup disabled | 12/12 passed | 12/12 passed |

Three additional mixed ASan/UBSan runs passed with the default cache. The reader, cache and benchmark translation units were instrumented, the shared ROOT libraries were prebuilt, and the sanitizer executable used a different allocator configuration. Twenty-four initial synchronous attempts failed during integer configuration parsing. Twenty extra tracing attempts failed at process loading with exit 127. Neither group exercised an input transition. All are included in the receipts.

**Working hypothesis.** Local asynchronous reads interfering with the foreground basket reader on a plain file handle explain the observed settings and corrupted decompression data. The runs did not observe the precise competing accesses. They establish neither a particular lifetime error nor a ROOT-internal race. File hashes and subsequent successful reads weigh against persistent file corruption. The stock-reader failure weakens the case for a bug specific to `ZeroReader`.

## Change and cost

Core now retains normal local TTreeCache branch selection and range handling and sets synchronous basket reads when the opened file is a plain `TFile`. This applies to both the foreground cache and the independent next-file warmer's handle. The implementation dispatches on the actual opened class. Transport-specific file implementations retain their existing policy. A native two-file test checks that prefetch stays off, the physical branch pointers rebind to each tree and the expected events survive. [Implementation](../../../core/src/InputCache.cc) · [Native regression](../../../core/tests/cpp/testInputCache.cc) · [Cache options](../../../docs/INPUT_CACHE.md)

A separate frozen-dirty HT10 build linked only the composed, guarded InputCache object in place of its original object. Four interleaved single-slot pairs on CPU 19 compared the guarded dirty defaults with explicit synchronous settings and no next-file warmer. Every run matched the full oracle (61,260 nominal and 63,830 shifted selected events).

| Guarded six-file HT10 | Wall s, median [range] | CPU s | Peak RSS MiB |
|---|---:|---:|---:|
| Dirty defaults requested | 12.303 [12.273–12.355] | 12.227 | 580.87 |
| Explicit synchronous, no warmer | 12.300 [12.248–12.382] | 12.238 | 580.73 |

The local guard made those configurations effectively equal for this sample. The earlier **unguarded** 12-worker-trial specialized/default cell had median wall 12.441 s and peak RSS 678.63 MiB. Host occupancy, CPU assignment and trial order differ between cohorts, so the approximately 98 MiB difference is descriptive. The prior same-binary study measured an 83 MiB default-cache increment. Remote XRootD behavior, arbitrary TFile subclasses and production-wide reliability remain unqualified. Keep the guard and keep the broader dirty defaults out of a release based solely on this evidence.
