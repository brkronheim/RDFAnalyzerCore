# Analysis Grand Challenge

The workload reconstructs a top-quark pair from CMS Open Data, evaluates BDT candidates, books systematic histograms and builds a statistical workspace. The independent implementation used analysis base `5b62b8e9c21265d3c18c307b67b53d9f1c1c62b1` with qualification overlays. [Official AGC implementation](https://github.com/iris-hep/analysis-grand-challenge) · [IRIS-HEP AGC project](https://iris-hep.org/analysis-grand-challenge.html)

## Matched full inventory

Each lane processed 787 files, 940,160,174 entries and 102 partitions. The frozen control was the unpublished v1.1.1 development candidate `423daba36b6ac02c39800c140e787e36ffc2845a`. The candidate was `08117ac48ab63f5b2ae21485c8a06dc1f330a3f1`. The lanes shared eight physical CPU slots, GCC 11.5, ROOT 6.40.04 and partition boundaries. Native workers used matched mimalloc. The host and WAN were shared. CPU is reaped worker CPU. Elapsed time stops at verified worker coverage, before the separate reduction and fit.

| Lane | Worker CPU (s) | Elapsed (s) |
| --- | ---: | ---: |
| Frozen native, standard ROOT | 10,591.61 | 2,219.63 |
| Candidate native, standard ROOT | 9,342.79 | 2,079.32 |
| Candidate native, serial XrdAdaptor lookahead | 9,337.33 | 1,945.85 |
| Frozen persistent Python, standard ROOT | 11,718.88 | 2,252.51 |
| Candidate persistent Python, standard ROOT | 11,415.11 | 2,176.30 |

Native CPU fell 11.79% and elapsed 6.32% relative to the frozen development control. The comparison uses the candidate's histogram bank and packed and folded probability scoring, with analysis adaptation. Persistent Python CPU fell 2.59% on the matched route. Serial adaptor elapsed fell 6.42% against the same-runtime native standard-ROOT lane. The highest sampled single-worker RSS rose from 777 to 889 MiB in that transport pair.

Independent validation checked source coverage, shard-level reconstruction fills, weighted distributions, flow bins and variances. All 1,342 merged slices passed. Fresh workspace and profile-likelihood comparisons passed the specified tolerance. The private fixture also qualified interrupted-open cleanup and controlled failure under serial and IMT execution. Full-scale adaptor IMT performance, clean interrupted-open sanitizer results, and independent full-inventory Combine and Rabbit qualification remain open. [Full runtime, physics and accounting report](../releases/v1.2.0/QUALIFICATION.md)

## Focused comparisons

| Comparison | Workload and boundary | Result and scope |
| --- | --- | --- |
| Native/Python versus modern Coffea | Six files and 6.43M entries, one CPU, three fresh runs on a shared host, integrated reconstruction and ML, with setup/JIT included. Historical AGC development experiment using ROOT 6.40.04, Coffea 2026.9.0 and XGBoost 3.0.5. | With two pT shapes and eight weights, effective throughput was 80.77 kHz native, 63.93 Python/Numba, and 44.80 Coffea. The row audit checked all three shape states and migration. The public source snapshot lacks an immutable pin for those particular timing runs, so this is historical context. |
| Bank versus interleaved booking | Stage-two `ca6b793010` development, same 36,651-event graph and local CPU accounting, 64 added states and 5,330 actions. | 12.694 to 8.400 CPU seconds, 33.8% lower median. Signed weights and output moments matched. The official medium graph showed no repeatable bank-only worker gain. |
| Core versus direct RDF | Matched allocator, 36,651 events, simulated `RLoopManager::Run` instruction counts and output checks. | 4.025 billion for the bank versus 3.960 billion for the archived bare RDF control. These are Callgrind event-loop counts. |
| Packed plus folded FastForest | Stage-two local AGC, 1.33M entries, same bank and graph, one native worker, whole-worker CPU. | 29.48 to 23.13 seconds, 21.5% lower at the exercised model configuration. The reduction includes saved row projection and temporary outputs. |
| Raw ranking | Fresh XGBoost 3.0.5 across all 27 affected shards at historical `ca6b793010`; scoring code retained in the exact production runtime. | Physics outputs agreed within tolerance. Identical feature tensors across 795,046,788 audited candidate rows gave zero winner differences with the same first-maximum tie rule. Independent feature-builder row parity uses bounded fixtures. |

[Stage-two implementation, timing and graph fixtures](v1.1.2-stage2.md) · [Earlier controlled comparisons](v1.1.2-results.md) · [Full physics and raw-ranking receipts](../releases/v1.2.0/QUALIFICATION.md#raw-margin-ranking)

## Reproduction and evidence

Use the runtime pins above, [source provisioning](../releases/v1.2.0/INSTALLATION.md) and the recorded full-inventory identity in [the source pins](../releases/v1.2.0/SOURCE-PINS.json). The Core tree retains the [full-output comparison](agc_full_compare.py), [booking comparison](agc_booking_ab.py) and [raw-margin audit](agc_margin_audit.py). Execute ordinary reads for the official inventory. Controlled transport faults use authorized private fixtures.

The companion repository planned for GitHub is `brkronheim/RDFAnalyzerAGC`, prepared at analysis commit `1fff86677cafe70d17c2f19bbbf8661175f819ae`. Its integrated Coffea worker exposes raw-margin ranking as an opt-in comparison while retaining probability scores for row audits. Its `docs/PERFORMANCE_CAMPAIGN.md`, `docs/REPRODUCING.md` and evidence files give the analysis-side details. The archived patch and exact Core runtime above identify the measured qualification.
