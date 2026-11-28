# Rubin local storage qualification

The operator ran approved plan `ea622ac8b1036321425a11869cb8b6ce4fb2a9aebc6e9893e475ce1cbe8813e9` on `hepcms-rubin.umd.edu`. The verified run status is `UMD_LOCAL_DATA_VERIFIED`. Each arm used the same 20,000-entry DY input scope and one-slot event-ID holdout. The launcher compared the axes, contents, counts, and signed variances of every output to the pinned fresh bank before marking each cohort validated.

| Concurrent workers | Fresh cohort wall | Verified replay cohort wall | Fresh / replay |
|---:|---:|---:|---:|
| 1 | 13.22 s | 1.21 s | 10.95× |
| 4 | 13.42 s | 1.21 s | 11.10× |
| 8 | 15.03 s | 1.42 s | 10.56× |

| Across 13 workers per arm | Fresh | Verified replay |
|---|---:|---:|
| Worker CPU | 172.36 s | 14.05 s |
| ROOT-reported read bytes | 168,287,262 | 8,924,500 |
| Result ROOT bytes | 3,615,704 | 2,511,821 |
| Highest worker peak RSS | 819.0 MiB | 523.8 MiB |

The returned archive digest matched the operator's digest. The audit matched the archived report to the run receipt, recomputed the approved plan identity, checked all six validation flags, and cross-checked the 26 worker logs and timing records against the report. All replay logs identified the pinned product and the 448-row holdout. The raw worker ROOT outputs were cleaned up after collection. The physics evidence retained in the archive is the launcher's per-cohort comparison verdict.

The test used local ext4 on `/dev/mapper/rubin-rubin`, shared input bytes and one cohort per arm at each concurrency. ROOT read counters measure logical requests and exclude the Python-side product verification reads. Verified replay wall and CPU include those checks. The observed result qualifies up to eight concurrent workers on this input and host. Cold device throughput, Hadoop, XRootD, and larger concurrency remain outside this qualification.

Archive `/data/users/bkronhei/rdf-boundary-product-qualification/facility/umd-local-results.tar.gz`
SHA-256 `85f93ee7bd420a4167bbee90a305fb6e2e9731f728706c9a1df9075a0e2d04ef`
