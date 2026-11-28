# CERN EOS Boundary D concurrency results

`CERN_EOS_CONCURRENT_DATA_VERIFIED`. The operator completed the eight cohorts of plan `1104b59e628d626af91a137fac1e301dfdc8e7d9f468c9f4ab02f49a47092d9c` in one Rubin session with ROOT 6.40.04 and XrdCl 5.7.2. Each arm ran 29 one-slot workers against the same prepared DY interval and holdout. The recorded session lasted about 99 s including per-wave verification and post-read placement checks.

| Workers | Fresh cohort wall | Replay cohort wall | Fresh p95 | Replay p95 | Fresh / replay wall |
|---:|---:|---:|---:|---:|---:|
| 1 | 16.80 s | 4.66 s | 16.80 s | 4.66 s | 3.60× |
| 4 | 16.86 s | 3.97 s | 16.86 s | 3.97 s | 4.25× |
| 8 | 17.43 s | 4.57 s | 17.42 s | 4.57 s | 3.81× |
| 16 | 18.35 s | 4.10 s | 18.34 s | 4.07 s | 4.48× |

At these widths nearest-rank p95 is the observed maximum. All workers were alive after dispatch in every cohort. This establishes process overlap. It does not establish simultaneously serviced reads. The largest measured dispatch interval was 0.030 s. There is one measured pair per width and cache residency was uncontrolled.

| Across 29 workers per arm | Fresh | Replay |
|---|---:|---:|
| Worker CPU | 404.50 s | 27.76 s |
| ROOT logical bytes | 375,511,865 | 20,010,464 |
| XrdCl payload bytes | 373,618,832 | 19,198,783 |
| XrdCl opens | 29 | 58 |
| Observed XrdCl I/O errors | 0 | 0 |

Replay used 14.6 times less worker CPU and 19.5 times fewer XrdCl payload bytes. The combined payload was 392.82 MB, close to the prepared 392.81 MB estimate. Each replay requested 293 additional payload bytes relative to the serial unwitnessed projector. The counters leave protocol overhead and unobserved internal retry behavior outside the measurement. Fresh includes its normal ancillary actions. Replay produces the common terminal joint bank. The comparison measures the two workflows with that bank held exactly equal.

Fresh workers opened one source file each. Replay opened the row file twice per worker, with some workers using more than one data server. Median replay booking was 2.90–3.58 s across widths, while its median RDF loop was 0.87–0.89 s. Booking includes several costs, including startup and opening. These data do not isolate full file-open latency. Replay cohort wall stayed between 3.97 and 4.66 s through 16 workers. These observations support the tested concurrency and endpoint. They do not establish a cold-cache result, a general scaling curve, or a read service ceiling.

## Evidence and decision

The archive SHA-256 is `a3c5b8e7136fb125ccaaa4c9de1ab3c62722ad2047b094573eb24a0ead352a04`. The local audit recomputed the plan digest, matched the live state, and cross-checked all 243 archive entries and 58 worker receipt hashes. Every archived witness matched the pinned 1,715 admitted and 448 held-out event keys byte for byte. The monitor logs matched the approved LFNs, exact object sizes, endpoints and close counters. Timing aggregates and the one-session order matched the worker records. The launcher recorded exact histogram agreement for every worker. The raw ROOT outputs were cleaned after packaging, so the audit verified those archived verdicts and did not rerun histogram comparison.

Use one physical TTree per accepted partition in the first partition-set qualification. Concurrent reads of the same small row object show no growing replay tail through this tested width. The two opens and booking time per replay are worth measuring across distinct shards before introducing physical grouping. Keep the scientific set identity independent of file grouping. The next design exercise is the local four-range comparison already specified in [the partition-set design](PARTITION-SET.md).

Run evidence lives under `/data/users/bkronhei/rdf-boundary-product-qualification/cern-eos/concurrency`, including `archive-audit.json` and the verified worker archive. UMD site access remains blocked. This run used the approved CERN EOS ladder and left the prepared 10k Condor qualification untouched.
