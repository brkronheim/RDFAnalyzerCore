# Boundary D prepared partition sets

The supported dataset consists of independently accepted per-partition TTrees. Local replay is qualified for ten prepared ranges of one real 2022 preEE DY + 2 jets Events file. Moderate physical grouping is justified for low-latency remote scans of that full set. The grouping experiment used immutable, byte-preserving transport archives and left the scientific index and release format intact.

## Scientific qualification

Ten consecutive ranges of 2,000 entries cover the declared `[0,20000)` of the archived 281,121-entry file. SHA-256 of the 506,177,171-byte source is `07976e27b0bb2d4c5a6af468c83cafbb712e423354057bd4c276a7e42b67a0c1`. Coverage is complete for that prefix. Full sample coverage is unknown. The original sample's post-job normalization basis is unchanged. No partial replay renormalizes to the retained entries.

The partition set matched the unsplit product's 1,715 ordered admitted `(run,lumi,event)` keys and all packed fill values. The event holdout kept 448 events, including 53,220 signed fills. Count, signed sum, sumw2 and all axes/cells, including flow semantics, matched fresh in the 21,072 occupied holdout cells. Each member's membership was checked against the corresponding physical source interval. The fresh regroup and tighter-cut banks also matched exactly. The stored lane table has 129 ordered labels including nominal, JES, JER and weight variations. A separate signed cancellation fixture confirmed that adding separately rounded shard totals could produce a different result, while the ordered projector matched fill order.

| Scenario | Valid reused | Invalidated | Recaptured | Fresh-equivalent physics |
|---|---:|---:|---:|---|
| One damaged shard in a copied ledger | 9 | 1 | 1 | Exact |
| Two damaged shards in a copied ledger | 8 | 2 | 2 | Exact |
| Snakemake copy with one withdrawn range | 9 | 1 | 1 | Exact |
| Terminal missing range with explicit approval | 9 | 1 missing | 0 | Exact to the retained nine-range oracle |
| Disable JER in all live requests | 0 | 10 | 0 | Fresh fallback completed with 127 lanes |

The one- and two-shard recoveries each took about 26 s elapsed, including admission, publication, and checked replay. The single-piece Snakemake recovery took 33.32 s. The workflow protects published directories against accidental replacement. The repaired packets and witnesses matched the originals. The old superseded attempt and old withdrawn bytes presented through a new attempt were both refused. Pending coverage and missing coverage without matching approval were refused. The nine authorized members retained 1,566 admitted events and 414 held out. Scope and ledger tests rejected overlaps, a hidden interval gap, wrong sample/source/range/authority, duplicate membership, split children and incompatible schemas. The positive tests are on a single source file. The independently sealed local release has no second authorized DY file. Multiple source files and transfer of captures to a different prepared plan remain unqualified.

## Replay cost

One-slot process on Rubin, pinned to CPU 27. Local native timings are medians of three warm runs with the same optional event witnesses. EOS rows are one serial run per prefix. The 1- and 4-shard prefixes contain less physics than the full ten. Compare local unsplit with ten shards for equal-work scaling. One-time placement, identity validation and external physics comparison are outside the EOS worker column.

| Partitions / files | Location | Verify | ROOT opens | Open wall | Replay CPU | Replay wall | Bytes read |
|---:|---|---|---:|---:|---:|---:|---:|
| 1 unsplit, all 20k | Rubin `/data` | Native transport control | 1 | 0.195 s | 0.57 s | 0.59 s | 679,048 ROOT |
| 1 of 10 | Rubin `/data` | Native transport control | 1 | 0.194 s | 0.55 s | 0.57 s | 88,572 ROOT |
| 4 of 10 | Rubin `/data` | Native transport control | 4 | 0.194 s | 0.55 s | 0.58 s | 319,956 ROOT |
| 10 | Rubin `/data` | Native transport control | 10 | 0.196 s | 0.57 s | 0.60 s | 735,076 ROOT |
| 10 | Rubin `/data` | 0.020 s member digest pass | 10 | ≈0.196 s | 0.70 s | 0.74 s | ≈738 KB ROOT |
| 1 of 10 | CERN EOS XRootD | SHA-256 readback at placement | 1 | 1.870 s | 0.750 s | 2.818 s | 64,053 XrdCl |
| 4 of 10 | CERN EOS XRootD | SHA-256 readback at placement | 4 | 4.881 s | 0.831 s | 7.175 s | 296,178 XrdCl |
| 10 | CERN EOS XRootD | SHA-256 readback at placement | 10 | 11.017 s | 0.968 s | 16.137 s | 712,780 XrdCl |

Local full holdout replay split the wall into 3 ms for index load, 20 ms checking member digests, about 0.20 s in native opens, 0.28 s in the native RDF loop, about 0.03 s writing the accumulated bank, under 3 ms rechecking rows, and process startup/bookkeeping. Loop timings include read, decode and projection. The corresponding fresh run took 13.05 s wall and 12.82 s CPU, read 12,945,382 ROOT bytes and peaked at 838,656 KiB. Verified replay peaked at 535,300 KiB. Republishing checks current live scope and re-derives semantic proofs (7.09 s for ten on the test host). The standalone semantic audit took 3.77 s. A pinned publication lets ordinary replay check all member byte digests without recomputing those same proofs (3.71 s per run before this change).

EOS recorded one successful XrdCl open/close pair and one vector-read call per shard, with zero observed I/O errors. At ten, median native open time was about 0.99 s and p95 was 2.06 s by nearest rank. The remaining RDF loop took 3.04 s and peak RSS was 594,876 KiB. The client redirected to multiple CERN storage servers. These are end-to-end client observations. Server cache state was uncontrolled. Prefixes ran in order 1, 4, 10, after successful staging readbacks. Those repeated objects may have been warm. The same-object concurrency result remains separate. Its 16-worker replay cohort finished in 4.10 s with a 4.07 s p95.

## Aggregate iteration economics

Measured fresh CPU for the three eligible edits was 12.82, 13.29 and 13.30 s. Verified ten-shard replay cost 0.70, 0.73 and 0.73 s. The first matching fresh result counts as one eligible edit. The global change was an actual fresh holdout with JER disabled, dropping `jerUp` and `jerDown`.

| Strategy | Initial capture | Three eligible edits | Partition repair step | Global fallback | Total CPU | Intermediate storage |
|---|---:|---:|---:|---:|---:|---|
| Always fresh | 0 | 39.41 s CPU | 12.82 s CPU | 12.61 s CPU | 64.84 s | None |
| Ten per-partition products | ≥106.53 s CPU | 2.16 s CPU | ≥10.44 s CPU | 12.61 s CPU | ≥131.74 s | 715,867 B rows, about 7.1 MB bound artifact members, 22,730 B index |

Capture and repair CPU are measured native-worker lower bounds. Outer import and attestation CPU were not collected for the initial ten. The initial elapsed timings were 35.31 s for input preparation, 70.14 s for captures plus worker verification on three pinned CPUs, then 8.33 s admission and 7.09 s publication. The current range-scoped import lease staged ten independent copies of the same source file, totaling 5.062 GB of one-time logical input copy/hash work. Recapture reused those leases and replay opened no source bytes. File-level reuse of a verified imported source across independently pinned range scopes would address this measured setup cost. At the measured eligible replay savings, the worker-only capture bound already needs **at least nine eligible iterations** to pay off. The short tested sequence favors fresh. The prior second-iteration payback applies to the unsplit product.

## Physical grouping decision

The decision threshold is a measured open-time share above half of direct replay, with replay losing most of the existing remote wall advantage. At ten direct shards, opens consumed 68% of wall and replay was 16.14 s, close to the previous 16.68 s single-worker EOS fresh reference. That fresh reference is historical, not a new matched trial. The fixed-work grouping experiment put the exact same ten already-verified TTree byte strings into deterministic uncompressed ZIP transport objects, authenticated downloads against pinned group and member SHA-256, extracted to local scratch, and used the same native projector and exact per-member witnesses.

| Representation | Scientific granularity | Physical EOS files | Replay wall | Recapture write amplification | Recommendation |
|---|---|---:|---:|---|---|
| Per-partition TTree | One accepted prepared partition | 10 | 16.137 s | One changed TTree | Supported release and preferred local layout |
| Two groups of five | Same ten accepted partitions | 2 | 5.601 s | 366,913 B (4.73× the changed TTree) | Bounded remote transport experiment |
| One group of ten | Same ten accepted partitions | 1 | 3.181 s | 718,343 B (9.26× the changed TTree) | Fastest measured full scan. Keep experimental |

The grouped layouts transferred 718,051 and 718,029 archive bytes, respectively. Timings include downloads, byte validation, extraction and native projection. Both matched all ten witnesses and the exact full bank. They use whole-object XRootD download to scratch, so sparse reads and partial reuse of a remote archive were not measured. The difference demonstrates the benefit of fewer remote objects on this workload. One real 77,588-byte recapture left the unaffected five-member group byte-identical and matched the repaired logical index. The trial does not determine a production chunk size. At larger scales, rebuilt transports must retain each leaf's identity. Benchmark reuse frequency and one-member recapture costs before adding grouped publication to the normal workflow. Direct and grouped EOS tests used only one live process at a time. No 50+ shard or concurrent distinct-shard test was run.

## Release and reproducibility ledger

- Core and V+jets worktree branch is `feature/joint-row-partition-set` in each repository. Core started at `a9b6eb6a267b99eb9b7f7cf46434cea8d2dc412f` in `/tmp/rdfproduct-partset`. V+jets started at `95b2ec985be578e1b3bd7d560a64f2db238d3576` in `/tmp/rdfproduct-vjet-partset`. V+jets final revision is `4b8cf2ab4c4490ef2cc9f3b8c69e69b2f6bf57c0`. CMS did not change.
- The initial accepted index is `5fff281b71b9b963b32b6e63a40c82b2cdda2d8c8d001c5481fa2a8a57fd3381`. Dataset ID is `7bc2ec2805ba4c759d46c013b5296ea0c72b0331719c2ab4f7e32886cf441a25`. The controller plan pin is `f4bd6fc978d64ce2f993d77a9e36b74f97911e97cd52f6fcdd5967d198823871`.
- Local products, ledger, original and repaired indexes, exact-packet/fresh witnesses, Snakemake logs and lab scripts are outside Git under `/data/users/bkronhei/rdf-boundary-product-qualification/partition-set`. The initial corpus did not modify the base DY product. Repair scenarios used copied ledgers and copied D members.
- CERN EOS object identities and URLs are in `serial-eos/placement.json` and `grouped-eos/manifest.json` under that artifact root. These are test-owned objects in the user's personal namespace. The direct namespace is `root://eoshome-b.cern.ch:1094//eos/user/b/bkronhei/rdf-boundary-d-distinct-20261128-5fff281b71b9/`. SHA-256 for the direct placement receipt is `cc159e8c1bada6262851ea7930c84f337d4460017e93ff261e6fe683ff38a185`.
- Campaign ID `c556cad27ee52d336967e6c6de7b3e04d653f9910147ddb29a753216fd2d5b81` identifies the sealed replay. The 6,671,168-byte `closure/sealed-partition-set.tar.gz` has SHA-256 `76c39a6ae3fb065947ce059f82365e973d8d2b89cab10f2d08dd5dca6bf6e059`. Clean Bubblewrap restoration passed in 21.65 s on pinned EL9, ROOT 6.40.04 and nine content-verified CVMFS software trees, with no developer directories or network. The embedded native projector and its byte-identical clean rebuild each replayed the independently fresh bank exactly. All ten physical witnesses matched. One-bit mutation of a retained TTree failed verification. This campaign restores archived D and rebuilds the projector. It does not recapture D from NanoAOD.
- The supported representation remains TTree. UMD-specific Hadoop/XRootD status is `BLOCKED_SITE_ACCESS`. The prepared 10k Condor qualification was not run. Nothing was pushed.
