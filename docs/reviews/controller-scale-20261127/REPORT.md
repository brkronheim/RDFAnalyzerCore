# Production controller qualification, 27 November 2026

**Decision: controller qualified to 100,000 logical single-file/tree intervals on the indexed path.** A bounded synthetic scheduler drove real durable production code through two complete 100k runs. Both produced the same immutable index, every input entry exactly once, and identical signed and squared-weight sums. Eight real HTCondor procs in two small cohorts exercised native submission and failure recovery. The larger real scheduler qualification is **PREPARED_NOT_RUN**.

The certified product is an attempt-bound deterministic single-bin moment receipt. Existing analysis workers, legacy file-list preparation, ROOT histogram merging, multi-host controller failover, and service behavior at 100k real jobs have separate qualification boundaries. The interval plan accepts a pinned stream of file hashes, trees and membership. It cannot establish that the catalogue supplied every scientifically desired file by itself.

## Identity and operating model

The prior statistical model kept its scientific identity across the linker verification fix. Two sealed members changed before the second CERN run. Site evidence is a separate qualification of the corrected executable release. The [identity ledger](IDENTITIES.md) gives the four distinct meanings and exact hashes.

The legacy flow discovers dataset/file/replica inventories, materializes partition maps, prepares job directories and configs, dispatches a campaign, and reloads scheduler and monitor maps for reconciliation. The legacy monitor writes a whole JSON state at checkpoints. The legacy index reconstructs all lineage/membership from preparation, monitor, submission and validation documents. Per-sample merge builds a path list and metadata for the whole sample. An open-file cap in a native merger alone cannot bound those earlier operations. The [scale review](INDEX-AND-SCALE-REVIEW.md) identifies the code and query plans.

On the opt-in interval path:

1. The controller streams immutable intervals through `rdfproduction interval-plan`. The ordered preparation file is pinned by SHA-256. A scientific partition ID binds the immutable execution specification, sample, file/tree identity and half-open bounds. The sealed plan digest also binds original membership and resource class. The same interval retains its identity across a backend change. Existing sealed DY evidence produced two ranges covering 281,121 entries when passed through this entry point.
2. A controller-local SQLite database holds original and child partitions, attempts, winning artifacts, late receipts and indexed states. WAL, FULL synchronization, explicit transactions and bounded page caches provide coherent restart after controller-process death on the tested filesystem. Reserve up to the batch limit while counting all reserved, submitting and running attempts against the window. The attempt token binds partition and ordinal. The schedd ID is attempt evidence. Atomic split requires failed parent and an exact, ordered tiling of its range. Children inherit sample, input and resource class. Accepted leaves have one winning attempt, receive idempotent redeliveries, and exclude superseded or split ancestors.
3. The native adapter attaches attempt tokens and a distinct execution-instance identity to submitted ClassAds. Restart matches positive observations to outstanding tokens. An ambiguous scheduler absence holds its slot. An operator can fence a genuinely lost attempt with retained evidence. Pause drains and abort targets only the bound owner, pool, schedd and instance. Unknown state under query or history loss can delay progress indefinitely by design. The real adapter bounds returned projections and history scanning. Site-specific history retention remains material.
4. Publication takes a consistent ledger snapshot, validates the accepted worker bytes and their attempt IDs, and writes a portable indexed scientific product. It includes failed and late attempt evidence. Its verifier rebuilds the preparation digest, checks interval and winner geometry, and distinguishes unresolved, complete and explicitly approved partial coverage. Approval binds the exact missing set to a reason. Changed omissions require a new approval. Invalid overlaps or contradictory statuses fail verification. Publication makes no correction to a partial sample's normalization.
5. The deterministic fan-in tree records child digests and provenance through its root. One level commits at a time and can be reused after a crash. A final manifest is published atomically. Snakemake consumed just the manifest and adjacent index, pinned the expected index ID, and executed a single scientific verification rule on the actual 100k release. Checking the release never queries the scheduler. [Reduction and SQL inspection guide](../../../examples/controller-scale/PUBLICATION.md)

## Baseline and measurements

Baseline processes exercised the former monitor, preparation and actual index serializer at each scale. The 1k/10k/100k single-change checkpoints rewrote 0.187/1.897/19.267 MB in 0.0073/0.0711/0.7273 s. The 100k monitor loaded in 0.141 s, textual summary took 0.013 s, and process peak was 105.1 MiB. One checkpoint per transition would make accumulated serialization quadratic in campaign size. Batching existing updates reduces their frequency. The v1 index used 24.9/66.0/485.3 MiB peak and produced 0.606/6.12/61.80 MB. At 100k, publishing took 6.91 s and loading/validating 3.97 s. The indexed format archives substantially more evidence.

Two fresh directories and independent processes at every scale, with ten intentional SIGKILLs per run, partial publication, restart and complete publication. Measurements include the local scheduler simulation, fixture products, validators and reduction. CPU is summed child user+system time. RSS is largest subprocess high-water usage, not a sum across the machine. Disk values below use decimal MB. Page cache and repeat-run noise were not controlled for a speed comparison.

| Prepared | Wall s (two trials) | CPU s (two trials) | Peak MiB (two trials) | Controller DB MB | Final index MB | Accepted leaves | Max live / submission |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 1.47 / 1.44 | 1.39 / 1.38 | 24 / 23.5 | 1.34 | 1.97 | 1,003 | 128 / 32 |
| 10,000 | 9.78 / 9.40 | 9.33 / 9.08 | 42.5 / 38 | 12.66 | 18.82 | 10,011 | 128 / 32 |
| 100,000 | 106.44 / 106.54 | 101.27 / 101.39 | 40.5 / 41 | 127.28 | 188.05 | 100,099 | 128 / 32 |

Primary 10k prepare/dispatch/publish wall was 0.325/6.62/2.83 s. At 100k it was 2.87/72.42/31.15 s. These dispatch times include creating and checking the partial epoch. At 100k the independent mock scheduler occupied 147.34 MB, in addition to controller and scientific index. Warm restart/open plus retrieving the active set had a 2.3 ms median and 2.7 ms upper observed time across the 100k trials. This excludes OS reboot, initial process startup, network and stalled-site reconciliation. In the instrumented repeat, accumulated reserve/lookup, query/ack and delivered-receipt/write blocks accounted for 15.33, 4.09 and 16.33 seconds. Interrupted partial metric blocks are omitted. At 100k there were 3,152 submitted batches and 3,190 virtual ticks. See [two-run measurements](qualification-measurements.json).

A separate fresh final publication isolated the cost of indexing, reducing and verifying without reusing a crash checkpoint.

| Roots | Validate/copy/index s | Reduce s | Independently verify s | Accepted leaves verified/s |
|---:|---:|---:|---:|---:|
| 1,000 | 0.063 | 0.006 | 0.058 | 17,215 |
| 10,000 | 0.632 | 0.050 | 0.603 | 16,595 |
| 100,000 | 7.519 | 0.812 | 7.089 | 14,119 |

Full scans remain appropriate at sealing and publication. Normal transitions use indexed lookups and bounded transactions. An independent EXPLAIN review found and removed a redundant full sorted scan of accepted products. One thousand primed partition/lineage lookups took 18.2 ms at 10k and 20.2 ms at 100k. Fresh publisher/verifier process peak was 36.5 MiB at both scales. Persistent history and archived evidence grow with attempts and accepted products. Release readers can use primary-key probes for membership and stream full scans for certification.

## Failures and scientific exactness

Each run killed an actual controller before submission, after durable intent without scheduler effect, after external submit before durable acknowledgement, before polling, during retry and split creation, during artifact publication and receipt acceptance, during snapshot generation, and during reduction. The independent scheduler completed 31 jobs while the controller was offline. The harness injected transient failure of a scheduler query, replayed deliveries and late obsolete workers. It includes slow/stuck, held, corrupt-artifact and oversized cases, multi-level split and permanent failure. Simulated 100k completion latencies were 98,051 at two ticks, 2,721 at six and three at eighteen. Resource bands survive scheduling and splits. Band-specific concurrency limits and automatic site-independent straggler deadlines were outside the certified mechanism.

| Roots | Scheduler attempts | Failed | Retries | Split parents | Duplicate deliveries | Stale products | Events | Signed sum | Sumw2 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 1,013 | 10 | 7 | 3 | 14 | 1 | 8,000 | 4,000 | 20,000 |
| 10,000 | 10,081 | 70 | 59 | 11 | 149 | 9 | 80,000 | 40,000 | 200,000 |
| 100,000 | 100,775 | 676 | 577 | 99 | 1,492 | 81 | 800,000 | 400,000 | 2,000,000 |

Of the 676 failures, 199 were held, 297 failed artifact validation, 81 were lost then late, 98 were oversized, and one lacked its terminal product. The approved 100k partial retained 799,992 entries, signed sum 399,996 and sumw2 1,999,980. Recovery and split of the last omitted interval produced full coverage. The release had 3,232 reduction nodes, four levels and maximum fan-in 32. Final index ID `05467a427aea9802443fee019f5c2e2c77e64d21cbaf1a59294b1d13b7d71133`; reduction root `4a0eff9e8987fa515783cbc07393f05cfd93894017f29cda11a78d46d9095024`. The same IDs recurred independently. Integer counts, child IDs and fixed-order moments are verified exactly. Each reducer uses math.fsum. A separate flat check permits roundoff up to a depth-dependent ULP budget on absolute contributions for a differently grouped signed sum. These integer-valued fixtures attained exact equality. ROOT histograms require their own bin, flow, schema and floating-point contract.

Independent reviewers tested conflicting winner/attempt IDs, orphan scheduler work with unchanged total counts, contradictory late evidence, a forged complete partial, swaps of signed yield between leaves, corrupted intermediate/snapshot state, stale active attempts, replay, and unsafe abort during missing queue observations. The final tools check scheduler/attempt membership both ways and calculate the expected fixture counts and both moments independently per accepted leaf. Native returns additionally bind the prepare-time site, original owner, scheduler process IDs and actual terminal status. Injected exit 42 and its winning retry are verified from retrieved ClassAds. A complete-looking aggregate alone cannot pass. The crash study covers process death on a local WAL filesystem. Power loss, loss of storage and multi-host writers were not tested.

## Other backends and catalogue

The actual Dask submit path refills bounded futures. In a 100k immediate-completion simulation on eight workers, live futures fell from 100,000 to 16 and peak process RSS from 43.6 to 27.3 MiB. A real two-worker local Dask cluster completed 128 individual branch outputs. Local futures also use bounded refill. Legacy branch discovery still materializes the branch map. Persistent cold recovery of a Dask cluster and 100k real Dask tasks were not tested. Logical interval identity and acceptance contain no Dask or HTCondor job-ID dependency.

On 100k synthetic files with three advertised replicas and realistic availability states, CMS Rucio discovery dropped from 304.7 to 133.7 MiB, and from 1.037 to 0.544 s. It consumed the replica generator incrementally and discarded an interrupted attempt. The group inventory and output cache remain proportional to file count. The JSON cache was 28,628,924 bytes and took 0.142 s to load. These are client-side measurements with a catalogue fixture. They do not measure a remote service or site latency.

## Native qualification and release gate

Two small native HTCondor cohorts each used three ranges and one retry, eight real jobs in total. The corrected cohort (3953.0–2 and 3954.0) deliberately interrupted after external submission, recovered all three acknowledgements, observed one exit 42 and verified the winning retry. Independent reopening of its return certified 51 entries, signed sum 27, sumw2 129. Return index ID `7f5754fb700d526acfb6df893de296a3168b630a1b4b6ccb5c3991127632b824`. Five separately altered return archives failed. The earlier cohort supplied adapter-development evidence. Only the corrected one is cited as a complete native qualification.

### GATED LARGE CONDOR QUALIFICATION

The next useful measurement is sustained real schedd visibility, native transfer, history retention and restart at 10k logical roots, with at most 64 active jobs and 16 new procs per submission. The transfer archive SHA-256 is `8548a46098257c836a82478ae3d722dae3cdc002f604f7504bb2d7427f5ad56a` (25,529 bytes). It pins Core `173320ce75a1e711c90e074a7b81a4b6c043b241`. The local preparation and native ClassAd dry-run produced zero scheduler attempts. The exact user-only launch, stop, abort, recovery, transfer expectations, monitoring and independent recheck steps are in [the operator handoff](../../../examples/condor-scale/README.md). Retain the prepare-time config separately before launch. Verify 170,000 entries, signed sum 85,000 and sumw2 425,000. Expected jobs are 10,001 with just the configured failure. Send the compact return and its checksum to the reviewer. The release gate remains closed until site and user authorize that exact run.

## Reproduction and ledger

From the isolated Core worktree, the synthetic qualification is independently repeatable in a fresh local directory:

```bash
cd /tmp/rdfscale-core
export PYTHONPATH="$PWD/core/python"
T=$(mktemp -d /var/tmp/rdf-control-scale.XXXXXXXX)
for n in 1000 10000 100000; do
  python3 examples/controller-scale/exercise.py "$T/$n" "$n"
done
python3 -m rdfproduction interval-plan --help
python3 -m rdfproduction interval-status --help
python3 -m rdfproduction verify --output-index "$T/100000/index"
```

The small production Snakemake verification used the released expected index identity and local controller-owned paths. The SQL examples and reduction contract are in the publication guide. Unit/integration run: 65 Core tests and seven subtests passed, plus ten CMS discovery tests; local Dask, native scheduler returns and Snakemake were verified independently. Stress reruns are additional to the unit suite.

Dedicated branches are named `feature/controller-scale` in both repositories. Core started at `192fbf86747e37c211c5e5e889de0bc40553fb12` in /tmp/rdfscale-core. CMS started at `4d6c4f5b4bfaa172f7141be1ae906999346aff28` in /tmp/rdfscale-cms, final `ae7c432ace77c1c5e54fabc9472843e4af8d6fa8`. Tests composed those branches and excluded unrelated dirty changes. The primary Core checkout remained on `53d56227a3a683829608a16789f7e083eebaee1a`, its CMS on `fc9996895eea2229e34547f5431f43f6fa54bbc1`, and the independent vjet-njetpt on `18e2e1b839672a17dd0efcf8d0aa6d18a97eff88`. No worker physics changes or pushes.

Raw ledgers, independent scheduler state, accepted products, full and partial publications and failed pre-audit experiments are retained outside Git under /data/users/bkronhei/rdf-controller-qualification-20261127. Published tables use the two qualified runs. Smoke directories, superseded packages, the development return and interrupted pre-audit work are excluded from certification. Compact evidence, test logs, git ledger and final kit live under /home/bkronhei/rdf-campaign-releases/controller-scale-20261127. Disk-backed state and tarballs remain intentionally uncommitted. The next engineering gate is review of a returned real schedd qualification before extending this boundary to analysis-worker publication or thousands of weight and shape variations.
