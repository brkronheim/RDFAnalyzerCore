# Restoring a bounded CMS campaign from its release

**Release ID** `be1c9889e3298cdcdc6eb2b5e34a707a1e56b3add196104cf7f22fc7c946ab0e`. The portable release is the directory containing `manifest.json`, `campaign.pyz` and `objects/`. It includes a real 2022 preEE DY+2-jets NanoAOD file and the three normalized banks consumed by V+jets fit preparation. An independent FastForest replay starts at prepared candidate rows. [Release manifest](evidence/manifest.json) · [Git and qualification ledger](GIT.md)

## Restore it

Copy the entire campaign directory to an x86-64 Linux host with Python 3.9+, Bubblewrap, unprivileged user namespaces and access to the specified CVMFS image and software releases. On this system the bundle is at `/home/bkronhei/rdf-campaign-releases/qualification-20261127/campaign`. From the parent of a copy, run:

```sh
id=be1c9889e3298cdcdc6eb2b5e34a707a1e56b3add196104cf7f22fc7c946ab0e
python3 -I campaign/campaign.pyz verify campaign --expect "$id"
python3 -I campaign/campaign.pyz restore campaign replay-inputs --expect "$id" --run replay-results
python3 -I campaign/campaign.pyz restore campaign rebuild-inputs --expect "$id" --run rebuild-results --rebuild
```

Supply new materialization and result directories each time. Omitting `--run` only recovers the bytes. With execution requested, the driver verifies external software, establishes a clean namespace, restores sources, runs the Snakemake DAG, and compares physical and statistical products. A failure preserves the run directory and stage logs. The `restoration.json` receipt appears only after the fit, migration and model oracles have all succeeded. Validate an expected release ID acquired through a trusted channel. The ID detects changes; executing a supplied release requires trust in the publisher.

## What the release actually certifies

| Step | Released identity and recovery | Verification |
|---|---|---|
| Source | Git commit and tree objects, file contents, native submodules, optional explicit tracked patches, separate controller/workflow snapshots and generated model worker source | Reconstruct locally from packs, check revisions and index trees, apply any declared patch by hash. All native source trees in this release were clean. |
| Runtime | Content-addressed unpacked CMS EL9 image; pinned ROOT 6.40.04, Python 3.12.11 and seven other versioned software packages; embedded ONNX runtime and controller packages | Image digest namespace and sentinel file hashes; complete file-tree fingerprints on all nine external software packages; embedded members covered by the campaign digest. The native rebuild uses image GCC 11.5 and CMake Release settings with offline dependency discovery. |
| Data | One embedded 506,177,171-byte file from `DYto2L-2Jets_MLL-50_2J_TuneCP5_13p6TeV_amcatnloFXFX-pythia8` in Run3Summer22NanoAODv12, SHA-256 `07976e27b0bb2d4c5a6af468c83cafbb712e423354057bd4c276a7e42b67a0c1`, UUID `76a2c466-dbe3-11f0-9f6a-a6bfe183beef` | Both half-open ranges, `[0,140560)` and `[140560,281121)`, are bound to source bytes and worker metadata; the file's Events and Runs metadata are archived. No catalogue service or transient replica is needed. |
| CMS physics | Embedded bytes for the actual bundle resources and nine CMS-griddata payloads observed during native access. The config explicitly directs the CMS registry to the release root. | Compare all physical bookings and resolved payloads. A conflicting, valid JEC resource was mounted at the historic mutable alias; the restored worker still produced the same outputs. |
| Coverage, merge and weights | Verified input ranges, first successful attempts, missing/quarantine/approval inventories, merge membership, ROOT leaves, original receipts and reducer configuration | Check non-overlap and full entry coverage, per-worker configuration and input hash, signed inclusive counters, actual reducer/source membership and final bank digest. Historical path-bound receipts are verified against relocated bytes through the release adapter. The fresh workflow writes its own receipts. |
| Fit inputs | DY joint, tag-and-probe and validation NPZs, inventory, normalization receipt, schemas and interpretation | Exact array and inventory comparison against independent reference workers and reduction; also check each NPZ content hash. `prepare_joint_histogram_fit.py` consumes this format. A multi-process card and observed data require other samples. |
| Model | Embedded even and odd FastForest bytes, portable model config, generated worker source, prepared feature rows with fold tags and archived reference score branches | Check actual backend/provider, gate, ordered 20 feature operands, fold selection, output transform, all saved branches and histogram flows/variances. Raw-event feature construction before the archived rows is outside this release. |

The closure format has one versioned manifest and one SHA-256 per regular member. The inventory maps logical names and executable bits to recoverable objects, with deduplication. The release summary references the actual dataset, source, payload, normalization, coverage and fit records. Embedded objects can be restored directly. External packages have explicit locators and independently verified contents. The OS image is identified through its content-address namespace and selected file checks. Continued access to the named CVMFS repositories or verified mirrors is required. The host kernel and namespace support are prerequisites. A missing prerequisite prevents qualification. No container image was uploaded or archived by this pass.

## Sealed package and clean runs

The **695,245,102-byte** release contains 237 logical files backed by 229 distinct objects. Publishing took 5.94 s once the dependencies and reference outputs were staged. Warm local object verification took 0.84 s. Initial external software inventory capture read 1.34 GB and took 438.73 s on cold CVMFS. Those costs are separate from native analysis execution.

| Final capsule trial | External verification | Source build | Scientific DAG | End-to-end command |
|---|---:|---:|---:|---:|
| Embedded worker replay | 6.97 s | recovered binaries | 61.37 s | 112.51 s |
| Fresh rebuild and replay | 7.08 s | 230.69 s | 55.50 s | 334.67 s |

End-to-end timing includes verification, materialization, source recovery and all three scientific checks. Both commands started with empty result directories. A separate reviewer copied the release and used its bootstrap under an empty host environment; its scientific restoration receipt also passed. [Replay receipt](evidence/sealed-replay.json) · [Rebuild receipt](evidence/sealed-rebuild.json) · [Independent receipt](evidence/independent-replay.json)

## Signed normalization and coverage

For these two partitions the inclusive native counters give **758,371,744** for the sum of generator weights, **85,369** for the sign sum and **281,121** for the event count. The actual reducer used **368 pb × 7.99 fb⁻¹ × 1000 / 758,371,744 = 0.003877148671826043**, with filter efficiency, k-factor and additional scale each one. Yields use that factor once and variances use its square. The single-file Runs metadata independently give `genEventSumw = 758371789.4116001`. The earlier unsplit worker's native counter gave 758,371,776. Partitioning changes the grouping of the floating-point accumulation. The released denominator is deliberately the two-leaf native result, and restored results must match it exactly.

Coverage is **complete for the declared ranges of the sealed file**. Parent catalogue dataset coverage is **unknown**. These are sample-response templates scaled with the bounded input's observed inclusive sum. Adding separately full-normalized files from the same sample would count the cross section more than once. The workflow has zero quarantines, missing ranges or partial approvals. Its strict endpoint rejects incomplete membership. Scheduler history is unnecessary for the replay.

## Physics oracle and failure controls

| Observable | Reference and restored result |
|---|---:|
| Packed systematic labels | 129 |
| Semantic plan records compared per partition | 18,128 |
| Joint bank | 267,971 occupied cells; 2,982,609 fills |
| Tag-and-probe bank | 11,265 occupied cells; 90,513 fills |
| Validation bank | 24,429 occupied cells; 92,468 fills |
| Candidate witness on first 2,400 entries | 484 selected rows, 318 positive and 166 negative |
| Migration into acceptance | 2 AbsoluteUp, 1 jerUp; zero migrations out for these labels |
| FastForest prepared rows | 47,004; both model projections, selected scores, fold tags, histogram and variances match |

The DY comparison includes ROOT keys, axes, signed bins, squared errors and flows. It follows ordered producer/branch/action relationships while translating plan-local IDs and verified payload locations. It currently requires equivalent booking order. A separate event-level probe compares all branch buffers, including event IDs, original jet indices and winners. The reference model comparisons are exact **between RDFAnalyzer arms**. The separate XGBoost predictions differ from FastForest by up to one float ULP on the supplied rows.

Negative controls cover missing and wrong NanoAOD, JEC, models and source packs, altered receipts, missing source patches and wrong source revisions. Additional tests gave the scientific verifier internally rehashed inputs: a sign denominator, a sign convention, a reassigned sample/process, a duplicated worker, a missing partition, and a newly sealed model config exchanging the first two features. Each failed. The external reviewer also checked the entire occupied-cell population directly against ROOT and found an early inventory verifier that accepted an altered process assignment. The final verifier checks the inventory used to interpret the banks. [Object substitution results](evidence/adversarial-objects.json) · [Scientific failure results](evidence/adversarial-fit.json) · [Independent audit](AUDIT.md)

## Release decision

**Ship this as an opt-in next-major-release qualification path** for a bounded campaign with an explicit scientific oracle. Keep the archive verifier reusable and the release-specific source, dataset and physics checks in their respective owners. One image, one MC sample, one slot and a pair of trained forests do not establish portability across architectures, storage backends or arbitrary user campaigns.

The next engineering project should restore a **multi-sample statistical release from independent storage at a second site**, through a real datacard and every referenced shape. That will exercise cross-sample normalization, collisions between process/nuisance names, durable retention of software and payload objects, and release-level coverage policy. The same fit-input and signed-yield checks should gate promotion.
