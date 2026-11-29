# Rubin Boundary D capture qualification and release evidence

The exact approved plan `54dcd9b3642ec4df7d813d134af55ecb9b52e8ffbe8c2cf1f55aa11c836cec16`
stopped during its read-only scheduler preflight before submitting any
capture. The plan correctly pinned the worker's public OS hostname
`hepcms-rubin.umd.edu`, but used that value for both scheduler identities.
The collector advertised schedd Name and slot Machine as
`hepcms-rubin.privnet`. The latter resolves to Rubin's local private
interface. A separately pinned operational checkout restored the Core
module bytes from the original approval before preflight. The original
worktree is back on its previous feature revision after the attempt.

The subsequently approved run pinned the private Condor names in plan
`3214f1d49f54df41af4fd922d0537fcd57933565542b2138bc378505282422c9`.
Jobs `3955.0` through `3958.0` and the single allowed retry `3959.0`
reached Rubin execution. Every attempt returned exit 2 immediately.
The starter's execute environment could not open the pinned launcher
under `/tmp`. Rubin configures `MOUNT_UNDER_SCRATCH = "/tmp,/var/tmp"`.
A local mount namespace test also showed that the numeric mount ID of
`/data` changes when the backing device, mount root and inode do not.
The previous preflight tested the submit shell and validated the
generated ads. It missed both execute-environment differences.

The first execute event was 15 seconds after submission. The final
attempt exited 55 seconds after the first submission and the controller
reconciled terminal state at 61 seconds. Two distinct Rubin slots
appear in both initial start pairs. The attempts were too short to
measure overlap at one-second resolution. No capture ran and no
scheduled physics products, native CPU, read bytes or publication
metrics were obtained. These timings measure launch failure only.
[Scheduler report](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-rubin-live/scheduler/corrected/final/REPORT.md).
[Checksummed raw evidence](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-rubin-live/corrected-attempt-evidence.sha256).
[Independent physics verdict](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-rubin-live/scheduler/physics/independent-physics-verdict.json).

The successor moved the launcher, Core imports and a 112 MiB capsule
to shared Rubin `/data`. It restored the exact runtime paths inside
the worker's private scratch directory. The same-boot source-origin
option verifies the pinned ext4 mount backing plus the existing live
source and directory inode/metadata checks. The default lease check
continues to require the original mount identity. A preflight in a
fresh mount namespace with an empty `/tmp` verified both pinned task
recipes, including the exact native libraries and all source leases.
It reimported zero sources. The offline submit-ad checks passed for
four initial jobs with two slots and one total retry. The job records
and budgets match the prior run byte for byte.
[Pinned successor handoff](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-target-scale/condor/rubin-shared-runtime-v2/HANDOFF.md).


## Verified successor run

Plan bfda6e5cea0d15a56c3789ba5483bc71636fcbfac5614cf81c5aa17018608afa
ran on Rubin using two one-CPU slots. All four initial jobs
(3960.0–3963.0) completed and passed verification. Each reached
execution in its submit timestamp at the scheduler's one-second
resolution. The last job exited 18 minutes 9 seconds after the
first submission. The controller reached verified terminal status
14 seconds later. The ready-slot local model with a 20-second
turnover allowance projected 20 minutes 38 seconds of execution.

The jobs consumed 1,937.32 useful capture CPU seconds and 2,122.58
total worker CPU seconds. Native ROOT recorded 7.079 GB of logical
reads. The captures published 361.97 MB and used up to 1,147 MiB of
individual process RSS. There were zero retries, holds, evictions,
reconnects, and Condor file transfer bytes.

Both 17- and 18-source recipes reproduced their pinned decoded
products in both runs. The independent validation checked source
membership, admitted rows, all 129 lanes and exact fresh holdout
projection. The capture jobs were repeated recipe runs with 17
shared sources. They qualify bounded Rubin-local execution for the
two target-scale DY recipes. Larger queues, independent input
mixtures and cross-host staging need their own evidence.

[Scheduler and resource report](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-rubin-live/scheduler/successor/final/REPORT.md).
[Checksummed raw evidence](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-target-scale/condor/rubin-shared-runtime-v2/evidence.sha256).
[Independent physics audit](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-rubin-live/scheduler/successor/physics/independent-physics-verdict.json).

## Planning and activation

Retain 600 seconds of useful capture work and a 64-file guard for
newly packed opt-in shards. Accept a 15-minute override for deep and
stable queues when source repair is infrequent. Use 30 minutes only for
an explicit throughput study with constrained slots. Keep the short
65-second override for interactive work. The measured physical
envelope is ten-minute DY at 17–18 files. The 64-file guard is a
planner limit. It binds 108 groups in the refreshed selective queue,
and removing it reduces 3,101 jobs to 3,062, a change of about 1.3%.
Fifteen- and thirty-minute physical resource limits are modeling
scenarios.

The refreshed catalogue has 341 sample-era units and 119,305 sources.
With the new local calibrations, the default projects 10,394 overall
and 3,101 selective DY/W/Z shards. The selective estimate is 475.3
useful CPU hours, 12.2 fixed CPU hours, and 133.1 GB of D data. It has
96.9, 48.5, 24.2, and 12.1 jobs per slot at 32, 64, 128, and 256 slots.
The ±20% joint class-transfer scenarios move the 256-slot shuffled
median from a baseline of 2.131 hours to 1.748–2.546 hours. These
are planning scenarios and carry no claim about a live Rubin run.
[Calibrated classes and uncertainty](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-rubin-live/calibration/REPORT.md).

DY is the strongest current candidate for repeated terminal work.
High-fill W and binned Z are candidates when edits are expected to
repeat. Their class-wide transfer is conditional. TTbar and diboson
remain conditional by sample. Gamma, QCD, data, and uncalibrated
single-top units default to fresh unless their own economics support
opt-in reuse. Current gaps include high-pT W2J, additional DY/Z
era and recoil regimes, TTbar dilepton, and diboson beyond one tiny
WW anchor.

## Release surface

Generic Core responsibilities are prepared source and dependency pins,
stable shard membership, atomic multi-source capture, acceptance,
replay evidence, and deterministic aggregation. The timing metadata
provides planning and diagnostics without changing scientific identity.
V+jets owns the row schema, edit and lane semantics, default capture-work
budget, and sample opt-in. The Snakemake path reports per-shard estimates
and the accepted product's measured phase when its capture recorded it.
Older accepted generations retain their original total worker timing.
Local Snakemake exercised both prior-product reuse and new whole-source
capture. The new generation preserved its prior reference science ID
while reporting the recorded useful CPU phase. The 102 focused Python
tests passed. No LAW dependency is present in this path. The experimental
benchmarks remain outside the supported opt-in workflow, and the
qualified exceptional range fallback stays available.

The [disk cleanup ledger](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-rubin-live/CLEANUP.md)
records 17 proven duplicate work trees removed and 39,607,640,064
allocated bytes reclaimed. The sealed campaigns, active prepared
sources, original NanoAOD, provenance inventories and minimal regression
fixtures remain available.

```text
HTCONDOR_BOUNDARY_D_CAPTURE_QUALIFICATION = VERIFIED
HTCONDOR_BOUNDARY_D_CAPTURE_SUCCESSOR_GATE = VERIFIED
BOUNDARY_D_LOCAL_PRODUCTION_QUALIFICATION = VERIFIED_DY_TARGET_SCALE
BOUNDARY_D_RELEASE_INTEGRATION = READY_FOR_REVIEW
UMD_XROOTD_QUALIFICATION = BLOCKED_SITE_ACCESS
LARGE_REAL_CONDOR_QUALIFICATION = PREPARED_NOT_RUN
```
