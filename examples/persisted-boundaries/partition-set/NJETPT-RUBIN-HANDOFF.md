# Rubin Boundary D launch attempt and release work

The exact approved plan `54dcd9b3642ec4df7d813d134af55ecb9b52e8ffbe8c2cf1f55aa11c836cec16`
stopped during its read-only scheduler preflight before submitting any
capture. The plan correctly pinned the worker's public OS hostname
`hepcms-rubin.umd.edu`, but used that value for both scheduler identities.
The collector advertised schedd Name and slot Machine as
`hepcms-rubin.privnet`. The latter resolves to Rubin's local private
interface. A separately pinned operational checkout restored the Core
module bytes from the original approval before preflight. The original
worktree is back on its previous feature revision after the attempt.

The corrected gate `3214f1d49f54df41af4fd922d0537fcd57933565542b2138bc378505282422c9`
pins the address spaces separately. It keeps the four job records,
source and reference identities, runtime, 2 one-CPU slots, and one
optional retry across the run. Offline preflight and submit-ad
generation passed. This gate needs separate approval and has no run state.
The [corrected gate commands](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-target-scale/condor/rubin-privnet-pilot/HANDOFF.md)
include preflight, the exact approval token, monitoring, drain, scoped
abort, packaging, and cleanup. The existing 10k qualification remains
outside this scope.

The [scheduler report](/data/users/bkronhei/rdf-boundary-product-qualification/njetpt-rubin-live/scheduler/final/REPORT.md)
records zero attempts and the prior two-slot model. The prior two
local reference artifacts independently retain exact decoded row and
129-lane evidence. Live timing, retries, and scheduled products remain
unavailable.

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
HTCONDOR_BOUNDARY_D_CAPTURE_QUALIFICATION = INCONCLUSIVE
HTCONDOR_BOUNDARY_D_CAPTURE_CORRECTED_GATE = PREPARED_NOT_RUN
BOUNDARY_D_LOCAL_PRODUCTION_QUALIFICATION = VERIFIED_DY_TARGET_SCALE
BOUNDARY_D_RELEASE_INTEGRATION = LOCAL_READY_AWAITING_SCHEDULER
UMD_XROOTD_QUALIFICATION = BLOCKED_SITE_ACCESS
LARGE_REAL_CONDOR_QUALIFICATION = PREPARED_NOT_RUN
```
