# GATED CERN EOS XROOTD QUALIFICATION

**Approved and completed.** See the [verified results](CERN-EOS-CONCURRENCY-RESULTS.md). This page records the preparation and exact scope. The serial pair established exact transport and physics parity on both arms. The remaining question is whether reduced payload and CPU improve the makespan and tail as multiple processes read the same staged inputs. This plan tests repeated analyst iteration pressure on these objects. It does not measure a distribution of disjoint files, backend disk bandwidth, or a facility service rating.

## Exact approval scope

Plan ID `1104b59e628d626af91a137fac1e301dfdc8e7d9f468c9f4ab02f49a47092d9c`.

All objects share this native XRootD base, including the two leading slashes before the EOS LFN.

```text
root://eoshome-b.cern.ch:1094//eos/user/b/bkronhei/rdf-boundary-d-eos-20261128-07976e27-b3a1344b/
```

| Object appended to the base URL | Exact bytes | SHA-256 |
|---|---:|---|
| `DY-07976e27b0bb.root` | 506,177,171 | `07976e27b0bb2d4c5a6af468c83cafbb712e423354057bd4c276a7e42b67a0c1` |
| `rows-5d498ca54009.root` | 656,576 | `5d498ca54009c34ce95cfdb877002ba05bbf93847e6796ce36eca615e36ef851` |
| `evidence-b3a1344bbec0.tar.gz` | 1,008,208 | `a73f827d256f07061c2123eef0aebd05d8bc2dd5539a7ad69bfeac34539316cf` |

The sidecar archive remains in the placement receipt. Workers use verified local labels and schema for the remote TTree projection. The same 507,841,955 bytes remain staged. One-time upload and complete SHA-256 readbacks were performed in the serial qualification. This pass checked exact EOS file IDs, sizes, modification and change timestamps against that receipt. It checked the local prepared source lease, product, scope, binaries, and oracle against the plan's pins. This pass transferred no payload and computed no additional full-source hash. The launcher repeats the three metadata checks and local verification outside worker timing. Each completed cohort also gets one placement stat for the object it just read. [Serial placement and worker reference](CERN-EOS.md)

**Schedule** is fresh 1, replay 1, replay 4, fresh 4, fresh 8, replay 8, replay 16, fresh 16. The reversed arms at 4 and 16 balance first-position effects. Every worker uses one slot, `Events[0,20000)`, and the exact `2,1,1,*,3` holdout edit. One cohort runs at a time. The 16 affinity pins are `27,0–14`, corresponding to 16 distinct physical cores on Rubin. Both arms use niceness +5. Affinity is process placement. The host and the EOS data servers remain shared.

| Resource | Approved scope and estimate |
|---|---|
| Workers | 29 fresh and 29 replay across eight cohorts. At most 16 live workers. Each reserved cohort can run once. |
| Expected payload from serial observations | 373,618,832 B fresh and 19,190,286 B replay. Total **392,809,118 B**, about **393 MB**. |
| Conservative full-file capacity planning | **14,717,219,367 B** or **14.72 GB**, one whole source read per fresh worker and two whole row-file reads per replay worker. This intentionally charges the complete files for the planned open counts. It is not an on-wire byte limiter and excludes protocol overhead, retransmissions, and unexpected reads before a worker is stopped. |
| Receipt thresholds | Each passing worker must close all observed opens, show native CERN data endpoints for the exact requested file, show no recorded XrdCl I/O errors, and stay within 32 MB fresh or 2 MB replay payload. A failing worker stops later cohorts. These checks happen after reads. A completely passing ladder can report at most 986 MB of application payload. |
| CPU and duration | About **410 aggregate CPU seconds** from the serial pair. Plan for **2–4 minutes** elapsed on Rubin, depending on load and validation. Direct supervisor deadline is 90 s per worker with a 3 s kill grace. A 15-minute session guard stops new dispatch and aborts active work upon expiry. |
| Writes and memory | Roughly **25 MB or less** for worker ROOT outputs, witnesses, logs and receipts, with **zero EOS writes**. Require 20 GiB available RAM, 2 GiB free local space and the pinned physical cores at preflight. |
| Local output | `/data/users/bkronhei/rdf-boundary-product-qualification/cern-eos/concurrency/run` |

## Exact commands

Run on Rubin with the same local prepared-store lease and pinned runtime. A valid CMS proxy must have at least 20 minutes remaining for preflight. A stale lease, changed artifact, changed EOS placement or missing physical core stops the run. Planning, dry-running, and metadata inspection start zero workers.

```bash
set -euo pipefail
P=/data/users/bkronhei/rdf-boundary-product-qualification
D="$P/cern-eos/concurrency"
Q=/tmp/rdfproduct-eos-gate/examples/persisted-boundaries/cern-eos/qualify_concurrency.py
ID=1104b59e628d626af91a137fac1e301dfdc8e7d9f468c9f4ab02f49a47092d9c
q() { /usr/bin/python3 "$P/facility/env.py" python3 "$Q" "$@"; }
q show-plan --plan "$D/plan.json" --expect "$ID"
q dry-run --plan "$D/plan.json" --expect "$ID"
q preflight --plan "$D/plan.json" --expect "$ID"
```

The offline dry-run emits `DRY_RUN_PASS` with `remote_requests=0` and `started=0`. Preflight emits `PREFLIGHT_PASS` with three metadata checks and `started=0`. The approved run alone uses the following foreground command.

```bash
q launch --plan "$D/plan.json" --expect "$ID" --approve "RUN-CERN-EOS/$ID"
```

Monitor from another terminal with the same setup variables. The state records the plan ID, admitted cohort, process groups, session numbers and committed receipt hashes.

```bash
q status --plan "$D/plan.json" --expect "$ID"
watch -n 2 "cat '$D/run/state.json' 2>/dev/null"
```

Graceful stop drains the currently reserved cohort and starts no new cohort. Resume re-verifies committed receipts and local result hashes before starting the next untouched cohort. Session IDs show whether a pair straddled a stop. Cross-session pairs should not support a matched timing claim. The explicit launch approval is required again.

```bash
q stop --plan "$D/plan.json" --expect "$ID"
# After the controller exits and only with approval for the same plan:
q launch --plan "$D/plan.json" --expect "$ID" --approve "RUN-CERN-EOS/$ID" --resume
```

Emergency stop writes the run-specific abort marker and signals only the recorded timeout supervisors for its own plan and worker paths. Linux pidfds bind signals to a live stamped PID, with boot, UID, process group, executable and argument checks. Ctrl-C in the launch terminal also aborts. The timeout supervises the native worker directly. Even if the controller disappears its surviving workers hold the run lock and expire on their own deadlines. An interrupted cohort consumes its reservation and is not retried under the same approval. Completed earlier evidence survives for packaging.

```bash
q abort --plan "$D/plan.json" --expect "$ID"
```

After exit, export the report and evidence. Package can also export a stopped or failed run. It omits all ROOT files, including source, D rows and local projections. Cleanup is optional after completed qualification. It checks the archive digest, committed worker receipts and output hashes, then deletes only the 58 planned local output ROOT files. It retains logs, witnesses, receipts and EOS files.

```bash
q package --plan "$D/plan.json" --expect "$ID" | tee "$D/last-archive.sha256"
sha256sum -c "$D/last-archive.sha256"
read -r DIGEST ARCHIVE < "$D/last-archive.sha256"
q cleanup --plan "$D/plan.json" --expect "$ID" --archive "$ARCHIVE" --sha256 "$DIGEST"
```

A passed cohort emits `COHORT_VERIFIED <cohort>`. The complete ladder will emit

```text
CERN_EOS_CONCURRENT_DATA_VERIFIED fresh_workers=29 replay_workers=29 concurrency_levels=1,4,8,16 physics=PASS
```

## Physics and measurement contract

Both witness builds passed local checks with the witness on and off. With it enabled, all **1,715 admitted** and **448 holdout** physical `(run,lumi,event)` keys matched the independently extracted release oracle. The observer books two lazy checks at the actual admission and holdout nodes and requires their completion in the same one-slot event loop. It does not change admission, fills, or the published D bytes. Local comparison with the witness off and on returned identical lane schema, axes, occupied coordinates, flows, counts, signed content and variances. Fresh retained one event loop. The added checks raised the local replay ROOT byte counter from 686,500 to 686,793 B in the probe. The previous one-worker EOS pair is the performance reference. The first future cohort measures the approved witness build on EOS.

Each completed worker must pass both the event membership and histogram comparisons. Only then can it enter a passing cohort. Fresh execution still runs its native production actions and writes ancillary banks and metadata. Replay produces the terminal joint bank. The speed ratio describes that workflow substitution, with exact equality of the common bank. It does not isolate an I/O effect or assert equality of an intentionally different output inventory.

A worker receipts both ROOT logical read counters and XrdCl completed payload totals. It records the native path, redirect target/data endpoint, completed opens and close counters, scalar and vectored read counts, vector segment totals, observed I/O errors, login spans, CPU and RSS. A data login span does not establish full file-open latency. This client monitor does not provide individual read-size distributions, protocol overhead, an exhaustive count of transparent retries, or storage-device bytes. Worker start and exit-observation offsets and the all-alive check establish process overlap, not simultaneous request servicing. Cohort makespan includes dispatch and exit observation. Validation and placement checks are measured outside it. Per-worker wall comes from supervisor start to observed exit. Nearest-rank p95 is the maximum at these cohort sizes and should be read descriptively.

The authenticated staged objects were read before. Cache residency is unknown. The plan never flushes shared caches. Alternating arms and pinning the same CPUs reduce order and placement differences, but a single pair at each level cannot give confidence intervals or separate FST and cache effects. Record actual endpoints and sessions when interpreting tails.

| Access | Workers | Fresh wall | D wall | Fresh read | D read |
|---|---:|---:|---:|---:|---:|
| Rubin `/data` | 1 | 13.22 s | 1.21 s | 12.95 MB ROOT | 0.687 MB ROOT |
| CERN EOS XRootD | 1 | 16.68 s | 4.00 s | 12.88 MB XrdCl payload | 0.662 MB XrdCl payload |

The above local replay includes local product verification. The serial EOS timings are worker execution and exclude the separately reported metadata and product checks. The future worker rows use the same worker-only timing boundary.

The packaged `results.md` will fill only passing cohorts, with full metrics in `state.json` and worker receipts. No concurrent performance rows are available at preparation.

| Workers | Arm | Cohort wall | Median wall | p95 wall | Total CPU | XRootD payload | Errors | Physics |
|---:|---|---:|---:|---:|---:|---:|---:|---|

ROOT/XRootD versions and CPU count are recorded in the session. The harness uses pinned ROOT 6.40.04 and XrdCl 5.7.2, and TTree throughout.

## Partition decision and retained artifacts

Begin with independently verifiable per-partition TTree products and a digest-bound aggregate view. EOS serial replay spent 2.97 s booking and opened the same TTree twice. It establishes a plausible fixed cost per small input. The gated ladder tests contention and tails on the same replicas. A later distinct-shard study would determine whether cleaning up opens is worth physical grouping. See [prepared partition-set design](PARTITION-SET.md).

Core development worktree `/tmp/rdfproduct-eos-gate` on `feature/joint-row-eos-gate` started at `c7cb7b25e786110c246f2fcea0cf5712e4c0d4c0`. V+jets event-proof branch `feature/joint-row-eos-event-proof` in `/tmp/rdfproduct-vjet-eos` started at `c61f527ba6dd2f9b65ab29a74be61da80227a447` and ended at `95b2ec985be578e1b3bd7d560a64f2db238d3576`. The ledger beside the plan records the final Core commit. Offline validation passed 36 tests and 18 subtests, including direct deadline and pidfd abort tests with a TERM-ignoring local child and a two-child offline dispatch and receipt smoke. The independent reviews found and corrected an intermediate time-wrapper orphan risk and unscoped archive and cleanup paths. The instrumented binaries and four local parity outputs are outside Git under `cern-eos/concurrency-tools`. The planned result archive and worker outputs will be created only upon approved execution. Current preparation evidence is archived separately under `cern-eos/concurrency`. Original dirty checkouts and CMS were preserved.

`UMD_XROOTD_QUALIFICATION = BLOCKED_SITE_ACCESS`

CERN_EOS_CONCURRENCY_QUALIFICATION = CERN_EOS_CONCURRENT_DATA_VERIFIED
