# LAW Task System Reference

These adapters support existing LAW campaigns. New campaigns use the
[Snakemake workflow](https://github.com/brkronheim/RDFAnalyzerCore/blob/main/examples/snakemake/README.md). Current preparation
writes YAML. Archived workers may still contain `submit_config.txt`.

This reference covers campaigns submitted under LAW and analysis wrappers that still import its tasks. Continue monitoring those jobs with their original controller. To start a new production or resume from completed products, use the [Snakemake workflow](https://github.com/brkronheim/RDFAnalyzerCore/blob/main/examples/snakemake/README.md). Historical task setup is documented in the [LAW compatibility guide](https://github.com/brkronheim/RDFAnalyzerCore/blob/main/core/python/law/README.md).

---

Skim HTCondor execution uses the concrete submission and monitoring tasks.
The former branch-worker hooks on `SkimTask` have been removed. Site workflows
that implement LAW's remote job factory can inherit its own `HTCondorWorkflow`
directly.

## Table of Contents

1. [Overview](#1-overview)
2. [AnalysisMixin Parameters](#2-analysismixin-parameters)
3. [SkimTask](#3-skimtask)
4. [HistFillTask](#4-histfilltask)
5. [StitchingDerivationTask](#5-stitchingderivationtask)
6. [BranchMapPolicy](#6-branchmappolicy)
7. [Dask Executor](#7-dask-executor)
8. [Failure Handling](#8-failure-handling)
9. [Performance Recording](#9-performance-recording)
10. [Complete Workflow Example](#10-complete-workflow-example)
11. [FullAnalysisDAG](#11-fullanalysisdag)

---

## 1. Overview

The LAW (Luigi Analysis Workflow) task system provides pipeline tasks that
orchestrate the C++ analysis executable over a set of datasets defined in a
YAML manifest:

| Task | Class | Purpose |
|------|-------|---------|
| Pre-flight test | `RunSkimTestJob` | Run exe on one file before full dispatch |
| Job preparation | `PrepareSkimJobs` | Set up job dirs and shared_inputs/ |
| Skim pass | `SkimTask` | Run exe per dataset to produce skimmed ROOT files |
| Histogram fill | `HistFillTask` | Fill histograms, optionally reading skim outputs |
| Stitching weights | `StitchingDerivationTask` | Derive MC stitching scale factors |
| File discovery | `GetXRDFSFileList` | Discover ROOT files via xrdfs ls (parallel BFS); auto-chained from `SkimTask` with `--file-source xrdfs` |
| File discovery | `GetRucioFileList` | Query Rucio for NanoAOD file lists (parallel); auto-chained from `SkimTask` with `--file-source rucio` |
| File discovery | `GetRucioFileList` | Generic Rucio file-discovery task |
| File discovery | `GetOpenDataFileList` | Fetch file lists from CERN Open Data Portal; auto-chained from `SkimTask` with `--file-source opendata` |
| Merge skim outputs | `MergeSkims` | hadd per-job skim ROOT files into merged skim outputs |
| Merge histograms | `MergeHistograms` | hadd per-job histogram ROOT files into merged histograms |
| Merge cutflows | `MergeCutflows` | hadd per-job cutflow ROOT files into merged cutflow outputs |
| Merge metadata | `MergeMetadata` | write a merged provenance manifest without ROOT merging |
| Merge orchestration | `MergeAll` | orchestrate all applicable merge sub-tasks for a run |
| Single plot | `MakePlot` | create one ROOT stack plot from a meta ROOT file |
| Batch plots | `MakePlots` | create multiple plots from a JSON plot-config file |
| Manifest-aware plotting | `ManifestPlotTask` | create plots from a merged manifest and histogram ROOT file |
| Datacard generation | `CreateDatacard` | generate CMS Combine datacards and shape files from ROOT inputs |
| Combine fitting | `RunCombine` | run CMS Combine on generated datacards |
| Manifest-aware datacards | `ManifestDatacardTask` | generate datacards from a merged `OutputManifest` with coverage validation |
| Manifest-aware fits | `ManifestFitTask` | run Combine or lightweight analysis fits on manifest datacards |

Most analysis tasks live in `core/python/law/analysis_tasks.py`; merge tasks live in `core/python/law/merge_tasks.py`.
The [Snakemake downstream workflow](https://github.com/brkronheim/RDFAnalyzerCore/blob/main/examples/snakemake/README.md#downstream-analysis)
uses these same manifest merge, plotting, datacard, and fit implementations.
They are invoked with the standard LAW command:

```bash
source core/python/law/env.sh
law run <TaskName> [parameters]
```

The merge tasks can read per-job ROOT inputs whose manifest paths are XRootD
URLs (for example, `root://host//store/user/analysis/job/meta.root`). The
`output_manifest.yaml` files must still be available under the local
`--input-dir`; relative ROOT paths are resolved from each manifest's directory,
while `root://` URLs are passed directly to ROOT `hadd`. Merged products are
written to the local `--output-dir`. Use a ROOT installation with XRootD
support and valid credentials for the remote storage. `MergeHistograms` also
uses Uproot or PyROOT to inspect each remote file's embedded histogram schema
before merging.

```bash
law run MergeHistograms \
  --name myRun \
  --input-dir /scratch/job_manifests \
  --output-dir /scratch/merged/myRun
```

### Typical task dependency chain

```
GetXRDFSFileList (automatic, --file-source xrdfs)
    ↓
PrepareSkimJobs   ─── creates job dirs + test_job/
    ↓
RunSkimTestJob    ─── runs exe on 1 file; blocks dispatch on failure
    ↓
SkimTask          ─── one branch per dataset
    ↓
HistFillTask      ─── one branch per dataset (--skim-name)
    ↓
MergeAll / FullAnalysisDAG → datacards → fits
```

Supporting modules:

| Module | Purpose |
|--------|---------|
| `core/python/law/branch_map_policy.py` | Multi-dimensional branch map generation |
| `core/python/law/workflow_executors.py` | Dask distributed execution back-end |
| `core/python/rdfproduction/retry.py` | Smart retry logic with failure classification |
| `core/python/rdfproduction/performance.py` | Wall-time, RSS and throughput metrics |

---

## 11. FullAnalysisDAG

`FullAnalysisDAG` is defined in `core/python/law/dag_tasks.py` and wires the complete
analysis pipeline as a single LAW task. It forwards `--file-source` to
`SkimTask`, which automatically chains the corresponding file-list task for
`xrdfs`, `rucio`, and `opendata`.

When `--manifest-path` is provided together with `--skip-merge`, the DAG
bypasses skim/histfill/merge and consumes a pre-existing merged
`output_manifest.yaml` directly for datacard, plot, and fit stages.

`FullAnalysisDAG` also forwards `merge_input_dir` to downstream manifest-aware
tasks so that `MergeAll` is required automatically when the pipeline is run
end-to-end.

---

## 2. AnalysisMixin Parameters

`AnalysisMixin` is a Python mixin class that injects a common set of Luigi
parameters into `SkimTask` and `HistFillTask`. Every parameter listed here is
available on both tasks.

### `--submit-config` *(str, required)*

Path to the `submit_config.yaml` template file.  The task reads this file,
overrides the dataset-specific keys automatically, copies referenced auxiliary
files into the per-job directory and writes a
`submit_config.yaml` for the executable.

Keys overridden automatically per dataset:

The paths below show the local run-directory layout. Delegated HTCondor
submissions can rewrite output paths to the configured final destination.

| Key | Value |
|-----|-------|
| `fileList` | Comma-separated list of input ROOT files (or DAS path) |
| `saveFile` | Skim output in the job's output directory (standard manifest mode: `<outputs_dir>/<dataset>/skim.root`; file-source mode: `<outputs_dir>/<dataset>/job_<i>/skim.root`) |
| `metaFile` | Metadata output in the job's output directory (standard manifest mode: `<outputs_dir>/<dataset>/meta.root`; file-source mode: `<outputs_dir>/<dataset>/job_<i>/meta.root`) |
| `saveDirectory` | Job output directory (standard manifest mode: `<outputs_dir>/<dataset>/`; file-source mode: `<outputs_dir>/<dataset>/job_<i>/`) |
| `sample` | Dataset name from the manifest |
| `dtype` | Framework dataset classification (`mc` or `data`) |
| `type` | Legacy sample code, derived from `sample_type`, `stitch_id`, or `dtype` |

All other keys in the template are forwarded verbatim.

### `--exe` *(str, required)*

Path to the compiled analysis executable.  The executable is invoked as:

```bash
<exe> submit_config.yaml
```

from inside the per-job directory.  The path is resolved to an absolute path
before use.

### `--name` *(str, required)*

Run name used to namespace output directories.

- `SkimTask` writes to `skimRun_<name>/`
- `HistFillTask` writes to `histRun_<name>/`

### `--dataset-manifest` *(str, required)*

Path to the YAML dataset manifest file. `HistFillTask` creates one branch per
manifest entry. `SkimTask` does the same in standard manifest mode; in
file-source mode it creates one branch per planned file partition.

---

## 3. SkimTask

```python
class SkimTask(AnalysisMixin, SkimMixin, law.LocalWorkflow, SkimHTCondorWorkflow, DaskWorkflow)
```

### Purpose

Runs the analysis executable to produce skimmed ROOT output files. In standard
manifest mode each branch processes one `DatasetEntry`; in file-source mode
each branch processes one planned file partition, so a dataset can span several
branches.
The analysis config must set `enableSkim=true` for the executable to write the
event tree. LAW passes the config through; it does not turn skim writing on.
With `enableSkim=false`, the task can run successfully without producing the
skim its output layout describes.

Before dispatching the full multi-dataset workflow a **pre-flight test**
(`RunSkimTestJob`) is run automatically on one input file for each available
data and MC sample type. This catches sample-specific runtime errors before
potentially hundreds of jobs are submitted. Pass ``--no-make-test-job`` to
skip the test.

### Parameters

Inherits all [AnalysisMixin parameters](#2-analysismixin-parameters) and the
file-discovery/execution options provided by `SkimMixin`.

#### File discovery and partitioning

| Parameter | Default | Meaning |
|-----------|---------|---------|
| `--file-source` | `""` | Use manifest `files`/`das` directly, or select `xrdfs`, `rucio`, or `opendata` discovery. |
| `--file-source-name` | `""` | Name of the file-list task run to consume. If omitted, it defaults to `--name`. |
| `--files-per-job` | `50` | Maximum files per job for file-count grouping; also the group limit for Rucio queries. |
| `--partition` | `auto` | Learned event budgets for matching datasets, otherwise file grouping. Explicit `file_group`, `file`, `entry_range`, and `events` remain available. |
| `--entries-per-job` | `100000` | Event budget/fallback for `events` and `entry_range`; ignored by file-count modes. |
| `--partition-profile` | `""` | Automatic matching-history lookup; a JSON/YAML path pins fixed budgets or rates, and `none` disables lookup. |
| `--input-metadata-cache` | `""` | Optional entry-cache snapshot copied into the new run; missing counts are queried once with bounded concurrency. |
| `--entry-range-mode` | `filter` | Logical `Range`, or `source` for direct seeking on ROOT 6.40.x or 6.42.00-rc1 with one RDF thread. |
| `--sizing-pilots` | `false` | Run one-file Condor calibration jobs for unprofiled datasets before bulk preparation. |
| `--sizing-target-seconds` | `3600` | Estimated work per job from production measurements; independent of the runtime request. |
| `--sizing-pilot-target-seconds` | `1800` | Estimated work per job from fresh or cached pilot measurements. |
| `--max-runtime` | `7200` | HTCondor runtime request in seconds for both sizing sources and pilot jobs. |
| `--sizing-pilot-parallel` | `4` | Maximum pilot jobs per batch, per LAW run. |
| `--sizing-pilot-prefix-entries` | `10000` | Prefix paired with a full-file measurement to fit fixed setup and per-event costs. |
| `--sizing-pilot-safety-factor` | `1.5` | Multiplier for provisional pilot rate/setup estimates; must be at least one. |
| `--prepare-workers` | `4` | Maximum number of threads used to write independent per-job configs and redirector maps. Set to `1` for serial preparation. |

Explicit partition modes also apply to payloads with precomputed Rucio groups.
`file_group` respects the requested file cap within each group; `events` packs
within those groups to retain discovery's byte-size boundaries. `file` and
`entry_range` operate on the flat file inventory. Duplicate or inconsistent
group inventories are rejected. These policies affect newly prepared jobs.

See [event budgets and learned runtime profiles](JOB_SIZING.md) for calibration,
cache snapshots, deterministic coverage and range-aware retries.
After all outputs are verified, the monitor automatically updates the workload
and submission-origin sizing cache. Future preparations save their own selected
profile/cache snapshots; shared history cannot change an existing run's plan.

#### `--output-directory` *(str, optional)*

SkimMixin parameter inherited by `PrepareSkimJobs` and `SkimTask`. The
delegated HTCondor submission chain uses it as the final output destination,
overriding `saveDirectory` in the generated submit configs; it may be a local
EOS path or an explicit `root://` URL. Relative paths and ordinary local
filesystem paths are rejected because workers stage outputs through XRootD.
It does not apply to `HistFillTask`.

#### `--make-test-job` *(bool, default: `True`)*

When ``True`` (the default), `SkimTask` declares `RunSkimTestJob` as a
workflow prerequisite. `RunSkimTestJob` runs the analysis executable on one
input file for each available data and MC sample type. It fails before any
branch is dispatched if either preflight crashes.

Pass ``--no-make-test-job`` to disable the pre-flight test and submit
immediately.

#### File-list source chaining

The file-list source controls where input files are discovered. Valid values:

| Value | Source | Required prerequisite |
|-------|--------|-----------------------|
| `""` (default) | Dataset manifest `files` / `das` fields | None |
| `xrdfs` | `GetXRDFSFileList` output (auto-chained) | None; `--file-source-name` defaults to `--name` |
| `rucio` | `GetRucioFileList` output (auto-chained) | None; `--file-source-name` defaults to `--name` |
| `opendata` | `GetOpenDataFileList` output (auto-chained) | None; `--file-source-name` defaults to `--name` |

When any non-empty `--file-source` is set, `PrepareSkimJobs.requires()`
automatically declares the corresponding file-list task as a dependency.
Rucio and OpenData discovery use the `sampleConfig` payload in
`--submit-config`. The full chain (for example,
`GetRucioFileList → PrepareSkimJobs → RunSkimTestJob → SkimTask`) runs with a
single `law run SkimTask` command. Set `--file-source-name` only when the
file-list task was run under a name different from `--name`.

### Branch Map

In standard manifest mode, one branch is created per dataset entry in manifest
order. In file-source mode, `PrepareSkimJobs` first partitions each dataset's
discovered files; `SkimTask` then creates one branch per planned partition. A
dataset can therefore have multiple branches. The `--partition`,
`--files-per-job`, and `--entries-per-job` parameters control that partitioning.

For multi-dimensional branching (regions, systematics) use
[BranchMapPolicy](#6-branchmappolicy).

### Output Structure

```
skimRun_<name>/
├── test_job/
│   ├── submit_config_data.txt  ← minimal data config, when data is present
│   ├── submit_config_mc.txt    ← minimal MC config, when MC is present
│   ├── test_jobs.json          ← selected sample types and input files
│   ├── test_output_data.root   ← data test output, when data is present
│   ├── test_output_mc.root     ← MC test output, when MC is present
│   └── test_passed.txt         ← RunSkimTestJob success marker
├── jobs/
│   └── <dataset_name>/
│       └── submit_config.yaml  ← per-dataset config written by the task
├── outputs/
│   └── <dataset_name>/
│       ├── skim.root           ← skimmed event tree
│       ├── meta.root           ← counter / meta histograms
│       └── .cache.yaml         ← provenance sidecar (written by task)
└── job_outputs/
    ├── <dataset_name>.done     ← completion marker (LAW output target)
    └── <dataset_name>.perf.json ← performance metrics
```

This tree shows standard manifest mode. In file-source mode, jobs and outputs
are partitioned beneath each dataset:

```text
skimRun_<name>/
├── jobs/<dataset_name>/job_<i>/submit_config.yaml
├── outputs/<dataset_name>/job_<i>/{skim.root,meta.root}
└── job_outputs/
    ├── <dataset_name>_b<branch>.done
    └── <dataset_name>_b<branch>.perf.json
```

File-source mode therefore has no canonical
`outputs/<dataset_name>/skim.root` file for a whole dataset.

### Caching and `complete()`

In standard manifest mode, `SkimTask` overrides `complete()` to perform a
provenance-based cache validity check:

1. If `<dataset_name>.done` does not exist → **not complete**.
2. Reads `.cache.yaml` sidecar co-located with `skim.root`.
3. Compares stored provenance (framework git hash, config mtime, manifest
   hash) against current values.
4. If the cache is `COMPATIBLE` → **complete**.
5. If the cache is stale or absent, the `.done` marker is **deleted** and the
   task is rescheduled, guaranteeing that stale artifacts are regenerated.

In file-source mode, completion is tracked per partition by its branch marker;
the single-file cache check does not apply. At the workflow level the standard
LAW behaviour is preserved.

### Example Commands

```bash
# Standard mode with pre-flight test (default)
law run SkimTask \
    --submit-config analyses/myAnalysis/cfg/skim_config.yaml \
    --exe build/analyses/myAnalysis/myanalysis \
    --name mySkimRun \
    --dataset-manifest analyses/myAnalysis/cfg/datasets.yaml

# Skip the pre-flight test
law run SkimTask \
    --submit-config analyses/myAnalysis/cfg/skim_config.yaml \
    --exe build/analyses/myAnalysis/myanalysis \
    --name mySkimRun \
    --dataset-manifest analyses/myAnalysis/cfg/datasets.yaml \
    --no-make-test-job

# Automatic chain: GetRucioFileList → PrepareSkimJobs → RunSkimTestJob → SkimTask
law run SkimTask \
    --submit-config analyses/myAnalysis/cfg/skim_config.yaml \
    --exe build/analyses/myAnalysis/myanalysis \
    --name mySkimRun \
    --dataset-manifest analyses/myAnalysis/cfg/datasets.yaml \
    --file-source rucio

# Override the file-list task name when it differs from --name
law run SkimTask \
    --submit-config analyses/myAnalysis/cfg/skim_config.yaml \
    --exe build/analyses/myAnalysis/myanalysis \
    --name mySkimRun \
    --dataset-manifest analyses/myAnalysis/cfg/datasets.yaml \
    --file-source opendata --file-source-name priorDiscoveryRun

# Same task, different executor: delegate to concrete per-dataset HTCondor submission
law run SkimTask \
        --submit-config analyses/myAnalysis/cfg/skim_config.yaml \
        --exe build/analyses/myAnalysis/myanalysis \
        --name mySkimRun \
        --dataset-manifest analyses/myAnalysis/cfg/datasets.yaml \
    --file-source rucio \
        --workflow htcondor
```

### Workflow Ergonomics

`SkimTask` is the user-facing entrypoint for all skim execution modes:

- `--workflow local`: run branch jobs locally.
- `--workflow dask`: dispatch prepared branch jobs to Dask workers.
- `--workflow htcondor`: do **not** use LAW remote workers. Instead, delegate to the concrete skim submission chain:
    `PrepareSkimJobs -> BuildSkimSubmission -> SubmitSkimJobs -> MonitorSkimJobs`.

In delegated `htcondor` mode, concrete submissions are created per dataset under
`skimRun_<name>/condor_submissions/<dataset>/`.

Log locations in delegated `htcondor` mode:

- `condor_logs/log_<Cluster>.log`: always present on the submit side, including transfer holds.
- `condor_logs/log_<Cluster>_<Process>.stdout`
- `condor_logs/log_<Cluster>_<Process>.stderr`

When a job is held before payload execution, only the `.log` file may exist because the job never reached the execution wrapper.

If scheduler history has expired, the monitor can recover a successful exit
from the generated Condor event log for the exact cluster/process. The latest
matching record must be a complete normal termination; live queue entries and
available history take priority. Split retries use their persisted job directory
rather than the reassigned logical index. This is terminal evidence only:
configured output existence/integrity and provenance checks still run before a
job becomes `done`. The monitor records the fallback source in
`completion_evidence`. Shared logs are cached by file identity, modification
time and size so recovery does not repeatedly parse a cluster log for each job.

At the configured HTCondor output destination, staged outputs are flattened
into each dataset directory rather than nested under a job directory. Each
submitted job or partition produces its own output pair:

- `.../<dataset>/output_<job>.root`
- `.../<dataset>/meta_<job>.root`

For XRootD destinations, this keeps all outputs for one dataset under a single
directory, matching monitor verification via directory-level `xrdfs ls` calls.

The monitor now uses directory-level `xrdfs ls -l` batches with at most four
directories queried concurrently. Successful ROOT integrity checks are saved
in `skimRun_<name>/output_validation.json`, independently of job state.
Polling and `complete()` reuse those receipts when fresh storage metadata and
the validation contract match. Missing or changed outputs and changed job
attempts/configurations trigger validation again; no receipt is inferred from
an old `done` status or from `output_validation=exists`. Existing runs therefore
need one full validation to establish receipts. Normal polling, restarts and
completion checks then avoid repeated ROOT reads for unchanged files.

The contract binds the dataset/type, expected tree and output roles, file paths,
staged configuration hash, dataset-manifest hash, execution identity and job
attempt. Remote signatures contain file size, listed mtime and permissions;
local signatures include device/inode and nanosecond mtime/ctime. These are not
content checksums: an external rewrite preserving both remote size and listed
mtime cannot be detected by this metadata cache. Remove `output_validation.json`
to force full validation when such a rewrite is suspected. Unsupported listing
formats and stat fallbacks remain uncacheable and use full integrity checks.

Receipts checkpoint every 25 results or ten seconds, and when Python unwinds
an interrupted pass. Writes use a locked atomic merge; cache failures warn
without invalidating successful physics checks. Validation progress reports
completed checks, full ROOT checks and reused receipts. `complete()` may refresh
these receipts but never modifies job status or learns sizing/site preferences.
Existing running monitors keep their imported code; this optimization takes
effect in a new monitor process and requires no executable rebuild or MC rerun.

---

## 3a. RunSkimTestJob

```python
class RunSkimTestJob(AnalysisMixin, SkimMixin, law.Task)
```

### Purpose

Runs the analysis executable on one input file for each available data and MC
sample type as a pre-flight validation step before ``SkimTask`` dispatches the
full multi-dataset workflow.

In **file-source mode** (``--file-source`` set) ``RunSkimTestJob`` requires
``PrepareSkimJobs``, which creates a ``test_job/`` directory with a minimal
config for each available sample type.

In **standard manifest mode** (``--file-source`` empty) the task builds the
test job directory itself from the first dataset file available for each type.

### Output

``skimRun_<name>/test_job/test_passed.txt`` – written on success.  If the
analysis executable exits non-zero, the task fails with the stderr tail, and
``SkimTask`` will not start.

---

## 4. HistFillTask

```python
class HistFillTask(AnalysisMixin, law.LocalWorkflow)
```

### Purpose

Runs the analysis executable once per dataset to fill analysis histograms.
Optionally chains after a standard manifest-mode `SkimTask` run by wiring its
per-dataset skim output as the input file list.

### Parameters

Inherits all [AnalysisMixin parameters](#2-analysismixin-parameters), plus:

#### `--skim-name` *(str, default: `""`)*

Name of a `SkimTask` run whose outputs should be used as input
for this histogram fill pass. This currently expects standard manifest-mode
skims, which write one `skim.root` per dataset. File-source skims write one
skim per partition under `outputs/<dataset>/job_<i>/` and do not provide the
single `outputs/<dataset>/skim.root` path consumed here.

- **When set**: `HistFillTask` declares `SkimTask --name <skim-name>` as a
  dependency.  Before running each branch the task checks the skim cache
  validity and overrides `fileList` with
  `skimRun_<skim_name>/outputs/<dataset>/skim.root`.
- **When empty**: The `fileList` from the submit config template is used.  The
  dataset must have `files` or `das` defined in the manifest.

### Chain Mode

When `--skim-name` is set for a standard manifest-mode skim,
`HistFillTask` validates the skim cache before consuming it:

| Cache status | Behaviour |
|---|---|
| `COMPATIBLE` | Proceeds normally; logs confirmation |
| `STALE` | Issues a warning but proceeds; suggests re-running SkimTask |
| `MUST_REGENERATE` | Issues a warning and proceeds; provenance unverifiable |

### Output Structure

```
histRun_<name>/
├── jobs/
│   └── <dataset_name>/
│       └── submit_config.yaml
├── outputs/
│   └── <dataset_name>/
│       └── (histogram ROOT files written by the executable)
└── job_outputs/
    ├── <dataset_name>.done
    └── <dataset_name>.perf.json
```

### Example Commands

**Standalone (reads files from manifest or submit config):**

```bash
law run HistFillTask \
    --submit-config analyses/myAnalysis/cfg/hist_config.yaml \
    --exe build/analyses/myAnalysis/myanalysis \
    --name myHistRun \
    --dataset-manifest analyses/myAnalysis/cfg/datasets.yaml
```

**Chained after SkimTask:**

```bash
law run HistFillTask \
    --submit-config analyses/myAnalysis/cfg/hist_config.yaml \
    --exe build/analyses/myAnalysis/myanalysis \
    --name myHistRun \
    --dataset-manifest analyses/myAnalysis/cfg/datasets.yaml \
    --skim-name mySkimRun
```

LAW will automatically run `SkimTask --name mySkimRun` if it has not yet
completed.

---

## 5. StitchingDerivationTask

```python
class StitchingDerivationTask(law.Task)
```

### Purpose

Derives binwise MC stitching scale factors from counter histograms written by
the framework's `CounterService`.  Outputs a
[correctionlib](https://github.com/cms-nanoAOD/correctionlib) `CorrectionSet`
JSON that can be consumed directly by `CorrectionManager`.

### Parameters

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `--stitch-config` | str | Yes | Path to YAML stitching configuration file |
| `--name` | str | Yes | Run name; output goes to `stitchWeights_<name>/` |

### Algorithm

For each MC sample group the task reads the
`counter_intWeightSignSum_<sample_name>` histogram from the merged meta ROOT
file.  For each bin *k* of the histogram the net signed count is:

```
C_n(k) = P_n(k) − N_n(k)
```

where *P_n* and *N_n* are the positive-weight and negative-weight event counts.

The per-sample, per-bin stitching scale factor is then:

```
b_n(k) = C_n(k) / Σ_m C_m(k)
```

where the sum `Σ_m` runs over **all samples *m* in the same group** (not all
possible samples globally).

> **Note**: Bins where `Σ_m C_m(k) = 0` (no events from any sample in the
> group contribute to that stitch bin) are assigned a scale factor of **0**
> for every sample.  Trailing all-zero bins are trimmed to keep the output
> JSON compact.

**ROOT file reader**: `uproot` is the preferred reader (no ROOT installation
required).  PyROOT is used as a fallback in environments such as CMSSW where
`uproot` is unavailable.

### YAML Configuration Format

```yaml
groups:
  wjets_ht:                              # Group name → one Correction in the output
    meta_files:
      wjets_ht_0: /path/to/wjets_ht_0_meta.root   # sample_name: path
      wjets_ht_1: /path/to/wjets_ht_1_meta.root
      wjets_ht_2: /path/to/wjets_ht_2_meta.root
  dy_jets:
    meta_files:
      dy_jets_lo:  /path/to/dy_jets_lo_meta.root
      dy_jets_nlo: /path/to/dy_jets_nlo_meta.root
```

Each key under `meta_files` is the `sampleName` embedded in the histogram
name by `CounterService`.  This must exactly match the `sample` / `type` key
used in the `submit_config.yaml` during the analysis run that produced the meta
ROOT file.

### Output: `stitchWeights_<name>/stitch_weights.json`

A correctionlib `CorrectionSet` (schema version 2) with one `Correction` per
group.  Each correction takes two inputs:

| Input | Type | Description |
|-------|------|-------------|
| `sample_name` | string | Sample identifier (key under `meta_files`) |
| `stitch_id` | int | Integer stitch bin from `counterIntWeightBranch` |

and returns the stitching scale factor `b_n(stitch_id)` as a `real`.

### Using the Output

**Python (correctionlib):**

```python
import correctionlib
cset = correctionlib.CorrectionSet.from_file("stitchWeights_myRun/stitch_weights.json")
sf = cset["wjets_ht"].evaluate("wjets_ht_0", int(stitch_id))
```

**C++ (CorrectionManager):**

In `submit_config.yaml`, point `correctionlibConfig` at the JSON file and
call `CorrectionManager::evaluate("wjets_ht", sample_name, stitch_id)`.

### Example Command

```bash
law run StitchingDerivationTask \
    --stitch-config analyses/myAnalysis/cfg/stitch_config.yaml \
    --name myStitch
```

---

## 6. BranchMapPolicy

Source: `core/python/law/branch_map_policy.py`

The branch map system allows analysis tasks to branch over multiple dimensions
of the analysis parameter space.  By default tasks create one branch per
dataset, but regions and systematic scopes can be added as additional axes.

### `BranchingDimension` Enum

```python
class BranchingDimension(str, enum.Enum):
    DATASET          = "dataset"
    REGION           = "region"
    SYSTEMATIC_SCOPE = "systematic_scope"
```

| Value | Description |
|-------|-------------|
| `DATASET` | One branch per `DatasetEntry` in the dataset manifest.  Always active. |
| `REGION` | One branch per named region declared in `OutputManifest.regions`. |
| `SYSTEMATIC_SCOPE` | One branch per nuisance-group scope from `OutputManifest.nuisance_groups`. |

### `BranchMapEntry` Dataclass

```python
@dataclass(frozen=True)
class BranchMapEntry:
    dataset_name: str
    region: Optional[str] = None
    systematic_scope: Optional[str] = None
```

A `BranchMapEntry` is the `branch_data` object available inside a branch
task's `run()` method.  When a dimension is not active, the corresponding
field is `None`.

### `BranchingPolicy` Dataclass

```python
@dataclass
class BranchingPolicy:
    dimensions: List[BranchingDimension]          # default: [DATASET]
    max_branches: Optional[int] = None            # hard cap; None = no limit
    systematic_output_usage: Optional[str] = None # filter by output_usage string
    systematic_group_names: List[str] = []        # allow-list of group names
```

**`max_branches`**: When set, `generate_branch_map()` raises
`BranchMapGenerationError` if the computed number of branches would exceed this
value.  Always set this when deploying to a cluster with limited job slots.

**`systematic_output_usage`**: Only systematic groups whose `output_usage` list
contains this string are expanded.  Typical values: `"datacard"`,
`"histogram"`, `"plot"`.

**`systematic_group_names`**: When non-empty, only groups whose `name` appears
in this list are expanded.  Useful for targeted re-runs.

### Factory Methods

```python
# One branch per dataset (default behaviour)
policy = BranchingPolicy.dataset_only()

# One branch per dataset × region
policy = BranchingPolicy.dataset_and_regions(max_branches=200)

# One branch per dataset × region × systematic scope
policy = BranchingPolicy.dataset_regions_and_systematics(
    systematic_output_usage="datacard",
    systematic_group_names=["jet_energy", "b_tagging"],
    max_branches=1000,
)
```

### `from_config_str()` Compact Syntax

Policies can be passed as a compact string, e.g. via a Luigi parameter:

```python
policy = BranchingPolicy.from_config_str("dims=dataset:region,max_branches=100")
```

Supported keys:

| Key | Example | Description |
|-----|---------|-------------|
| `dims` | `dims=dataset:region` | Colon-separated dimension names |
| `max_branches` | `max_branches=200` | Integer cap, or `none` |
| `systematic_usage` | `systematic_usage=datacard` | `systematic_output_usage` value |
| `systematic_groups` | `systematic_groups=jet_energy:b_tagging` | Colon-separated allow-list |

Passing an empty string or `"default"` returns `BranchingPolicy.dataset_only()`.

### `generate_branch_map()` Function

```python
def generate_branch_map(
    policy: BranchingPolicy,
    dataset_manifest: DatasetManifest,
    output_manifest: Optional[OutputManifest] = None,
) -> Dict[int, BranchMapEntry]:
```

Returns a reproducible `{int: BranchMapEntry}` mapping.  The branch index
ordering is deterministic: datasets are sorted alphabetically as the outer
loop, then regions, then systematic scopes.

**Usage inside a LAW task:**

```python
def create_branch_map(self):
    policy = BranchingPolicy.from_config_str(self.branching_policy)
    ds_manifest = DatasetManifest.load(self.dataset_manifest)
    out_manifest = (
        OutputManifest.load_yaml(self.output_manifest)
        if self.output_manifest else None
    )
    return generate_branch_map(policy, ds_manifest, out_manifest)
```

### Scaling Guidance

The three dimensions multiply.  Use `max_branches` as a safety cap.

| Datasets (D) | Regions (R) | Groups (S) | Total branches | Recommended policy |
|:---:|:---:|:---:|:---:|---|
| 10 | 1 | 1 | **10** | `DATASET` only |
| 10 | 5 | 1 | **50** | `DATASET + REGION` |
| 10 | 5 | 8 | **400** | split systematics |
| 50 | 10 | 20 | **10 000** | ⚠ not recommended |

---

## 7. Dask Executor

Source: `core/python/law/workflow_executors.py`

### Overview

`DaskWorkflow` is a LAW workflow base class that dispatches branch tasks to a
[Dask distributed](https://distributed.dask.org/) cluster when
`--workflow dask` is passed on the command line.

```python
class RunMyJobs(MyMixin, law.LocalWorkflow, law.HTCondorWorkflow, DaskWorkflow):
    ...
```

Inheriting from `DaskWorkflow` alongside `law.LocalWorkflow` allows the same
task to support three execution back-ends selectable at runtime:

```bash
law run RunMyJobs --workflow local       # run branches in local thread pool
law run RunMyJobs --workflow htcondor   # submit via HTCondor
law run RunMyJobs --workflow dask \
    --dask-scheduler tcp://scheduler:8786   # dispatch to Dask cluster
```

### `DaskWorkflow` Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `--dask-scheduler` | str | `""` | Dask scheduler address, e.g. `tcp://host:8786`.  Empty = start a local cluster (testing only). |
| `--dask-workers` | int | `1` | Workers in the local cluster when `--dask-scheduler` is empty. |

Local worker counts must be positive integers and are forwarded to
`Client(n_workers=...)`; the default starts one local worker. With an external
scheduler, that scheduler owns its worker count; a nondefault `--dask-workers`
request produces an explanatory task message and does not resize the cluster.
This controls local worker count, without changing Dask's thread-per-worker
policy or the analysis process's separate CPU/thread settings.

These parameters are marked `significant=False` and are not forwarded to
branch tasks.

### `get_dask_work()` — Required Override

```python
def get_dask_work(self, branch_num: int, branch_data) -> tuple:
    """Return (callable, args, kwargs) for this branch."""
    raise NotImplementedError
```

The callable must be **picklable** (i.e. a module-level function, not a
lambda or closure).  `_run_analysis_job` from `workflow_executors.py` is the
standard picklable worker function used by `SkimTask` and `HistFillTask`.

**Example implementation:**

```python
from workflow_executors import DaskWorkflow, _run_analysis_job

class MySkimTask(MyMixin, law.LocalWorkflow, DaskWorkflow):

    def get_dask_work(self, branch_num, branch_data):
        exe = os.path.abspath(self.exe)
        job_dir = os.path.join(self._jobs_dir, branch_data.dataset_name)
        return _run_analysis_job, [exe, job_dir, "", ""], {}
```

### `DaskWorkflowProxy`

The proxy class `DaskWorkflowProxy` manages the Dask client lifecycle:

1. Creates or connects to the Dask scheduler.
2. Calls `task.get_dask_work(branch_num, branch_data)` for each incomplete
   branch and submits the returned callable as a Dask future.
3. As futures complete, writes the branch output `.done` file so LAW marks
   the branch complete.
4. Copies `job.perf.json` (written on the Dask worker by `_run_analysis_job`)
   to alongside the `.done` file for consistent performance data location.
5. On failure, invokes `run_with_retries()` to re-submit to Dask with
   per-category retry policies.
6. Emits the `DiagnosticSummary` report at the end of the run.

### `dask_retry_policies` Attribute

Override this class attribute to customise per-category retry policies:

```python
from failure_handler import DEFAULT_RETRY_POLICIES, FailureCategory, RetryPolicy

class MyTask(MyMixin, DaskWorkflow):
    dask_retry_policies = {
        **DEFAULT_RETRY_POLICIES,
        FailureCategory.TRANSIENT_IO: RetryPolicy(max_retries=10, base_delay=5.0),
    }
```

---

## 8. Failure Handling

Source: `core/python/rdfproduction/retry.py`

The failure handler module provides smart retry logic that classifies each
exception into a category and applies a per-category retry policy with
exponential backoff.

### `FailureCategory` Enum

```python
class FailureCategory(enum.Enum):
    TRANSIENT_IO    = "transient_io"
    EXECUTOR        = "executor"
    CONFIGURATION   = "configuration"
    CORRUPTED_INPUT = "corrupted_input"
    ANALYSIS_CRASH  = "analysis_crash"
    UNKNOWN         = "unknown"
```

| Category | Description | Typical causes |
|----------|-------------|----------------|
| `TRANSIENT_IO` | Temporary network or storage errors | XRootD timeout, EOS I/O error, CVMFS failure |
| `EXECUTOR` | Execution infrastructure failures | Dask worker crash, OOM kill, HTCondor hold |
| `CONFIGURATION` | Bad configuration | Missing executable, invalid YAML, permission denied |
| `CORRUPTED_INPUT` | Corrupt or truncated input data | Bad ROOT file, checksum mismatch |
| `ANALYSIS_CRASH` | C++ executable crash | Segfault, assertion failure, `std::exception` |
| `UNKNOWN` | Unclassified failure | Anything not matching above patterns |

### `DEFAULT_RETRY_POLICIES`

| Category | `max_retries` | `base_delay` (s) | `backoff_factor` |
|----------|:---:|:---:|:---:|
| `TRANSIENT_IO` | 5 | 10.0 | 2.0 |
| `EXECUTOR` | 3 | 30.0 | 2.0 |
| `CONFIGURATION` | 1 | 5.0 | 1.0 |
| `CORRUPTED_INPUT` | 1 | 5.0 | 1.0 |
| `ANALYSIS_CRASH` | 1 | 5.0 | 1.0 |
| `UNKNOWN` | 2 | 15.0 | 2.0 |

All policies have `jitter=True` by default (adds up to 25% random noise to
each delay to avoid thundering-herd effects when many branches retry
simultaneously).

### `classify_failure()`

```python
def classify_failure(exc: BaseException, stderr: str = "") -> FailureCategory:
```

Classifies an exception by:

1. Checking the Python exception type (e.g. `FileNotFoundError` → `CONFIGURATION`).
2. Searching the combined string `str(exc) + "\n" + stderr` for known
   error-message patterns (case-insensitive regex matching), tested in priority
   order: `ANALYSIS_CRASH` → `CORRUPTED_INPUT` → `TRANSIENT_IO` → `EXECUTOR`
   → `CONFIGURATION`.
3. Returning `UNKNOWN` if no pattern matched.

### `run_with_retries()`

```python
def run_with_retries(
    fn: Callable,
    args: list,
    kwargs: dict | None = None,
    branch_num: int = -1,
    summary: DiagnosticSummary | None = None,
    policies: dict[FailureCategory, RetryPolicy] | None = None,
) -> Any:
```

Executes `fn(*args, **kwargs)` with smart retry logic.  On each failure the
exception is classified and the policy for its category is consulted.  If
retries are exhausted the final exception is re-raised.

**Basic usage:**

```python
from failure_handler import run_with_retries, DiagnosticSummary, DEFAULT_RETRY_POLICIES

summary = DiagnosticSummary()
result = run_with_retries(
    fn=my_job_callable,
    args=[arg1, arg2],
    branch_num=42,
    summary=summary,
    policies=DEFAULT_RETRY_POLICIES,
)
print(summary.report())
```

### `DiagnosticSummary`

Accumulates `FailureRecord` objects and produces a structured report.

```python
summary = DiagnosticSummary()

# Add failure records manually or via run_with_retries
summary.add(FailureRecord(
    branch_num=3,
    attempt=1,
    category=FailureCategory.TRANSIENT_IO,
    message="XRootD timeout",
))

print(summary.report())
# DiagnosticSummary: 1 failure event(s) across 1 branch(es).
# Failures by category:
#   transient_io         :    1 event(s)
# Individual failure events:
#   [2024-01-15T12:00:00Z] branch=3 attempt=1 category=transient_io
#     XRootD timeout
```

Key methods:

| Method | Return type | Description |
|--------|-------------|-------------|
| `add(record)` | `None` | Append a `FailureRecord` |
| `records` | `list[FailureRecord]` | All recorded failure events |
| `by_category()` | `dict[FailureCategory, list[FailureRecord]]` | Grouped by category |
| `failed_branches()` | `set[int]` | Branch numbers with ≥1 failure |
| `total_failures()` | `int` | Total count of failure events |
| `report()` | `str` | Human-readable multi-line summary |

---

## 9. Performance Recording

Source: `core/python/rdfproduction/performance.py`

### `PerformanceRecorder` Context Manager

```python
class PerformanceRecorder:
    task_name: str
    start_time: Optional[str]   # ISO 8601 UTC
    end_time: Optional[str]     # ISO 8601 UTC
    wall_time_s: Optional[float]
    peak_rss_mb: Optional[float]
    throughput_mbs: Optional[float]
```

Captures execution performance metrics for a named task unit.

**Basic timing:**

```python
from performance_recorder import PerformanceRecorder

with PerformanceRecorder("BuildSubmission") as rec:
    _do_build_work()
rec.save("/path/to/output.perf.json")
```

**Subprocess with memory monitoring:**

```python
with PerformanceRecorder("analysis_job:dataset_name") as rec:
    proc = subprocess.Popen(cmd, shell=True)
    rec.monitor_process(proc.pid)   # starts background RSS polling thread
    proc.communicate()
    rec.set_throughput(input_bytes=estimate_job_input_bytes(job_dir))
rec.save(os.path.join(job_dir, "job.perf.json"))
```

### Methods

#### `monitor_process(pid, poll_interval=0.25)`

Starts a background daemon thread that polls `/proc/<pid>/status` (and direct
children) every `poll_interval` seconds.  **Linux only**; no-op on other
platforms.  Must be called inside the `with` block after the subprocess has
been launched.

#### `set_throughput(input_bytes)`

Computes and stores `throughput_mbs = input_bytes / wall_time_s / 1024²`.
Call before or after context exit (uses elapsed time if called after).

#### `save(path)`

Writes a JSON file to `path` (parent directories created automatically):

```json
{
  "task_name": "SkimTask[ttbar]",
  "start_time": "2024-01-15T12:00:00.123456+00:00",
  "end_time":   "2024-01-15T12:05:23.456789+00:00",
  "wall_time_s": 323.333,
  "peak_rss_mb": 1842.5,
  "throughput_mbs": 12.847
}
```

### Helper Functions

#### `estimate_job_input_bytes(job_dir) → int`

Reads `submit_config.yaml` inside `job_dir` and sums the sizes of all locally
accessible files listed under `fileList`.  Remote XRootD paths are skipped.
Returns `0` if the config is absent or all files are remote.

#### `perf_path_for(output_path) → str`

Derives the performance JSON path from a task output path by replacing the
`.done`, `.json`, or `.txt` suffix with `.perf.json`:

```python
perf_path_for("/jobs/job_3.done")     # → "/jobs/job_3.perf.json"
perf_path_for("/jobs/sample_0.json")  # → "/jobs/sample_0.perf.json"
```

---

## 10. Complete Workflow Example

This example shows a full end-to-end LAW workflow: skim pass → histogram fill
→ stitching weight derivation.

### Directory layout assumed

```
analyses/myAnalysis/
├── cfg/
│   ├── skim_config.yaml        ← submit_config.yaml template for skim pass
│   ├── hist_config.yaml        ← submit_config.yaml template for hist fill
│   ├── datasets.yaml          ← dataset manifest
│   └── stitch_config.yaml     ← stitching derivation config
build/
└── analyses/myAnalysis/
    └── myanalysis             ← compiled executable
```

### Step 1 — Environment setup

```bash
source core/python/law/env.sh
```

### Step 2 — Run skim pass

```bash
law run SkimTask \
    --submit-config analyses/myAnalysis/cfg/skim_config.yaml \
    --exe build/analyses/myAnalysis/myanalysis \
    --name v1 \
    --dataset-manifest analyses/myAnalysis/cfg/datasets.yaml \
    --workers 4
```

Outputs land in `skimRun_v1/`.  Caching ensures that unchanged datasets are
not re-processed on subsequent runs.

### Step 3 — Fill histograms (chained after skim)

```bash
law run HistFillTask \
    --submit-config analyses/myAnalysis/cfg/hist_config.yaml \
    --exe build/analyses/myAnalysis/myanalysis \
    --name v1 \
    --dataset-manifest analyses/myAnalysis/cfg/datasets.yaml \
    --skim-name v1 \
    --workers 4
```

LAW checks that `SkimTask --name v1` is complete before starting.  Each
dataset's skim ROOT file is automatically wired as the input `fileList`.

### Step 4 — Derive MC stitching weights

```bash
law run StitchingDerivationTask \
    --stitch-config analyses/myAnalysis/cfg/stitch_config.yaml \
    --name v1
```

Output: `stitchWeights_v1/stitch_weights.json`

### Step 5 — Dispatch to Dask cluster (optional)

Replace `--workflow local` with `--workflow dask` for any task:

```bash
law run SkimTask \
    --submit-config analyses/myAnalysis/cfg/skim_config.yaml \
    --exe build/analyses/myAnalysis/myanalysis \
    --name v1 \
    --dataset-manifest analyses/myAnalysis/cfg/datasets.yaml \
    --workflow dask \
    --dask-scheduler tcp://dask-scheduler.cluster.local:8786
```

The Dask proxy will submit one future per incomplete branch, apply smart
retry logic on failures, and print a `DiagnosticSummary` if any retries
occurred.

### Inspecting performance metrics

```bash
# Wall time and throughput for each dataset in the skim pass
for f in skimRun_v1/job_outputs/*.perf.json; do
    echo "--- $f ---"
    python -c "import json,sys; d=json.load(open('$f')); \
               print(f'  wall={d[\"wall_time_s\"]}s  rss={d[\"peak_rss_mb\"]}MB  \
throughput={d[\"throughput_mbs\"]}MB/s')"
done
```

For an intentional second partial-merge caller, `partial_merge --wait-for-lock`
waits for the current writer rather than failing immediately. The default core
CLI remains fail-fast. A newly acquired lock records its PID/command; never
remove a lock file to bypass a live writer. After acquiring the lock, completed
dataset merges can be reused only when their snapshot identity, monitor parent,
merge contract, exact input/output file inventory and all digests validate.
ROOT output, metadata sidecar and completion marker remain one artifact.
