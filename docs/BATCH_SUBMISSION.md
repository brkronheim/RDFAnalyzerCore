# HTCondor Batch Submission Guide

RDFAnalyzerCore stages, submits, monitors, and validates HTCondor production.
Use the [Snakemake workflows](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/examples/snakemake/README.md) to start campaigns or consume completed products.

Generated workers also carry an immutable, origin-scoped XRootD ranking
snapshot, preferring the learned user cache over the experiment provider seed.
After verified Condor production, rankings update automatically for future
submissions. The default cache is `~/.cache/rdfanalyzer/xrd_site_rankings.tsv`
(under `XDG_CACHE_HOME` when set). Set
`RDF_XRD_SITE_RANKING_FILE=/path/to/rankings.tsv` before generating scripts to
ship a refined snapshot, or `none` to disable it. The
[ranking tool and format](xrd-adaptor.md#historical-site-preferences-and-open-attempt-logging)
describe log aggregation and per-worker network scope. Rebuild the adaptor and
regenerate scripts to deploy these changes; existing production is untouched.

## Standalone production stages

Use a [Snakemake campaign](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/examples/snakemake/README.md#configure-a-campaign)
to select eras from a sealed collection and share their runtime and submission
settings. It generates one spec per era and assigns each a distinct run name
and remote output directory. For a standalone run, write the YAML spec
directly. Paths in an explicit spec resolve relative to that spec.
Use `requirements-snakemake.txt` for a controller environment with the
shared batch services and Snakemake. The `rdfproduction` CLI also runs directly.
Set `backend: local` to run every prepared partition on the current host
with the same verified output index. Local runs write under
`skimRun_<name>/outputs/` and do not take a Condor output destination or
Condor sizing pilots. See the [Snakemake local-production guide](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/examples/snakemake/README.md#local-production).
Set `backend: dask` to use the Dask executor on a local cluster or an
existing scheduler with a shared filesystem. See the
[Dask production guide](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/examples/snakemake/README.md#dask-production).

```yaml
version: 1
name: vjets_pilot_2022_preEE
exe: runtime/vjet_njetpt
submit_config: 2022_preEE/bundle/analysis.yaml
dataset_manifest: 2022_preEE/bundle/datasets.yaml
options:
  files_per_job: 4
  x509: credentials/x509
  output_directory: root://eosuser.cern.ch//eos/user/u/user/vjets_pilot_2022_preEE
```

From the checkout, use the configured Python/ROOT and Condor environment.
`inspect` verifies the sealed bundle and describes the runtime offline.
`preflight` builds and validates the runtime. It accepts multiple specs
and builds a shared CMake target once. `prepare` can run discovery and
stage workers, including the HTCondor submit descriptions, without queueing jobs. `submit` returns when the scheduler has accepted the jobs.
`execute` submits or resumes the run, then publishes an output index after
full integrity and partition checks. Use `smoke` to run a local job against
one input per available data and MC sample type before submitting. It requires
the default `make_test_job: true` and a spec without Condor sizing pilots.

```bash
export PYTHONPATH="$PWD/core/python${PYTHONPATH:+:$PYTHONPATH}"
python -m rdfproduction inspect campaign/2022_preEE.yaml --format json
python -m rdfproduction preflight campaign/2022_preEE.yaml
python -m rdfproduction prepare campaign/2022_preEE.yaml
python -m rdfproduction smoke campaign/2022_preEE.yaml
python -m rdfproduction submit campaign/2022_preEE.yaml
python -m rdfproduction execute campaign/2022_preEE.yaml --output-index results/2022_preEE/index.json
python -m rdfproduction status skimRun_vjets_pilot_2022_preEE
python -m rdfproduction verify --output-index results/2022_preEE/index.json
```

`status` reports the recorded runtime, stage artifacts and their timestamps.
`verify` checks local evidence, including an optional `--merge-receipt`.
Add `--storage` to compare the recorded file signatures with XRootD.
Keep the spec, bundle and validated runtime at their recorded paths and
repeat `execute` from the same submit environment to resume.
The pilot uses the default local Condor scheduler, a fresh controller-owned
run directory, and the integrity policy with file signatures available at the
stage-out endpoint. The `x509` setting is a path to the credential. Current
preflight and staging policy still applies. Set `options.root_setup` to the
worker setup script for the executable's ROOT release. For the v1.1.0
qualified environment, copy the checkout's `env.sh` and add
`export RDF_CVMFS_ROOT_RELEASE=6.40.04` before its runtime setup. Give the
controller a copy of the script itself, with the extension hook markers
intact. The controller snapshots the discovered extension hooks on the
submit host. A hand-written Condor wrapper that sources an unrendered copy
of `env.sh` will also need its repository discovery helper and Python module. For an executable built with
ROOT 6.42.00-rc1, set `RDF_CVMFS_ROOT_RELEASE=6.42.00-rc1` inside that script
so the setting also reaches workers. This release reports `6.41.99` through
`root-config --version`.

### C++ runtime

For a C++ campaign, point `exe` at the output of a named CMake target and
include a `build` object in the spec. CMake paths are relative to the spec
and the configure options are passed as separate arguments.

```json
{
  "source_directory": "/path/to/RDFAnalyzerCore",
  "build_directory": "runtime/build",
  "target": "vjet_njetpt",
  "parallel": 4,
  "configure_args": [
    "-DCMAKE_BUILD_TYPE=Release",
    "-DRDF_ANALYSES=vjet-njetpt",
    "-DRDF_REQUIRED_EXTENSIONS=cms"
  ]
}
```

Preflight checks that CMake reports the requested executable for this target,
checks the executable and its dynamic linkage, and records a digest for
staging. When the target links to ROOT and `ROOTSYS` is set, it also checks
that linkage against the selected installation. Set `ctest_regex` to require
matching CTest tests to pass and use `test_targets` to build any separate test
executables first. Use `inputs` to declare additional build inputs, such as
headers or toolchain files outside the CMake target inventory. Give a changed
runtime a new run name. An `exe` alone uses an existing prebuilt executable.

### Python runtime

A Python spec uses `python` with an `entrypoint` and optional `modules`
mapping from paths inside the archive to local source paths. The worker
receives the staged job config as the first argument. Code that uses the
framework binding can construct `rdfanalyzer.Analyzer(sys.argv[1])`.
Preflight checks the sources and stages a deterministic executable Python
archive. Set `options.python_env` to a worker environment archive to ship
additional dependencies. Use `options.root_setup` when the Python code imports
PyROOT or uses a native binding that depends on ROOT. Create a worker archive
with `bash core/python/setup_python_env.sh`.

### CMS discovery, splitting, and monitoring

`file_source: "rucio"` uses the CMS extension's discovery provider. It accepts
the manifest's explicit file inventory or queries the Rucio catalogue for
datasets with a DAS path. With a file source, `partition: "auto"` uses matching
learned sizing when available and falls back to file grouping for unmeasured
datasets. To calibrate before production, set `sizing_pilots: true` and run
`execute`. It accepts `sizing_pilot_parallel`, `sizing_pilot_prefix_entries`,
`sizing_pilot_target_seconds`, and `sizing_pilot_safety_factor`. Pilots require
a file source, `threads=1`, and partition mode `auto`, `events`, or
`entry_range`. The `prepare` command stays submission-free by rejecting specs
that request Condor sizing pilots. See [job sizing](JOB_SIZING.md) for the
planning and calibration policies.

Omit `file_source` to discover DAS paths and XRootD directories from a
single manifest. Each dataset chooses its source through the fields in
its entry, and can supply explicit files. A manifest with only explicit
files uses direct preparation. See the
[mixed manifest example](DATASET_MANIFEST.md#mix-discovery-sources-in-one-production).

With the XRootD adaptor enabled, workers check read quality and report site
measurements. After verified completion, look for
`xrd_site_rankings_update.json` and `job_sizing_update.json` in the run
directory. The [XRootD ranking settings](xrd-adaptor.md#historical-site-preferences-and-open-attempt-logging)
also apply to Snakemake runs.

Initial dataset-level submission writes `submission_journal.json` beside
`submitted.json`. A pending journal entry means Condor acceptance is
uncertain. Resume adopts the exact cluster only when matching owner and
submission IDs cover the expected processes across queue and history.
Unresolved entries require investigation on the original scheduler. Adaptive
split retries currently use the existing monitor handoff.

Consume the output index with `python -m rdfproduction merge`. Use
`--output-index`, `--destination`, and `--receipt` to specify the verified
input, merge directory, and downstream receipt. The existing `partial_merge`
command also supports previews of a running campaign. Use the output-index
path for production merges requiring full coverage.

### Refresh XRootD fixes for an existing skim production

Stop the active controller before refreshing prepared retry inputs.
Rebuilding the adaptor or restarting the monitor alone does not replace the
scripts and runtime library already staged in the run directory. Preview and
then apply a focused refresh from the repository root:

```bash
python3 core/python/refresh_xrootd_runtime.py \
  --library build/core/xrd/libRDFXrdAdaptor.so skimRun_myRun
python3 core/python/refresh_xrootd_runtime.py --apply \
  --library build/core/xrd/libRDFXrdAdaptor.so skimRun_myRun
```

The refresh replaces legacy embedded worker probes with global URL routing
and updates the adaptor library
in `shared_inputs/` and `shared_inputs.tar.gz`. It verifies that every other
regular archive member has identical contents, including the analysis binary
and physics configuration. Original scripts, library, archive, and a rollback
manifest are saved under `runtime_patches/xrootd_<timestamp>/`. Files are
replaced atomically after validation. Resume the same monitor tasks with the
same run names and parameters; their existing state and completed outputs are
preserved. Jobs that already received their inputs keep those copies; future
resubmissions transfer the refreshed files. The refresh itself does not submit,
cancel, or restart any jobs. Executable changes, including lazy initial chain
validation, require a freshly staged executable; this refresh preserves the
saved analysis binary.
