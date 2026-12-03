# Production status and recovery

From an installed Core environment, or with the checkout's `core/python` on
`PYTHONPATH`, use the production locator supplied by an analysis:

```sh
python -m rdfproduction production-status production.json
python -m rdfproduction explain production.json --stage 2024/derivation
python -m rdfproduction explain production.json --stage 22EE/counters --partition DYto2L-2Jets_FxFx 6
python -m rdfproduction explain production.json --stage 22EE/counters --scheduler-job 4213.0
python -m rdfproduction explain production.json --stage publication
python -m rdfproduction explain-source production.json --file /store/example.root
python -m rdfproduction critical-path production.json --format json
```

The commands read local records and query Condor history and queue by default.
Use `--offline` for filesystem records alone, or `--classads captured.json`
for a retained Condor JSON array. No commands in this guide run Snakemake,
acquire its locks, or submit, resume, hold or remove jobs. The existing
`rdfproduction status RUN_DIR` remains the single-run record dump.

`Original` counts planned partitions. `Verified` counts current leaf slots
reported done by the monitor. `Accepted` counts leaves in the complete,
digest-checked scientific index. Splits can raise the number of leaves while
preserving the planned input set. Scheduler IDs in the attempt view identify
attempts. A replacement with Condor proc zero can belong to a nonzero logical
slot. `--scheduler-job` resolves original and currently tracked attempts in
the selected stage.

An awaiting-controller hold and an observed replacement are shown separately.
The partition explanation can read a bounded diagnostic excerpt or Condor
event log for that selected lineage. A timeout or basket error reports an
attempt failure, leaving scientific admission to the analysis. Earlier
intermediate retries may be unavailable after the original attempt and
controller slots have been replaced.

## Authority table

| Information | Authoritative source | Role of this command | Cached |
|---|---|---|---|
| Workflow dependencies and rule execution | Snakemake DAG/configuration and file persistence | Locator references stage edges and outputs. Query relevant Snakemake metadata and incomplete markers by output path | No |
| Scheduler attempt and timing | Condor queue, history and selected user log | Join current and historical ClassAds to recorded identities | No |
| Logical partition and split lineage | Prepared/submitted records, controller journal and monitor, verified index | Distinguish originals and leaves. Use output lineage and verify index integrity | No |
| Scientific acceptance | Verified output index, authenticated merge receipt | Validate local record identity and merge input linkage. Storage rechecks remain available through the existing verify command | No |
| Source admission | Analysis admission receipt and frozen manifest | Display published state and separately join retained catalogue and probe receipts. No CMS services are queried | No |
| Validation | Analysis validation receipt or workflow output | Show the configured gate. Plain workflow outputs carry no additional authentication claim | No |
| Publication | Analysis watcher gates and release index | Walk upstream gate references and display the designated current release index | No |
| Runtime | Stage's actual process environment | Probe the selected interpreter and requirements. A locator can reference a retained runtime report | No |

## Author a locator

A locator is an analysis-owned set of references. Build it from the same
workflow config and rule targets you use for production. It contains no
counters, mutable statuses or lifecycle decisions.

```json
{
  "schema": "rdf-production-locator-v1",
  "production_id": "campaign",
  "stages": {
    "counters": {
      "kind": "batch",
      "rule": "batch",
      "run_dir": "state/skimRun_counters",
      "record": "results/output_index.json",
      "snakemake_state": "workflow/.snakemake"
    },
    "merge": {
      "kind": "merge",
      "rule": "merge",
      "requires": ["counters"],
      "index_stage": "counters",
      "record": "results/merge_receipt.json"
    },
    "validation": {
      "kind": "validation",
      "requires": ["merge"],
      "record": "results/validation.json"
    },
    "publication": {
      "kind": "publication",
      "requires": ["validation"],
      "record": "releases/candidate/release-index.json"
    }
  },
  "current_release": "releases/current/release-index.json"
}
```

Paths are relative to the locator or absolute operational references. Use
`kind: rule` and `outputs` to expose rule artifacts without JSON receipts.
Set `outputs_are_gate` only when the production uses those files as its
dependency gate. Use `snakemake_targets` if the literal output tokens used by
Snakemake differ from both absolute paths and working-directory-relative paths. Optionally declare `source_manifest` for a batch or
`runtime_record` for a stage. To join the current frozen-sample admission
format, use a top-level `source` object with `admission`, `availability`
and optional `catalogue` receipt references. Set `digest_fields` to the
scientific fields signed by the admission receipt when its digest uses
canonical JSON and SHA-256. CMS querying, probing and policy continue to
belong to their existing producers.

JSON output uses `rdf-production-observation-v1`. Individual files can
advance during a query. The result identifies records read and parsing
failures. An absent scheduler observation leaves a partition unobserved.
The dependency view reports the locator's rule edges and the inputs recorded
by Snakemake. A present incomplete marker identifies an unfinished or
interrupted output, with process liveness still unknown. Local slots and
reasons for an unlaunched ready rule are unknown with current records.

## Timing and runtime checks

Queue and worker durations use Condor ClassAds. Handoff is the interval
between the last required stage acceptance and downstream submission.
It can include controller work, local scheduling, or other unrecorded
delays. The critical-path view reports timing and waits per stage. It does
not compute a predictive longest path through the DAG. Historical acceptance uses a labeled filesystem mtime. Snakemake
file-based records include their own start proxy and output-mtime end
proxy. Fresh Core commands record the batch index acceptance time in the
existing controller pointer. A future merge command may additionally set
`--performance-receipt NEW_PATH` and reference that path as `performance`
in the merge locator for explicit invocation start/end. When no direct
event is available the CLI preserves uncertainty.

Run the same preflight in each stage's actual interpreter and environment.
Use its exit status to stop before expensive work when a stage has a known
requirement:

```sh
python -m rdfproduction runtime-status merge --require-root 6.40.04 --module correctionlib
python -m rdfproduction runtime-status fit --module rabbit
```

The probe reports interpreter, module origins, versions and compiler
resolution. `--revision COMPONENT COMMIT` records declared provenance.
`--combine` requests a Combine version probe. Requesting PyROOT imports it
and checks the actual loaded version. Requesting a module imports it without
constructing a model. The probe does not attempt to infer the runtime of an
already completed attempt from the current shell or attest worker binary ABI.

## Explicit lifecycle evidence for new runs

Controller setup records preparation, completed submission acknowledgement,
and stage acceptance in `controller_lifecycle.json`. The authoritative
acceptance remains the verified output index. Its controller pointer records
when the index was accepted. New integrity-cache entries also retain the
time of their first successful product verification. Condor owns individual
attempt submission, start, exit and hold evidence.

Local stage launchers may use the same runtime contract as `runtime-status`.
Invoke the launcher in the environment that will execute the child, including
the same Python executable for Python stages:

```sh
python -m rdfproduction stage-run merge --record merge.lifecycle.json \
  --require-root 6.40.04 --module correctionlib -- python -m rdfproduction merge ...
```

The operational record contains the invocation ID, launcher and command
observations, and runtime report. The command runs only after successful
preflight. A zero exit is execution evidence. Scientific acceptance requires
the framework's existing verified product, receipt, or declared rule output.
Make these operational records siblings of accepted products, outside sealed
bundles. Reference them with `lifecycle_record` and, when needed, the exact
launcher label in `lifecycle_stage`. Supply `--runnable-at` only if the
dispatcher directly measured readiness. The wrapper does not infer when
Snakemake first became able to launch the stage.

The status and timing JSON include readiness derived from dependency gates
and current scheduler activity separately. The `launch_limits_record` locator
field can refer to the workflow's actual configured limits. A launch with no
exit evidence can represent a running or interrupted invocation. Current
local Snakemake slot occupancy is unknown when no authority reports it.

```sh
python -m rdfproduction partition-stats production.json --stage 2024/derivation \
  --sample Muon --target-seconds 3600 --worker-logs --format json
```

This joins original and currently tracked scheduler IDs to logical slots.
Successful scheduler timing can precede scientific acceptance. Log metrics
are opt-in and bind to the exact attempt. Input-entry totals require matching
complete tree/file coverage. Foreground read time and winning transferred
bytes measure the adaptor, and do not imply catalogue file sizes.
