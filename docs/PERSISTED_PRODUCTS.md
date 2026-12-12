# Prepared sources and persisted products

An analysis can persist an intermediate event product and perform later
edits against its verified rows. The analysis defines the row schema,
selection, valid edits, and capture budget. Core provides the machinery that
joins source identity, accepted controller coverage, upstream dependencies,
and product admission.

## Source and shard identity

Prepare each input on a trusted local filesystem. The prepared store binds
the checksum, ROOT tree, entry count and exact coverage to the independently
accepted controller plan. The importer hashes a source while staging it.
Capture holds verified file descriptors and rechecks their identity and
metadata without rereading whole sources. Reimport after replacing the
prepared bytes, moving the store, or rebooting the host.

Group accepted ranges into reproducible shards. Keep existing valid shard
membership when adding sources. Changing a source changes the shard that
uses it. A change in a shared dependency stops reuse of every dependent
product. Publish scientific coverage only after verifying each selected
artifact and its dependency and membership pins. Keep metadata such as
useful event-loop CPU and worker wall time for calibration.

Use a new immutable generation for recapture. Keep the accepted products
and selection receipts from earlier generations available for restoration.
Replay validates the pinned index and products before consuming rows.
Reduction follows the scientific shard and entry order on both direct and
batched paths.

See [prepared input services](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/core/python/rdfproduction/prepared_input.py),
[partition coverage](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/core/python/rdfproduction/interval_plan.py), and
[atomic artifact publication](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/core/python/run_bundle.py).

## Install or run the Boundary D stages

The Core branch supplies the whole-source and replay batch stages used by
the V+jets njet/pt workflow. Install the Python and Snakemake stages without
building the native analysis in the controller checkout.

~~~bash
cmake -S core/python/controller -B controller-build
cmake --install controller-build --component SnakemakeController --prefix "$RDF_CONTROLLER"
~~~

Provide the Python dependencies from
[requirements-snakemake.txt](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/requirements-snakemake.txt) and the native
analysis worker, ROOT runtime, resources and replay executable separately.
Set the V+jets workflow's Core location to the install prefix. A source
checkout is also supported. Python callers can find the stages with
[boundary_d_workflow](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/core/python/rdfproduction/__init__.py).
For direct module commands, add the install's *python/* directory to the
selected runtime's Python path.

The release reads the whole-source v1 index and product, plus the current
prepared-source v2 range product used for oversized sources. An earlier
dataset can be reused when it matches those schemas and its independent
pins verify. The original copy-per-range v1 and shared-graph v3 products
require recapture for this release. Their sealed archives can be restored
with their own runtime. The installed stages are WholeSources and
ReplayBatches. The [historical studies](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/examples/persisted-boundaries/README.md#historical-studies)
record the code pin used to reproduce the removed experimental tools.

## Preflight an execute environment

Use an execute-visible deployment for the controller, interpreter,
worker executable, task and prepared sources. Declare the filesystem roots
available to the worker, including system or site runtime roots used by the
selected executable. Run preflight in the actual execute environment
before native capture. A private-scratch namespace simulation is an
additional way to catch deployment errors before queuing jobs.

A same-host Linux executor can use the independently pinned ext4 or XFS
mount evidence to open prepared stores in a different mount namespace.
Generate the evidence from the prepared source stores on the submit host.

~~~bash
python -m rdfproduction.prepared_input mount-origins "$MOUNT_ORIGINS" "$PREPARED_STORE"
~~~

Save the printed digest as the independent *MOUNT_ORIGINS_ID* and provide
the evidence and digest to the worker alongside the pinned task. List
additional stores as separate arguments when needed.

For example, with the release install and the task under /data, the system
runtime under /usr, and the selected site runtime under /cvmfs, run the
following command from the execute environment.

~~~bash
python -m rdfproduction.joint_rows_whole preflight "$TASK" "$TASK_ID" "$DESTINATION" \
  --shared-root /data --shared-root /usr --shared-root /cvmfs \
  --mount-origins "$MOUNT_ORIGINS" --mount-origins-id "$MOUNT_ORIGINS_ID"
~~~

Preflight verifies task scope, source leases, the native executable and
its linked libraries, staged resources, and a create/write/rename probe at
the output location. It refuses a task or required runtime file resolved
through submit-side /tmp or /var/tmp. Successful probe receipts report zero
full-source hashes and the checked upstream identity. Use the following
worker command in the site-approved scheduler launcher.

~~~bash
python -m rdfproduction.joint_rows_whole capture-shared "$TASK" "$TASK_ID" "$DESTINATION" \
  --shared-root /data --shared-root /usr --shared-root /cvmfs \
  --mount-origins "$MOUNT_ORIGINS" --mount-origins-id "$MOUNT_ORIGINS_ID"
~~~

The worker command requires explicit shared roots and runs preflight inside
the execute environment before capture. It includes the successful preflight
receipt in its completion record. The local Snakemake rule continues to use
the local *capture* command. Supply site-specific job submission separately.
Use the site's normal job controls to monitor the attempt and identify
scheduler holds or worker exit errors. Admit the scientific product after
capture verification.

The measured same-host scheduler deployment is the bounded Rubin
configuration. The existing whole-source Snakemake rule uses the local
executor. A deployment on other hosts must supply and verify its own
prepared stores and runtime, and qualify that configuration separately.
