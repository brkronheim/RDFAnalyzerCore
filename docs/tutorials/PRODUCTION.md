# Run the analysis on multiple files

Start with the working [signal project](SIGNAL_PLOTS.md) and its two generated
inputs. This optional checkpoint runs the same event definitions, weights,
variations and signal/control region histograms through Snakemake on one host.
You can continue to [your first fit](FIRST_FIT.md) using the direct outputs
while learning production separately.

## Prepare a local campaign

From the signal project, activate the analysis environment and install the
controller dependencies. Use a fresh work directory for each campaign setup.
The commands below expect `inputs/signal.root` and `inputs/background.root`
from `python make_input.py`.

```bash
python -m pip install -r "$RDF_CORE/requirements-snakemake.txt"
export PYTHONPATH="$RDF_CORE/core/python${PYTHONPATH:+:$PYTHONPATH}"
cp "$RDF_CORE/examples/signal-analysis/production.py" .
python production.py --prepare

snakemake -s "$RDF_CORE/examples/snakemake/Snakefile" \
  --configfile campaign.yaml --cores 2 --dry-run
snakemake -s "$RDF_CORE/examples/snakemake/Snakefile" \
  --configfile campaign.yaml --cores 2
```

`production.py --prepare` splits each input into two non-overlapping files
in `parts/`, writes `datasets.yaml` and the worker settings, and seals a
snapshot in `bundle/`. Both tutorial workers use strict systematic graph
construction. The manifest gives each sample's cross section and
generated sum of weights. Each job uses the total for its **sample**.
One job per file writes the same histograms produced by `analysis.py`
and the generator-weight counters used to verify MC outputs. The
Snakemake rules stage, execute and verify four local jobs, then merge the
two outputs per sample. Inspect `results/tutorial/logs/` and
`results/tutorial/output_index.json`.

```bash
python -m rdfproduction verify \
  --output-index results/tutorial/output_index.json \
  --merge-receipt results/tutorial/merged/merge_receipt.json --storage
rootls -l results/tutorial/merged/signal_partial.root:python_histograms
```

The merged per-sample inputs are
`results/tutorial/merged/signal_partial.root` and `background_partial.root`.
Use them for plotting or set those paths in `model.yaml` to prepare templates
from the merged campaign. Preserve the sample normalization. The local direct
and merged histogram bins and variances agree for this fixture.

To resume an interrupted run, rerun with the same inputs and
`--rerun-incomplete`. Inspect the failing rule and worker log before
retrying. When changing the event definitions or the sample, prepare a new
campaign directory.

## Run the corrected native C++ worker

Start from the same generated input files in a fresh campaign directory. Use
the CMS build of `native_signal` from the
[native correction tutorial](CMS_NATIVE_RECIPES.md). The command below selects
that executable instead of the Python worker and uses the Summer22 JEC,
JER, Type-1 PUPPI delta and pileup recipes.

```bash
python "$RDF_CORE/examples/signal-analysis/production.py" --prepare --native-exe "$native_signal"
snakemake -s "$RDF_CORE/examples/snakemake/Snakefile" --configfile campaign.yaml --cores 2
```

The worker uses 1000 pb⁻¹ and the manifest's per-sample cross section and
full generated sum of weights. Use the merged sample files as `path`
inputs in the [corrected fit model](CORRECTED_FIT.md).
The merge sidecar preserves each partition's payload SHA-256 and keys.
Use `framework.calibration_failure_policy` in worker metadata to check
the effective mode. Workers default to `error`. Investigate any range or
efficiency errors in the failed job log before merging.

## Move to HTCondor

Start with the local run and its verified ROOT files. Use an authenticated
site-specific spec, a remote stage-out destination, explicit ROOT setup
matching the build, and a staged compatible worker Python environment. The
worker must be able to read the input paths and import the matching native
`rdfanalyzer` module. Use a single-file smoke job before increasing the
number of partitions. Choose the batch profile for your site.
[Batch and worker staging](../BATCH_SUBMISSION.md) ·
[CERN EosSubmit](../CERN_EOSSUBMIT.md) ·
[Production status](../PRODUCTION_OBSERVABILITY.md).

The bundled tutorial uses the local backend. The production guide's
separate Python worker archive and Condor sections cover shipping the runtime
and site authentication.
[Snakemake workflow configuration](https://github.com/brkronheim/RDFAnalyzerCore/tree/v1.1.0/examples/snakemake#configure-a-campaign).

## Move from a smoke job to a multi-era campaign

Use unique dataset names for each era and process. Store `year`, era or
campaign and `dtype` alongside explicit files or a DAS discovery key in the
[manifest](../DATASET_MANIFEST.md). Supply per-era luminosities, cross sections
and inclusive generated totals for MC. Verify the worker config uses the
correct per-era calibration settings. Run one local partition for each distinct
input schema and campaign before requesting a distributed cohort.

Keep the manifest and resolved file lists, generated campaign settings,
sealed bundle and asset digests, controller logs, verified output index and
merge receipt. The [batch guide](../BATCH_SUBMISSION.md) covers resource
requests, runtime staging and site settings. Pin the worker executable and
runtime together. A correction payload must be staged in the bundle or
resolvable on all workers. A matching filename alone does not establish
identity.

Read the failing job's input range, staged environment, stderr and exit code
before rerunning. A successfully verified partition can be reused with the
same inputs and bundle. For a changed calibration, build or schema, prepare a
new campaign. Keep an incomplete merge identified as such and verify
coverage before a physics comparison or fit. Compare sample identities,
calibration hashes, axis schemas, yields and sumw2 against a direct local
run on the same inputs. Use [production observability](../PRODUCTION_OBSERVABILITY.md)
to connect a failed partition with its worker or retry history.
