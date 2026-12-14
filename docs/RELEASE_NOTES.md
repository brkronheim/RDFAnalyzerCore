# RDFAnalyzer release notes and migration guide

See the [v1.2.0 release notes](releases/v1.2.0/RELEASE_NOTES.md), [upgrade guide](releases/v1.2.0/MIGRATION.md) and [installation](releases/v1.2.0/INSTALLATION.md).
The previous public release was [v1.1.0](releases/v1.1.0/RELEASE_NOTES.md).
The following material documents the original v1.0.0 transition.


## Workflow and configuration

Snakemake is the supported production workflow. Use a YAML campaign, a sealed
bundle and a dataset manifest. Choose `plan`, `preflight`, `prepare`, `smoke`,
`production`, `merge` or `verify` as needed. For an existing verified product,
run the [standalone downstream workflow](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/examples/snakemake/README.md) with
its product receipt. The downstream stages can run without reprocessing the
workers. Use the V+jets workflow's separate Boundary D capture and replay stages
when persistence is enabled.

The release removes the LAW and Luigi execution stack, including the former
Core/CMS task packages and their forwarding entry points. To migrate, translate
the previous worker settings and sample list into a YAML worker config and
dataset manifest. Seal a new campaign with the selected worker and settings.
Preview with Snakemake, then run the intended stage. Retain old manifests and
receipts when consuming historical ROOT outputs.

From a checkout, or from a separately installed controller, begin with:

```sh
cmake -S core/python/controller -B controller-build
cmake --install controller-build --prefix "$PWD/controller" --component SnakemakeController
export PYTHONPATH="$PWD/controller/python${PYTHONPATH:+:$PYTHONPATH}"
python -m pip install -r "$PWD/controller/share/rdfanalyzer/requirements-snakemake.txt"
python -m rdfproduction.campaign inspect campaign.yaml
python -m snakemake --snakefile "$PWD/controller/share/rdfanalyzer/snakemake/Snakefile" \
  --configfile campaign.yaml --cores 2 -- plan
```

Install and configure the runtime selected by the campaign before `preflight`.
Use an explicit local backend and a local input manifest for local production.
The legacy text converter accepts mapping, record, list and sample manifest
inputs. It writes a new YAML file and leaves the historical input intact.

```sh
python -m convert_config old-worker.txt worker.yaml
python -m convert_config --kind samples old-samples.txt datasets.yaml
```

See the [workflow guide](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/examples/snakemake/README.md), [YAML reference](YAML_CONFIG_SUPPORT.md) and [CMS provider requirements](CMS_EXTENSION.md).

## Provenance and systematics

Typed producers and branch-owned actions derive ordered inputs from native RDF
bookings. The Python Stage path uses the same structural records. Full
observations bind configuration, physical inputs, resource and model choices,
and action metadata to the worker's ROOT leaf. Observation is disabled by
default. Plan-local record IDs refer to one recorded graph. Campaign closure
and artifact admission use content and dependency identities for reuse and
relocation. Current workers emit v3. The inspector reads v1 and v2 plans at their
original evidence strength.

Logical systematic labels, physical reconstruction and selection states, and
persisted output lanes have distinct roles. Multiple labels can refer to the
same physical input on an action branch. Packed routes retain exact lane
operands and weights. See [producer authoring](PRODUCERS.md) and [plan inspection](OBSERVATIONAL_PLAN.md).

## Build, performance and controller

Build compiled workers, plugins and the CMS extension together against the
selected Core revision. Provider virtual interfaces changed. Rebuild existing
native clients before deploying them with this release. The qualified runtime
is GCC 11.5, C++17 and ROOT 6.40.04. Configuration takes the C++ standard from
ROOT and rejects a conflicting explicit request. Adaptive XRootD reads remain
the default and explicit legacy fixed-delay mode remains available. Existing
ROOT reader guards and packed routing continue to use their supported runtime
checks.

The controller supports immutable partition plans, bounded dispatch, retry
lineage, verified winner publication, source-local invalidation and
deterministic reduction. The scaling evidence includes synthetic 100,000
logical partitions and bounded scheduler fixtures. The separate large real
qualification remains prepared.

## Opt-in V+jets persistence

Boundary D persists admitted joint-response rows in TTree shards composed of
whole prepared files. The production target is 600 useful capture CPU seconds
per shard, with a 64-source safety cap. Source-local replacement invalidates
the owning shard. Changed upstream dependencies invalidate all consuming
shards. Replay supports terminal edits and deterministic reduction. Scope
includes local Snakemake and the bounded same-host Rubin HTCondor configuration.
Cross-host staging and larger queues are separate qualification scopes.
See the [persisted-products guide](PERSISTED_PRODUCTS.md) and the V+jets workflow
runbook.

## Compatibility and migration

| Existing input or workflow | Supported path |
|---|---|
| LAW or Luigi production entrypoint | Create a YAML campaign and use Snakemake. |
| Historical worker text settings or sample lists | Convert explicitly, or read the original settings to inspect an existing sealed product. New worker configs are YAML. |
| Historical ROOT histogram and plotting inputs | Use the maintained ROOT and manifest readers. Receipt-backed results retain supplied coverage and normalization evidence. |
| Existing statistical ROOT shapes and cards | Use the maintained plotting, shape and card tools with the original channel, process and nuisance settings. |
| Trained model files and archived NLO analysis products | Keep the model and training formats consumed by their analysis tools. Execution uses the maintained standalone or Snakemake path. |
| Worker plans v1/v2 | Read with the current inspector at their original evidence strength. |
| Boundary D whole-shard TTree v1 or prepared-range TTree v2 | Use the corresponding verifier and replay compatibility checks. |
| Development Boundary D range v1, shared-graph v3 or RNTuple | Recapture for current workflows. Sealed campaigns can reproduce their historical products with the pinned reader. |

The release retains the current YAML campaign and scientific artifact schemas.
The Core, CMS and V+jets release revisions together define the supported native
build. Product compatibility is checked independently of the executable version.
