# Portable statistical models

The portable package is a directory with `model-package.json`. Keep the
trusted package ID in a separate release record. The earlier v1 discovery
reader remains available. The v2 package reader adds native recipe discovery
and external artifact verification.

## Author a package

Use `statistical_inference.portable_model.write_manifest` on a staged
directory. Give each file a role that describes why a recipient needs it.
List the actual model code, inputs and model settings in `scientific_roles`.
Use `model_configuration` for any model-defining backend settings that are
outside files. List later results and diagnostic receipts separately.

Use `inspection` for an index without a runnable recipe, `referenced` for a
recipe with separately resolved scientific artifacts, and `self-contained`
for packaged scientific inputs. The last level still needs the declared
backend runtime. Record runtime versions, source revision, plugin
requirements and exact comparison scope with the entrypoint. The recipe owns
the version checks and native operations.

An external artifact has a SHA-256, size, schema, intended use and optional
retrieval hint. A recipient resolves it with a local role-to-path JSON
mapping. Retrieval is deliberately outside this interface. Keep the archived
banks pinned and document how authorized recipients can obtain them.

The package ID authenticates canonical metadata and artifact identities.
The scientific ID covers the scientific roles and model settings. Runtime
locations, labels, benchmark results and retrieval hints are operational.
A relocated copy keeps both IDs. Changing a hint changes the package ID and
keeps the scientific ID. The same rule permits a reviewable shareable
manifest with omitted operational hints. Review the authenticated artifact
contents separately for private material. No automatic redaction or archive
extraction occurs.

## Inspect and run

```sh
python -m statistical_inference.portable_model inspect PACKAGE --expect ID
python -m statistical_inference.portable_model verify PACKAGE --expect ID --role contract
python -m statistical_inference.portable_model verify PACKAGE --expect ID --external map.json
python -m statistical_inference.portable_model run PACKAGE --expect ID \
  --external map.json --entrypoint evaluate --python /path/to/python \
  --output NEW_OUTPUT_DIRECTORY
```

Omit `--external` for contained recipes. Inspection reads metadata only.
Verification hashes files and never runs their contents. A run is an explicit
choice to execute trusted Python and its backend. It is not a sandbox.
An independently trusted digest establishes the expected bytes. Distribution
signatures can authenticate the trusted ID when an organization provides a
signing policy. This package interface has no signing infrastructure.

The executor checks the declared recipe inputs and supplies a local
resolution map. Recipes should use that map and their validated runtime.
Keep referenced inputs stable for the entire run. Execution uses a new
output directory and records command, package identity, verified inputs,
return code and output digests. Recipe reports supply native runtime and
comparison details. Original model artifacts and qualification receipts
remain separate. Recipe environments should be initialized by the recipient
using the declared trusted runtime recipe.

## Prepare for a combination

Expose stable package-local parameter names and the transformations used by
each backend. Keep the actual within-model correlation identifiers and
finite-MC policy attached to the model. Descriptors such as era, observable,
theory source or calibration identify possible relationships for review.
They do not choose a cross-model correlation or prove data independence.

An external combination must explicitly map parameters and establish
statistical independence or account for common data and constraints. Compare
likelihood differences at shared points. Release permissions, external
artifact access, and a common policy for correlated constraints remain
requirements for an official combination.

A recipe can opt in to caller-supplied points with `parameters_flag`.
The `run --parameters point.json` option then passes a named finite numeric
point to the backend. The recipe owns parameter validation, transformations
and point evaluation. The execution receipt preserves the requested mapping.
Recipes without this facility can still offer fixed reference evaluations.
