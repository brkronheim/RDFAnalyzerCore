# Troubleshoot an analysis

## Environment failures

`python -m rdfanalysis doctor` checks PyROOT, the interpreter ABI and the
Python and native authoring modules. Use `--cms` for CMS corrections and
`--numba` for the optional compiled Python kernels. A wrong path in the
report usually means that the shell inherited a different ROOT, virtualenv
or installation of `rdfanalyzer`. In a fresh shell, source the chosen ROOT
environment, activate its virtualenv and add the matching local Python
component. Reconfigure in a fresh build directory when changing toolchains.
If the linker cannot find ONNX Runtime, check the CMake download error
or supply the matching extracted package. [Installation](GETTING_STARTED.md).

## Input and configuration failures

- Run `python analysis.py inputs/signal.root --inspect` to check the tree and
  original columns in the signal project. For many files, use the
  [per-file input schema preflight](INPUT_SCHEMA_PREFLIGHT.md) to check presence
  and types before processing. For a remote open failure, check the URL and
  access independently with your site's XRootD tools.
- Confirm all ROOT branches have the type your compiled code expects.
  `analysis.describe(include_types=True)` reports types in a constructed
  Python graph. Fix the source type or use an explicit compatible conversion.
- Validate YAML before using it in production. From the Core checkout run
  `python core/python/validate_config.py --analysis-config /path/to/config.yaml`.
  For Python settings call `config.validate().raise_if_invalid()`.
  [Configuration validation](CONFIGURATION_VALIDATION.md).
- Use `analysis.explain("leading_pt")` to trace the named Python definition
  and declared input columns before running. Inspect `analysis.variation_labels`
  for variations. An event selection that removes nominal failures too early
  can hide migrations. [Systematic authoring](SYSTEMATIC_AUTHORING.md).

## Object alignment and payload errors

- For a missing branch or mismatched type, use the input schema check
  before wiring the graph. Inspect reader types rather than assuming that
  two NanoAOD versions use the same scalar or array type. CMS compatibility
  helpers address selected type changes and do not convert every field.
- Empty collections are normal. Check the object count or an explicit
  candidate status before indexing. If a collection constructor reports
  an input size mismatch, trace the common mask and index order back to
  the original event and compare all field lengths.
- If the payload opens but a correction key or argument fails, inspect
  the key, input order and category names in that file. Validate a
  known nonzero shift as well as the nominal. Correctionlib defaults can
  return the central value for an unrecognized category.
- Look up [available recipes and exact scope](CORRECTION_CATALOG.md).
  CMS setup that fails halfway through needs a fresh Analyzer.

## Corrections, histograms and normalization

- Check the campaign and data/MC mode against the input NanoAOD. A failing
  CMS setup names the missing payload path or input column. Use
  `recipe.validate("assets").raise_if_invalid()` for explicitly configured
  local payload paths. Native setup resolves the era defaults and checks the
  correction definitions. Start a fresh Analysis object after failed setup.
  [CMS correction walkthrough](tutorials/CMS_OBJECTS.md).
- Confirm the output directory is writable and inspect the **metadata file**
  for histograms. If the plotter cannot find a histogram, check the case of
  its name and the configured directory. For the tutorial this directory is
  `python_histograms`. With native sparse output, inspect the schema and
  explicit category selections. [Plot input formats](PLOTTING.md#native-sparse-output).
- Inspect counts, sums and variances together. Check under/overflow and
  signed generator weight cancellation, along with units for luminosity,
  cross section and any filter efficiency. When sample normalization is
  already applied, leave the plotter's scale at one.
  [Normalization example](tutorials/WEIGHTS_AND_REGIONS.md#normalize-once).
- For partition failures, read the worker log for the failing partition,
  compare the recorded configuration with the intended input, and inspect
  the verified index. `python -m rdfproduction production-status campaign.yaml`
  summarizes the local records. [Production observability](PRODUCTION_OBSERVABILITY.md).

## Corrections and event weights

Covered calibration failures stop the worker by default in v1.1.0.
A `CorrectionManager` range error names the correction,
actual argument values and payload input names. Check units, signed versus
absolute eta, expected correction domain and the resolved payload revision.
Use an explicitly reviewed extrapolation or restrict the object selection if
the payload does not cover the requested inputs. For a category error check
case, direction and working point. Validate explicit keys during setup with
`requireCategoryKeys` when the payload defines a category default.

If you must reproduce historical behavior, see the
[explicit compatibility setting](releases/v1.1.0/MIGRATION.md#rebuild-and-review-configurations).
Fix the payload, domain or selection before using the results for physics.

For a fixed-WP failure, check the output weight's jet index, discriminator
working points, efficiency denominators, flavor and kinematics. Inspect
unweighted counts and signed numerator/denominator sums in each bin before
exporting an efficiency map. An efficiency outside [0, 1] or inverted WP
ordering should be resolved before processing. Do not use analysis output
from failed workers as calibrated input. See the [tagging workflow](TAGGER_WORKING_POINTS.md).

## Inference, merges and statistical inputs

For a missing model, test the path as seen by the worker from its working
directory. Confirm every file the model requires was staged, including
external data. For a shape error inspect the model signature, then print
the configured feature names and RVec lengths in a tiny job. For scores
equal to the gate sentinel inspect selection and ordering before changing the
model. See [ONNX contracts](ONNX_IMPLEMENTATION.md).

For incompatible merges, compare sample identity, axis labels and edges, Core
and CMS revisions and resolved calibration asset hashes in the job metadata
and merge receipts. Retry a failed partition with the same sealed inputs.
If configuration or a calibration must change, prepare a new compatible set
of outputs. For a missing variation at fit preparation, inspect the explicit
nominal/varied labels and process selector. An existing slice that migrated
entirely out of a region is different from an absent systematic label.

## Fit failures

For a non-nominal synthetic injection, write a single `data_obs` key.
ROOT and uproot can select different cycles when a shape file is updated
in place. Check the workspace's actual observation and compare the saved
prefit and postfit predictions. [Two-channel check](tutorials/CORRECTED_FIT.md).


| Failure | What to inspect |
| --- | --- |
| Shape file or template is missing | Keep shapes beside their card. Check the card's `shapes` expansion, nuisance suffixes and expected sample coverage. Regenerate the card and inspect the template summary before retrying. |
| Negative nominal/varied bin or incompatible binning | Plot and inspect the affected process. Use consistent, reviewed binning for all directions and datasets. Preserve variances and check low-statistic bins and cancellations. |
| Rabbit rejects zero yield | Check whether the bin has different support between nominal and variations. Review the interpolation and support policy. The tutorial uses positive common support in the fitted channel. |
| Combine or Rabbit import fails | Check `command -v combine`, `command -v text2workspace.py` and `RDF_RABBIT_PYTHON`. Use the same ROOT for Combine and PyROOT. Use the pinned dedicated environment for Rabbit. |
| Minimizer or covariance fails | Compare the expected and observed channel sums, then inspect the fit log, parameter bounds, gradient or EDM and covariance. An unconstrained or highly correlated process can leave the fit ill-conditioned. Start with the expected single-channel fit to isolate the difference. |
| Fit output is missing or stale | Check the driver exit, fresh log and fit result paths. Verify the workspace/card and input identity before interpreting a saved result. |

[Template validation and worked fits](tutorials/FIRST_FIT.md).
