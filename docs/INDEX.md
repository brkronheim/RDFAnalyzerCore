# Find a physics operation

Start with [installation](GETTING_STARTED.md) and choose a
[native C++ project](tutorials/NATIVE_CPP.md) or [Python analysis](tutorials/AUTHORING.md).
Use these links once you have a runnable project.

| I want to… | Start here |
| --- | --- |
| Add a typed custom function, rank candidates or return a structured result | [Compiled C++ authoring](tutorials/NATIVE_CPP.md), [function catalog](FUNCTION_CATALOG.md), [C++ project layout](COMPILED_CPP_WORKFLOWS.md) |
| Mix Python, ROOT JIT, Numba and compiled C++ | [Python authoring](PYTHON_AUTHORING.md), [Numba bridge](NUMBA_BRIDGES.md), [steer a C++ executable](COMPILED_CPP_WORKFLOWS.md) |
| Select AK4/AK8 jets, subjets, muons, electrons, photons, taus, or PF/PUPPI MET | [Object and operation catalog](OBJECT_CATALOG.md) |
| Follow generator ancestry, match reco to gen, or build composite four-vectors | [Generator objects and matching](OBJECT_CATALOG.md#generator-level-objects), [particles and four-vectors](PHYSICS_OBJECTS.md), [CMS compatibility](CMS_EXTENSION.md) |
| Classify Higgs events into STXS bins and build acceptance/migration templates | [STXS classification and weights](API_REFERENCE.md#stxsmanager), [theory weights](THEORY_WEIGHTS.md) |
| Apply good-luminosity masks, event cleaning, or a trigger menu | [CMS event cleaning](CMS_EVENT_CLEANING.md), [golden JSON](API_REFERENCE.md#goldenjsonmanager), [trigger selection](API_REFERENCE.md#triggermanager) |
| Constrain a candidate with a kinematic fit | [Kinematic fit contract and example](API_REFERENCE.md#kinematicfitmanager) |
| Find JEC, JER, JES, JMS/JMR, Rochester, MET recoil, photon or tau corrections | [Correction catalog by object and revision](CORRECTION_CATALOG.md), [native CMS recipes](tutorials/CMS_NATIVE_RECIPES.md) |
| Apply correctionlib factors, trigger SFs or pileup reweighting | [Native recipes](tutorials/CMS_NATIVE_RECIPES.md), [CMS stack reference](CMS_STANDARD_STACK.md), [generic correction API](API_REFERENCE.md#correctionmanager) |
| Measure efficiencies or apply b-tagging/c-tagging weights | [Tagging and efficiency maps](TAGGER_WORKING_POINTS.md), [tag and probe](TAG_AND_PROBE.md) |
| Apply signed weights, LHE scales, PDF weights, ISR or FSR | [Generator and theory weights](THEORY_WEIGHTS.md), [stitch overlapping samples](STITCHING.md) |
| Declare a new uncertainty and debug event migration | [Systematic authoring](SYSTEMATIC_AUTHORING.md), [regions and categories](REGION_BINDING.md) |
| Book weighted multidimensional histograms and retain sumw2 | [Histogram recipes](CONFIG_HISTOGRAMS.md), [schema and merging](OUTPUT_SCHEMA.md) |
| Project one region, overlay variations, stack samples or draw ratios | [Plotting configuration](PLOTTING.md), [cookbook](COOKBOOK.md) |
| Apply ONNX, compiled SOFIE or TMVA BDT inference | [Native ONNX and histogram tutorial](tutorials/NATIVE_INFERENCE.md), [SOFIE](SOFIE_IMPLEMENTATION.md), [BDT](API_REFERENCE.md#bdtmanager) |
| Run many files and eras, retry jobs and merge HTCondor output | [Production tutorial](tutorials/PRODUCTION.md), [dataset manifest](DATASET_MANIFEST.md), [batch submission](BATCH_SUBMISSION.md), [production status](PRODUCTION_OBSERVABILITY.md) |
| Check input branches, configuration or output provenance | [Input preflight](INPUT_SCHEMA_PREFLIGHT.md), [configuration validation](CONFIGURATION_VALIDATION.md), [metadata](METADATA.md), [troubleshooting](TROUBLESHOOTING.md) |
| Make templates and a Combine/Rabbit workspace, run an expected fit or plot prefit/postfit | [First fit](tutorials/FIRST_FIT.md), [corrected joint fit](tutorials/CORRECTED_FIT.md), [backend operations](tutorials/FIRST_FIT.md#interpret-and-compare) |

## Public workflow boundaries

The [configuration reference](CONFIG_REFERENCE.md) covers built-in settings.
Individual guides describe structured inputs such as model records, histogram
records, dataset manifests, plot requests and statistical model packages.
An executable can add its own analysis settings. Look for these in that
analysis project alongside its input schemas and examples.

The [API reference](API_REFERENCE.md) describes Core managers and interfaces.
Native factories generally attach and configure a manager on the given
`Analyzer`. The [Python authoring interface](PYTHON_AUTHORING.md) exposes its
own set of supported operations. Use the [bindings reference](PYTHON_BINDINGS.md)
for role-based model and correction helpers. For custom typed objects and
compiled model sessions, the native route has the broadest coverage.
[Extension availability](CMS_EXTENSION.md) and the local extension revision
determine which CMS recipes a checkout can use.

## Implementation and validation audit

| Area | Finding | User-facing disposition |
| --- | --- | --- |
| Input and output configuration | The listed source-tree default and skim-tree default disagreed with the native implementation. | Corrected the defaults and linked the input/skim validation steps. |
| Corrections | Published-pin entries obscured reviewed native photon and tau workflows available in the qualified local CMS revision. | Added revision-specific entries and runtime-policy coverage with executable recipe links. |
| Event weights | Generator member ordering, missing weights and normalization were spread across separate references. | Consolidated the reader's contract and separated member production from analysis-selected nuisance construction. |
| Model inference and ND histograms | Public interfaces were documented mostly in implementation guides or as partial snippets. | Added a compiled reproducible example with region and systematic axes, plotting and numerical checks. |
| Varied regions and inference | The ordinary ONNX path packed nominal features. Region-bound ND histograms could omit varied slots or use nominal region membership. | Fixed the three affected booking steps and checked per-bin yields and sumw2 independently. |
| Efficiency and tagging | Efficiency bookkeeping, map production and SF consumption were easy to conflate. | Documented the native pass/fail helper, existing correctionlib exporter and the analysis-owned coverage checks. |
| Remaining implementation gaps | Reviewed photon MC smearing and recoil prescriptions, continuous c-tagging and groomed JMS/JMR need further work or qualification. | Listed boundaries and existing extension points in the correction and tagging references. |
| Remaining validation gaps | Payload approval, training-domain checks and production/fit closure depend on the user's model, sample and campaign. | Linked the available deterministic and real-input checks and identified the claims each supports. |

## Framework development

Use [Architecture](ARCHITECTURE.md), [Plugin Development](PLUGIN_DEVELOPMENT.md),
[Doxygen](DOXYGEN_GUIDE.md) and [Performance Tuning](PERFORMANCE_TUNING.md)
for implementation work. [Search the documentation](SEARCH.md) by operation
or by public class name.
