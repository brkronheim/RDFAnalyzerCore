# Apply CMS corrections in native C++

Build `native_signal` and `native_corrections` in the
[CMS-enabled native project](NATIVE_CPP.md#checkout-linked-build-with-cms-support).
Choose the correction campaign and input NanoAOD version before choosing a
recipe. See the [capability matrix](../CORRECTION_CATALOG.md) for supported
inputs and data/MC behavior. All examples run on CPU.

## AK4 JEC, JER, Type-1 MET and pileup in one graph

From the tutorial run directory, start with `config.yaml` and the synthetic
`inputs/signal.root`. Set these keys:

```yaml
era: 22pre
dtype: mc
tutorialPileup: true
metaFile: cms-signal.root
```

Run `"$native_signal" config.yaml`. Point the `metaFile` in `plots.yaml`
at `cms-signal.root` and rerender. The ROOT output contains
`candidate_mass`, `corrected_met` and separate SR and CR templates.
Look for `totalUp/Down`, `jerUp/Down` and `pileupUp/Down` in the
histogram names. The fixture uses actual Summer22 calibration payloads
on synthetic events.

Read `examples/native-signal/CmsRecipes.h`. It loads `CmsYearRegistry`,
constructs `CmsCorrectionConfig` and creates only the requested managers
using their factories. It calls `defineCmsCorrectionInputs` and
`configureCmsCorrectionWorkflow` before the physics definitions. For AK4
jets the consumer columns are `Jet_pt_corr_nominal` and
`Jet_mass_corr_nominal`. The plot's input comparison would use **stored
NanoAOD** jet pT, which may already include calibration. The native JEC
recipe undoes it with `Jet_rawFactor` before applying the new compound
correction. The stored PUPPI delta recipe uses the stored jet vector as its
baseline.

Pileup is a separate multiplicative correction. The C++ helper evaluates
`Pileup_nTrueInt` and emits `pileup_weight_nominal/up/down`. The example
uses the supported native `WeightManager` to replace that factor under
the pileup nuisance and multiply it with signed generator weights. For data
set `dtype: data`, choose the applicable run campaign, and omit
`tutorialPileup`. Evaluate data residuals and applicable cleaning
independently. For raw Type-1 MET, unclustered energy and opt-in lepton
propagation see the [MET contract](../CORRECTION_CATALOG.md#missing-transverse-momentum).

## Run other native correction recipes

The common driver accepts a YAML file and writes the configured output vectors to the `Events` tree in
`saveFile`, plus histograms and provenance in `metaFile`. The vector
checkpoints include events with empty object collections. Its examples are
payload-evaluation probes. For a physics analysis, apply the appropriate
ID, cleaning, acceptance and efficiency requirements at the stages where
each enters the selected event definition.

### Muons, electrons and AK8 jets

Use an appropriate NanoAOD file and these settings:

```yaml
fileList: /path/to/nanoaod.root
treeList: Events
dtype: mc
era: 22pre
recipe: electron
calibrationFailurePolicy: error
enableSkim: false
enableSystematics: true
threads: 1
saveFile: corrected-objects.root
metaFile: corrected-objects.metadata.root
```

Run `"$RDF_CORE/build/native/analyses/NativeSignal/native_corrections" object.yaml`.

- `recipe: electron` consumes Electron pT, eta, phi, mass, r9 and
  deltaEtaSC, plus event identity for smearing. Data scale can require
  seed gain and run. The output is `Electron_pt_corr_nominal`.
- `recipe: muon` uses a configured Run 3 momentum JSON, with the Muon
  four-vector, charge, tracker layer inputs and event/lumi identifiers.
  The output is `Muon_pt_corr_nominal`. For Run 2 UL, wire
  `MuonRochesterManager::applyRoccoRCorrection` with a reviewed
  kFactor text file and explicit branch mapping. The pinned standard
  pipeline does not make this selection for you.
- `recipe: ak8` uses the 2024 registry's standard AK8 defaults when
  `era: '2024'` and a matching NanoAODv15 input is supplied. It requires
  AK4 branches as well as the FatJet four-vector, area, raw factor, and
  MC `FatJet_genJetAK8Idx` and `GenJetAK8` coordinates. The output is
  `FatJet_mass_corr_nominal`. This is the calibrated fat-jet four-vector
  mass. A separate prescription is needed for groomed mass and JMS/JMR.

These helpers register variations on the actual pT/mass columns.
Use those names as inputs to a selected collection, then book leading
pT or mass to check the shifts. If a recipe needs a registry override,
set it through `CmsYearRegistry` before `load()`. Choose the file,
key, era and compatible branch schema together.

### Photon energy, photon ID, tau energy and tau ID

Run in a fresh directory with the matched ROOT environment. The fixture
contains two populated events and one empty event. This command writes
copyable YAML files, runs the native executable, and checks the outputs
against direct correctionlib evaluation. Install the optional
`correctionlib` and `uproot` Python packages for the comparison.

```bash
python "$RDF_CORE/examples/native-signal/verify_objects.py" \
  "$RDF_CORE/build/native/analyses/NativeSignal/native_corrections"
```

Add `--ak8` to also exercise the actual 2024 PUPPI AK4/AK8 JEC/JER payloads.

The explicit Summer22 (`22pre`) choices are below. The base directory is
`/cvmfs/cms-griddata.cern.ch/cat/metadata`, and the campaign directory is
`Run3-22CDSep23-Summer22-NanoAODv12/latest` inside each POG directory.

| Recipe | Payload and inputs | Use the result |
| --- | --- | --- |
| `photon-scale` | Data-style test input, EGM `photonSS_EtDependent.json.gz`, `EGMScale_PhoPTsplit_2022preEE`, pT, r9 and an explicit supercluster eta column. | `photon_pt_calibrated` feeds into a photon selection. Register `photonScale` directions from `scale_up/down`. |
| `photon-id` | MC, EGM `photon.json.gz`, `Photon-ID-SF`, eta, pT and the chosen ID. The test uses `wp80`. Set `photonScEtaColumn` explicitly. | `photon_id_nominal` is an aligned per-photon SF. Multiply selected entries for an event factor. Use the `sfup/sfdown` directions. |
| `photon-csev`, `photon-pixel-veto` | MC, the same EGM payload, supercluster eta and R9. The test uses `MVA80` for these veto corrections. | Use the selected veto's nominal and `sfup/sfdown` values. Check the working-point spelling independently of the photon ID key. |
| `tau-energy` | MC, TAU `tau.json.gz`, `tau_energy_scale`, pT, eta, decay mode, gen-match flavor and explicit DeepTau/WP categories. | `tau_pt_calibrated` and `tau_mass_calibrated` build the selected tau four-vectors. `tauES` varies both fields. |
| `tau-id` | MC, the same TAU payload, `DeepTau2018v2p5VSjet`, pT, decay mode, gen match, selected WP and VSe WP. | `tau_id_nominal` is the per-tau SF. The test uses the DM-based prescription and explicitly requests `syst_alleras_up/down`. |

The photon and tau energy managers apply factors determined by the recipe.
For photon smearing, a separate recipe must choose the official
resolution quantity, configure the reproducible event/object Gaussian
and apply the correct units and correlation model. A photon payload
listing a smear key is insufficient to define that procedure.
For tau ID, test a direction known to be non-unity. A generic string
such as `up` can silently map to the nominal through a payload default.

In Python, apply photon or tau payload factors using the same keys and
inputs through [`correction_batch`](../CORRECTION_BATCHES.md), then
define the scaled columns and use `register_variation_pair`. For
example, after registering the Run 3 photon-ID payload as `photon_id`:

```python
analysis.correction_batch(
    "corr", "photon_id",
    [["2022Re-recoBCD", val, "wp80"] for val in ("sf", "sfup", "sfdown")],
    inputs=["selected_photon_eta", "selected_photon_pt"],
    outputs=["photon_id_nominal", "photon_id_up", "photon_id_down"],
    vector=True,
)
```

Use `selected_photon_eta` and `selected_photon_pt` derived from the
same selection. Read `docs/OBJECT_CATALOG.md` for selection and
overlap operations.

## Apply a new event-weight correction

Use `CorrectionManager::create(analysis)` and register the correction
with the resolved JSON path, exact correction key and numeric input
columns in JSON order. Supply string inputs in their own JSON order.
Check the payload schema with `python -m correctionlib.cli summary FILE`
or the Python API's `CorrectionSet[key].inputs`. Check that numeric
column types and lengths match the intended branch features. The C++
manager uses `applyCorrectionsVec` for per-object factors and
`applyCorrections` for scalar event factors.

For the selected-lepton efficiency recipes add `recipe: muon-id`,
`muon-iso`, `electron-id` or `electron-reco` in the same YAML.
The muon probes require `SelectedMuon_{pt,eta,absEta}` and explicit
`muonIDCorrection` and `muonIsoCorrection` keys. The electron probes
require `SelectedElectron_{pt,scEta,phi}` and `electronWorkingPoint`.
The test script writes working Summer22 configs and compares nominal
and variations for each to correctionlib. It treats the invented
objects as already selected. For real inputs, construct the selected
arrays with the actual matching ID and isolation cuts.

The native CMS stack supplies `defineCmsMuonScaleFactors`,
`defineCmsElectronScaleFactors`, `defineCmsTriggerScaleFactors` and
the bottom/charm taggers. Call them with a reviewed `CmsWeightConfig`
after defining the selected object inputs. The
[standard stack](../CMS_STANDARD_STACK.md) lists column contracts and
product conventions. For a fixed working point, use the selected jet
kinematics, discriminator, flavor and matching efficiency map. A shape
payload uses the tested tagger and discriminator inputs directly. Set
trigger payload/key or leg recipe explicitly. Trigger selection and
trigger SF application are separate actions.
[Tagger working points and efficiency inputs](../TAGGER_WORKING_POINTS.md).

For fixed-WP tagging, create the specific manager role and configure the
matching threshold and efficiency. This example assumes an existing
`CorrectionManager`, the reviewed `yearSettings`, and a `TaggerJets`
collection built from selected calibrated jets with original NanoAOD
indices. The threshold, efficiency path and key are analysis inputs.

```cpp
#include <TaggerWorkingPointManager.h>
#include <CmsCorrections.h>
#include <CmsWeights.h>

auto tagger = TaggerWorkingPointManager::create(analysis, "btagManager");
cms::BTagWorkingPoints workingPoints;
workingPoints.medium = mediumThreshold;
cms::setupBtagTaggerManager(analysis, yearSettings, workingPoints);

cms::CmsWeightConfig weights;
weights.yearSettings = &yearSettings;
weights.isMC = true;
weights.jetTagger = selectedTagger;
weights.applyBTagWeights = true;
weights.applyBTagScaleFactors = true;
weights.btagWorkingPointNames = {"M"};
weights.btagEfficiencyFile = efficiencyFile;
weights.btagEfficiencyCorrection = efficiencyKey;
cms::defineCmsBTagScaleFactors(analysis, weights);
tagger->execute();
// Include btag_weight_nominal and its selected sources in the weight product.
```

For c-tagging use role `ctagManager`, the two CvL/CvB thresholds for
each selected WP, and `setupCtagTaggerManager`. Its helper expects
`TaggerJets` and `Jet_pt_corr_nominal_ctag`. Set the selected c-tag
kinematic input explicitly and use `applyCTagWeights`,
`ctagEfficiencyFile` and `ctagEfficiencyCorrection` with
`defineCmsCTagScaleFactors`. Check your efficiency and SF files at
setup and audit the output weights. Missing inputs can yield unity
in some optional recipes. [Tagger configuration and calibration details](../TAGGER_WORKING_POINTS.md).

Apply each multiplicative component once. Per-object factors can be
reduced by `cms::productOrOneRVec` in a typed event definition when
that product matches the recipe. For a factor that depends on shifted
objects, declare the corrected kinematics and selections as inputs
before defining the weight. Keep the weight-only replacement a
separate family from the object shift.

## Record and diagnose the calibration

The Core worker defaults to `calibrationFailurePolicy: error` for covered
lookup and fixed-WP ratio failures. For migration and specialized path
coverage, see the [runtime policy](../CORRECTION_CATALOG.md#runtime-correction-safety).

Record era, NanoAOD version, data/MC, resolved JSON and keys,
systematic names and MET prescription. The analyzer writes its Core and enabled CMS revisions in
`__rdf_job_metadata_v1`. Standard configuration fingerprints describe paths
already visible at analyzer initialization and can use path, size and mtime.
They do not capture every payload resolved later during graph construction.
The native recipe explicitly records the resolved calibration paths,
SHA-256 digests, jet correction names, variation labels and MET prescription
through `Analyzer::setTaskMetadata`. Read these entries in the job metadata
or its per-job provenance in the merge sidecar. Seal the same assets with
[production bundles](../RUN_BUNDLES.md) for delivery to workers, and keep
the merge receipts beside the inputs to the likelihood. A generated card
does not independently certify the calibration used upstream.

If an output column or payload is missing, inspect the exact era,
configuration and branch names before rerunning. A correctionlib input
schema can reject a wrong type or category. For a payload with default
categories, compare the actual factors against a controlled numerical
example. For repeated smearing, retain the same run/lumi/event and
original object order.

Continue with the [joint corrected fit](CORRECTED_FIT.md) or use the
[public NanoAOD example](SIGNAL_PLOTS.md#try-a-larger-public-sample).


## Reviewed photon and tau workflows

Use the CMS revision selected by the Core v1.0.1 lock. These C++ helpers use
the Summer22 preEE NanoAODv12 schema. Supply the actual NanoAOD version and
campaign before choosing a payload.

Include `<CmsCorrections.h>`, `<CmsYearConfig.h>` and
`<CorrectionManager.h>`. Create the analyzer and the correction manager first.

```cpp
cms::CmsYearRegistry registry;
registry.setYear("22pre");
auto year = registry.load();
CorrectionManager::create(analysis);

cms::CmsCorrectionConfig config;
config.yearSettings = &year;
// For dtype: mc, choose the working points used in your DeepTau selection.
config.applyTauCorrections = true;
config.tauEnergy = {"Medium", "VVLoose", true};
cms::configureCmsCorrectionWorkflow(analysis, config);
```

This defines `Tau_pt_corr_nominal`, `Tau_mass_corr_nominal` and
`CorrectedTaus`. Input branches are `Tau_pt/eta/phi/mass`,
`Tau_decayMode` and the unsigned-byte `Tau_genPartFlav`. The registry
resolves the Summer22 `tau.json.gz` payload. `TauES` varies pT and mass
together. The input decay mode and generator match select the payload branch.
Set selection thresholds on the corrected collection so objects can migrate.
Validate dependence on the gen-match codes used in your analysis.

For `dtype: data`, use the following setup instead. Name the column with the
photon **supercluster** eta and use the era's pT-dependent EGM payload.
`Photon_eta` is used as a controlled input in the numerical fixture.

```cpp
cms::CmsCorrectionConfig config;
config.yearSettings = &year;
config.applyPhotonCorrections = true;
config.photonDataScale = {photonScalePayload, photonSuperclusterEtaColumn, true};
cms::configureCmsCorrectionWorkflow(analysis, config);
```

The input columns also include `Photon_pt`, `Photon_r9`, `Photon_eta` and
`Photon_phi`. Use `Photon_pt_corr_nominal` or `CorrectedPhotons`;
`PhotonScale` gives the paired directions. These recipes leave MET unchanged.
The EGM MC payload includes smearing categories. The official prescription
needed to qualify a standard MC smearing recipe, including interplay with the
pT scale and correlated stochastic terms, could not be verified here.
Keep photon ID and veto factors on the simulation weights side. Their
summer22 keys are `Photon-ID-SF`, `Photon-CSEV-SF`, and
`Photon-PixVeto-SF`. Check the payload's `ValType`, ID working point and
supercluster coordinate contract. The veto factors take R9 in place of pT.
[CMS NanoAOD object conventions](https://twiki.cern.ch/twiki/bin/view/CMSPublic/WorkBookNanoAOD).

For a user-selected correctionlib category, call
`manager.requireCategoryKeys(handle, "syst", labels, selectors)` before
booking the evaluation. For Summer22 DeepTau VSjet the `dm` flag needs a
mode-appropriate source such as `syst_alleras_up/down`. The default is the intended nominal for this specific payload. A payload default
can otherwise return nominal for an unknown label. An explicitly configured
`flag` selector restricts the check to the requested measurement mode.

## Read the correction preflight and provenance

Print the requested settings with `config.print(std::cout)` and
`weights.print(std::cout)`. Call
`cms::validateCmsCorrectionStack(config, &weights).print()` for unavailable
assets before defining the graph. Setup then checks registered correction
keys and the declared category labels for the strict recipes. Product
observations distinguish intentional disabled or data identity outputs
from opt-in compatibility fallbacks. An enabled fixed-WP c-tag or single-path
trigger with missing assets now fails setup by default. See the CMS header for the explicit legacy fallback switch.

A standard output's `plugin.correctionManager.calibration.*` entries record
resolved paths, payload SHA-256, correction keys, argument bindings and
input columns. Core hashes compressed payload bytes during setup. The
standard merge preserves per-job entries and rejects different digests for
the same registered asset within a sample. External Rochester text and
other evaluations that bypass the manager need their own metadata. A
numerical domain fallback can still occur when legacy correctionlib
evaluators encounter flow errors; use values within the selected payload's
measurement range and inspect runtime warnings.
