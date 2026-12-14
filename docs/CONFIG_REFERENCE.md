# Configuration Reference

Use this reference for built-in worker settings. Follow the
[task index](INDEX.md) to the structured inputs for models, histograms,
plotting, datasets, production and statistical inference. A specific
executable can add its own keys, defined by that analysis. Runtime settings
take effect at setup or booking. Changing a YAML file after booking cannot
change the existing event graph.

For the common typed input and skim settings,
[generate help and a JSON schema description](NATIVE_SETTINGS_AND_VALIDATION.md#generate-help-from-the-native-settings-definitions)
from the same definitions used by native validation. That schema covers the
common settings subset. Model, correction and analysis-specific settings
have separate parsers and contracts.

## Table of Contents

- [Main Configuration File](#main-configuration-file)
- [Plugin Configurations](#plugin-configurations)
- [Advanced Configuration](#advanced-configuration)
- [Configuration File Format](#configuration-file-format)
- [Example Configurations](#example-configurations)

## Main Configuration File

The main configuration file controls the overall behavior of the framework. It's typically passed as a command-line argument to your analysis executable.

### Correction and collection inference precision

`correctionScalarOutputType=float|double` selects CorrectionManager scalar output
precision (default `float`). `double` preserves correctionlib's returned precision
for scalar, compound, batch and conditional scalar corrections. Vector corrections
remain `RVec<float>`. Nonfinite or unrepresentable outputs still fail. Set this
before booking corrections; existing columns retain their booked types.

`bdtInputLayout=scalar|flatRows` selects BDTManager input layout (default `scalar`).

`bdtNodeLayout=separate|packed` controls the binary FastForest traversal
representation (default `separate`). Packed traversal groups a split's feature
index, threshold and two child indices. It retains the original FastForest
object for `getBDT()` and adds typically 16 bytes per split node. Both layouts
use the same comparisons, float32 base response and tree accumulation order.
`flatRows` consumes a predefined event-local `input_<model>` `RVec<float>` whose
row width/order follows `inputVariables`, and returns one float score per row.
Empty inputs are allowed and invalid dimensions fail. An inactive gate returns
-1 for each row. Existing dependency propagation applies to the input and gate;
scalar `bdtCombineModels` grouping is bypassed for collection input.
With `flatRows`, optional `bdtFlatRowsInputColumn=<column>` lets multiple models
consume one predefined matrix directly. `applyAllBDTs` requires identical ordered
`inputVariables` when sharing; each model retains its own gate and output. The
default per-model `input_<model>` path remains available.

`persistPythonHistograms=true|false` controls standard Python TH1D persistence
(default `false`). The typed frontend exposes `persist_histograms=True`. Slices
are stored under `python_histograms/` in the metadata file during finalization,
before canonical provenance is written. This namespace is replaced on a rerun;
the histogram name supplies its relative path. NDHistogramManager retains its
own format and namespace.

### Input/Output Configuration

`firstEntry` and `lastEntry` restrict the primary input chain to the half-open
global entry interval `[firstEntry,lastEntry)`. Use one RDF thread for partition
workers. The default `entryRangeMode=filter` uses RDF `Range` and rejects bounds
above its unsigned 32-bit limit. A lone bound retains the legacy ignored-range
behavior; provide both bounds explicitly.

`entryRangeMode=source` is an experimental, opt-in alternative which seeks the
initial source directly, avoiding traversal of rejected prefix entries. It
requires both bounds as nonnegative decimal integers, `lastEntry > firstEntry`,
signed 64-bit bounds, disabled implicit multithreading, and ROOT 6.40.x or
6.42.00-rc1. The internal ROOT hook is version-gated. Original `rdfentry_`
identities are preserved, including cross-file ranges. This changes no public
C++ signatures or production defaults.

#### Required Options

| Option | Type | Description | Example |
|--------|------|-------------|---------|
| `saveFile` | Path | Output ROOT file for event-level data (skim) | `output/data.root` |
| `fileList` | Comma-separated URLs/paths | Input ROOT files to process | `root://xrootd/file1.root,/path/file2.root` |

#### Optional I/O Options

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `saveDirectory` | Path | (empty) | Local directory where intermediate outputs are saved |
| `saveTree` | String | Unset | Output tree name, required when writing a ROOT skim |
| `treeList` | YAML list or comma-separated names | `Events` | Candidate input tree names, tried in order |
| `metaFile` | Path | Derived from `saveFile` as `<stem>_meta.root` | Separate file for histograms and metadata |
| `antiglobs` | Comma-separated | (empty) | Reject input files containing these strings |
| `globs` | Comma-separated | (empty) | Accept only input files containing these strings |
| `xrdSiteRankingFile` | Path, `auto`, `none` | `auto` | Origin-scoped historical source scores; `auto` reads `RDF_XRD_SITE_RANKING_FILE`. See [XrdAdaptor](xrd-adaptor.md#historical-site-preferences-and-open-attempt-logging). |
| `xrdSiteOrigin` | String | Worker environment/hostname | Explicit execution network identity; overrides `RDF_XRD_SITE_ORIGIN`. |
| `xrdSiteRankingMaxAgeDays` | Integer 0–365 | `30` | Age limit for historical scores; 0 disables priors. |

### Performance Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `threads` | Integer, `auto`, or `max` | `-1` | Number of ROOT ImplicitMT threads. `1` disables implicit multithreading; values greater than `1` set the thread count; values less than or equal to `0`, `auto`, and `max` use all available cores. |

The runtime rejects malformed values instead of silently switching to all
available cores. When running on HTCondor, set `threads` no higher than the
CPUs requested by the job.

### Remote input

For `rootInputBackend: xrd-adaptor`, `xrdReadPolicy: adaptive` starts with one
payload read per cache window. A stalled primary can race a second site and a
failed primary can be replaced. The framework may open a standby in advance.
Select `xrdReadPolicy: legacy` to replay fixed-delay hedging and optional
exploration. Settings are process-wide. [Source selection, thresholds and traffic counters](xrd-adaptor.md#read-policy)

### Batch Processing

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `batch` | Boolean | `false` | Enable batch mode (disables interactive progress bars) |

### Output Branch Configuration

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `saveConfig` | Path | All columns | Configuration file listing branches to save in output tree |
| `skimFilter` | RDataFrame expression | None | Optional event filter applied only when writing the skim; histogram actions use the unfiltered analysis graph |
| `skimSystematics` | Boolean | `false` | When `true`, expand configured skim branches with their registered paired Up/Down systematic columns. This affects only skim output and does not enable framework systematics. |
| `skimCompressionAlgorithm` | String | `zstd` | ROOT skim compression: `zstd`, `lzma`, `zlib`, or `lz4`. |
| `skimCompressionLevel` | Integer | 5 | ROOT skim compression level, 0 through 9. Level 0 disables compression. Higher levels trade write CPU time for file size. |

For stronger lossless skim compression, set `skimCompressionAlgorithm=zstd`
and `skimCompressionLevel=9`. These settings apply to the ROOT skim sink;
metadata and histogram compression are unchanged. Existing frozen workers keep
their staged executable and configuration.

Use a YAML sequence for `saveConfig`. Exact names and shell-style wildcard patterns may be mixed.

```yaml
- event
- 'Muon_*'
- 'Electron_*'
- '*_phi'
- Jet_pt
```

Each wildcard must match at least one dataframe column. Unmatched patterns, even alongside valid names, and an empty sequence raise errors before writing the skim. Overlapping patterns are deduplicated. An omitted saveConfig or a single quoted `'*'` requests all canonical columns. To retain an alias as the branch name, select it explicitly. Asking ROOT to snapshot both an alias and its target can produce a duplicate-column error.

[Source and output contracts](SOURCE_AND_OUTPUT_CONTRACTS.md)

### Data Loading Helpers

| Option | Type | Description |
|--------|------|-------------|
| `floatConfig` | Path | Configuration file with float constants to define. `DataManager` checks this path relative to the process working directory before registering constants. |
| `intConfig` | Path | Configuration file with integer constants to define. `DataManager` checks this path relative to the process working directory before registering constants. |
| `aliasConfig` | Path | Configuration file with branch aliases |
| `optionalBranchesConfig` | Path | YAML sequence of `{name, type, default}` records for potentially missing branches. Codes 0–8 denote uint, int, ushort, short, uchar, char, float, double and bool respectively. Add 10 for a one-element vector fallback. Integer defaults must fit their type. Boolean values accept true/false, yes/no, on/off and 1/0. |

An explicit float, integer, alias or optional-branch recipe must resolve to a regular
file. Omit its configuration key to run without the recipe. An invalid optional-branch
type or unrepresentable default names the recipe and column during graph setup.

For other config files loaded through `ConfigurationManager`, a relative path is resolved from the process working directory if it exists there; otherwise it is resolved relative to the main config file. The constant-file existence check above is performed directly against the configured path by `DataManager`, so use a working-directory-relative or absolute path for `floatConfig` and `intConfig`.

#### Float/Int Config Format

These files define constants that are loaded as DataFrame columns:
```yaml
weight: 1.0
luminosity: 139000.0
```

#### Alias Config Format

Define short names for long branch names:
```yaml
- existingName: leptons_pt
  newName: pt
- existingName: leptons_eta
  newName: eta
```

#### Optional Branches Config Format

Supply a record for each optional branch. The type identifier and default value determine the fallback column.

```yaml
- name: optional_col
  type: 1
  default: 42
```

## Plugin Configurations

Plugins read settings from separate files referenced from the main config. Referencing a plugin config file does not construct or activate that plugin; the analysis must create and register each manager in C++.

### BDT Manager Configuration

**Main config option**: `bdtConfig: path/to/bdts.yaml`

**BDT config format** (one mapping per model):
```yaml
- file: path/to/model.txt
  name: output_column
  inputVariables: var1,var2,var3
  runVar: condition_column
```

**Parameters**:
- `file`: Path to FastForest BDT text file
- `name`: Name of the output column in the DataFrame
- `inputVariables`: Comma-separated list of input feature column names
- `runVar`: Boolean column name; model runs only when this is true (outputs -1.0 when false)

**Example**:
```yaml
- file: aux/bdt_signal.txt
  name: bdt_score
  inputVariables: jet_pt,jet_eta,jet_phi,jet_mass
  runVar: has_jet
- file: aux/bdt_background.txt
  name: bdt_bkg_score
  inputVariables: lep_pt,met
  runVar: pass_presel
```

### ONNX Manager Configuration

**Main config option**: `onnxConfig: path/to/onnx_models.yaml`

**ONNX config format** (one mapping per model):
```yaml
- file: path/to/model.onnx
  name: output_column
  inputVariables: var1,var2,var3
  runVar: condition_column
```

See [ONNX configuration and tensor contracts](ONNX_IMPLEMENTATION.md) for
`inputVariables`, `inputShapes`, model gates, output naming and execution options.
See the [native example](tutorials/NATIVE_INFERENCE.md) for feature, systematic
and histogram configuration together.

**Multi-Output Support**: Models with multiple outputs automatically create columns named `{name}_output0`, `{name}_output1`, etc.

**Example**:
```yaml
- file: models/dnn_classifier.onnx
  name: dnn_score
  inputVariables: pt,eta,phi,mass,btag
  runVar: has_jets
- file: models/particle_transformer.onnx
  name: transformer
  inputVariables: jet_features
  runVar: pass_cuts
```

**Note**: ONNX models are loaded at construction but NOT automatically applied. You must call `applyModel()` or `applyAllModels()` after defining all input features.

### SOFIE Manager Configuration

Optional main config entry `sofieConfig: path/to/sofie_models.yaml`.

**SOFIE config format** (one mapping per model):
```yaml
- name: output_column
  inputVariables: var1,var2,var3
  runVar: condition_column
```

The record declares an output name, ordered input columns and a scalar bool
gate. For example:
```yaml
- name: sofie_dnn
  inputVariables: pt,eta,phi,mass
  runVar: has_jet
- name: sofie_classifier
  inputVariables: lep_pt,met
  runVar: pass_selection
```

The configuration has no `file` setting. Supply the generated inference
callable with `registerModel()` in C++. Earlier feature and gate entries
for a given name are retained during registration, so keep both declarations
consistent. The generated session can read a separate weights file whose
path is managed by the C++ wrapper.

See the [SOFIE Implementation Guide](SOFIE_IMPLEMENTATION.md) for standalone
PyPI generation, compilation and deployment.

### Correction Manager Configuration

**Main config option**: `correctionConfig: path/to/corrections.yaml`

**Correction config format** (one mapping per correction):
```yaml
- file: path/to/corrections.json
  correctionName: correction_key
  name: output_column
  inputVariables: var1,var2
```

**Parameters**:
- `file`: Path to correctionlib JSON file
- `correctionName`: Key of the correction within the JSON file
- `name`: Name of the output column in the DataFrame
- `inputVariables`: Comma-separated list of input column names (order matters!)

**Example**:
```yaml
- file: aux/scale_factors.json
  correctionName: muon_id_sf
  name: muon_sf
  inputVariables: muon_pt,muon_eta
- file: aux/scale_factors.json
  correctionName: electron_iso_sf
  name: electron_sf
  inputVariables: electron_pt,electron_eta
```

#### Applying corrections to a single object per event (`applyCorrection`)

Call `applyCorrection(name, stringArguments)` in your analysis code. The
`inputVariables` columns must be **scalar** (one value per event). String
inputs declared in the correctionlib JSON are supplied via `stringArguments`
in the order they appear in the JSON file.

```cpp
// Scalar correction – one scale factor per event
correctionManager.applyCorrection("muon_sf", {"nominal"});
```

The resulting `muon_sf` column contains a single `Float_t` per event.

#### Applying corrections over a collection of objects per event (`applyCorrectionVec`)

Use `applyCorrectionVec(name, stringArguments)` when you need to evaluate the
same correction once **per object** in a collection (e.g. all jets in an
event). The `inputVariables` columns must be **RVec columns** (one vector per
event, one entry per object).

String inputs are still supplied as plain strings via `stringArguments`; the
same string value is used for every object in the collection.

```cpp
// Vector correction – one scale factor per jet, per event
// Requires jet_pt and jet_eta to be RVec<float> (or similar) columns
correctionManager.applyCorrectionVec("jet_sf", {"nominal"});
```

The resulting `jet_sf` column contains a `ROOT::VecOps::RVec<Float_t>` per
event, with one scale factor for each object.

**Full example** (config + analysis code):

*corrections.yaml*:
```yaml
- file: aux/jet_sf.json
  correctionName: jet_energy_scale
  name: jet_sf
  inputVariables: jet_pt,jet_eta
```

*Analysis code*:
```cpp
// jet_pt and jet_eta are RVec<float> columns (one entry per jet per event)
correctionManager.applyCorrectionVec("jet_sf", {"nominal"});

// Access the per-jet scale factors downstream
dataManager.Define("corrected_jet_pt",
    [](const ROOT::VecOps::RVec<float>& pt,
       const ROOT::VecOps::RVec<Float_t>& sf) {
        return pt * sf;
    },
    {"jet_pt", "jet_sf"}
);
```

### Corrected Object Collection Plugin Configuration

These plugins provide config-driven full corrected object collections on top of
the existing jet and object energy managers.

**Main config options**:

- `correctedJetCollectionConfig: path/to/corrected_jets.yaml`
- `correctedFatJetCollectionConfig: path/to/corrected_fatjets.yaml`
- `correctedElectronCollectionConfig: path/to/corrected_electrons.yaml`
- `correctedMuonCollectionConfig: path/to/corrected_muons.yaml`
- `correctedTauCollectionConfig: path/to/corrected_taus.yaml`
- `correctedPhotonCollectionConfig: path/to/corrected_photons.yaml`

**Pair-based config format**:

```yaml
inputCollection: goodJets
ptColumn: Jet_pt
etaColumn: Jet_eta
phiColumn: Jet_phi
massColumn: Jet_mass
correctedPtColumn: Jet_pt_corr_nominal
correctedMassColumn: Jet_mass_corr_nominal
outputCollection: CorrectedJets
variationMapColumn: CorrectedJets_variations
workflowConfig: cfg/corrected_jets_workflow.yaml
```

**Parameters**:

- `inputCollection`: Existing `PhysicsObjectCollection` column to correct.
- `ptColumn`, `etaColumn`, `phiColumn`, `massColumn`: Raw component columns used
  to auto-build `inputCollection` when it is omitted.
- `correctedPtColumn`: Required corrected pt branch produced by the underlying
  correction manager.
- `correctedMassColumn`: Optional corrected mass branch. Required for jets and
  fatjets when mass systematics should propagate into the corrected collection.
- `outputCollection`: Nominal corrected `PhysicsObjectCollection` column name.
- `variationMapColumn`: Optional `PhysicsObjectVariationMap` output column.
- `workflowConfig`: Optional multi-entry workflow config executed in order to
  configure `CorrectionManager` and the underlying jet/object correction
  manager.

**Notes**:

- If `inputCollection` is omitted, the plugin auto-builds an input collection
  from the raw component branches.
- `workflowConfig` rows can be gated with `sample=mc`, `sample=data`, or
  `sample=all`.
- `workflowConfig` values support `${...}` placeholders that resolve against
  top-level config keys and corrected-wrapper spec values such as
  `${correctedPtColumn}` or `${outputCollection}`.
- The plugin registers collection-level systematics with
  `SystematicManager`, so downstream code can work directly with
  `outputCollection` under systematic substitution.
- Variation collections use the same suffix convention as branch-level
  systematics: `outputCollection_systematicNameUp/Down`.

**Workflow action examples**:

```yaml
- type: setJetColumns
  ptColumn: Jet_pt
  etaColumn: Jet_eta
  phiColumn: Jet_phi
  massColumn: Jet_mass
- type: removeExistingCorrections
  rawFactorColumn: Jet_rawFactor
  sample: mc
- type: registerCorrection
  sample: mc
  name: analysis_jec_nominal
  file: ${jmeFile}
  correctionName: ${jecCompoundCorrection}
  inputVariables: Jet_area,Jet_eta,Jet_pt_raw,${rhoBranch}
- type: applyCorrectionlib
  sample: mc
  correction: analysis_jec_nominal
  inputPtColumn: Jet_pt_raw
  outputPtColumn: ${correctedPtColumn}
  applyToMass: 'true'
  inputMassColumn: Jet_mass_raw
  outputMassColumn: ${correctedMassColumn}
  inputColumns: Jet_area,Jet_eta,Jet_pt_raw,${rhoBranch}
- type: applyResolutionSmearingSystematic
  sample: mc
  correction: analysis_electron_smear
  systematicName: electron_smear
- type: applyRelativePtUncertaintySystematic
  sample: mc
  correction: analysis_electron_smear
  systematicName: electron_scale
  stringArgs: escale
- type: applyScaleResolutionSystematics
  jsonFile: ${muonScaleResolutionFile}
```

Compact actions support implicit defaults for common fields (input/output pt
columns, naming prefixes, and standard string args), so workflows only need to
specify correction-specific details.

Supported workflow action families:

- Common: `registerCorrection`, `applyCorrectionVec`, `defineRelativeUncertaintyScaleFactors`
- Compact high-level actions: `applyRelativePtUncertaintySystematic`, `applyResolutionSmearingSystematic`, `applyScaleResolutionSystematics`, `applyCorrectionlibVariation`, `applyIndexedCorrectionlibVariations`
- Jet / fatjet: `setJetColumns`, `setMETColumns`, `removeExistingCorrections`, `setRawPtColumn`, `setJERSmearingColumns`, `applyCorrection`, `applyCorrectionlib`, `applyJERSmearing`, `addVariation`, `propagateMET`, `registerSystematicSources`, `applySystematicSet`
- Electron / photon / tau: `setObjectColumns`, `setMETColumns`, `defineReproducibleGaussian`, `applyCorrection`, `applyCorrectionlib`, `applyResolutionSmearing`, `addVariation`, `propagateMET`, `registerSystematicSources`
- Muon additions: `setRochesterInputColumns`, `setScaleResolutionEventColumns`, `applyScaleAndResolution`, `applyRochesterCorrection`, `applyRochesterSystematicSet`

### Trigger Manager Configuration

**Main config option**: `triggerConfig: path/to/triggers.yaml`

**Trigger config format** (one mapping per group):
```yaml
- name: group_name
  sample: sample_name
  triggers: trig1,trig2,trig3
  triggerVetos: veto1,veto2
```

**Parameters**:
- `name`: Name for this trigger group
- `sample`: Sample identifier this group applies to
- `triggers`: Comma-separated list of trigger names (OR logic)
- `triggerVetos`: Comma-separated list of veto triggers (optional)

**Example**:
```yaml
- name: single_muon
  sample: data
  triggers: HLT_Mu24,HLT_Mu27
  triggerVetos: ''
- name: double_muon
  sample: mc
  triggers: HLT_Mu17_Mu8,HLT_Mu17_TkMu8
  triggerVetos: HLT_Mu24,HLT_Mu27
```

The trigger logic: Event passes if ANY trigger fires AND NO veto trigger fires.

### WeightManager Configuration

Create `WeightManager` from the analyzer. Declare factors and their
explicit replacements in C++ before booking any consumers. See the
[theory guide](THEORY_WEIGHTS.md) for luminosity and generator conventions.

```cpp
auto wm = WeightManager::create(analyzer);
wm->addScaleFactor("pileup_sf", "pu_weight");
wm->addScaleFactor("btag_sf", "btag_weight");
wm->addNormalization("lumi_xsec", 0.0412);  // e.g. xsec * lumi / sumWeights

// The variation family replaces the named pileup component once.
wm->addWeightVariation("pileup", "pileup_sf", "pu_weight_up", "pu_weight_down");
wm->defineNominalWeight("weight_nominal");
wm->defineVariedWeight("pileup", "up", "weight_pileup_up");
wm->defineVariedWeight("pileup", "down", "weight_pileup_down");
analyzer.getSystematicManager().registerVariationColumns(
    "weight_nominal", "pileup", "weight_pileup_up", "weight_pileup_down");
```

This example assumes the referenced columns already exist and systematics
are enabled. Use `weight_nominal` in systematic-aware histogram booking.
After `analyzer.run()` check the combined weight's sum, mean, range and
negative-event count in the output metadata and log.

### RegionManager Configuration

Declare predicates and region names in the analysis code.
```cpp
// 1. Define boolean filter columns upfront
analyzer.Define("pass_presel",  [](float pt){ return pt > 20.f; }, {"pt"});
analyzer.Define("pass_signal",  [](float mva){ return mva > 0.8f; }, {"mva"});
analyzer.Define("pass_control", [](float mva){ return mva < 0.4f; }, {"mva"});

// 2. Declare regions (parent before child)
auto rm = RegionManager::create(analyzer);
rm->declareRegion("presel",  "pass_presel");
rm->declareRegion("signal",  "pass_signal",  "presel");  // child of presel
rm->declareRegion("control", "pass_control", "presel");  // child of presel

// 3. Retrieve per-region DataFrames for histogramming
ROOT::RDF::RNode signalDf = rm->getRegionDataFrame("signal");
```

Child regions apply the full parent predicate chain. `initialize()` validates the hierarchy (no cycles, no missing parents, no duplicate names). `finalize()` writes a region-summary `TNamed` to the meta ROOT file.

### GoldenJsonManager Configuration

Applies CMS data quality certification filters against one or more golden JSON files. The filter is **automatically skipped for MC samples** — it activates for `dtype: data`, with `type: data` supported as a legacy fallback.

**Main config options**:
```yaml
# GoldenJsonManager - CMS data quality certification
GoldenJsonManager: GoldenJsonManager
goldenJsonConfig: /path/to/golden_json_list.yaml
```

**goldenJsonConfig**: Path to a YAML sequence of golden JSON file paths or a direct certification JSON payload.

**Example golden JSON list file** (`golden_json_list.yaml`):
```yaml
# CMS golden JSON files for Run2 UL
- /data/cert/Cert_271036-284044_13TeV_Legacy2016_Collisions16_JSON.txt
- /data/cert/Cert_294927-306462_13TeV_UL2017_Collisions17_JSON.txt
```

**Golden JSON file format** (standard CMS format):
```json
{"355100": [[1, 100], [150, 200]], "355101": [[1, 50]]}
```
Each key is a run number; the value is a list of `[lumi_min, lumi_max]` certified luminosity section ranges.

**Apply the filter in C++**:
```cpp
auto gjm = analyzer.getPlugin<GoldenJsonManager>("goldenJson");
gjm->applyGoldenJson();
```

| Config Key | Type | Description |
|------------|------|-------------|
| `goldenJsonConfig` | Path | Text file listing golden JSON paths, one per line |

### CutflowManager Configuration

CutflowManager cuts are registered **programmatically** in your analysis C++ code. Results are written automatically to the meta ROOT file after `analyzer->run()`.

**Main config entry**:
```yaml
# CutflowManager
# Note: CutflowManager cuts are registered programmatically.
# Results are written to the meta ROOT file automatically.
CutflowManager: CutflowManager
```

**Registered programmatically in C++**:
```cpp
// 1. Define boolean cut columns upfront (all columns needed by ANY cut
//    must exist before the first addCut() call)
analyzer->Define("pass_ptCut",  [](float pt){ return pt > 30.f; },          {"pt"});
analyzer->Define("pass_etaCut", [](float eta){ return std::abs(eta) < 2.4f; }, {"eta"});

// 2. Register cuts (also applies each filter to the dataframe)
auto cfm = analyzer.getPlugin<CutflowManager>("cutflow");
cfm->addCut("ptCut",  "pass_ptCut");
cfm->addCut("etaCut", "pass_etaCut");

// 3. (Optional) bind to a RegionManager for per-region cutflows
cfm->bindToRegionManager(analyzer->getPlugin<RegionManager>("regions"));
```

**Outputs written to the meta ROOT file**:
- `cutflow` — `TH1D` with sequential event counts after each cut
- `cutflow_nminus1` — `TH1D` with N-1 counts (all cuts except one applied)
- `cutflow_regions` — `TH2D` (regions × cuts) when a RegionManager is bound

## Analysis YAML Configuration

YAML is the standard format for worker settings and configuration records. A
worker file is a mapping. Each referenced file uses the document shape expected
by its consumer. For example, `histogramConfig` names a sequence of histogram
records and `saveConfig` names a sequence of output columns.

```yaml
threads: 1
treeList: [Events]
histogramConfig: cfg/histograms.yaml
saveConfig: cfg/columns.yaml
```

New production jobs stage YAML worker configs. For document shapes, path
resolution and explicit conversion of saved text configurations, see
[Native YAML configuration and migration](YAML_CONFIG_SUPPORT.md).

## Advanced Configuration

### Systematics

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `enableSystematics` | Boolean | `true` | Enable systematic registration and propagation throughout the framework. Set to `false` for a nominal-only graph; registrations, varied definitions, varied selection masks, and systematic histogram axes are disabled. |
| `strictSystematics` | Boolean | `false` | Reject new producers that collide with existing columns and changes to consumed variation mappings. See [strict graph construction](SYSTEMATIC_AUTHORING.md#enable-strict-graph-construction). |

### Histogram Backend

`NDHistogramManager` supports two histogram backends:

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `histogramBackend` | String | `"boost"` | Histogram backend: `"root"` or `"boost"` (Boost.Histogram). Both persist THnSparseF. |
| `histogramDenseLimitMiB` | Non-negative integer | `0` | Dense accumulator budget per histogram, summed over all RDF slots and including flow cells. Default `0` forces sparse accumulation. This is not a process-wide memory cap. |
| `histogramBoostPrecision` | String | `"float"` | Boost contents: `"float"` for ROOT-compatible float contents with double sumw2 and ROOT bin lookup, or explicit `"double"` for double weighted sums. |
| `histogramBoostSparseBackend` | String | `"map"` | Boost sparse container: `"map"` uses `std::unordered_map`; `"flat"` uses `boost::unordered_flat_map` when its header is available. |
| `histogramSystematics` | Boolean | `true` | Enable histogram systematic variations and auto-detect complete `baseVariable_nameUp` / `baseVariable_nameDown` column pairs. Set to `false` for nominal-only histograms. |
| `histogramShareCollectionTransport` | Boolean (`true` / `false`) | `false` | Experimental packed-histogram optimization: share scalar broadcasts and collection fill counts for exact matching input/reference columns within one booking call. No sharing across booking calls or unrelated collections. Sustained performance acceptance is deferred. |

**ROOT backend** (`"root"`, explicit override): stores mergeable `THnSparseF` objects in
the meta ROOT output file, including axis labels and exact bin edges. The
manifest-driven merge task combines these objects with `hadd`, then writes the
reconstructed `TH1F` objects alongside them for downstream plotting and
datacard tools. For manual merges, run
`python core/python/extract_nd_histograms.py merged.root` after `hadd`.

**Boost.Histogram backend** (`"boost"`, default): stores histograms in-memory using
Boost.Histogram during the event loop, then converts to the same mergeable
`THnSparseF` format for output. Regular-axis histograms use dense weighted
arrays or sparse weighted maps. With explicit double precision,
variable-width observables use the ROOT action. The default float precision
uses a custom accumulator with float contents and double sumw2, plus ROOT's
axis lookup for both regular and variable bins. Dense float storage uses
separate arrays (12 bytes per cell), avoiding structure padding. The explicit
double option accumulates contents in double and rounds to float at export;
negative-weight cancellations can therefore differ from ROOT.

```yaml
# Default: ROOT-compatible float arithmetic, sparse standard map
histogramBackend: boost
histogramBoostPrecision: float
histogramBoostSparseBackend: map
histogramDenseLimitMiB: 0

# To restore ROOT accumulation with the former dense budget, instead use:
# histogramBackend=root
# histogramDenseLimitMiB=64
```

Both backends produce the same output format. Both retain flow bins and
double sumw2. Numerical agreement must be checked before changing a backend.
Set `RDF_HISTOGRAM_PROFILE=1` to report each action's storage choice, estimated
dense bytes, occupied output bins, and finalization CPU/wall time.
At metadata save time, Boost sparse actions warn once per histogram when
tracked container allocations observed during finalization exceed the dense
array estimate across the same slots. The warning includes the file/histogram,
both byte counts, and the dense-budget override. See
[storage accounting and its limits](CONFIG_HISTOGRAMS.md#storage-selection-and-output).

### Counter Service

Track event counts and weight sums per sample.

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `enableCounters` | Boolean | `false` | Enable the CounterService |
| `counterWeightBranch` | String | (empty) | Column name for per-event weights (e.g., `genWeight`) |
| `counterIntWeightBranch` | String | (empty) | Column name for an integer event category (e.g., a stitching code) |
| `counterIntWeightBranchNBins` | Integer | `10` | Number of bins for automatic integer-category booking |
| `counterIntWeightBranchMin` | Number | `-0.5` | Lower edge for automatic integer-category booking |
| `counterIntWeightBranchMax` | Number | `9.5` | Upper edge for automatic integer-category booking |

**When enabled**, the CounterService logs:
- Total entries per sample
- Sum of `counterWeightBranch` (if set)
- Sum of `counterIntWeightBranch` (if set)

**For integer categories**, a histogram is written to the metadata file:
- Name: `counter_intWeightSum_<sample>`
- X-axis: Integer values from `counterIntWeightBranch`
- Bin content: Sum of `counterWeightBranch` for events with that integer value
- Signed companion: `counter_intWeightSignSum_<sample>` with the signed event count

The automatic booking defaults to integer IDs `0` through `9`. Configure the
bin count and range when a classifier uses a different valid-ID range. An
analysis that needs a custom underflow or invalid-event policy should define
and filter its integer branch explicitly before calling
`Analyzer::bookCounterIntHistogram`.

**Example**:
```yaml
enableCounters: true
counterWeightBranch: genWeight
counterIntWeightBranch: stitchWeight
```

### CMS generator-weight basis

For MC datasets, the manifest field `generator_weight_mode` selects the raw
generator-weight factor and normalization denominator. It defaults to `sign`:
the event factor is `sign(genWeight)` and the denominator is
`sum(sign(genWeight))`. Set it to `full` to use `genWeight` and
`sum(genWeight)` instead. Job preparation writes the selected mode to
`genWeightMode` in each MC job config. Downstream consumers calculate the
normalization from the counters in their input files; skim monitoring does not
collect a separate normalization result. Keep `counterWeightBranch=genWeight`
when collecting these normalization counters so the selected totals use the
generator-weight branch.

`setupCmsGenWeights()` applies this basis to the nominal generator-weight
column and its LHE, PDF, and parton-shower variations. Weight Up/Down columns
use the same nominal sample normalization, so their yield changes are retained.
Data jobs do not use this MC-only setting.

`genWeightEnableIsr` and `genWeightEnableFsr` independently select the ISR and
FSR pairs from `PSWeight`; both default to `true` and take effect when
`genWeightEnablePs` is enabled. The ISR pair is `ps_isr2_fsr1` /
`ps_isr0p5_fsr1`, and the FSR pair is `ps_isr1_fsr2` /
`ps_isr1_fsr0p5`.

### Generator and theory configuration

The [generator and theory guide](THEORY_WEIGHTS.md) is the reference for
`genWeightMode`, family switches, branch and nominal-column names, PDF member
IDs/counts and αs offsets. The event author chooses applicability and
correlations. Materialize and inspect the members before booking histograms.

### Custom ROOT Dictionaries

For processing custom C++ objects (e.g., MiniAOD-style classes), you can build ROOT dictionaries.

Configure via CMake cache variables:
```bash
cmake -S . -B build \
  -DRDF_CUSTOM_DICT_HEADERS="/path/to/MyEvent.h;/path/to/MyObject.h" \
  -DRDF_CUSTOM_DICT_LINKDEF="/path/to/MyLinkDef.h" \
  -DRDF_CUSTOM_DICT_INCLUDE_DIRS="/path/to/include" \
  -DRDF_CUSTOM_DICT_SOURCES="/path/to/src/MyEvent.cc" \
  -DRDF_CUSTOM_DICT_TARGET="MyCustomDict"
```

The dictionary is built and linked into the core library automatically.

## Configuration File Format

Use a YAML mapping for the main configuration and for scalar constants. YAML
sequences represent collections of files or records. Comments begin with
`#`. Quote leading wildcards, and use `true` or `false` for Boolean options.

```yaml
saveFile: output.root
fileList: [file1.root, file2.root]
antiglobs: [temp, test, debug]
enableSkim: true
```

See the [YAML migration guide](YAML_CONFIG_SUPPORT.md) for the schemas of
referenced files, the conversion command, and compatibility with prepared jobs.

### Path Handling

- Relative paths used as configuration-file references are first checked relative to the working directory, then resolved relative to the main config file's directory if not found.
- Input and output paths are generally passed through as written and are interpreted by their consumers; check the analysis working-directory convention when they are relative.
- `DataManager` applies the same config-path resolution to referenced float and integer constant files.
- Unless `metaFile` is set explicitly, the ROOT metadata/histogram path is derived from `saveFile` by inserting `_meta` before its extension (for example, `output.root` becomes `output_meta.root`).
- XRootD URLs are supported for remote file access: `root://server//path/file.root`
- EOS paths: `root://eospublic.cern.ch//eos/path/file.root`

## Example Configurations

### Minimal Configuration

```yaml
# Input
fileList: /data/input.root

# Output
saveFile: output.root

# Basic settings
threads: 4
```

### Full Analysis Configuration

```yaml
# ============== I/O Configuration ==============
fileList: root://xrootd.server//path/data1.root,root://xrootd.server//path/data2.root
saveFile: output/analysis_output.root
metaFile: output/histograms.root
saveDirectory: temp/
saveTree: Events
treeList: CollectionTree,Events

# ============== Performance ==============
threads: 8
batch: false

# ============== Output Selection ==============
saveConfig: cfg/output_branches.yaml

# ============== Helpers ==============
floatConfig: cfg/constants.yaml
intConfig: cfg/int_constants.yaml
aliasConfig: cfg/aliases.yaml
optionalBranchesConfig: cfg/optional.yaml

# ============== Plugins ==============
bdtConfig: cfg/bdts.yaml
onnxConfig: cfg/onnx_models.yaml
correctionConfig: cfg/corrections.yaml
triggerConfig: cfg/triggers.yaml

# ============== Counters ==============
enableCounters: true
counterWeightBranch: genWeight
counterIntWeightBranch: stitchCode

# ============== File Filtering ==============
antiglobs: test,debug,temp
globs: DAOD,PHYSLITE
```

### HTCondor Batch Configuration

```yaml
# Input from DAS/Rucio (one file per job)
fileList: root://xrootd//path/input_%(jobnumber)s.root

# Output to EOS
saveFile: root://eosuser.cern.ch//eos/user/u/username/output_%(jobnumber)s.root
metaFile: root://eosuser.cern.ch//eos/user/u/username/hists_%(jobnumber)s.root

# Batch mode (no progress bars)
batch: true
threads: -1

# Analysis config
saveConfig: cfg/branches.yaml
bdtConfig: cfg/bdts.yaml
correctionConfig: cfg/corrections.yaml
```

## Configuration Best Practices

1. **Organize by sections**: Group related options together with comments
2. **Use descriptive names**: Make config files self-documenting
3. **Separate plugin configs**: Keep plugin configurations in separate files
4. **Version control**: Track configurations in Git alongside your analysis code
5. **Document special values**: Add comments explaining non-obvious settings
6. **Test incrementally**: Start with minimal configs and add complexity gradually
7. **Use relative paths**: Makes configs portable across systems
8. **Template configs**: Create templates for common analysis patterns

## Debugging Configuration Issues

### Enable verbose output

Add to your C++ code:
```cpp
configProvider->dump();  // Print all loaded configuration
```

### Check loaded values

```cpp
std::cout << "saveFile: " << configProvider->get("saveFile") << std::endl;
```

### Validate plugin configs

Ensure plugin config files exist and are readable:
```bash
ls -l cfg/*.yaml
```

### Common mistakes

- Missing required options (`saveFile`, `fileList`)
- Incorrect file paths (check working directory)
- Malformed plugin config lines (missing parameters)
- Type mismatches (string where boolean expected)
- Comma in paths (interpreted as multi-value separator)

## See Also

- [GETTING_STARTED.md](GETTING_STARTED.md) - Quick start guide
- [ANALYSIS_GUIDE.md](ANALYSIS_GUIDE.md) - Building analyses
- [API_REFERENCE.md](API_REFERENCE.md) - C++ API documentation
- [CONFIGURATION_VALIDATION.md](CONFIGURATION_VALIDATION.md) - YAML config schema and validation
- [NUISANCE_GROUPS.md](NUISANCE_GROUPS.md) - Systematic nuisance group configuration
- [PHYSICS_OBJECTS.md](PHYSICS_OBJECTS.md) - Physics object collection reference

### Experimental conditional correction evaluation

* `correctionDeferInactiveInputs: true` reads each conditional correction's activation column before requesting the numeric input pack. An inactive route returns the neutral correction weight of one.
* `correctionReuseBinnedLookups: true` prepares compatible groups of conditional scalar corrections with fixed string arguments, identical one-dimensional binning at each level, and constant leaves. The group reuses the selected bin in a slot across outputs at identical coordinates. Other payloads are evaluated by the ordinary correction evaluator.

### Calibration runtime failure policy

| Key | Type | Default | Scope and accepted values |
| --- | --- | --- | --- |
| `calibrationFailurePolicy` | String | `error` | Covers unexpected Core correctionlib lookup failures and invalid Core fixed-WP tagging ratios. Stops the worker with the correction/input or weight/object context. Explicit `warn-unity` restores the historical warning and fallback for covered failures. Other values fail during setup. The resolved value is recorded as `framework.calibration_failure_policy` in job provenance. |

Both modes honor successful payload-defined flow, clamping and category
defaults. For categorical labels that must be explicitly present use
`CorrectionManager::requireCategoryKeys` at setup. Nonfinite correctionlib
results fail in both modes. Empty selected collections have an intentional
weight of one. A configured but disabled correction and an evaluation failure
are distinct. The booked policy is captured in calibration provenance when
configured. The [correction catalog](CORRECTION_CATALOG.md) explains the
coverage boundary and [recovery](TROUBLESHOOTING.md#corrections-and-event-weights).
