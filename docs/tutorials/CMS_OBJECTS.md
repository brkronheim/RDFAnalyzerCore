# Apply CMS object corrections

For the full [correction capability matrix](../CORRECTION_CATALOG.md),
including photons, taus, tagging and MET XY, and for [native C++ recipes](CMS_NATIVE_RECIPES.md),
start with those resources. This page follows the typed Python interface.

From your [signal project](SIGNAL_PLOTS.md), activate the CMS-enabled
installation and check it with `python -m rdfanalysis doctor --cms`.
This checkpoint applies AK4 jet energy corrections (JEC), simulation jet
energy resolution smearing (JER), and Type-1 PUPPI MET. It plots the NanoAOD
input kinematics, the corrected nominal kinematics, and the varied kinematics
under the same jet selection.

## Correct and plot the signal

Run from the directory with `analysis.py` and `inputs/signal.root`. The
synthetic input includes the branches required by the Summer22 simulation
recipe. This example loads the actual 2022 pre-EE payload and exercises the
same native correction code used for NanoAOD. The synthetic events and the
selection are for demonstration.

```bash
python analysis.py inputs/signal.root --stage objects --weight gen \
  --cms-era 22pre --met --output corrected
rdf-plot --config corrected/plots.yaml --report corrected/plots/report.yaml
```

Open `corrected/plots/leading_jet_pt.png` and `corrected/plots/met.png`.
Their overlays include the NanoAOD input, corrected nominal, total JES
up/down and JER up/down. `dijet_mass.pdf` uses the corrected four-vectors.
Labels `totalUp`, `totalDown`, `jerUp`, and `jerDown` come from the
configured graph. ROOT stores the corresponding histograms in
`corrected/events.metadata.root:python_histograms`. The console prints the
resolved era (`2022_preEE`), data/MC mode, JME file, output columns, labels
and histogram counts. Record those values and the checksum of the payload used.

![Raw, corrected and varied leading jet transverse momentum](assets/corrected-jet-pt.png)

For a real signal sample, replace the input and select its actual simulation
campaign and NanoAOD version. `22pre` means Summer22 pre-EE with the
NanoAODv12 recipe shown here. `22post` selects a different campaign.
Check the registry before using a new era or a reprocessed NanoAOD. The
built-in base on CERN CVMFS is `/cvmfs/cms-griddata.cern.ch/cat/metadata`.
The resolved path for this recipe ends in
`JME/Run3-22CDSep23-Summer22-NanoAODv12/latest/jet_jerc.json.gz`.
Pin and keep a checked copy for a reproducible measurement. At a site with
mirrored payloads, pass `--cms-registry` with a reviewed YAML registry or
`--cms-overrides` with a JSON mapping of native setting names to strings.
Using only a new JSON path works when the correction names inside still match
the registry. For example:

```json
{"jmeFile": "/absolute/payloads/jet_jerc.json.gz"}
```

Use a matching local payload with the same campaign and input schema. See the
[CMS extension registry and correction reference](../CMS_EXTENSION.md) and
[jet calibrations](../JET_ENERGY_CORRECTIONS.md) for each era and algorithm.
The native Core evaluation policy also applies to Python. See
[what the strict default covers](../CORRECTION_CATALOG.md#runtime-correction-safety).

### Correct the public signal file

If you ran the [public ZH example](SIGNAL_PLOTS.md#plot-a-branch) in the same
shell, use the post-VFP UL 2016 NanoAODv9 recipe with that file:

```bash
python analysis.py "$public_signal" --stage objects --weight gen \
  --cms-era 2016post --met --sample "CMS Open Data ZH" --output public-corrected
rdf-plot --config public-corrected/plots.yaml
```

The run resolves `2016_PostVFP` and the
`JME/Run2-2016postVFP-UL-NanoAODv9/latest/jet_jerc.json.gz` payload.
Expect 44 entries for MET and 34 entries for selected leading jet pT in this
file. For different data or MC campaigns use the corresponding payload and
confirm the supported input recipe. See the
[public sample record](https://opendata.cern.ch/record/74114).

## Minimal usage in your analysis

Initialize once before defining any corrected selections. These are corrections
to object kinematics. Define pileup, efficiency and tagging weights separately.

```python
from rdfanalysis import Analysis, AnalysisConfig
from rdfanalyzer_cms import CmsCorrections

analysis = Analysis(AnalysisConfig(
    files=["inputs/signal.root"], output="cms-jets.root",
    skim=False, persist_histograms=True,
))
recipe = CmsCorrections(era="22pre", is_data=False, jets=True, jes="total",
                        jer_systematics=True, met_type1=True)
recipe.validate("assets").raise_if_invalid()
columns = recipe.apply(analysis)
pt = columns["jet_pt"]
analysis.define("leading_pt", f"{pt}.empty() ? -1.f : Max({pt})", [pt])
analysis.define("pass_jet", "leading_pt > 30.f", ["leading_pt"])
for label in analysis.variation_labels:
    analysis.histogram(f"leading_jet_pt_{label}", "leading_pt", 25, 0, 250,
                       selection="pass_jet", variation=label)
analysis.run()
```

For data, select its actual era, set `is_data=True`, and use unit event weights.
JEC includes the applicable data residual prescription. Nominal JER smearing
is for simulation, including with `jer_systematics=False`. Choose which data
or simulation variations to produce according to your analysis. If you set
`dtype` in `AnalysisConfig.options`, it must agree with `is_data`.

### Recipe checklist

The options below are arguments to the same `CmsCorrections` constructor.
Set all desired options in one call and use the returned column names in your
definitions. The [extension's Python reference](https://gitlab.cern.ch/bkronhei/RDFAnalyzerCMS/-/blob/1ec1a22a8f42ddd49fd7e27bb46a328d95d8bb51/docs/PYTHON_AUTHORING.md)
documents the pinned API.

| Operation | What to configure and check |
| --- | --- |
| AK4 energy | `jets=True, jes="total"`. Include `Jet_{pt,eta,phi,mass,area,rawFactor}` and the era-specific density branch. Supply run information for run-dependent data recipes. MC matching uses `Jet_genJetIdx` and `GenJet_{pt,eta,phi}`, and smearing needs `event`. Use the `jet_pt` and `jet_mass` handles. Input NanoAOD `Jet_pt` can already contain a calibration. The recipe undoes it using `Jet_rawFactor` before applying the selected JEC. |
| AK8 energy and mass | `jets=True, fat_jets=True`. Supply the corresponding `FatJet` kinematics, area, raw factor and gen-matching inputs, and the AK8 JME payload. Use `fat_jet_pt` and `fat_jet_mass`. The JEC/JER path propagates jet four-vector mass. Groomed mass JMS/JMR and tagger mass calibrations require a separate prescription. Inspect the actual AK8/AK4 family correlations. |
| Muon momentum | `jets=False, muons=True`. Use Run 3 with the registry's scale/resolution JSON. Supply `Muon_{pt,eta,phi,mass,charge}`, plus per-event identifiers and the inputs expected by the selected scale and resolution recipe. Use `muon_pt`. The physical `Muon_mass` is retained. Inspect `MuonScale` and `MuonSmear` families where emitted. Run 2 Rochester uses the separate native workflow, with the correct text payload and tracker-layer/matching inputs. |
| Electron energy | `jets=False, electrons=True`. Run 3 data scale uses the selected EGM payload with run, seed gain, r9 and supercluster eta (typically `Electron_eta + Electron_deltaEtaSC`). MC uses resolution smearing and event identity. Supply the full electron four-vector. Use `electron_pt` and `electron_mass`, and inspect `ElectronScale` and `ElectronSmear`. Run 2 NanoAOD uses the extension's identity prescription because those input kinematics include the calibration. |
| MET | `jets=True, met_type1=True` propagates the jet change from NanoAOD input to the corrected jets using `PuppiMET_{pt,phi}`. Use `met_pt` and `met_phi`. A raw Type-1 rebuild uses `rebuild_puppi_met=True` with additional raw MET and low-pT jet inputs for its recipe. Check the [MET inputs and prescription](../JET_ENERGY_CORRECTIONS.md) before choosing a rebuild. |
| Photons | The typed CMS workflow has no photon recipe. Use a reviewed payload through the generic Python interface or the [native photon energy manager](CMS_NATIVE_RECIPES.md#photon-energy-photon-id-tau-energy-and-tau-id). |

For C++ configurations, use the [native CMS stack recipe](../CMS_STANDARD_STACK.md)
with `CmsYearRegistry`, `CmsCorrectionConfig` and the correction-workflow
helpers. The C++ `PhysicsObjectCollection` can wrap aligned kinematics after
the correction step or consume the corrected collections supplied by CMS.
[Object selections, overlap removal and four-vectors](../PHYSICS_OBJECTS.md).

### Weight corrections in simulation

The typed Python correction call above configures kinematics. For the native
CMS weight recipes, use these controls on the `CmsWeightConfig` from the
[standard stack](../CMS_STANDARD_STACK.md), with its `yearSettings` and
`isMC=true`. Define selected objects before their event weight products.
Choose working points, payload inputs and nuisance names for your analysis.

| Weight | Inputs and representative outputs |
| --- | --- |
| Pileup | `applyPileupWeights = true` uses `Pileup_nTrueInt` and the era's luminosity POG payload. Inspect `pileup_weight_nominal/up/down`. |
| Lepton efficiency | `applyMuonScaleFactors` and `applyElectronScaleFactors` use selected lepton kinematics, identification/isolation or reconstruction working points, and the MUO/EGM payloads. Inspect `muon_id_weight_nominal`, `muon_iso_weight_nominal`, `electron_id_weight_nominal`, `electron_reco_weight_nominal` and their configured shifts. |
| Trigger efficiency | `applyTriggerScaleFactors = true` uses configured lepton trigger SF recipes. Match the trigger paths, kinematics, working point and era to your selection. Inspect `trig_sf_nominal/up/down`. Trigger acceptance and efficiency weights are separate operations. |
| Jet tagging | `applyBTagScaleFactors` or `applyCTagScaleFactors` requires the matching correction/working-point setup and selected jets with flavor and discriminant information. Fixed-WP event reweighting also needs appropriate efficiencies. Inspect `btag_weight_nominal` or `ctag_weight_nominal` and the available sources. [Tagger working points](../TAGGER_WORKING_POINTS.md). |

For analysis-specific Python SFs, use
[the correctionlib recipe](../COOKBOOK.md#apply-a-correctionlib-scale-factor)
and feed the scalar result into `analysis.weights()`. The
[weights tutorial](WEIGHTS_AND_REGIONS.md) shows how to register component
replacements without applying the same correction twice.

## Verify variation-dependent selections

Use the returned jet pT and mass columns before selecting objects or defining
regions. Keep the graph able to evaluate shifted selections for events near
threshold. A nominal-only event filter on corrected jets upstream of the
varied region could remove events that should enter on an up shift. Use the
named `selection=` or `region=` for varied histograms and compare their
counts, bin contents and sumw2. Asymmetry and changes in acceptance can be
physical. The tutorial writes raw, nominal and varied histograms separately
so you can inspect each directly. The same events contribute to multiple
curves, so their statistical errors are correlated.

A missing payload or a branch mismatch should fail at setup. Read the resolved
path and missing branch name, inspect `--inspect` on a small file, and check
the campaign, recipe and reader types before rerunning. See
[troubleshooting](../TROUBLESHOOTING.md) and
[weights, systematics and regions](WEIGHTS_AND_REGIONS.md).
