# Analysis cookbook

Use these operations in an existing [signal project](tutorials/SIGNAL_PLOTS.md).
Python examples use the existing `analysis` object.

| Task | Operation |
| --- | --- |
| Histogram a NanoAOD branch | `analysis.histogram("n_jet", "nJet", 12, 0, 12)`, then `analysis.run()`. |
| Select the leading jet | Apply the quality and kinematic mask, then use `selected_pt.empty() ? -1.f : Max(selected_pt)` in a C++ expression. Keep shared indices for other fields. [Object tutorial](tutorials/SIGNAL_PLOTS.md#select-jets-and-plot-their-kinematics). |
| Select muons | `analysis.define("good_muon", "Muon_pt > 25.f && abs(Muon_eta) < 2.4f", ["Muon_pt", "Muon_eta"])`. Add the ID and isolation required by your measurement. |
| Calculate a mass | Construct two `ROOT::Math::PtEtaPhiMVector` values, add them and call `.M()`. Check the collection size before indexing. [Object tutorial](tutorials/SIGNAL_PLOTS.md#select-jets-and-plot-their-kinematics). |
| Remove overlaps in C++ | Use `jets.removeOverlap(muons, 0.4)` on two `PhysicsObjectCollection` instances. The result retains surviving jet indices. [Collections](PHYSICS_OBJECTS.md#5-overlap-removal). |
| Apply JEC/JER and MET | Use `CmsCorrections(era=era, jets=True, jes="total", met_type1=True).apply(analysis)` and consume the returned jet/MET columns. [CMS recipes](tutorials/CMS_OBJECTS.md). |
| Apply weights | Use `analysis.weights({"generator": "genWeight", "pileup": "pileup_weight_nominal"})` and use the returned nominal column in histogram booking. |
| Normalize a sample | Multiply by `lumi_pb * xsec_pb / generated_sumw` once, at filling or downstream. [Worked normalization](tutorials/WEIGHTS_AND_REGIONS.md#normalize-once). |
| Define a region | Define a bool column and call `analysis.region("sr", "pass_signal")`. Book with `region="sr"`. Define all predicates before the first region. |
| Add an uncertainty | Use `register_variation_pair` for an input column, or `weights(…, variations=…)` for a weight component. Book for each wanted label. [Working example](tutorials/WEIGHTS_AND_REGIONS.md#apply-weight-and-object-variations). |
| Render histograms | Run `rdf-plot --config signal/plots.yaml`. [Change labels, ranges and presentation](PLOTTING.md). |
| Project a varied region | Bind the histogram manager to the regions, then book. In `rdf-plot`, select the channel and set `readSystematics: true`. [Native example](tutorials/NATIVE_INFERENCE.md). |
| Add an ONNX score | Define the features, set `onnxConfig` and call `applyModel()` in C++ or `applyOnnxModel()` in Python. [Inference tutorial](tutorials/NATIVE_INFERENCE.md). |
| Measure or apply tagging efficiencies | Keep denominator and passing yields by flavor and corrected object coordinates. [Tagging workflow](TAGGER_WORKING_POINTS.md#measure-and-review-an-efficiency-map). |
| Fill theory members | Call `GenWeightManager::defineVariationWeights()` before defining the composite weight. [LHE, PDF, ISR and FSR](THEORY_WEIGHTS.md). |
| Run multiple files | Pass all paths to `python analysis.py one.root two.root` or set `AnalysisConfig(files=[...])`. Use sample-level normalization across the selected coverage. |
| Inspect a cutflow | Book `analysis.count("input")` before selections and `analysis.count("selected")` after the filter you want to count. Inspect `analysis.counts` after `run()`. For varied regions inspect their individual histogram entries. |
| Debug a missing column | Use `--inspect`, `describe(include_types=True)` and the [schema check](INPUT_SCHEMA_PREFLIGHT.md). |
| Run HTCondor | Start with the verified local [production tutorial](tutorials/PRODUCTION.md), then apply the [batch site profile](BATCH_SUBMISSION.md). |
| Build statistical templates | Run `python prepare_fit.py model.yaml` on the tutorial's nominal and shifted histograms. [Expected artifacts and diagnostics](tutorials/FIRST_FIT.md#prepare-and-inspect-templates). |
| Configure nuisance correlations | Use the same nuisance name where a parameter is shared. Use distinct names and matching Up/Down keys for independent effects. [Model recipe](tutorials/FIRST_FIT.md#read-the-model). |
| Generate a card or Rabbit model | Use the same prepared card and shapes. The [Rabbit driver](tutorials/FIRST_FIT.md#fit-with-rabbit) writes a model JSON and HDF5 tensor. |
| Run an expected fit | Use `run_fit.py --dataset asimov` with [Combine](tutorials/FIRST_FIT.md#fit-with-combine) or [Rabbit](tutorials/FIRST_FIT.md#fit-with-rabbit). |
| Read estimates and diagnostics | Read `fit.poi_results.r` in the result JSON. Inspect [prefit/postfit predictions](tutorials/FIRST_FIT.md#interpret-and-compare) and [fit failures](TROUBLESHOOTING.md#fit-failures). |

## Apply a correctionlib scale factor

For a payload with one categorical variation and one numeric input, set the
actual payload path, key and feature. This uses the native Python batch API.

```python
analysis.native.AddPlugin("corr", "CorrectionManager")
analysis.native.registerCorrection("corr", "lepton_sf", "payload.json.gz",
                                   "PayloadCorrectionKey", ["lepton_pt"])
analysis.correction_batch(
    "corr", "lepton_sf", [["nominal"], ["up"], ["down"]],
    outputs=["lepton_sf", "lepton_sf_up", "lepton_sf_down"],
)
```

Use the ordered feature and category values expected by your correction.
For per-object outputs use `vector=True` and reduce the selected-object SFs
to one event weight. Pass the resulting scalar and its directions to
`analysis.weights()`. [Batch API and vector examples](CORRECTION_BATCHES.md).
