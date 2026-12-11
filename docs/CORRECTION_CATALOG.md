# Object corrections and event weights

This inventory describes the CMS extension revision selected by
`extensions/cms.lock.json`. Start by identifying the input NanoAOD campaign,
the object algorithm, and whether the sample is data or simulation. The
registry includes Run 2 UL 2016 pre/post VFP, 2017 and 2018, plus Run 3
2022 pre/post EE, 2023 pre/post BPix and 2024. A registry era does not
guarantee support for each payload or NanoAOD version. Use the split era
and check the resolved settings before processing.

**Workflow** means the CMS stack selects and wires an implemented recipe
when its inputs are available. **Native primitive** means C++ provides an
operation and the analysis chooses and wires the payload. **Generic** means
the existing correctionlib interface evaluates an explicit payload without
choosing a CMS prescription. **Absent** means there is no dedicated recipe
at the pinned revision. The validation column describes execution in the
onboarding work. [Native recipes](tutorials/CMS_NATIVE_RECIPES.md) ·
[Python recipes](tutorials/CMS_OBJECTS.md).

## Capabilities in the qualified local CMS revision

The baseline matrix below applies to the published extension lock. With the
qualified local CMS revision `b14579947454b8db7162621a4073b7e326ce3d87`,
the following rows supersede the corresponding published-lock entries.
Compare `git -C extensions/cms rev-parse HEAD` with the revision you built.

| Operation | Native interface and inputs | Variations, Python and evidence |
| --- | --- | --- |
| Photon energy scale on Summer22 preEE v12 data | Enable `applyPhotonCorrections` with the explicit EGM scale payload and supercluster eta. The native recipe uses `EGMScale_PhoPTsplit_2022preEE` with `syst, pt, r9, ScEta` and exposes `Photon_pt_corr_nominal` and `CorrectedPhotons`. | `PhotonScale` uses `scale_up/down` around `scale`. Validated against direct payload evaluation on a controlled fixture. Python can use generic evaluation. The typed CMS facade has no equivalent workflow. |
| Tau energy scale on Summer22 preEE v12 simulation | Enable `applyTauCorrections` and set the DeepTau VSjet and VSe working points. `tau_energy_scale` uses pT, eta, decay mode, gen match, ID, both WPs and the systematic label. Outputs include `Tau_pt_corr_nominal`, `Tau_mass_corr_nominal` and `CorrectedTaus`. | `TauES` varies pT and mass together. The qualified fixture includes genuine taus and empty collections. Other generator-match categories need validation against the selected payload. Python uses generic evaluation. |
| Photon ID, CSEV and pixel veto | Use an explicit correctionlib binding in C++ or Python with the applicable selected-photon inputs. | The fixture uses `wp80` for ID and `MVA80` for veto factors. See the recipe for the distinct inputs. An ID/veto weight belongs on simulation. |
| Muon trigger SF | `CmsWeightConfig` configures the reviewed selected-muon single-path recipe. The Summer22 `IsoMu24` fixture uses signed eta from the payload contract. | The default setup checks a requested payload and key and the single selected muon contract. Compatibility multiplication over selected muons represents a product of factors. OR efficiencies need a separate prescription. |
| Tagging | Fixed-WP b/c workflows require analysis-supplied efficiencies. B-tag shape needs a compatible discriminator and source payload. Continuous c-tagging in the standard stack fails setup. | Fixed-WP b/c and b-shape were checked with real keys and controlled efficiencies. Analysis-region efficiency closure remains sample-dependent. |

See [exact native recipes and payload setup](tutorials/CMS_NATIVE_RECIPES.md#reviewed-photon-and-tau-workflows).
The native photon and tau workflow leaves MET as supplied by its independent
configured prescription. A standard photon MC smearing recipe remains
unqualified. A generic deterministic smearing primitive exists for analyses
with a reviewed resolution and random-number prescription. Groomed JMS/JMR,
subjet calibrations and large-radius SFs need explicit analysis wiring and
compatible payloads. Avoid extrapolating between algorithms or campaigns.

## Jet energy, identification and cleaning

| Correction | Interface and scope | Inputs, variations and MET | Onboarding evidence |
| --- | --- | --- | --- |
| AK4 JEC and data residuals | **Workflow** in C++ and typed Python. Era selects the jet algorithm and compound correction, including the data prescription. | Stored pT and mass, raw factor, area, eta, rho, sometimes phi/run according to schema. Derive raw kinematics before reapplying JEC. Total, reduced or full JES sources. Dedicated PUPPI MET options below. | Public UL16 input and Summer22 fixture. |
| AK4 MC JER | **Workflow** in C++ and typed Python. Nominal smearing and optional JER directions. | Resolution, SF or SF plus uncertainty payload, modern matching columns, and event identity. Uses matched and stochastic branches. Run 2 allows unmatched fallback for absent gen links. Optional matched-only HE policy is native and configuration-sensitive. | Public UL16 input and Summer22 fixture. |
| Jet veto map, jet ID, HEM and event cleaning | **Workflow** in native CMS helpers. Python typed energy recipe does not run these automatically. | Use era-correct map, selected jets, object flags and event flags. HEM treatment is 2018-specific. These change acceptance. They are not SFs or MET vector shifts. | Source inventory and existing CMS tests. |
| AK8 JEC/JER and four-vector mass | **Workflow** in C++ and typed Python, currently together with AK4. The 2024 registry derives AK8 defaults from its AK4 payload. Other eras can require explicit AK8 files and names. | Fat-jet four-vector, area, raw factor, matched `GenJetAK8` for MC, rho and event identifiers. JES/JER affect ordinary pT and four-vector mass. The AK8 correction does not drive Type-1 MET. | 2024 PUPPI AK4/AK8 payloads on a synthetic input, plus native and typed mock-payload tests. |
| AK8 groomed mass, JMS/JMR, subjets and large-R tagger SFs | **Absent** as dedicated CMS recipes. **Generic** explicit correctionlib/native composition for a suitable payload. | Select the actual groomed mass definition or subjet fields. AK8 four-vector mass scaling does not calibrate `FatJet_msoftdrop`. Configure any mass or tagging nuisances in the analysis. | Capability inspection. |

## Leptons, photons and taus

| Correction | Interface and scope | Inputs, variations and MET | Onboarding evidence |
| --- | --- | --- | --- |
| Muon Run 3 scale and smearing | **Workflow** in C++ and typed Python when the registry has the scale/resolution JSON. Scale for data and MC, additional resolution for MC. | pT, eta, phi, charge, configured tracker-layer inputs, lumi and event. Registered `MuonScale` and `MuonSmear` where supplied. Opt-in lepton shifts in native raw Type-1 PUPPI. | Summer22 MC fixture, shifted output and deterministic replay. |
| Muon Run 2 Rochester | **Native primitive** `MuonRochesterManager::applyRoccoRCorrection` with an explicit UL kFactor text file. The pinned standard stack and typed facade do not configure it automatically. | Charge, pt/eta/phi, tracker layers, optional matched gen pT and event identity. Configure correlation/directions explicitly from the analysis prescription. | Native manager tests. No Run 2 muon replay in this tutorial. |
| Electron energy scale and resolution | **Workflow** in C++ and typed Python. Run 2 NanoAOD uses input kinematics. Run 3 uses scale on data and smearing on MC, according to era/schema. | Supercluster eta from eta + deltaEtaSC, r9, pT, data run/seedGain where requested, and MC event identity. `ElectronScale` and `ElectronSmear`. Native rebuild can propagate with a fixed mask. | Summer22 MC fixture, shifted output and deterministic replay. |
| Photon energy | **Native primitive** `PhotonEnergyScaleManager` can evaluate a user-selected factor, apply pT shifts, or use explicitly configured reproducible smearing inputs. **Generic** correctionlib also exposed in Python. **Absent** as an era-selected CMS photon workflow in either language. | Declare the correct supercluster eta, pT, r9, gain/run and event inputs for the actual JSON. Supply scale factors or an explicit resolution model and register paired columns yourself. No automatic photon MET propagation. | Summer22 data-scale recipe against direct correctionlib, including both directions. Photon stochastic prescription not qualified here. |
| Photon ID, conversion-safe electron veto and pixel veto SF | **Generic** C++ or Python with explicit JSON keys and categories. No high-level photon weight recipe. Photon trigger or separate reco SF needs a reviewed payload and explicit configuration. | Selected pT/eta for ID, supercluster eta/r9 and working point for the inspected veto payloads. Multiply selected per-object SFs to form an MC event factor. Veto, ID and trigger have different semantics. | Run 3 ID against correctionlib. Veto keys inspected. |
| Tau energy scale | **Native primitive** `TauEnergyScaleManager` plus **generic** TES evaluation. There is no wired tau sequence behind the standard header's `applyTauCorrections` flag at this pin. C++ and Python can evaluate explicit factors. | Tau pT, eta, mass, decay mode, MC gen match, DeepTau ID and working points as required by JSON. Scale the four-vector pT and mass and register both directions. No automatic tau MET propagation. | Summer22 MC genuine tau fixture, nominal, shifts and empty collection. |
| Tau ID and misidentification SFs | **Generic** explicit DeepTau VSjet/VSe/VSmu and gen-match categories. No standard high-level tau weight product. | Align selected tau kinematics, decay mode, gen flavor and reviewed WPs. Use exact uncertainty keys. Some payloads default unknown systematic strings to nominal, so check category coverage and a nonzero expected shift. | Summer22 VSjet evaluated against correctionlib. |
| Tau triggers | **Generic** explicit `tau_trigger` correction from a relevant payload. **Absent** as a dedicated trigger workflow. | Path, decay mode, pt, WP, efficiency versus SF category, and uncertainty source. Select the trigger and its legs independently. | Payload schema inspected. |

## Missing transverse momentum

| Operation | Interface, inputs and propagation | Onboarding evidence |
| --- | --- | --- |
| Stored MET plus AK4 shift | **Workflow** in both routes through CMS Type-1 delta propagation. Consumes stored `PuppiMET_pt/phi` and the change from stored jets to nominal calibrated jets. JES and MC JER are propagated. | Public UL16 and Summer22 fixture. |
| Rebuild Type-1 PUPPI | **Workflow** in C++ and basic typed Python. Use `RawPuppiMET`, main jets and `CorrT1METJet`, the muon-subtracted inputs and EM fractions. Native v12 compatibility must be opted into. Jet membership is evaluated for each enabled shift. Rebuilt MET can use the stored unclustered vector directions. | Existing native tests. |
| Electron and muon MET shifts | **Workflow** option in the native rebuild when `metElectronMaskColumn` or `metMuonMaskColumn` points to a fixed original-order mask. Python typed setup does not expose these controls. This does not happen in the simpler stored-MET delta recipe. | Source and native MET tests. |
| PF versus PUPPI | Store either as scalar columns. A **native primitive** can forward a calibrated jet delta to explicitly named MET columns. There is no general raw PF Type-1 rebuild in this stack. | Scope verified in source. |
| MET XY | **Native workflow** `defineCmsMetXY` / `applyCmsMetXYShift` with explicit payload and epoch. Read its required variables and choose the PF or PUPPI prescription that matches your inputs. The legacy entry point gives no implicit Run 2/Run 3 default. | Native MET tests. No tutorial replay with an official XY payload. |
| Photon and tau propagation | **Absent** as automatic CMS recipe. A user can define an explicit transverse recoil shift with correct selected inputs and propagate it as a varied column. Treat overlap with existing Type-1 terms as part of the physics prescription. | Scope verified in source. |

## Event weights, b-tagging and c-tagging

| Weight | Available interfaces and input contract | Onboarding evidence |
| --- | --- | --- |
| Generator and luminosity normalization | **Workflow** in C++ `GenWeightManager`, or generic named product in `WeightManager` / Python `analysis.weights`. Choose full or sign-only generator weight and match the normalization denominator. | Signed tutorial weights, exact weighted bin variances and yields. |
| Pileup | **Workflow** C++ helper, **generic** Python correctionlib and weight product. Select era/luminosity period and `Pileup_nTrueInt`. Nominal, up and down. | Summer22 nominal and shifted event weights propagated into SR/CR fits. |
| Muon ID and isolation | **Workflow** native CMS selected-muon helpers. Use selected pT and eta, applicable ID and isolation WPs. No general reconstruction SF exposed by that stack. **Generic** Python evaluation supports a selected payload. | Summer22 selected-lepton fixture against direct correctionlib. |
| Electron reco and ID | **Workflow** native CMS selected-electron helpers. Provide `SelectedElectron_scEta`, `SelectedElectron_pt` and phi when required (including 2023). Uses era tokens and era-specific reco pT ranges. **Generic** Python for explicit payloads. | Summer22 selected-lepton fixture against direct correctionlib. |
| Trigger SFs | **Workflow** native configured path-specific or dimuon leg recipes where provided. The path-specific native helper multiplies selected muon factors from pT and absolute eta. Choose a compatible payload and selection. Missing path configuration can yield unity. No trigger menu or electron/photon/tau leg efficiency is inferred. **Generic** explicit payloads in both languages. | Helper tests and source inspection. |
| L1 prefiring | **Workflow** native multiplicative weights from applicable NanoAOD `L1PreFiringWeight` branches, nominal/up/down. Relevant Run 2 eras and available branches. | Source inspection. |
| B- and c-tag working points, efficiencies and fixed-WP SFs | **Workflow** native tagger and CMS weight helpers. Match discriminator, era, working point, corrected and selected jet kinematics, flavor and a reviewed MC efficiency map. Core exposes generic WP and efficiency measurement tools. Python can evaluate explicit factors and compose products. | Native helper tests. No new physics closure. |
| B-tag shape weights | **Workflow** native for payloads/taggers with a continuous prescription. Supply actual scores, kinematics, flavor and source list. Availability differs by era. Some newer payloads require an explicit compatible shape file. | Source inspection and existing tests. |
| C-tag shape weights | **Generic** explicit continuous correctionlib evaluation. The pinned standard c-tag path implements fixed WPs. A shape enum or payload field in configuration does not select a continuous c-tag evaluator. | Capability inspection. |
| Theory and custom reweighting | **Workflow** in `GenWeightManager` for configured LHE scale, PDF and parton-shower branches. Check replica layout and normalization. **Generic** scalar/vector evaluation and explicit weight replacement for generator-level reweighting, STXS factors or user-defined observables. | Core weight tests and source inspection. |

Use [native C++ recipes](tutorials/CMS_NATIVE_RECIPES.md) for the executable
examples. The [generic correctionlib guide](CORRECTION_BATCHES.md) covers
the Python interface and exact numeric/string input ordering. A payload
available on CVMFS establishes access to calibration data. The analysis
still needs a reviewed selection, working point, variation and correlation
policy for each measurement.

### Runtime correction safety

Set [`calibrationFailurePolicy: error`](CONFIG_REFERENCE.md#calibration-runtime-failure-policy)
to stop on unexpected lookup failures in Core's correction evaluator or on
invalid Core fixed-WP efficiency/SF ratios. The default `warn-unity` preserves
legacy outputs and emits reason-labelled messages. Payload-defined clamping and
defaults are respected. In particular, use `requireCategoryKeys` for categories
that should be explicit even when a JSON node provides a default. An empty
selected object collection has a product of one by construction.

An opted-in worker failure identifies inputs or the event-weight column and
jet index in the diagnostic. Check the affected job's stderr or scheduler log.
The policy is recorded in provenance. Runtime failure counts are currently
available only from logs. Direct native algorithms and specialized extension
paths that bypass these Core managers retain their own behavior. Normalization,
LHE/PDF array fallback and analysis-defined factor checks remain separate.
