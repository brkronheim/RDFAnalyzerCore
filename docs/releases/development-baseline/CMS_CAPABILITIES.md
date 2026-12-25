# CMS capability inventory for Core development baseline

This record describes an unpublished development candidate. See the [cumulative v1.2.0 release notes](../v1.2.0/RELEASE_NOTES.md).

Core development baseline pairs with RDFAnalyzerCMS 1.1.0 at Core extension API level 1.
The coordinated [extension lock](https://github.com/brkronheim/RDFAnalyzerCore/blob/v1.1.0/extensions/cms.lock.json)
carries forward the v1.1.0 pin. The campaign rows follow `CmsYearRegistry::load`
and `loadEgammaTau` at the locally inspected CMS revision `3f4712aea1bb`.
The [qualification record](QUALIFICATION.md#cms-release-gate) tracks the
outstanding exact-lock source and build verification. These rows inventory
implemented recipes and configured keys. Payload availability depends on
the selected revision and whether the worker can read it.

## NanoAOD coverage

| Campaign and format | Built-in route | Limits to check |
| --- | --- | --- |
| 2016 UL pre/post-VFP, 2017 UL, 2018 UL, v9 | Standard era settings. EGM/DeepTau recipe matches v9. | Electron and photon nominal EGM calibration comes from NanoAOD. Run 2 unmatched Rochester uses the scale-only path. |
| Same Run 2 UL eras, v15 | Explicit EGM/DeepTau v15 registry. Branch compatibility utilities. | Standard era defaults still point several POGs to the v9 registry. Check and override each payload that needs a campaign-specific version. |
| Summer22/22EE and Summer23/23BPix, v12 | Standard era settings and campaign-specific EGM/DeepTau recipes. | Data period and recipe selection affect JEC, cleaning and trigger coverage. |
| Summer24, 2024 reprocessing/prompt, v15 | Standard era settings and campaign-specific EGM/DeepTau recipes. | Select the data period and trigger category, and verify scale factors for the selected working points. |
| 2025 Prompt, v15 | Separate electron, photon and DeepTau registrations. | The general era stack has no built-in 2025 entry. Supply and qualify other calibrations explicitly. |
| 2026 Prompt, v15 | Separate electron and photon registrations. | The EGM efficiency coverage is narrower. The registry omits tau, prompt photon veto SF, and the electron reconstruction SF exercised for earlier campaigns. |

## Physics coverage

| Task | Core alone | CMS extension and external resources |
| --- | --- | --- |
| Reconstructed and generator objects | Typed four-vector collections, original indices, matching, selections, overlap removal, candidate construction and generic STXS helpers. | NanoAOD compatibility aliases and CMS helpers for AK4 and AK8 jets, muons, electrons, photons, taus, and generator particles. Input branches and generator matching depend on the campaign. |
| Energy scale and resolution | Generic correctionlib evaluation and typed graph propagation. | Campaign JEC/JER and JES source groups, Rochester or Run 3 muon scale/resolution, electron and photon scale/smearing, tau TES and electron-to-tau fake energy scale where registered. AK8 four-vector JEC/JER is distinct from soft-drop mass and tagger calibration. |
| ID, isolation and trigger SF | Weight products, selected-component replacement and efficiency measurement. | Campaign muon ID/isolation and single-muon trigger recipes, electron reconstruction/ID, photon ID/veto and DeepTau VSjet/VSe/VSmu where registered. Trigger ORs and channels outside the available recipes need efficiencies measured for the analysis selection or an appropriate external payload. |
| Tagging | Generic fixed-working-point and shape evaluation, efficiency maps and pass/fail weights. | Campaign-dependent b and c tagging and relevant tagger working points. Run 2 continuous c-tagging needs the matching explicit payload. Run 3 continuous c-tagging is outside the calibrated coverage. Fixed-WP pass/fail needs efficiencies for the selected jets. |
| MET and recoil | Four-vector and dependency-aware graph operations. | PF/PUPPI correction helpers, configurable XY, and Run 3 raw Type-1 PUPPI recomputation including supported jet/object recoil and stored unclustered shifts. The analysis chooses recoil masks and constituent accounting. |
| Pileup and generator weights | Signed weight products, normalization counters, configurable LHE scale, PDF replicas, alpha-s and parton shower weights. | Campaign pileup payloads, NanoAOD conventions and compatibility helpers. Generator weight ordering, normalization and valid PDF or scale members are sample-specific. |
| Event cleaning and triggers | Generic trigger selection, filter masks, cutflow, and variation-aware selection. | Golden luminosity masks, MET filters, jet veto maps, HEM policy and era trigger lists. Data menus, certification JSON, run ranges and object matching are analysis inputs. |
| Systematic variations | Paired and explicit labels, kinematic/weight dependencies, region migration, inference propagation, weighted histogram axes, nuisance template preparation. | Concrete uncertainties depend on the helper, working point, era and payload. Expected examples include JES/JER, muon momentum, EGM scale/smearing, tau energy and ID, MET unclustered, pileup and efficiency SFs. Define correlations and applicability at analysis and fit level. |

The paired v1.1.0 qualification exercised selected central correctionlib values,
schemas, migration and MET balance. Those checks cover specific inputs and
prescriptions. A registered recipe and a readable payload establish software
availability. Experimental validity comes from the relevant CMS POG guidance
and analysis-specific closure. Central payload files and CMS source are
available through their respective authorized services. The Core repository
ships this inventory and generic public tooling.

See [v1.1.0 physics qualification](../v1.1.0/QUALIFICATION.md#cms-corrections-and-met),
[development baseline qualification](QUALIFICATION.md), and
[CMS installation and access](../../CMS_EXTENSION.md).
