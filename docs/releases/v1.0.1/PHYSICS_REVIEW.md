# CMS prescription review for v1.0.1

The release candidate preserves tested recipes and their documented input
contracts. Use the questions below to decide whether any additional recipe
is required before publication. Payload fields describe an evaluator.
They do not establish object selection, correlation or event combination.

| Operation and campaign | Inspected implementation and payload | Decision needed |
| --- | --- | --- |
| Photon MC energy, Summer22 preEE NanoAODv12 | The native paired stack qualifies the data scale. `photonSS_EtDependent.json.gz` has `SmearAndSyst` and `EGMSmearAndSyst_PhoPT_2022`, with string `syst` and real pT, r9 and ScEta. They expose `smear`, `smear_up/down`, `scale_up/down`, `escale` and `esmear`. The existing primitive can reuse an event/object random term. The accessible EGM material identifies the family. The full campaign-specific instruction was inaccessible. | If MC photons are required, supply the approved nominal multiplier, the relationship of the split-pT scale to MC smearing, the variation parameters and the shared random seed convention. Independent draws can inflate apparent template changes. |
| Photon/tau recoil, Run 3 v12 PUPPI MET | Stored Type-1 delta uses stored jet kinematics. The raw-PUPPI rebuild has native low-pT jets, muon subtraction and opt-in electron/muon masks. It has no photon/tau shift or recoil payload. The NanoAOD workbook describes stored Type-1 and the muon-subtracted jet contract. | Specify selected photon/tau masks and which baseline vector is subtracted, including jet overlap. A possible extension would subtract `sum(pT_corrected - pT_reference)` vectorially on a reviewed independent object set. Counting an object through both this sum and a jet term biases MET. |
| Tau energy and efficiency, Summer22 v12 DeepTau2018v2p5 | Native TES uses `tau_energy_scale(pt:real, eta:real, dm:int, genmatch:int, id:string, wp:string, wp_VSe:string, syst:string)`, with `nom/up/down`. The genuine-tau fixture tests pT/mass and variations. `DeepTau2018v2p5VSe` uses eta, dm, genmatch, WP and syst. `VSmu` uses eta, genmatch, WP and syst. Both use `nom/up/down`. `VSjet` adds pT, `wp_VSe` and a string `flag`; its DM and pT modes have different systematic categories and default nodes. `tau_trigger` exposes real pT, int dm and string trigger/WP/correction type/systematic. | Specify the genuine/fake categories, WP combination, measurement mode, selected tau population and source correlations. The generic evaluator is appropriate for an explicitly selected case. Guessing a systematic category can silently return nominal from a payload default. |
| AK4 continuous c-tagging | Summer22 v12 `ctagging.json.gz` has fixed-WP `deepJet_light/wc/tnp` and analogous ParticleNet and RobustParticleTransformer entries. They read string systematic/WP, int flavor, real absolute eta and pT. UL18 v9 provides `deepJet_shape` / `deepCSV_shape` with string systematic, int flavor, real CvL/CvB. The native standard stack rejects a continuous request. The CMS differential calibration publication establishes method, not the applicability of a Run 2 payload to Run 3. | If required, name tagger, era, actual discriminator columns, treatment of invalid discriminators, applicable sources per flavor and per-jet product selection. The existing generic evaluator can compose the UL18 product when those choices are specified. |
| AK8 groomed JMS/JMR, subjets and large-radius tagging | PUPPI AK8 JEC/JER propagates ordinary four-vector mass using jet payloads. It does not calibrate `msoftdrop` or subjets. The inspected Summer22 v12 JME directory has `fatJet_jerc.json.gz`; no Summer22 groomed-mass or large-R tagging working-point prescription is wired. The CMS 2022 JMS note measures AK8 response. | Identify the groomed mass definition, raw/corrected inputs, target era and dataset, JMS/JMR payload and gen-match/uncorrelated-smear rules. For tagging supply exact algorithm, WPs, flavor or truth category, and relevant phase space. Four-vector mass and groomed mass changes need separate migration checks. |
| Fixed-WP efficiency maps | Native pass/fail measurement and correctionlib export read pT, absolute eta and flavor, plus string WP. The fixed-WP formula uses SF for passing jets and `(1 - ε × SF)/(1 - ε)` for failing jets. Multiple WPs use disjoint efficiency differences. It uses calibrated selected kinematics. The strict policy checks denominator and nested probabilities. | For an analysis-approved reference map, specify denominator population, signed weighting and uncertainty method, validation split, and bin treatment when effective statistics are low or ε approaches one. The release fixture checks arithmetic. Production closure depends on the chosen map. |
| Trigger combinations, Summer22 v12 muons | Single-muon `muon_Z.json.gz` includes `NUM_IsoMu24_DEN_CutBasedIdTight_and_PFIsoTight(eta:real, pt:real, scale_factors:string)` using a selected muon and explicit variations. The optional ordered Mu17/Mu8 product accepts two leg SF payloads and has historical multiplicity and pT guards. It cannot recover data/MC efficiencies from individual SFs. | For a dilepton or OR recipe supply the exact HLT paths, match/threshold selection, data and MC leg efficiencies, multi-leg assignment and correlation prescription. An independent-object OR would use `1 - product(1 - efficiency_i)` separately in data and MC. The product of SFs is a different operation. |
| Muon momentum, UL and Run 3 | UL uses explicit Rochester text factors and gen-match spread when configured. Unmatched UL MC uses scale in this implementation. Run 3 uses `muon_scalesmearing.json.gz` with `a_data/m_data/a_mc/m_mc(eta, phi, variation)`, `k_data/k_mc(abseta, variation)`, and shape parameters depending on abseta and tracker layers. Native code retains pT boundary and numerical guards outside Core's evaluator. | If UL unmatched smearing is required, supply the approved kFactor campaign and random identity prescription. For broader Run 3 coverage confirm the intended pT/era domain and whether guard activations should be fatal or counted. Preserve physics-domain boundaries separately from numerical failures. |

AK4 JEC, JER, JES, data residuals, jet ID/veto and PUPPI response are covered
by the [correction catalog](../../CORRECTION_CATALOG.md). Electron scale,
smearing, ID/reco, muon ID/iso, pileup and L1 prefiring have their own
contracts there. Specialized Rochester, raw MET gen matching and direct
JER computations can bypass the generic strict correction evaluator.
The legacy dimuon leg product has explicit identities outside its
selected two-muon recipe. Compatibility missing-payload switches are
documented separately. Runtime calibration failures are logged, with no
global structured aggregated fallback count in this release.

## Owner decisions

- Should the global calibration policy remain `warn-unity` for legacy
  jobs, with new production examples using `error`, or change in v1.0.1?
  Changing the default can turn previously completed jobs into failures.
- Are any of the additional prescriptions above required for this release?
  The currently supported workflows can be reviewed and qualified without
  assuming answers to those physics questions.
- For theory layouts, validate the generator metadata before making a
  family required. The new strict option preserves default behavior.
  An alternative PS ordering or PDF convention requires an explicit
  analysis binding, not inference from vector length.

[CERN EGM and Muon POG guidance](https://indico.cern.ch/event/1679917/contributions/7061357/attachments/3263501/5827968/27_04.pdf),
[NanoAOD workbook](https://twiki.cern.ch/twiki/bin/view/CMSPublic/WorkBookNanoAOD),
[CMS Run 3 tau identification validation](https://twiki.cern.ch/twiki/bin/view/CMSPublic/PhysicsResultsDP25074),
[CMS differential c-tagging SFs](https://cms-results.web.cern.ch/cms-results/public-results/publications/BTV-20-001/index.html),
[CMS 2022 AK8 JMS note](https://cds.cern.ch/record/2941747/files/DP2025_052.pdf).
