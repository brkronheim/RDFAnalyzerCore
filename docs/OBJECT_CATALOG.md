# Physics objects and collections

Most objects use the same native representation. Construct a
`PhysicsObjectCollection` from aligned four-vector fields and a mask or
a list of original indices. Use the table to find your input branches and
the places where Core or CMS supplies additional behavior. The
[correction matrix](CORRECTION_CATALOG.md) covers calibrations separately.

## Reconstructed objects

| Object | Typical NanoAOD inputs for a collection | Supported operations and additional behavior |
| --- | --- | --- |
| AK4 jets | `Jet_{pt,eta,phi,mass}`, `Jet_jetId`; add tagger scores and `Jet_hadronFlavour` | Common collection operations, CMS compatibility and quality helpers, AK4 correction and matched-gen-jet columns, tagger working points and weights. |
| AK8 or other large-radius jets | `FatJet_{pt,eta,phi,mass}`, `FatJet_jetId`, taggers, `FatJet_msoftdrop` | Generic collections and dedicated AK8 corrected four-vector support. Keep groomed mass as an associated feature with its own calibration policy. A different jet algorithm can use a generic collection with its own payload. |
| Subjets | `SubJet_{pt,eta,phi,mass}`, `FatJet_subJetIdx1/2` | Generic collections and indexed lookup. Bounds-check links. Subjet indices refer to the SubJet table, independent of fat-jet selection and ranking. |
| Muons | `Muon_{pt,eta,phi,mass,charge}`, analysis-specific ID and isolation branches | Corrected CMS collection wrapper, momentum corrections, aligned SF inputs. Read charge with `getValue` after selection for opposite-sign combinations. |
| Electrons | `Electron_{pt,eta,phi,mass,charge}`, ID/isolation, `Electron_deltaEtaSC`, `Electron_r9` | Corrected CMS collection wrapper and supercluster-eta helper. Use the correct eta definition for the selected payload and retain the track and supercluster directions where needed. |
| Photons | `Photon_{pt,eta,phi}`, `Photon_cutBased` or matching MVA flags, `Photon_electronVeto`, isolation, `Photon_r9` | Generic massless collection and native energy-correction operations. Use `Photon_genPartIdx` when available or your own geometrical match. Configure the identification and isolation independently of the energy/SF payload. |
| Hadronic taus | `Tau_{pt,eta,phi,mass,charge,decayMode}`, `Tau_idDeepTau*`, MC `Tau_genPartFlav` | Generic collection, dedicated energy and corrected-collection primitives. Select genuine taus and fake categories using the payload definition. DeepTau branch names and bit encodings depend on NanoAOD version. |
| Other tracks, leptons and object tables | For example `IsoTrack_*`, `LowPtElectron_*`, or your own aligned fields | Generic representation with an explicit mass hypothesis and selection. No dedicated corrected-object workflow is inferred from the table name. |
| Missing transverse momentum | `MET_{pt,phi}` or the version's PF columns, `PuppiMET_{pt,phi}`, optional raw MET | A per-event transverse vector. Use Cartesian x/y for addition and propagation, then convert to pT and phi. CMS Type-1 recipes have specific PUPPI inputs. |

An ID decision is separate from pT, eta and cleaning requirements.
Check the branch schema for the specific NanoAOD version. For example,
a cut-based medium photon in a NanoAOD schema that stores cut-based levels
can use `Photon_cutBased >= 2` with `Photon_electronVeto` and the
analysis's fiducial and isolation selection. For taus, decode the actual
`Tau_idDeepTau*` working-point bits that match the selected DeepTau
version and apply the required VSjet, VSe and VSmu selections. Store the
decay-mode and gen-match properties with the selected tau indices.

## Generator-level objects

| Object | How to represent or use it |
| --- | --- |
| Gen particles and their ancestry | `GenPart_{pt,eta,phi,mass,pdgId,status,statusFlags,genPartIdxMother}`. Use the CMS compatibility helper for mother indices and status flags and `CmsGenParticles.h` for ancestry/copy queries such as `findAncestorPdgId`. Apply the physics definition's status flags before forming the collection. |
| Gen jets and gen AK8 jets | `GenJet_*` and `GenJetAK8_*` make generic four-vector collections. The CMS JER workflows use the respective matching indices and gen coordinates. |
| Gen leptons and photons | Select PDG IDs and status from `GenPart`. For an already produced dressed collection, use `GenDressedLepton_*` where the input provides it. Constructing new dressing radii and photon ancestry policies is analysis logic. |
| Visible generator taus or gen subjets | Represent `GenVisTau_*` and generator subjet branches where present using the same four-vector collection. Keep original indices and match to the correct source table. |
| Gen MET | Use `GenMET_pt` and `GenMET_phi` as scalar columns for resolution, response and closure plots. |
| Reco–gen matching | Bounds-check NanoAOD links, including the unmatched negative sentinel. For a new geometrical match, compute wrapped Δφ and ΔR, restrict compatible PDG IDs or jet kinematics, and define a tie and uniqueness policy. The JER hybrid match has its own calibration-specific requirements. |

## Select, clean, rank and combine

1. Build one mask in the original table order from quality, ID and
   kinematic columns. Construct the collection with that mask, or sort a
   vector of original indices first and use the index constructor.
2. Access `collection.at(i)` after checking `size()`. `index(i)` is
   the original index. `getValue(branch)` gathers a feature from that table
   in the selected order. Use `TypedPhysicsObjectCollection<T>` to attach
   a typed per-object record when multiple calculations share it.
3. `jets.removeOverlap(photons, 0.4f)` uses the same ΔR operation as
   jet–muon or jet–tau cleaning. Supply the selected objects and the
   analysis's radius. The returned jet indices still refer to the original
   jet table. Use `withFilter` for a mask in **selected** order.
4. Add two or more ROOT four-vectors to form a dilepton, dijet, Higgs, W
   or Z candidate. Core supplies `makePairs`, `makeCrossPairs` and
   `makeTriplets`. For a large collection consider ranking pairs in-place,
   as in the [native dijet example](tutorials/NATIVE_CPP.md#write-a-physics-definition).
   Use the kinematic fitter for constrained hypotheses. Dedicated top
   reconstruction helpers live with their documented function or analysis
   interface. Candidate mass hypotheses and selections are analysis-owned.
5. Use `Analyzer::Define` with the corrected fields or selected
   collection as declared inputs. A systematic variation must be registered
   before the dependent selection, overlap removal or candidate is defined.
   Recompute masks and ranking from varied kinematics where the definition
   calls for it. `withCorrectedKinematics` preserves the original indices
   of an existing selection. Apply a varied mask when acceptance can change.

A massless photon collection can use a zero mass vector with the same
length as its pT. A selected tau collection uses its stored or
calibrated mass. A cut or correction expanded over both can use the
same C++ callable once its declared inputs reference the appropriate
fields.

In Python, keep all masked arrays in the same order. For example define
`photon_mask` once, use `Photon_pt[photon_mask]` and
`Photon_eta[photon_mask]`, and gather isolation or generator indices
using the same mask. `CollectionRef` names these fields and describes their
alignment for kernels and schema checks. It does not apply the mask or
validate per-event array lengths. For complex overlap, matching or
candidate logic, call a compiled routine or use an explicit JIT/Numba
kernel. [Python authoring patterns](tutorials/AUTHORING.md#write-a-python-analysis).

[Collection API](PHYSICS_OBJECTS.md) · [Function catalog](FUNCTION_CATALOG.md) ·
[Tagger working points](TAGGER_WORKING_POINTS.md) · [Correction matrix](CORRECTION_CATALOG.md).
