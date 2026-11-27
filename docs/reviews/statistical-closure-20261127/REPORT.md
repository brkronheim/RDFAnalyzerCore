# Statistical restoration of the V+jets W50 two-channel model

**Second-site qualification passed for the corrected release. CERN ran binary replay and clean source rebuild on lxplus999. Rubin independently reopened and verified both returned fit inputs.** [Second-site receipt](SECOND-SITE.md) [Transfer and return commands](LXPLUS.md)

| Identity | SHA-256 |
|---|---|
| Original locally qualified release (104 file references) | `38a439209206cecc5e7f6ff3e8381826762914f124518bc5c5695574306289bf` |
| Resolved model, including memberships and scientific interpretation | `8260de9ad8c94267501539463981e75f7020b681655ee08cffad29ce70518ae1` |
| Card | `82e8bb1ffc3509dca5fcf59cc879f919a25fc15146d3a09a311c584a464d4e90` |
| Reproducible ROOT shapes | `d70f23893557de98bcabcd326932c548c031056ff71ee5db4238bf6201f00d33` |
| Canonical shape contents, axes and variances | `202939f5fae0bdf12679a37ee654a6d22ef31cb8a12979c3ab7be84fee392fa4` |
| Local compact replay and rebuild return, 110,322 bytes | `c055bb78417736505038ab56d99a8fdde80ce62e4053ec398b21f7531bc0e672` |

### Scientific boundary

The entry point is 66 historically merged real 2022 preEE W50 ROOT banks. Both modes redo per-dataset normalization, project the archived sparse rows, aggregate weighted contributions and produce a Combine card and deterministic ROOT shapes. Replay uses the released native TH1 writer. Rebuild compiles that writer from its shipped source and regenerates everything that follows the merged-bank boundary. PyROOT executes the released projection code in both. The previous DY sample release (`be1c9889e3298cdcdc6eb2b5e34a707a1e56b3add196104cf7f22fc7c946ab0e`) separately covers upstream worker reconstruction on that sample. The 66-sample release does not replay 3,882 upstream NanoAOD jobs.

The two categories select the real `Zee_njet2` and `Zmumu_njet2` rows from the 91-anchor Rabbit production model. Each has 13 ordinal bins. High-pT tail rows merge into the last bin. The ROOT underflow and overflow must be empty. The new bounded card treats inclusive DY strength as signal, aggregates top pairs, and groups the remaining six signed MC families. It preserves the six specified nuisances. The original full multi-era differential fit has a different parameterization.

| Process | Samples | Prepared and merged partitions | Zee nominal | Zmumu nominal |
|---|---:|---:|---:|---:|
| Observed data | 5 | 331 | 69,921 | 127,475 |
| DYJets | 3 | 638 | 71,481.846480 | 130,942.524747 |
| TTbar | 3 | 103 | 320.267319 | 802.212390 |
| Other | 55 | 2,810 | 1,017.820371 | 1,972.882950 |

The source registry binds each dataset to its raw SHA, dataset and era, source family, output process, physical lane inventory and inclusive denominator. Each of the 61 MC samples uses the **full signed generator-weight sum**. Each scale uses its own cross section in pb, 7.99 fb⁻¹, the factor of 1,000, and unit filter efficiency, k-factor and extra scale. The LHE3 component coefficient is 1.52 where declared and its variance coefficient is squared. For DY 0J the cross section is 5,021.3 pb, the full sum is 603,467,772,848, the sign sum is 78,640,971 and the normalization is 6.648273330431082e−05. The historical merged histograms do not supply a raw event count for that MC normalization. The verifier reads the inclusive counters from each file. It checks the sample association against the historical normalization inventory, the prepared schedule, output validation and merge membership. All 66 are complete within that schedule. Full parent DAS catalogue coverage is unknown for every sample. There is no incomplete-coverage rescaling.

### Statistical interpretation

| Parameter | Model effect and cross-process identity |
|---|---|
| JES_Absolute | One shared shape parameter for all three fitted processes, both channels |
| Pileup | One shared weight-derived shape parameter for all three, both channels |
| PS_ISR_DYJets | DY varies; TTbar has explicit Up/Down shapes equal to nominal; Other is declared inactive |
| PS_ISR_ttbar | Distinct parameter varying TTbar only, even though its physical PS lane names overlap the DY lanes |
| Trigger_Zmumu | All three fitted processes vary only in Zmumu |
| lumi_1_2022 | One correlated lnN factor 1.0138 across all six fitted columns |

The resolver binds each card parameter to one scoped model identity and the original response's nuisance specification. Each channel/process cell records varied, deliberately nominal, inactive or normalization-only behavior. A required missing or cross-wired shape fails verification. The checked card requests `* autoMCStats 0 1 1` and includes signal statistics. The contract binds every shape directive to the expected key, process, physical directions, edges, central values, variances and flow content. A canonical model digest includes the parsed card, shape bindings, process memberships, sample and partition evidence, numeric shape content and nuisance contract. The outer capsule additionally binds file bytes, software and restoration procedure. These digests provide integrity relative to an independently obtained expected identity.

### Oracle and adversarial results

Both modes reproduced the 524-byte card and the complete ROOT file byte for byte. The signed shape table was checked against every persisted bin (including flow and fSumw2), then against an independent crop of the original normalized Rabbit arrays. Across 50 shapes the maximum absolute yield difference was 2.1827873e−11 events and the maximum absolute variance difference was 1.8189894e−11. The source matrix uses a different order of floating-point reduction. The production comparison uses rtol=2e−11 and atol=2e−8, exact data counts, and preserves zero bins. A separate auditor compared the crop's six nuisances, all 694 component coordinates, 26 channel rows and all seven numerical arrays directly to the original 117,437,849-byte NPZ, SHA-256 `40118816be0f233497e84822cccddb311b537852a9e19615d5ac9d5700af8c16`.

All 18 scientific negative controls were rejected. They cover missing/duplicate/swapped process assignments, swapped denominator, generator convention, wrong shape directive, absent or reversed variations, varied/nominal substitutions in both directions, applicability and correlation changes, observed counts, MC statistical policy, wrong variance, wrong flow, and removal of one partition consistently from derived coverage records. A separate tampered return with internally recomputed transport and receipt hashes changed a reported TTbar rate and failed at `normalized_rates`. The corrected return verifier compares the complete independently recomputed science report. Five campaign-closure unit tests and four card-oracle tests passed. See [negative controls](adversarial.json).

The optional local Combine v9.2.1 check loaded a real RooWorkspace, 26 observations, one POI and 32 nuisance parameters including 26 autoMCStats parameters. Both arms fitted with status 0, covariance quality 3, r=0.936105369609, offset minNll=−0.0000631817097902 and EDM=0.0000361160363. All 1,014 workspace predictions were exactly equal between arms. The 26 independent MC statistical perturbations matched the expected diagonal uncertainties within 2.45e−12 events with zero off-diagonal response. Combine v9.2.1 suppresses small normalization adjustments when both shape-integral ratios lie within 0.001 of unity. Its Pileup Up prediction for the second dimuon DY bin was 24.44 events below the production TH1 (0.061%). This effect was identical after both restorations. The release certifies Combine inputs and their restoration, and does not certify equivalence of interpolation to the full Rabbit likelihood. The local optional check used a pre-existing CMSSW_11_3_4 installation and a private copy of the genuine SLC7 libtinfo.so.5. The first native EL9 invocation lacked that library and the initial EL7 container invocation had an I/O error. The successful compatibility run emitted ROOT TList cleanup diagnostics. This optional environment is outside the required transferred release. [Workspace comparison](workspace-endpoint-parity.json)

### Independent environment

Two fresh mode directories used a read-only campaign, private HOME and tmp, an empty inherited environment and loopback-only networking. The local host was hepcms-rubin.umd.edu, Linux x86-64. The independent portability reviewer ran the actual tarball under /tmp with spaces in its path, verified the returned ROOT and card again and separately ran a clean rebuild through Apptainer. Bubblewrap, Apptainer and the Singularity-compatible command passed local preflight. Requesting CERN qualification on the UMD host returned FAILED with diagnostics. Local scratch, including extraction and both modes, occupied about 831 MiB. Reserve 2 GiB writable executable scratch and about 260 MiB persistent transfer space. CERN eligibility depends on actual node namespace policy, permissions and CVMFS retention. No CERN user credential or EOS access is needed for physics. The authenticated SSH transfer uses the site's usual login.

The archived Python controller contains NumPy 2.5.5, uproot 5.7.7 and their dependencies. The single-sample release had nine external package trees. The statistical release requires **five** plus the same immutable EL9 image. The manifest records full paths, tree hashes and classification. A CVMFS cache miss can require site network service before isolated physics. Preflight computes the following complete tree identities (names, modes, link targets and every regular file), checks the image's immutable flat object and nine system-file hashes, and verifies ROOT, compiler and Python imports. A wrong or missing dependency stops before physics.

| External immutable component | Required path | Tree SHA-256 or image object |
|---|---|---|
| System loader, GCC and OS | /cvmfs/unpacked.cern.ch/.flat/16/1615182eacbdf99a33a79a0afccea9237f677d770cc7b46f9961bb3888202b1a | 1615182eacbdf99a33a79a0afccea9237f677d770cc7b46f9961bb3888202b1a |
| ROOT 6.40.04 | /cvmfs/sft.cern.ch/lcg/app/releases/ROOT/6.40.04/x86_64-almalinux9.8-gcc115-opt | f160676968598136f33093dae578b637bd6e0efc14c74f14167a985c7c82a62f |
| Python 3.12.11 | /cvmfs/sft.cern.ch/lcg/releases/Python/3.12.11-531c6/x86_64-el9-gcc11-opt | 9479f2b961a963d0d0e6f91c264cc438ea399b4beec60f26eff8e251a97c75c4 |
| TBB | /cvmfs/sft.cern.ch/lcg/releases/tbb/2020_U2-2e3ca/x86_64-el9-gcc11-opt | 125e9f62a51c7fb41860e4e2ae0e05de61fe7d5519d321b6c59571e7657aa7cd |
| VDT | /cvmfs/sft.cern.ch/lcg/releases/vdt/0.4.4-f1a43/x86_64-el9-gcc11-opt | 1e98e937f8ef72a56fac0efed994af2090efbb50f56a467fbf3d7d413e297ac7 |
| xxHash | /cvmfs/sft.cern.ch/lcg/releases/xxHash/0.8.2-cf6e8/x86_64-el9-gcc11-opt | 683d0593945fb434085f7630ca9f6b3fecb8b65c0f5879f66f383460346bc254 |

The host provides an x86_64 kernel, a system Python 3.9+ bootstrap and one working isolation launcher. Either mode will fail if none passes the live probe. Large CERN-distributed ROOT/runtime trees stay external; their verified identities are portable across replicas. Source, templates, controller wheels' installed files, models of statistical applicability, historical merge receipts and source-bank bytes within the boundary are embedded. No release-time checkout or mutable corrections path participates in the projected model. The second site will test independent retention and usable site isolation. The result includes observable host and environment receipts. The release and return hashes are integrity checks and carry no publisher or remote hardware attestation. [CMS guidance for running on lxplus](https://cms-sw.github.io/singularity.html)

### Git and validation ledger

The two `feature/statistical-model-closure` branches start at Core `e7f025066f80d5f13e6b27113148f48f21ef89a4` and V+jets `35d88e7ba2591dc70215c05524fd8b1279b59a83`, in `/tmp/rdfmulti-core` and `/tmp/rdfmulti-vjet`. Core code commits are `6bfffa7ed8`, `7c5bcce563`, `3e47d12c46` and `bf6ec8977c`. V+jets ends at `d8556f1f8134e2bc09db13768c54c0e823510f78` after `658e69a`, `705b585` and `d8556f1`. CMS `/tmp/rdfseal-cms` stays at `4d6c4f5b4bfaa172f7141be1ae906999346aff28` and supplies no runtime component at this boundary. Core sources are in `examples/statistical-release`, V+jets in `workflows/statistical_release`.

The primary Core checkout stayed at `53d56227a3a683829608a16789f7e083eebaee1a` with 30 modified tracked entries and 37 untracked entries. Primary V+jets stayed at `18e2e1b839672a17dd0efcf8d0aa6d18a97eff88` and contained 374 untracked entries with normal Git status grouping. Primary CMS stayed clean at `fc9996895eea2229e34547f5431f43f6fa54bbc1`. No push. The release, constituent banks, extracted integration stage, local return, tamper controls and optional Combine workspaces are deliberately stored outside Git in `/home/bkronhei/rdf-campaign-releases/multisite-20261127`. Intermediate agent worktrees and local isolation probes are disposable. A subsequent Core documentation commit contains this report and receipts and does not change the sealed code.

The local binary and rebuild arms were run with the LXPLUS.md command using `--site local` on a clean extraction, followed by `verify-results --site local`. The independent inspector also forced Apptainer for the full science command. The negative test driver was `python3 /campaign/model/adversarial_model.py /campaign /work/model /work/adversarial.json` inside the pinned environment, and the original-array authority was reprojected by `model/check_anchor.py`. The local replay projection took 3.21 s, native write 0.29 s, anchor check 0.39 s and physics verification 2.03 s after preflight. Rebuild took 1.29 s for native compilation, 2.94 s for projection and 2.16 s for verification. Source compilation reproduced the shipped writer digest. These measurements describe this local run only.

**Release decision.** Promote the corrected release as a second-site-qualified closure for the merged-bank to Combine-input boundary. A broader physics release would additionally need sample-by-sample upstream NanoAOD closure or archived evidence of full discovery coverage if it claims complete catalogue coverage.
