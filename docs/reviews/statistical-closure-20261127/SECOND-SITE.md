# CERN return qualification

CERN executed binary replay and clean source rebuild on lxplus999.cern.ch. The returned archive arrived on hepcms-rubin.umd.edu with SHA-256 `6cfaf1630f9dcc087d357435d61629c38f0103f8c96f5d21e2a643670707010f`, matching the digest printed by the CERN run. The trusted local release verifier independently reopened the two returned datacards and shape banks and finished with `RETURNED_FIT_INPUTS_VERIFIED`.

| Evidence | Result |
|---|---|
| Corrected release | `34fd11951947afc9582d99f12844230639a6ec703b3dc3d21ddeb4289dcafd89` |
| Statistical model | `8260de9ad8c94267501539463981e75f7020b681655ee08cffad29ce70518ae1` |
| Card, both modes | 524 bytes, identical to the release, SHA-256 `82e8bb1ffc3509dca5fcf59cc879f919a25fc15146d3a09a311c584a464d4e90` |
| ROOT shapes, both modes | 36,342 bytes, identical to the release, SHA-256 `d70f23893557de98bcabcd326932c548c031056ff71ee5db4238bf6201f00d33` |
| Native writer | CERN clean rebuild reproduced the replay executable SHA-256 `0de404ec6812968c73c34c3d3524dee035b31fb49d00c7fab3dff5752bd098ac` |
| Runtime | Both CERN preflights passed with Bubblewrap, the pinned EL9 image and five verified CVMFS package trees. ROOT 6.40.04, GCC 11.5.0, Python 3.12.11, loopback-only networking. |
| Scope | 66 samples, three fitted MC process groups plus observed data, two channels, 50 shapes, six declared nuisances. All 3,882 prepared partitions accounted for. Full parent catalogue coverage remains unknown. |

Qualification covers the archived merged W50 banks through the normalized Combine card and shapes. The clean rebuild covers the statistical writer and regeneration of the inputs. The prior single-sample NanoAOD closure is a separate release.

On Rubin the original return is `/home/bkronhei/rdf-campaign-releases/multisite-20261127/lxplus-linker-results.tar.gz`. The independent verifier log is `linker-fix/logs/lxplus-return-verification.SgNoqX8M` under that directory's parent campaign root.
