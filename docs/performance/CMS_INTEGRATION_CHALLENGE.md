# CMS Integration Challenge

The independent C++ implementation evaluates a selective NanoAOD analysis with 54 JES and 24 independent weight directions in each MC era. Its production result included 125 sample keys and 1,252 weighted histogram slices. The historical proceedings describe a run with 66 variations. The public-source workload here explicitly identifies 78 active directions. [Official source](https://github.com/iris-hep/integration-challenge) · [IRIS-HEP project](https://iris-hep.org/projects/ic.html) · [CMS proceedings](https://arxiv.org/abs/2609.34698)

## Full distributed campaign

Analysis `6c3285156e563977bd391815f7bc5a45bd99d3a4` used Core stage-two SDK `2b07b1e942dead256ab1f746b3f4e66ab203cee1`. It accepted complete source coverage of 6,830,355,418 entries in 13,521 files using up to 32 concurrent single-core UMD HTCondor workers. Execute nodes were heterogeneous. A missing `libtbb.so.2` on some hosts required deployment recovery. [Deployment preflight](../ANALYZER_SDK.md#deployment-preflight)

| Measurement | Result |
| --- | ---: |
| Submission to verified merge | 2 h 20 m 45 s |
| Accepted executable CPU | 20.86 h |
| Condor source CPU, including failed attempts | 22.54 h |
| Allocated source CPU-slot time | 50.96 h |
| Input entries per actual source CPU second | 84,194 |
| Input entries per allocated slot second | 37,233 |

Cross-framework validation used selected cohorts. The exact later development runtime `08117ac48ab63f5b2ae21485c8a06dc1f330a3f1` matched all 139 slices on a representative million-entry full-systematic range. On one Xeon Gold 5420+ slot, two paired candidate trials had median executable CPU of 12.09 s versus 12.27 s for stage two, within the repeated-run spread.

## Matched framework and delivery comparisons

The most controlled framework comparison used the same checksum-verified local copy of one million official tt̄ entries, all 78 directions, a single Intel Xeon E5-2650 v4 slot and reversed order. Core and direct RDF shared compiled physics and mimalloc. The analysis timing covers the Coffea Runner or booked native analysis. Whole-process CPU also includes setup and output. In the stock 2026.11 and native controls the analysis CPU trials were 121.76/128.42 s for Coffea, 13.91/12.96 s for Core `2b07b1e942`, and 13.54/14.86 s for bare RDF. The packed optimized Coffea route executed the same physics in 26.52/26.89 analysis CPU seconds with about 1.44 GiB peak RSS. It matched every stock histogram bin in the packed trials. This leaves an observed analysis CPU factor of approximately two on this controlled source. The optimized implementation reuses invariant selection and calibrations, and packs the selected rows for mass and histogram work.

The broader 28-file, 22.16-million-entry comparison reported 245.68 s bare RDF and 251.68 s Core accepted executable CPU with a matched allocator and four-slot cap. The reduced 1,252 slices agreed exactly. Stock Coffea took 2,619.25 s of Runner CPU across the same files, with a different execute placement and timing boundary. One legacy native-to-Coffea bin migration was explained by rounding at an edge. The subsequent independent report at `b24b8aca8c92c8854d77a8e97ad712109e921ac0` includes a stratified 268-file, 130.46-million-entry cohort spanning every sample key. Stock and optimized Coffea agreed within tolerance on all files; two legacy native JES slice differences were traced to individual bin-edge migrations and resolved in common binary64 replays. The measured stock and mixed optimized Runner CPU totals were 11,706.8 and 5,742.6 seconds on that cohort. These comparisons measure the effect of each implementation's graph organization, selection and systematic reuse as well as its runtime.

A matched 113-file HTCondor native control exercised 1, 4, 8 and 16 single-CPU workers on Gold 5420+ nodes with an identical reduced histogram hash. The active-time speedups were 3.31×, 5.78× and 11.93×. Queueing, retries and startup changed the submit-to-terminal ordering. Separate packed Coffea and distributed Dask results use the corresponding recorded allocation, chunking and timing boundaries. The complete public inventory has no full stock or optimized Coffea counterpart in these receipts.

## Reproduction and evidence

Build the historical [stage-two SDK](INTEGRATION_CHALLENGE_SDK.md) for that campaign. Retain analysis, SDK and upstream sample identities with the CPU accounting, histogram validation and source coverage. For a new install use the [v1.2.0 release instructions](../releases/v1.2.0/INSTALLATION.md).

The independent implementation currently has no configured public remote in the inspected checkout. Its `docs/results.md`, `docs/second-stage.md`, `docs/physics.md`, `docs/reproduce.md`, `batch/` and `evidence/` contain the benchmark, physics, HTCondor and reproduction records. Add immutable links to those files when the project is published. This summary distinguishes the already public upstream source from the independent implementation.
