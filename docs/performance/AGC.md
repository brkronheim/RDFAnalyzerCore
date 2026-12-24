# Analysis Grand Challenge on Core 1.2

The CMS Analysis Grand Challenge reconstructs top-quark pairs from public
NanoAOD files. It ranks candidate jet assignments with a BDT, fills nominal
and systematic histograms, and fits a shared statistical model. The
implementation uses the selections and model folds from IRIS-HEP AGC v2.0.0
at `c37bf595519089fb1f20272721c705a20cd34d24`.
[Official task](https://github.com/iris-hep/analysis-grand-challenge/tree/v2.0.0)

## Full CMS analysis

The native Core 1.2 worker processed 940,160,174 events from 787 files in
102 shards. Each source file was accepted once. All shard outputs matched
the previously validated templates, including event counts, signed generator
sums, flows, and sumw2. The merge reproduced all 1,342 weighted histogram
slices across nine sample groups.

The accepted workers used 2.98 CPU-hours. The first 13 shards ran
on the submit host. The remaining 89 ran on 10 Condor hosts with
at most one AGC reader per host. The mixed allocation and retries make the
full run a coverage and production check. The local comparisons below
control the inputs and CPU placement for direct timing comparisons.

The fit scaled the simulated top-quark-pair yield by 0.94510 (0.86595–1.02598), where the
parentheses give the profile-likelihood interval. Its endpoints differed from the reference fit by less than `4e-10`.
The reference templates used
the same file manifest, physics settings, and model folds at Core development
commit `08117ac48ab63f5b2ae21485c8a06dc1f330a3f1`.

## Matched local BDT and systematics

Native Core and Coffea ran three fresh workers each, alternating execution
order on the same CPU and the same 1,371,079 local events. The workers
reconstructed top-quark candidates, ranked them with the BDT, and used
the same sample normalization and variation weights. All six runs agreed
on event counts and 242 weighted histogram slices, including flows and sumw2.

| Worker | Median wall time | Median worker CPU | Median peak RSS |
| --- | ---: | ---: | ---: |
| Core 1.2 C++ | 18.08 s | 17.58 s | 621 MiB |
| Coffea 2026.9 | 34.08 s | 32.07 s | 892 MiB |

Core used grouped histogram booking and packed, folded model scoring.
Coffea used its matched iterative worker. The measurements include worker
setup, execution, and output, on checksum-verified local copies.

## Matched local reconstruction

Core 1.2 C++, Core 1.2 Python/Numba, and Coffea 2026.9 processed the same
1,371,079 events from two checksum-verified local files. Each worker ran
three times as a fresh process on one logical CPU. The trial order was
reversed in the second pass. All runs matched event counts and 20 weighted
histogram slices, including underflow, overflow, and sumw2.

| Worker | Median wall time | Median worker CPU | Median peak RSS |
| --- | ---: | ---: | ---: |
| Core 1.2 C++ | 3.46 s | 3.02 s | 612 MiB |
| Coffea 2026.9 | 5.56 s | 4.98 s | 411 MiB |
| Core 1.2 Python/Numba | 10.32 s | 9.22 s | 961 MiB |

The timers include setup, execution, and output. In this short reconstruction
run, Python/Numba had faster event processing than Coffea and took longer
end to end because of cold setup. The workers used the Core 1.2.0 SDK built
from `03ff59218234562562dd5d5022ba316410eea196` and the ROOT 6.40.04 ABI.

## Candidate ranking

The integrated Coffea worker defaults to XGBoost probabilities. An opt-in
mode ranks candidates by raw margin, retaining the first maximum when rows
tie. On a 36,651-event checkpoint, FastForest and XGBoost chose the same
winner for every candidate group when both evaluated the same 143,316
feature rows. The check isolates the evaluators because both see the same
features. It is separate from tests of the feature builders.

## Code and reproduction

The companion repository is `brkronheim/RDFAnalyzerAGC`. It contains the
worker implementations, input manifests, pinned models' export procedure,
trial receipts, and checked commands. Use the
[Core 1.2 SDK installation](../releases/v1.2.0/INSTALLATION.md) for a new build.
