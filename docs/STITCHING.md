# Generic Stitching Support

RDFAnalyzerCore provides reusable infrastructure for analyses that combine
overlapping Monte Carlo samples. The analysis remains responsible for defining
the event-level stitch-bin classifier and for choosing physically meaningful
sample groups and cross sections.

## Setup and Build

The stitching workflow requires ROOT, the Core C++ library, the analysis
executable, and the Snakemake production controller. On the supported CVMFS host:

```bash
cd RDFAnalyzerCore
source env.sh
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-snakemake.txt
cmake -S . -B build \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
  -DBUILD_TESTS=ON \
  -DBUILD_COMBINE=OFF \
  -DBUILD_COMBINE_HARVESTER=OFF \
  -DONNXRUNTIME_USE_CUDA=OFF \
  -DUSE_CUDA=OFF
cmake --build build --target vjetStitch testVjetStitch -j"$(nproc)"
```

`source build.sh` performs the same environment setup and a complete build.
Building only `vjetStitch` and `testVjetStitch` is useful when unrelated
analysis targets are not needed. The executable is written to
`build/analyses/rdfAnalyzerStitch/vjetStitch`.

## Core Contract

An analysis should:

1. Define an integer column with one value per event.
2. Use `Analyzer::bookCounterIntHistogram` before the event loop.
3. Configure `counterWeightBranch` and `counterIntWeightBranch` when using the
   automatic CounterService booking path.
4. Run `StitchingDerivationTask` over the resulting metadata files.
5. Apply the generated correctionlib correction with the sample name and the
   integer stitch-bin column.

The signed counter written by CounterService is named
`counter_intWeightSignSum_<sample>`. The derivation computes, independently in
each integer bin,

```
b_n(k) = max(C_n(k), 0) / sum_m max(C_m(k), 0)
```

where `C_n(k)` is the net signed event count for sample `n`. Existing
underflow/filter handling is intentionally left to the analysis classifier and
its configured filters.

The Core/analysis boundary is deliberately narrow. Core owns counter
aggregation, signed-count derivation, correctionlib construction, nested
inclusive-anchor resolution, Cartesian coordinate flattening, and generic
validation rendering. An analysis owns event branches, physics-specific
classification, sample-range exclusions, veto policy, campaign layouts,
cross-section values, and any labels or boundaries that cannot be inferred
from histogram metadata.

An analysis-specific validation adapter can be selected with
`validation.adapter` in the stitch YAML. The adapter is loaded only for
presentation and analysis-owned exclusions; it does not change the Core
counter or correction contract. For example, the V+jets configs select
`analyses.rdfAnalyzerStitch.stitching_validation`, while a generic analysis can
omit the adapter and provide boundaries directly under `validation`.

The complete concrete V+jets workflow, configuration matrix, branch contract,
Run 2/Run 3 behavior, campaign wrappers, and troubleshooting guide is in the
rdfAnalyzerStitch analysis README.

## Cartesian Coordinates

The public `CartesianBinning` utility in
`core/interface/CartesianBinning.h` handles only the generic coordinate part
of multidimensional binning:

- construct it from the number of bins on each axis;
- flatten coordinates with the last axis changing fastest;
- unflatten an integer ID for inspection;
- use `flattenOptional` when an analysis classifier has an invalid coordinate;
- use `NumericBinningAxis` for finite, half-open numeric bins with an open final
  bin.

`NumericBinningAxis` takes lower boundaries, so `[0, 40, 100]` represents
`[0,40)`, `[40,100)`, and `[100,Inf)`. Values below the first boundary and
non-finite values return no coordinate. `CartesianBinning` uses the last axis
as the fastest-changing coordinate, which makes a layout such as
`{3, n_pt_bins}` directly compatible with three nJet slices.

Analyses can map event values to axis coordinates using their own categories,
edges, filters, and physics policy. They can also bypass this utility and
provide a custom classifier when the binning is not Cartesian.

## Inclusive Anchors

The optional `inclusive_sample` field names one inclusive anchor. The
`inclusive_samples` field accepts a flat or nested collection and sums all
listed signed counters before deriving bin fractions. A mapping can select a
different anchor collection for each configured cross-section era:

```yaml
groups:
  generic_group:
    meta_files:
      sample_a: outputs/sample_a/meta.root
      sample_b: outputs/sample_b/meta.root
      sample_c: outputs/sample_c/meta.root
    inclusive_samples:
      run3_22_23: sample_a
      run3_24:
        - [sample_a, sample_b]
        - sample_c

inclusive_cross_sections:
  generic_group:
    run3_22_23: 100.0
    run3_24: 100.0
```

For independently generated anchors with known shares of the total cross
section, set `groups.<name>.inclusive_sample_fractions.<era>` to a mapping
from each inclusive sample name to its share. The fractions must be finite,
positive, and sum to one. The derivation normalizes each anchor's signed
distribution to its assigned share before summing the bins, and records the
fractions in the cross-section report. Stitch correction factors still use
the per-bin signed event counts.

Core does not provide process-specific cross-section defaults. If an inclusive
anchor or cross section is not configured, the correction factors can still be
derived, but the cross-section report needed for normalized comparison plots
is omitted.

## Validation Plots

`StitchingValidationTask` retains compatibility defaults for the existing
V+jets validation histograms. Other analyses can declare their own histogram
pairs in the stitch YAML:

```yaml
validation:
  histograms:
    - name: observable
      stitched_name: observable_stitched
      label: Observable
      boundaries: [10.0, 25.0]
      xlim: [0.0, 100.0]
      ratio_range: [0.8, 1.2]
      log_y: true
```

The validator uses these names for output checks and, when cross-section
information is available, produces inclusive-versus-stitched plots. Analyses
with validation requirements that cannot be inferred from histogram metadata
may keep a dedicated plotting adapter.

The reusable renderer is `core/python/stitching_plotting.py`. It provides the
three-panel comparison used by `StitchingValidationTask`, including weighted
statistical error bars, independent numerator/denominator ratio uncertainties,
and a statistical pull panel. V+jets process labels, year grouping, pT
boundaries, and output names remain in `the analysis validation adapter`. The
old exploratory files under `analyses/rdfAnalyzerStitch/oldPlot` are not runtime
dependencies.

Validation writes `stitchValidation_<name>/stitch_validation.json` and one
comparison image per process/year/observable, for example
`stitch_DY_UL_LHE_Vpt_comparison.png`. Each plot compares the configured
inclusive anchor collection against the sum of all normalized stitched
samples. The report also records active-bin normalization and excluded bins.

## Snakemake workflow

Compose a counter campaign and an application campaign with the
[Snakemake stitching configuration](https://github.com/brkronheim/RDFAnalyzerCore/blob/main/examples/snakemake/README.md#two-pass-stitching).
The campaigns can choose local, Dask, or HTCondor independently. The workflow
derives weights from the verified counter output index and stages them into
the application pass after derivation. Validation uses the verified
application output index. Use `stitch_counters`, `stitch_weights`, or
`stitch` to request a particular milestone.
