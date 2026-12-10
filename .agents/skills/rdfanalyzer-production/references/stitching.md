# Two-pass stitching

The [Snakemake composition](../../../../examples/snakemake/README.md#two-pass-stitching)
uses [stitching.py](../../../../core/python/rdfproduction/stitching.py)
to pass the verified ROOT files to the same derivation and validation logic.
It binds the generated correction to the application spec after derivation
and tracks the passes under separate run names. Inspect the two indexes for
exact terminal partition paths after a split.

Read `_read_intweight_sign_hist`, `_derive_stitch_weights`, and cross-section helpers. Binwise scale factors use nonnegative net signed counts normalized across samples. Check actual counter keys, sample identifiers, stitch-ID encoding, supported era/inclusive-sample resolution, and empty/negative-bin behavior. A generic sum of event weights is not automatically the required signed count. Derivation writes `stitch_weights.json`, `stitch_cross_sections.json` and performance information; the primary output target alone does not establish the validity of all companions.

Inspect the saved validation JSON: sample/file counts, groups, paths, per-file records, plots, process-specific boundaries, and plot normalization. Verify unstitched/stitched distributions and total normalization against the requested convention. A correction JSON that loads successfully does not establish correct overlap removal or application yields.

Use [weights](../../rdfanalyzer-weights/SKILL.md) for sign/full denominator consistency, [reports](../../rdfanalyzer-outputs/references/reports.md) for evidence limits, and [analysis projects](../../rdfanalyzer-analysis-projects/references/reweighting.md) for project entry points.
