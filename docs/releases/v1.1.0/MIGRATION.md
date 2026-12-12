# Migrate an analysis to v1.1.0

## Decide whether to regenerate output

Check how each old variation was produced. Regenerate the event outputs,
templates and fits that depended on any of these paths:

| v1.0.0 path | Condition to check |
| --- | --- |
| Ordinary ONNX inference feeding a systematic histogram, selection, weight or skim | Any configured feature was shifted. A varied gate alone could make varied score columns appear even while the feature pack stayed nominal. Check ordinary-path input binding before trusting the shapes. |
| Region-bound ND histograms | A predicate or its ancestor depended on a shifted column. Old membership can reflect the nominal selection. |
| Core ND histograms with an observable-only variation | The observable depended on a variation, but no varied weight, category or selection requested systematic fills. A label in the schema alone does not prove nonempty varied fills. |
| CMS tagging or selected-muon trigger weights | Corrected jet kinematics or the payload's signed-eta convention changed the evaluated factors. Compare bindings and expected yields before fitting or combining versions. |
| Photon or tau corrections and PUPPI MET | Selecting a new campaign recipe or enabling photon/tau MET masks changes the object or event kinematics. Compare nominal and shifted selections using the same masks and unclustered definition before reusing templates. |

A nominal-only run, an independent raw ROOT action, and a supported bundled
inference path do not automatically share these failure modes. Check the
actual dependency path. Save a small comparison with bin contents, flows,
sumw2 and selected variation labels. Refit whenever the expected templates
or observations change.

Eligible ONNX exports also begin grouping same-event variations and
sharing scores for identical input rows. Compare existing scores and
templates if the model is sensitive to batch composition. Set
`systematicBundle: off` in its ONNX model entry to evaluate each variation
independently. See [batch eligibility and configuration](../../ONNX_IMPLEMENTATION.md#same-event-systematic-inference).

## Rebuild and review configurations

Recompile any native analysis or extension against the matched Core/CMS
pair. The v1.0.0 positional member order of `CmsCorrectionConfig` and
`CmsWeightConfig` is preserved, with new fields appended. Earlier local
candidates inserted photon and tau fields before the JES controls and a
trigger eta field before the trigger payload path. In those candidates a
trailing JES Boolean or trigger path could bind to a different field.
Recheck positional initializers written against those candidates.
Use named fields for `CmsYearSettings`, whose campaign correction fields
were extended.

Prefer named field assignments, for example:

```cpp
CmsCorrectionConfig corrections{};
corrections.yearSettings = &year;
corrections.applyJetCorrections = true;
corrections.applyJesSystematics = false;

CmsWeightConfig weights{};
weights.yearSettings = &year;
weights.triggerSfFile = payload;
weights.triggerSfCorrection = key;
```

Review the trigger selection and required payloads even when the fields
bind as before. Extension API level 1 checks the extension integration
contract. Rebuild for the changed C++ layout.

The global default changes to `calibrationFailurePolicy: error`. Jobs
that previously completed despite invalid lookups or fixed-WP ratios may
now stop. Check the worker diagnostic and fix the correction, efficiency
map or selection before using the result. An explicit compatibility run
can reproduce the historical behavior for covered failures:

```yaml
calibrationFailurePolicy: warn-unity
```

Empty selected collections and valid payload clamping or defaults retain
their semantics. Specialized CMS native paths have independent policies.
The job records the effective policy. Inspect worker logs for failures
and fallbacks.

Set `genWeightFailurePolicy: error` once the required generator families and
array conventions have been reviewed for each sample. Use full or sign-only
generator weights consistently with the inclusive normalization denominator.
Use a clean campaign for updated payload identities or artifact schemas.

## Discovery defaults

Production specs with a DAS dataset path or XRootD directory can omit
`options.file_source`. The controller selects mixed discovery when a
lookup is needed. Explicit modes still take precedence. Keep the
original explicit mode when resuming a run or reusing a named inventory.
File-only specs retain direct preparation by default. See the
[mixed manifest example](../../DATASET_MANIFEST.md#mix-discovery-sources-in-one-production).

## Diagnose input and production changes

To reproduce the legacy input-cache choice when investigating a regression,
set `treeCacheEnabled: false`. To isolate the new XRootD lookahead,
set `treeCachePrefetchNextFile: false`. Both settings are described in the
[input cache guide](../../INPUT_CACHE.md). Inspect remote file accessibility
and output coverage when the worker rejects an incomplete read. A verified
partial campaign requires a documented input selection and normalization
review before use in an analysis.
