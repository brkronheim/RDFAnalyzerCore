# Generator weights, LHE scales, PDF members, ISR and FSR

## Normalize simulated samples consistently

Read the dataset's cross section in pb and sum the **inclusive** generator
weights over its unique input events. For a target luminosity in pb⁻¹, a
nominal expected bin yield is

```text
L × σ × filter efficiency × branching fraction × k-factor
  / inclusive sum of generator weights
  × selected sum of (generator weight × event scale factors)
```

Only include factors the quoted cross section has yet to incorporate. Use
signed sums in both numerator and denominator. A negative event still
contributes a positive square to the bin's statistical variance. Report the
processed sums, expected yields, and zero or near-zero denominators. Large
cancellation can make a sample statistically weak. Use one normalization
stage for each sample. Applying the same scale at both histogram and plot or
template extraction time changes the physics yield.

Choose `full` for the original generator values or `sign` for the sign-only
convention. This choice changes both the event factor and its denominator.
The CMS production manifest defaults to `sign` and passes the selected mode
into the job. Use the inclusive [normalization counters](CONFIG_REFERENCE.md#cms-generator-weight-basis)
with `counterWeightBranch: genWeight`. Treat data separately.

## Materialize generator columns before booking consumers

With an MC input containing the documented LHE and shower arrays, set the
families to use in the analysis YAML. The example uses full signed weights
and scale/PS members. Enable PDF variations after checking the sample's
generator metadata.

```yaml
dtype: mc
genWeightMode: full
genWeightFailurePolicy: error
genWeightEnableLheScale: true
genWeightEnablePs: true
genWeightEnableIsr: true
genWeightEnableFsr: true
genWeightEnablePdf: false
genWeightEnablePdfAs: false
```

```cpp
#include <GenWeightManager.h>
#include <WeightManager.h>

// After constructing the Analyzer from the MC config:
auto generator = GenWeightManager::create(analysis);
generator->defineVariationWeights();
auto weights = WeightManager::create(analysis);
weights->addScaleFactor("generator", generator->nominalColumn());
weights->addScaleFactor("pileup", "pileup_weight_nominal"); // already defined
weights->defineNominalWeight("event_weight");               // use in histograms
```

For the standard CMS stack use its
[generator and weight setup](CMS_STANDARD_STACK.md) with a compatible registry.
Add each factor once. Using the original `genWeight` as a second factor would
multiply the generator weight twice. In custom chains, use
`generator->variations()` to inspect the source, label and output column.
The manager registers one replacement of `genWeight_nominal` for each label.
A declared consumer of that column receives the replacement while still
including the other nominal factors.

| Source branch | Default members and reader contract |
| --- | --- |
| `LHEScaleWeight` | Eight off-central entries ordered by μR then μF with multipliers 0.5, 1, 2. The reader skips the middle entry at index 4 for a nine-entry vector. It produces individual labels such as `lhe_scale_muf2_mur1`. Choose which points enter your envelope and verify the vector convention in the sample. |
| `PSWeight` | Indices 0, 1, 2, 3 map to ISR up, FSR up, ISR down, FSR down in the implemented convention. For example ISR uses `ps_isr2_fsr1` and `ps_isr0p5_fsr1`. Verify this ordering against the sample metadata. |
| `LHEPdfWeight` | `genWeightPdfFirstLhaId` and `genWeightPdfCount` default to 325300 and 103. `pdf_<id>` identifies each member. Match these settings to the actual set. `genWeightPdfAsUpOffset` and `genWeightPdfAsDownOffset` default to -1 to derive positions from the configured count. Set them explicitly when the actual αs ordering differs. |

The default `genWeightFailurePolicy: legacy` retains availability-based
discovery. The family switches default to true. A missing branch causes the
family to be skipped. Missing or nonfinite members may yield unity in legacy
mode. With `genWeightFailurePolicy: error`, enabled families are requirements:
missing branches fail setup, and evaluated malformed lengths, missing members
or nonfinite ratios fail the worker. The strict reader expects the documented
eight- or nine-entry LHE layout and four-entry PS layout. Check actual sample
metadata before enabling each family. For PDF members, set the set/count and
offsets for your file. The reader validates the requested indices. It cannot
infer the physical member identities from array values.

Canonical branch names can be overridden with `genWeightLheScaleBranch`,
`genWeightPsBranch` and `genWeightPdfBranch`. Use
`genWeightBaseWeightColumn` and `genWeightNominalColumn` to rename the
input and output. For a sample with only the nominal generator weight,
disable the absent theory families explicitly under strict mode. The
calibration runtime policy is separate.

## From members to likelihood nuisances

- Keep inclusive normalization fixed if the variation should carry both
  acceptance and rate changes. For a shape-only effect, define explicitly
  where normalization is held fixed. Inclusive sample, region and per-channel
  renormalization answer different physics questions.
- Store the individual needed members with sumw2. Reduce to a prescribed scale
  envelope or PDF/Hessian/replica uncertainty using the generator's convention.
  There is no universal conversion from all PDF members to two nuisance shapes.
- For custom generator reweighting, define a factor from generator columns,
  register any replacement branches on that factor, and compose it once into
  the event weight. Inspect both the signed yield and the variance. A large
  factor on a rare event can dominate the variance.
- Enable and publish families only for applicable datasets. For likelihood
  correlations, use the same nuisance parameter across processes/channels/eras
  only for a shared source with a common interpretation. Map the selected
  template labels explicitly in the [model](tutorials/FIRST_FIT.md).
