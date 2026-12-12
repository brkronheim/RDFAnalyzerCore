# Weight events, add systematics and compare samples

From the signal project directory with the [analysis environment active](../GETTING_STARTED.md),
use the same synthetic files from `python make_input.py`. This checkpoint works
with Core alone. It demonstrates all the output names consumed by
[the fit tutorial](FIRST_FIT.md).

## Produce weighted signal and background histograms

```bash
python analysis.py inputs/signal.root --stage fit --weight gen \
  --normalization 0.5 --sample "Tutorial signal" --output fit-signal
python analysis.py inputs/background.root --stage fit --weight gen \
  --normalization 0.25 --sample "Tutorial background" --output fit-background
cp "$RDF_CORE/examples/signal-analysis/fit_plots.yaml" .
rdf-plot --config fit_plots.yaml --report fit-signal/plots/regions-report.yaml
```

Open `fit-signal/plots/signal-region.png` and `control-region.png`. Both use
the same signal and background ROOT outputs. The plotting request uses
`readSystematics: true` to read the saved up/down shapes and draw an
uncertainty envelope. Histogram statistical errors come from sumw2. The
nuisance names match across samples, so the renderer adds their shifts
coherently before forming the envelope.

![Expected signal and background in three signal-region bins with uncertainty bands](assets/signal-region.png)

### Normalize once

For simulation, use `genWeight` with its sign. The expected events in a bin
are the sum of event weights in the bin multiplied by
`L [pb^-1] × σ_eff [pb] / sum(genWeight)`. Use the complete generated sum
corresponding to the files and the effective cross section, including any
applicable filter efficiency or branching fractions. For NanoAOD MC, check
the `Runs/genEventSumw` counter or the production manifest against the
exact input coverage. An arbitrary subset of one dataset needs an explicit
normalization policy. Data use unit weights here.

The teaching samples have 168 and 672 entries with signed sums of 120 and
480. Their factors 0.5 and 0.25 model effective cross sections of 0.06 and
0.12 pb, at a teaching luminosity of 1000 pb⁻¹. The inclusive yields are
60 and 120, with variances 42 and 42 respectively. The histogram variance
is the sum of squared **final** weights, including the normalization factor.
Weight cancellation reduces the yield while leaving positive uncertainty.
Keep these shapes at physical normalization for the likelihood. `--shape`
only changes the separate plots produced by the analysis script.

### Apply weight and object variations

`analysis.weights()` multiplies the generator, efficiency and normalization
factors once. In this example a constant efficiency has independent up and
down columns. A recipe-derived factor can depend on corrected objects.

```python
weights = analysis.weights(
    {"generator": "genWeight", "efficiency": "efficiency"},
    normalizations={"sample": 0.5},
    variations={"efficiency": ("efficiency", "efficiency_up", "efficiency_down")},
)
```

The example defines shifted jet pT columns and registers a pair with
`analysis.register_variation_pair("Jet_pt", "jetScale", up, down)` before
using `Jet_pt` in the selection. This shift is a teaching variation.
In the corrected CMS run the real calibration supplies the registered
families. Nominal and varied event weights are evaluated at the corresponding
graph state. Weight and kinematic shifts in the example vary one family at a time.

The signal region `sr` uses leading selected pT ≥100 GeV and `cr` is below
100 GeV, both with two selected jets. Their predicates are declared before the
region definitions. The shift changes the signal-region raw count from 98 to
112 for `jetScaleUp` and to 84 for `jetScaleDown`. The weight-only
`efficiencyUp` changes the weighted yield with the same 98 entries.
That illustrates the difference between event migration and multiplicative
weights. Compare `fit_pt_sr`, `fit_pt_sr_jetScaleUp` and
`fit_pt_sr_efficiencyUp` in the metadata file to see both effects.

The plot names are local presentation labels. The histogram suffixes must
match the nuisance names used in `model.yaml`. If you carry actual CMS
variations into a model, configure their exact families and correlations
for your eras. [Systematic authoring and propagation](../SYSTEMATIC_AUTHORING.md).

Next, [prepare your fit](FIRST_FIT.md), or [scale to production](PRODUCTION.md)
when the local outputs and selections are ready.
