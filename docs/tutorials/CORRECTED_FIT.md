# Fit two channels with actual CMS correction variations

Use the native CMS build from the [C++ tutorial](NATIVE_CPP.md) and
activate your [Combine](FIRST_FIT.md#fit-with-combine) or
[Rabbit](FIRST_FIT.md#fit-with-rabbit) runtime before the fit steps.
This checkpoint uses the deterministic signal and background fixtures
and real Summer22 JEC, JER, PUPPI MET and pileup payloads. The modeled
shape changes include actual total JES and pileup variations. The input
events, analysis regions and signal-strength injection are a teaching
exercise.

## Build and inspect the corrected shapes

Run in a fresh tutorial run directory with the CMS-enabled
`native_signal` and `rdf-plot` already built.

```bash
native_signal="$RDF_CORE/build/native/analyses/NativeSignal/native_signal"
plotter="$RDF_CORE/build/native/core/rdf-plot"
python "$RDF_CORE/examples/signal-analysis/make_input.py"
cp "$RDF_CORE/examples/native-signal/config.yaml" signal.yaml
cp signal.yaml background.yaml
```

In `signal.yaml`, leave the signal input and normalization at 0.5.
Set `metaFile: cms-signal.root`, uncomment `era: 22pre` and
`tutorialPileup: true`. In `background.yaml`, use the same era and
pileup options, set `fileList: inputs/background.root`,
`name: background`, `tutorialNormalization: 0.25` and
`metaFile: cms-background.root`.

```bash
"$native_signal" signal.yaml
"$native_signal" background.yaml
export PYTHONPATH="$RDF_CORE/core/python${PYTHONPATH:+:$PYTHONPATH}"
python -m pip install uproot PyYAML
python "$RDF_CORE/examples/signal-analysis/prepare_fit.py" \
  "$RDF_CORE/examples/native-signal/model-cms.yaml"
```

Check `cms-cards/template_summary.json`. The jet pT and mass
corrections precede jet selection, four-vector combinations and
region assignment. JES changes the background acceptance and bin
contents. The named pileup variations replace just the pileup
factor. JER histograms are available. Their shifts happen to leave
these coarse fit bins unchanged, so the example model selects JES
and pileup. The standard generator groups samples into processes and
writes a signal and a control card with sumw2. Both channels share
nuisance names, including the background normalization.

## Challenge the optimizer

Prepare fixed, fractional synthetic observations with `r=1.6`.
The input fit point is 0.7 in Combine and is the standard nominal
value of 1 in Rabbit. Use the observed-data mode on **these synthetic
files** to consume exactly the same counts with either backend.

```bash
python "$RDF_CORE/examples/signal-analysis/inject_signal.py" cms-cards joint-full
```

The helper copies the shapes into a new directory and writes each
observation bin as `B + 1.6*S`. It preserves the nominal and varied MC
templates and their variances. It writes one `data_obs` key per file
so ROOT and uproot use the same observation. The new observation and
bin expectations are recorded in `injection.json`.

### Combine

```bash
(
  cd joint-full
  combineCards.py sr=datacard_sr.txt cr=datacard_cr.txt > joint.txt
  text2workspace.py joint.txt -m 125 -o workspace.root
  combine -M FitDiagnostics workspace.root -m 125 --setParameters r=0.7 \
    --rMin -2 --rMax 6 --saveShapes --saveWithUncertainties -n .Tutorial > combine.log 2>&1
)
```

Check `joint-full/combine.log` and
`joint-full/fitDiagnostics.Tutorial.root`. The broad numerical range is
for this diagnostic exercise. Check positive bin expectations in the
physical interval you interpret. The combined card can carry per-channel
`autoMCStats` directives, which Combine handles directly.

### Rabbit

In the dedicated CPU environment setup from the first fit, use the two
constituent cards in one fit. The shared reader handles their global
`autoMCStats` syntax separately and correlates matching nuisance names.

```bash
python "$RDF_CORE/core/python/run_fit.py" \
  --datacard joint-full/datacard_sr.txt joint-full/datacard_cr.txt \
  --backend rabbit --rabbit-device cpu --dataset observed \
  --output-dir joint-full/rabbit-results
```

Use either the joint card in Combine or the two unique channels in
Rabbit. Including the combined and constituent cards in the same fit
would duplicate the channels.

## Plot the fitted distributions

From the run directory generate plot requests and render them.

```bash
python "$RDF_CORE/examples/signal-analysis/plot_fit.py" joint-full/injection.json \
  --combine joint-full/fitDiagnostics.Tutorial.root --output joint-full/combine-plots \
  --process-stacks
"$plotter" --config joint-full/combine-plots/plots.yaml

python "$RDF_CORE/examples/signal-analysis/plot_fit.py" joint-full/injection.json \
  --rabbit joint-full/rabbit-results/rabbit/observed/histograms.json \
  --output joint-full/rabbit-plots --process-stacks
"$plotter" --config joint-full/rabbit-plots/plots.yaml
```

Each output has `sr.png`, `sr.pdf`, `cr.png`, and `cr.pdf`. The two
curves show the inclusive prefit and postfit expectations. The points
show the fixed synthetic observations with counting errors. The
prediction variances are in each `predictions.json`. The overlay draws the
central lines. FitDiagnostics may store index bins, which the plot request
maps back to the original leading-jet pT edges. Check the native fit covariance and nuisance
estimates before interpreting the change.

![Signal-region prefit and postfit expectations for the fixed synthetic injection](assets/corrected-postfit.png)

```bash
python "$RDF_CORE/examples/signal-analysis/check_joint_fit.py" joint-full/injection.json \
  --combine joint-full/fitDiagnostics.Tutorial.root \
  --rabbit joint-full/rabbit-results/rabbit_fit_result.json > joint-full/summary.json
```

The Rabbit summary retains convergence, EDM, covariance and prefit/postfit
details. The Combine result provides minimizer status, covariance quality,
nuisance estimates and errors. Compare a fitted nuisance's value with its
prior center and its error with its prior width. The checked fit recovered
`r=1.6` in both backends and the nuisance constraints stayed compatible
with the injected nominal model.

## Compare nested models and a likelihood scan

Use `inject_signal.py cms-cards joint-poisson --level poisson` for the
fixed-nuisance model. The other levels are `rate` (background normalization),
`weight` (plus pileup), `shape` (plus JES) and `full` (plus finite-MC
statistics). Repeat the same fit steps in each corresponding directory.
All use both correlated channels and the same synthetic observations.

| Model | Combine local error on r | Rabbit local error on r |
| --- | ---: | ---: |
| Fixed-nuisance Poisson | 0.1983 | 0.1985 |
| + background rate | 0.2221 | 0.2222 |
| + pileup | 0.3980 | 0.3987 |
| + JES | 0.4000 | 0.4064 |
| + MC statistics | 0.5092 | 0.5036 |

The fixed-nuisance information is
`sum(S² / (B + 1.6*S))` over both channels. Its inverse square root
checks the local uncertainties. Use the native Combine grid below to
compare the finite displacement likelihood against the independent
Poisson deviance.

```bash
(
  cd joint-poisson
  combine -M MultiDimFit workspace.root -m 125 --algo grid --points 9 \
    --alignEdges 1 --rMin 0.8 --rMax 2.4 -n .Profile
)
python "$RDF_CORE/examples/signal-analysis/check_joint_fit.py" joint-poisson/injection.json \
  --combine joint-poisson/fitDiagnostics.Tutorial.root \
  --rabbit joint-poisson/rabbit-results/rabbit_fit_result.json \
  --poisson-scan joint-poisson/higgsCombine.Profile.MultiDimFit.mH125.root
```

As constrained parameters float, uncertainty depends on the weight and
shape morphs and on how finite simulation statistics enter the likelihood.
Combine's template morphing and Gaussian treatment in this model differ
from native Rabbit's log-normal shape and gamma MC treatment. FitDiagnostics
also reports asymmetric intervals. The defaults need not yield identical
profiles or uncertainties. Use the [backend reference](../RABBIT_INTEGRATION.md)
for compatibility options and further diagnostics.

For a profile with all nuisances, use the Combine grid command in
`joint-full`, and run Rabbit with `--scan r`:

```bash
python "$RDF_CORE/core/python/run_fit.py" \
  --datacard joint-full/datacard_sr.txt joint-full/datacard_cr.txt \
  --backend rabbit --rabbit-device cpu --dataset observed --scan r \
  --output-dir joint-full/rabbit-scan
```

Rabbit stores the scan in `rabbit/observed/fitresults.hdf5` under the
output directory. The native histogram for this fit is
`nll_scan_rdf_internal_0`. Convert the internal coordinate to physical r
using the saved `model.json` and
`statistical_inference.parameters.restore_parameters` before aligning the
grids. The verified profiles share a minimum at 1.6. At r=2.4 the
Combine ΔNLL is about 0.81 and the interpolated Rabbit ΔNLL is about 0.91.
Differences away from the minimum include the effects of interpolation
between grid points and the backend likelihood conventions described above.


## Diagnose the pileup uncertainty

```bash
python "$RDF_CORE/examples/signal-analysis/diagnose_shape.py" cms-cards/template_summary.json
```

The synthetic fixture samples `Pileup_nTrueInt` only between 20 and 29.
The actual Summer22 BCD payload yields an up/down rate response of
about -23%/+27–28% after selection in each signal/control region and process.
The nuisance is shared across all four templates. The local Poisson
information estimate gives `sigma(r)=0.399` with the full pileup effect
and `0.222` with its rate component removed. Its correlation with r is
about 0.83. This diagnostic changes no templates. The increase reflects
the fixture's narrow pileup population and the resulting common rate
dependence.

For a matched profile, copy the cards and use template-derived rates
(`rate -1 -1` per card) on both backends. Use Rabbit's
`--rabbit-likelihood combine --rabbit-mc-stat card` and evaluate
Combine `MultiDimFit --algo fixed --fixedPointPOIs r=<physical point>`
at the decoded Rabbit scan points. Compare ΔNLL from each backend's
own minimum. For these fixed synthetic observations and the matching
shape and Gaussian MC-statistics conventions, five matched points
from r=0.795 to 2.390 differed by at most `2.7e-5` in ΔNLL.

A second controlled run perturbed the three synthetic bins by
`(+2, -3, +1)` in SR and `(-1, +2, -2)` in CR. With the same
compatibility settings the fitted r was 1.5231 in Combine and 1.5226
in Rabbit. The nuisance shifts include a nonzero JES pull.
