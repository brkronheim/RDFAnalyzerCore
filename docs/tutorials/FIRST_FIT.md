# Fit a signal strength

Use the two local MC histogram files from [weights and regions](WEIGHTS_AND_REGIONS.md).
You can do this in the signal project directory with a Core installation.
Install one backend when you reach its section. The example uses expected
data at injected signal strength `r=1`.

## Prepare and inspect templates

```bash
python -m pip install uproot
export PYTHONPATH="$RDF_CORE/core/python${PYTHONPATH:+:$PYTHONPATH}"
cp "$RDF_CORE"/examples/signal-analysis/{model.yaml,prepare_fit.py,check_fit.py} .
python prepare_fit.py model.yaml
cat cards/datacard_sr.txt
cat cards/template_summary.json
```

The configuration groups `signal_mc` and `background_mc` into fitted
`signal` and `background` processes. Each sample is normalized in the event
job. The signal-region observable is leading jet pT with edges
100, 150, 200, and 250 GeV. The three template bins become the three
likelihood observations. The expected process contributions at `r=1` are
`[20, 10, 5]` signal and `[20, 10, 10]` background, so the Asimov
observations are `[40, 20, 15]`. The control region has a separate card
and different binning. The first fit below uses `sr` only.

`prepare_fit.py` runs the existing datacard generator and checks the results
with the same model reader used by the fit driver. Expect matching
`cards/datacard_{sr,cr}.txt` and `cards/shapes_{sr,cr}.root` files, and
a `template_summary.json` with bin edges, process yields and variances.
Use `rootls -l cards/shapes_sr.root` to see `data_obs`, nominal
`signal` and `background`, and their named Up/Down shapes. Open the
[stacked prefit templates](WEIGHTS_AND_REGIONS.md#produce-weighted-signal-and-background-histograms)
to inspect the bin populations and template shifts visually. For an analysis
with native multidimensional histograms, select one observable and explicitly
project the intended region/variation/category labels into TH1 templates.
The renderer can read sparse selections directly. The card generator here
consumes the persisted 1D slices. [Sparse histogram format](../OUTPUT_SCHEMA.md) ·
[Datacard generator reference](../DATACARD_GENERATOR.md).

### Read the model

- The process ID 0 makes `signal` scale with a shared parameter `r`.
  The background rate includes a 10% log-normal nuisance `background_norm`.
- `fit_pt_sr_jetScaleUp/Down` and `fit_pt_sr_efficiencyUp/Down` become
  `shape` effects. The efficiency example is a uniform shift stored as
  templates. The generator uses the common names `jetScale` and
  `efficiency` for both processes. A name appearing in two channels of
  the same fit also shares the parameter. For independent eras, write
  distinct nuisance names and matching Up/Down suffixes, for example
  `jetScale_2022Up` and `jetScale_2023Up`, and restrict applicability to
  the relevant processes/channels. The datacard rows control correlation.
- `* autoMCStats 0 1` uses template variances to model finite MC
  statistics, including signal. The backends implement different constraint
  and shape interpolation conventions. Inspect the Rabbit result's
  `mc_stat` and `shape_interpolation` fields.
- With no data sample configured the generator saves the nominal sum as
  `data_obs`. The commands below explicitly generate expected data. No
  signal-region data are unblinded.

Keep the card and shapes together so the relative `shapes` path resolves.
For a simultaneous fit, combine the cards with unique channel labels using
`combineCards.py sr=datacard_sr.txt cr=datacard_cr.txt > datacard_joint.txt`
from `cards/` in a Combine environment. Rabbit accepts the two constituent
cards directly as separate paths after `--datacard`. Use one representation
of each channel. This changes the statistical model and the expected error.

### Check template failures before fitting

Signed MC weights are valid during histogramming. The shared model requires
nonnegative expected bin yields. Inspect the contributing samples and
systematics. If necessary, choose reviewed source-aligned bin merging and apply
it to all nominal, varied and observed templates of a channel. Keep sumw2,
add it for independent bins, and review the changed fit sensitivity. The
card generator supports `rebin` on the region. Make fit bin edges cover the
intended observable range. The generator uses in-range bins, so check
flows before generating a card. Missing directions fail generation. Confirm
that every expected process appears and bin edges agree. The shared reader
rejects negative bins and inconsistent edges. A nominal zero can be valid for
a process with no support. Rabbit's native multiplicative interpolation
requires common support for its shape shifts and rejects a zero varied bin
with positive nominal by default. Diagnose or revise binning and migration
policy explicitly. [Backend policies](../RABBIT_INTEGRATION.md).

## Fit with Combine

Activate an existing ABI-matched Combine environment, or build the framework's
Combine 11.1.0 integration using [the Combine build guide](../BUILD_WITH_COMBINE.md).
Use the Python environment matched to ROOT and install `pandas` there for
the workspace converter. CombineHarvester is optional. Before fitting,
`command -v combine` and `command -v text2workspace.py` should point to the
same active installation. For the tutorial checkout's Combine build, activate it
with the following commands. Set the prefix to your installation if it is elsewhere.

```bash
export COMBINE_PREFIX="$RDF_CORE/build/external/HiggsAnalysis/CombinedLimit"
export PATH="$COMBINE_PREFIX/bin:$PATH"
export LD_LIBRARY_PATH="$COMBINE_PREFIX/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export PYTHONPATH="$COMBINE_PREFIX/python${PYTHONPATH:+:$PYTHONPATH}"
python -m pip install pandas
```

If you built Combine separately, pass
`--combine-exe "$(command -v combine)"` to select it explicitly.

Run these commands back in the signal project:

```bash
python "$RDF_CORE/core/python/run_fit.py" \
  --datacard cards/datacard_sr.txt --backend combine \
  --dataset asimov --output-dir fits
python check_fit.py fits/combine_fit_result.json
```

The driver validates the shared input and runs MultiDimFit with
`-t -1 --expectSignal 1`, saving the workspace and robust Hessian.
Look in `fits/combine/` for `combine.log`, `multidimfitrdf_fit.root`,
`robustHesserdf_fit.root` and the workspace-bearing
`higgsCombinerdf_fit.MultiDimFit.mH120.root`. The JSON
`fit.poi_results.r` contains the estimate and symmetric profiled error
when PyROOT can read the Hessian. Check `fit.nuisance_results` and the log
for covariance or minimization problems.

For explicit workspace conversion and prefit/postfit shapes, use Combine's
FitDiagnostics. Here `-m 125` labels the workspace and outputs. It does not
change these input templates. The broad `r` interval permits the diagnostic
fit to explore around the expected minimum.

```bash
(cd cards && text2workspace.py datacard_sr.txt -m 125 -o workspace_sr.root)
mkdir -p fits/combine-diagnostics
(
  cd fits/combine-diagnostics
  combine -M FitDiagnostics ../../cards/workspace_sr.root -m 125 \
    -t -1 --expectSignal 1 --rMin -5 --rMax 10 \
    --saveShapes --saveWithUncertainties -n .Tutorial > fitdiagnostics.log 2>&1
)
rootls -l fits/combine-diagnostics/fitDiagnostics.Tutorial.root
```

Inspect `shapes_prefit/sr` and `shapes_fit_s/sr` in the diagnostics ROOT
file. Compare their total predictions to the Asimov bins. With PyROOT,
`fit_s.status()` and `fit_s.covQual()` on the `fit_s` object report
the signal-plus-background fit status and covariance quality. Inspect
`fit_s.floatParsFinal()` for nuisance estimates and constraints. The
interval printed by FitDiagnostics is asymmetric. For impacts on a fuller
model, use the native [Combine diagnostic workflow](../COMBINE_INTEGRATION.md).

## Fit with Rabbit

Keep the Core analysis environment active. Create a separate Rabbit CPU
venv from the framework's pinned setup. This downloads Rabbit and its
Python 3.12 TensorFlow runtime and can take several minutes.

```bash
RDF_RABBIT_BASE_PYTHON="$(command -v python)" bash "$RDF_CORE/scripts/setup_rabbit.sh" cpu
export RDF_RABBIT_PYTHON="$RDF_CORE/.venv-rabbit/bin/python"
python "$RDF_CORE/core/python/run_fit.py" \
  --datacard cards/datacard_sr.txt --backend rabbit --rabbit-device cpu \
  --dataset asimov --output-dir fits
python check_fit.py fits/rabbit_fit_result.json
```

The driver translates the same card and ROOT shapes into
`fits/rabbit/prepared_model.json` and
`fits/rabbit/asimov/input.hdf5`. The dedicated worker fits the
generated dataset and saves `fitresults.hdf5`, `histograms.json`,
`fit_result.json` and `rabbit.log` under `fits/rabbit/asimov/`.
The top-level `fits/rabbit_fit_result.json` gives the fitted signal
strength and error under `fit.poi_results.r`, plus `minimizer_status`,
estimated distance to minimum (`edm`), covariance and bound diagnostics.
In `histograms.json`, compare the inclusive prefit and postfit predictions
with the expected data and their variances. The model starts at the
injected point, so a valid minimizer can converge in zero iterations with
zero gradient. Check the covariance and predictions as well as the status.

Rabbit supports a defined subset of card semantics. Arbitrary RooWorkspaces
and formula rate parameters outside supported adapters are outside this
tutorial. Use the [Rabbit integration reference](../RABBIT_INTEGRATION.md)
for supported cards, optional impacts, compatible likelihood settings
and GPU operation.

## Interpret and compare

```bash
python check_fit.py fits/combine_fit_result.json fits/rabbit_fit_result.json
```

With the tutorial inputs, Combine 11.1.0 returned `r=1.000000 ± 0.487771`.
Rabbit CPU returned `r=1.000000 ± 0.483800`, with EDM zero and postfit
prediction `[40, 20, 15]`. Both profiled errors exceed the fixed-nuisance
Poisson expectation `1/sqrt(sum(S_i^2 / (S_i+B_i))) ≈ 0.245`. The script
allows 0.001 on the injected signal strength and 10% between the two
profiled errors for this fixture. It also checks Rabbit's convergence and
predictions. These broad regression limits allow modest runtime differences.
Use the actual uncertainty, nuisance pulls and covariance for physics
interpretation.

The nominal yields, bin order, nuisance names and injected dataset are
shared. Combine uses RooFit shape morphing and its autoMCStats constraints.
Rabbit's default native fit uses asymmetric log-normal shape interpolation
and its MC-statistical treatment. Compare input arrays and constrained
coordinates before attributing a discrepancy to the optimizers. The sample
agreement here is specific to this model.
[Fit troubleshooting](../TROUBLESHOOTING.md#fit-failures).


Continue with the [joint corrected fit](CORRECTED_FIT.md) to inject a
non-nominal signal strength, compare correlated SR and CR fits, and
render prefit and postfit figures.

## Use your own processes and choose a backend operation

For your own templates, group datasets into processes with a consistent
normalization per sample. Rebin inputs to common edges within each channel
before mapping variations and preserving sumw2. Use distinct channels when
observations represent distinct event populations. Review overlap if two
regions enter the same likelihood. More than one signal process may share
`r` under the default signal strength model. If you need distinct
parameters, use a backend model that explicitly declares them and verify its
parameter mapping. Keep `data_obs` creation and the `--dataset` choice explicit.
A real observed fit needs a reviewed data selection and blinding policy.

Use the [Combine guide](../COMBINE_INTEGRATION.md) for workspace diagnostics,
impacts, limits and other Combine-specific operations. The
[Rabbit guide](../RABBIT_INTEGRATION.md) describes the native fit, scans,
covariance and supported impacts modes. For a likelihood comparison across
backends, start with the [matched joint-fit settings](CORRECTED_FIT.md#compare-nested-models-and-a-likelihood-scan).
Check common physical parameter coordinates, template bins, nuisance
interpolation and MC-statistics convention. Native backend defaults may
define different likelihoods. Use covariance-aware total prediction bands.
A fit supplies correlated parameter changes across bins and processes.
