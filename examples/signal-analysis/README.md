# Signal analysis starter

Copy this README, `analysis.py` and `make_input.py` into your own directory.
Activate ROOT, the RDFAnalyzer Python installation and `rdf-plot` as described
in `docs/GETTING_STARTED.md` in the framework checkout.

```bash
python make_input.py
python analysis.py inputs/signal.root --inspect
python analysis.py inputs/signal.root
rdf-plot --config signal/plots.yaml
```

Open `signal/plots/n_jet.png`. Replace `inputs/signal.root` with your file,
keep its input paths and sample normalization with your analysis, and use
`--stage objects` for selected jets and dijet mass. Choose a fresh `--output`
directory for a new event-processing run. Edit `plots.yaml` and rerun
`rdf-plot` to change the figure without processing events again.

The tutorial checkpoints in `docs/tutorials` cover CMS corrections, systematic
histograms, combining samples and regions, and fitting an expected signal
strength. Keep generated ROOT and plot files outside source control.

Run the automated local fixture check with `python "$RDF_CORE/examples/signal-analysis/verify.py"`.
Add `--cms` when the pinned CMS extension and CVMFS Summer22 payload are
available. Add `--templates` with `uproot` installed and "$RDF_CORE/core/python"
on `PYTHONPATH` to check the prepared model. The `cpp/` directory contains the compiled C++ starter for the same
first plot.
