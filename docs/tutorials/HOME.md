# NanoAOD to a fitted signal strength

For an independent compiled project, see [native C++](NATIVE_CPP.md) and
[ONNX inference with regions and systematics](NATIVE_INFERENCE.md). Python users
can start with [authoring](AUTHORING.md). Find additional operations in the
[task index](../INDEX.md).

Start with [installation](../GETTING_STARTED.md), then choose an
[authoring route](AUTHORING.md). Both routes can reach the same downstream
plotting and statistical tools.

- [Native C++](NATIVE_CPP.md) builds an independent project with typed
  object selection, candidate ranking and weights. Continue with
  [native CMS recipes](CMS_NATIVE_RECIPES.md) and the [joint corrected fit](CORRECTED_FIT.md).
- [Python](SIGNAL_PLOTS.md) starts with a native histogram from one branch.
  Continue with [compiled expressions and Numba](AUTHORING.md#write-a-python-analysis)
  and the [typed CMS recipe](CMS_OBJECTS.md).
- Look up [objects and matching](../OBJECT_CATALOG.md) or [correction availability](../CORRECTION_CATALOG.md).

Use the same two-jet example from input to fit. Each checkpoint can be rerun
from the files in `examples/signal-analysis`. The default inputs are generated
locally and represent a teaching model.

| Step | What you will do |
| --- | --- |
| 0 | [Install and verify the environment](../GETTING_STARTED.md) |
| 1–2 | [Plot a branch, create a project, select jets and plot dijet mass](SIGNAL_PLOTS.md) |
| 3 | [Apply CMS corrections and compare corrected objects](CMS_OBJECTS.md) |
| 4–6 | [Use signed weights, normalize samples, propagate variations and add regions](WEIGHTS_AND_REGIONS.md) |
| 7 | [Split work across files and verify production outputs](PRODUCTION.md) |
| 8–9 | [Prepare templates and inspect the likelihood model](FIRST_FIT.md#prepare-and-inspect-templates) |
| 10 | [Fit with Combine](FIRST_FIT.md#fit-with-combine) |
| 11 | [Fit with Rabbit](FIRST_FIT.md#fit-with-rabbit) |
| 12 | [Read and compare the fits](FIRST_FIT.md#interpret-and-compare) |

You can run the expected fits from local, synthetic signal and background
histograms. Real CMS data, production infrastructure and CMS corrections are
optional for the fit exercise.
