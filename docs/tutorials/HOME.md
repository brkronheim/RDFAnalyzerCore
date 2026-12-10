# NanoAOD to a fitted signal strength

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
