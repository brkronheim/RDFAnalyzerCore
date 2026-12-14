# Reference analyses and comparisons

See [benchmarks and physics validation](performance/README.md) for the independent AGC and CMS Integration Challenge workloads.

| Reference | What you can reproduce |
| --- | --- |
| [Native signal example](tutorials/NATIVE_CPP.md) | Independent CMake build, typed reconstruction, signed weights, region templates, and a route to the local fit. |
| [Native inference example](tutorials/NATIVE_INFERENCE.md) | ONNX score and an independent bin-by-bin check of region migrations, signed weights, and sumw2. |
| [Python signal example](tutorials/SIGNAL_PLOTS.md) | The same local input and histogram workflow from Python, with a route to Snakemake production. |
| [v1.1.0 qualification](releases/v1.1.0/QUALIFICATION.md) | Native inference timings and numerical comparisons on specified workloads and revisions. |

## Analysis Grand Challenge

The [IRIS-HEP Analysis Grand Challenge v2.0.0](https://github.com/iris-hep/analysis-grand-challenge/releases/tag/v2.0.0)
defines public CMS top-quark workloads and a companion ATLAS four-lepton
analysis. A separate project maintained by the RDFAnalyzerCore authors uses
those specifications to compare native C++, Python/Numba, and other frameworks
on matched data, selections, and histogram outputs. Its release references
will be added here once a public release and reproduction instructions are
available.

Comparisons across frameworks should describe the matching input, selection,
variations, outputs, concurrency and software versions.
