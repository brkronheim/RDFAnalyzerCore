# Reference analyses and comparisons

| Reference | What you can reproduce |
| --- | --- |
| [Native signal example](tutorials/NATIVE_CPP.md) | Independent CMake build, typed reconstruction, signed weights, region templates, and a route to the local fit. |
| [Native inference example](tutorials/NATIVE_INFERENCE.md) | ONNX score and an independent bin-by-bin check of region migrations, signed weights, and sumw2. |
| [Python signal example](tutorials/SIGNAL_PLOTS.md) | The same local input and histogram workflow from Python, with a route to Snakemake production. |
| [v1.1.0 qualification](releases/v1.1.0/QUALIFICATION.md) | Native inference timings and numerical comparisons on specified workloads and revisions. |

The Analysis Grand Challenge analysis is maintained separately. This page can
link it once it has a reachable public release and reproducible instructions.
Comparisons across frameworks should describe the matching input, selection,
variations, outputs, concurrency and software versions.
