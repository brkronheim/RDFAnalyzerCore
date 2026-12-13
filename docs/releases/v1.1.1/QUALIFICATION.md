# RDFAnalyzerCore v1.1.1 qualification

The [source pins](SOURCE-PINS.json) identify the v1.1.0 baseline, the fetched
`main` and the coordinated CMS lock. The tagged v1.1.0 tree and fetched `main`
matched at the start of release preparation.

## Assessment against v1.1.0

| Concern | Finding and release resolution |
| --- | --- |
| Stale systematics | Confirmed. The existing checked Define validated one expansion. C++ legacy definitions could reuse earlier producers, vector packs lowered separately, and a changed mapping left existing consumers bound to the old column. v1.1.1 adds opt-in strict booking, dependency and axis checks while retaining legacy authoring. |
| Region and inference support | Already present. v1.1.0 propagated input and region shifts and supported eligible event-local inference reuse. This release checks missing bindings and collisions along the strict paths, and verifies weighted, migrated TH1 and ND outputs. |
| Independent authoring | Already present. The native SDK, CMake projects, Python authoring, plotter and guided fit existed. The native example now uses one typed variation-aware histogram booking call per region. The inference example runs typed overlap removal and checks all populated score bins independently. The Python production tutorial uses the same strict graph as its direct run. |
| First use and CMS visibility | The earlier public route already included `doctor` and a local sample. This release documents the evaluated Apptainer route and puts the experiment-specific capability inventory before the private checkout step. |
| Long-term support | Source compatibility guidelines, scope and rebuilding requirements are now collected in the public compatibility policy. The CI source keeps the runner updates from `main`. |

## Source and environment

- Baseline Core v1.1.0 `90177d4192855ae57dff8a548f2456e5914e5cd8` from the
  published tag. Initial `main` `0e1e668f4c3251e4228889abd8a7bc89cdb03f9e`.
- Candidate runtime revision `50154ee1d4be09f31e92cc2e1a6697227d2b791a`.
  The follow-up adds a TH1/ND parity assertion and documentation. Run products
  built before the commit used the same relevant event-processing code.
- x86-64 AlmaLinux 9, GCC 11.5.0, ROOT 6.40.04, C++17, CVMFS Python
  3.12.11, CPU ONNX Runtime 1.24.1. The CMS-enabled build used XrdCl 5.7.2.
  Both full CTest runs used an isolated Python environment installed with
  `requirements-ci.txt`, plus new local-disk fixture scratch directories.
- CMS qualification used local RDFAnalyzerCMS `3f4712aea1bb43844d0c7131337a6eeae563594d`.
  The coordinated lock retains `00409759f0f7f901f5a4dd18734c2ddcfdd80b69`.
  The v1.1.0 release record describes the latter as selecting the paired CI
  environment. Exact-pin access was blocked by CERN GitLab authentication,
  so this record qualifies only the locally available CMS source.

## Test and workflow results

| Configuration or workflow | Command and result |
| --- | --- |
| Core-only with standalone Analyzer SDK | `cmake -S . -B build-v111-core -DRDF_BUILD_EXTENSIONS=OFF -DRDF_ENABLE_XRD_ADAPTOR=OFF -DRDF_BUILD_ANALYZER_SDK=ON -DRDF_ANALYSES=ExampleAnalysis -DBUILD_TESTS=ON`, build, then `ctest --test-dir build-v111-core -j6 --output-on-failure`. **137/137 passed**. The XrdAdaptor-off warmup test now checks the expected configuration error, which was reproduced on the v1.1.0 tag. |
| CMS enabled | `cmake -S . -B build-v111-cms -DRDF_REQUIRED_EXTENSIONS=cms -DRDF_ENABLE_CMS=ON -DRDF_ANALYSES=ExampleAnalysis -DBUILD_TESTS=ON`, build, then `ctest --test-dir build-v111-cms -j6 --output-on-failure`. **158/158 passed** against the local CMS revision. The extension's infrastructure, object, MET and native authoring tests ran. |
| Python | `python -m pytest -q -rs --basetemp "$TMPDIR/tests" core/tests/python` with the candidate binding on `PYTHONPATH`. **1,872 passed, 320 subtests passed, 13 skipped**. See the skips below. |
| Standalone native | Installed the `AnalyzerSDK` component, copied `examples/native-signal` to a separate project, configured with the install prefix and `-DNATIVE_SIGNAL_INFERENCE=ON`, built and ran both executables. The ONNX oracle checked **32 populated bins** including signed contents and sumw2. Native CTest also ran that workflow at one and two threads. |
| Clean Apptainer first use | Apptainer 1.5.5 with `--cleanenv --containall`, the public CVMFS EL9 image identified in [the container procedure](../../CONTAINER.md), Core-only, XrdAdaptor off, tests off. Built `rdfanalyzer` and `rdf-plot` using cached ONNX Runtime 1.24.1, installed the Python component, ran `python -m rdfanalysis doctor`, then made valid PNG and PDF files for **168 events**. The venv contained PyYAML and NumPy plus the matching CVMFS PyROOT. |
| v1.1.0 physics comparison | Built the v1.1.0 Python binding from the tag archive and ran the tagged signal tutorial on the same files used for v1.1.1. **17 slices per sample** matched exactly in bin contents and sumw2, including flows. The changed ONNX teaching fixture is checked against its own independent oracle. |
| Local production and statistical model | `python production.py --prepare`, the Snakemake tutorial with `--cores 2`, and `python -m rdfproduction verify --output-index … --merge-receipt … --storage` completed. Four tasks covered two files per sample. Merged and direct outputs matched within `1e-12` in all 34 slices, including flows. The largest absolute differences were `1.07e-14` in contents and `2.14e-14` in sumw2. `prepare_fit.py` validated both SR and CR from each source. Both one-channel Rabbit CPU Asimov fits returned `r = 1.000000` and profiled error `0.483800`, with successful minimization and matching expected bins. Rabbit revision `a0e8323a1f6489abc5d25b6c1c90933ccee55deb`, release 0.2.5, TensorFlow 2.20.0. |

The CMake builds selected the qualification virtualenv with
`-DPython_EXECUTABLE=…` and reused the same `-DONNXRUNTIME_ROOT_DIR=…`
distribution. The strict checks exercise nominal and physical name conflicts,
missing sources, registration before and after use, repeated bindings, chained
dependencies, explicit and paired labels, vector inference input, and signed
weights through selection migration. The Python regression also tests a stale
native module and discovery on the first expression from a file-backed source.
The follow-up reran `SystematicPropagationTest` in both builds with the extra
assertion that every portable TH1 slice matches its ND counterpart's contents
and sumw2 after migration.

The 13 pytest skips were ten optional Rabbit or Combine runtime tests, two
tests that require a relocated Snakemake installation with matching bindings,
and one that requires an installed execute entry point with a private mount
fixture. Rabbit CPU and the local controller were independently exercised by
the production and fit workflow above.

## Performance

[The compiled benchmark](graph_benchmark.cc)
uses 160 definitions in chains of eight, a paired scalar input shift, and
400,000 in-memory entries. The measured loop books a fresh set of three sums
after one warm pass. Build the source as a standalone C++ executable linked to
`RDFAnalyzer::Core` using an installed SDK, with `CMAKE_BUILD_TYPE=Release`.
For v1.1.0, omit the call to `setStrictDefinitions` and run the `legacy` mode.
Run `taskset -c 63 ./graph_benchmark legacy` or `strict`. Rotate the three
configurations across 15 repetitions on the same logical CPU. All three sums
were bit-for-bit identical in every run.

| Configuration | Booking median and range, ms | Warm loop median and range, ms |
| --- | ---: | ---: |
| v1.1.0 | 1.851 (1.804–3.009) | 106.656 (102.933–147.982) |
| v1.1.1 legacy | 1.916 (1.894–2.425) | 107.932 (102.611–120.837) |
| v1.1.1 strict | 2.126 (2.083–3.555) | 107.331 (103.058–151.894) |

Strict booking added a paired median of **0.201 ms** relative to the candidate's
legacy mode in this graph. The paired median warm-loop difference was 0.876 ms
with overlapping ranges on the shared host. The checks run during booking.
These measurements characterize a bounded scalar graph. They are insufficient
to estimate performance for a real production worker, a wide inference graph,
or remote I/O.

## Documentation and remaining qualification

The GitHub Pages build used the official action image `v1.0.13`, Doxygen 1.13.1
and the generated search index. `scripts/check_pages.py` checked **136 pages
and 134 search entries** including their local targets and anchors. A separate
audit checked 777 relative links and 75 public GitHub source links in 154
Markdown files and corrected a stale Snakemake guide anchor. The public
v1.1.0 release and documentation landing page resolve. Fifteen links into the
private CMS repository were classified as access-restricted. Their remote
contents and anchors remain unverified.

The patch leaves strict mode opt-in and keeps low-level RDF escape hatches.
Global ownership tracking across arbitrary user-created branches and plugins
would require wider API changes. Production qualification here covers local
file partitioning, normalization, merging and provenance. Live batch queues,
remote I/O, exact locked CMS installation, Docker and Podman, GPU inference,
and a fresh Combine build remain separate qualification scopes. The public
CMS inventory describes implemented recipes and existing checks, with physics
validation owned by the analysis and relevant CMS groups.
