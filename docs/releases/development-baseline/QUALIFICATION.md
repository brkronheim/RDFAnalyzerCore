# Strict graph and SDK development qualification

This record describes an unpublished development candidate. See the [cumulative v1.2.0 release notes](../v1.2.0/RELEASE_NOTES.md).

The [source pins](SOURCE-PINS.json) identify the v1.1.0 baseline, the fetched
`main` and the coordinated CMS lock. The tagged v1.1.0 tree and fetched `main`
matched at the start of release preparation.

## Assessment against v1.1.0

| Concern | Finding and release resolution |
| --- | --- |
| Stale systematics | Confirmed. The existing checked Define validated one expansion. C++ legacy definitions could reuse earlier producers, vector packs lowered separately, and a changed mapping left existing consumers bound to the old column. development baseline adds opt-in strict booking, dependency and axis checks while retaining legacy authoring. |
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
| Core-only with standalone Analyzer SDK | `cmake -S . -B build-development-core -DRDF_BUILD_EXTENSIONS=OFF -DRDF_ENABLE_XRD_ADAPTOR=OFF -DRDF_BUILD_ANALYZER_SDK=ON -DRDF_ANALYSES=ExampleAnalysis -DBUILD_TESTS=ON`, build, then `ctest --test-dir build-development-core -j6 --output-on-failure`. **137/137 passed**. The XrdAdaptor-off warmup test now checks the expected configuration error, which was reproduced on the v1.1.0 tag. |
| CMS enabled | `cmake -S . -B build-development-cms -DRDF_REQUIRED_EXTENSIONS=cms -DRDF_ENABLE_CMS=ON -DRDF_ANALYSES=ExampleAnalysis -DBUILD_TESTS=ON`, build, then `ctest --test-dir build-development-cms -j6 --output-on-failure`. **158/158 passed** against the local CMS revision. The extension's infrastructure, object, MET and native authoring tests ran. |
| Python | `python -m pytest -q -rs --basetemp "$TMPDIR/tests" core/tests/python` with the candidate binding on `PYTHONPATH`. **1,872 passed, 320 subtests passed, 13 skipped**. See the skips below. |
| Standalone native | Installed the `AnalyzerSDK` component, copied `examples/native-signal` to a separate project, configured with the install prefix and `-DNATIVE_SIGNAL_INFERENCE=ON`, built and ran both executables. The ONNX oracle checked **32 populated bins** including signed contents and sumw2. Native CTest also ran that workflow at one and two threads. |
| Clean Apptainer first use | Apptainer 1.5.5 with `--cleanenv --containall`, the public CVMFS EL9 image identified in [the container procedure](../../CONTAINER.md), Core-only, XrdAdaptor off, tests off. Built `rdfanalyzer` and `rdf-plot` using cached ONNX Runtime 1.24.1, installed the Python component, ran `python -m rdfanalysis doctor`, then made valid PNG and PDF files for **168 events**. The venv contained PyYAML and NumPy plus the matching CVMFS PyROOT. |
| v1.1.0 physics comparison | Built the v1.1.0 Python binding from the tag archive and ran the tagged signal tutorial on the same files used for development baseline. **17 slices per sample** matched exactly in bin contents and sumw2, including flows. The changed ONNX teaching fixture is checked against its own independent oracle. |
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
| development baseline legacy | 1.916 (1.894–2.425) | 107.932 (102.611–120.837) |
| development baseline strict | 2.126 (2.083–3.555) | 107.331 (103.058–151.894) |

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

## Final integration review

The starting candidate was `35a9ed598f9579b1f34ecb8a835b2737ff366978`.
The clean targeted builds exercised runtime revision
`3358ea2374293ae0a3110513f5c875b264e1feaf`. The tutorial settings were
committed at `8e19962594a9bf8f791c32e8e1934346c382cf0e`. The final executable
source is `25207cd605a59b087b5712db85047b0bb1291c7f`. It changes strict
scalar batch booking and its regression tests. The earlier suite, production
and fit results remain associated with their recorded source.

### CMS release gate

The lock still selects `00409759f0f7f901f5a4dd18734c2ddcfdd80b69`. The local
CMS checkout and the earlier CMS qualification source both resolve to
`3f4712aea1bb43844d0c7131337a6eeae563594d`. The locked object was absent from
the available checkouts and bundle. CERN GitLab HTTPS and SSH both required
credentials unavailable to the qualification session. The v1.1.0 release
record describes a CI-only change between these revisions. An independent
tree comparison requires the locked object. The public campaign inventory
therefore describes the locally inspected registry and its documented
qualification scope. **The exact lock is a coordinated CMS release blocker.**

The local 2022 pre-EE tutorial reproduced an erroneous strict-mode rejection
on the shared `cms_jes_Total` Up/Down factor. Core now checks the correction
name, ordered inputs, arguments and evaluation settings and permits identical
vector bindings on the same managed graph. Strict vector batches build their
shared input pack once, including any shifts required by later outputs.
The strict native production replay also exposed a repeated shared-input
definition when booking the three pileup outputs in one scalar batch. The
final runtime books that pack once and tests a batch containing both a
nominal-only output and a propagated output. Legacy mode remains the default.

The local CMS Summer22 data-electron and data-muon recipes create identity
shift columns with `Define` on nominal lepton kinematics, then register them
as variations of those inputs. The strict fixtures rejected that ordering
during registration. The strict simulation electron and muon cases booked
and ran before the corresponding data failures. The extension needs
`DefineNominal` for such fixed physical outputs, including the Run 2
electron identity path. The Core regression exercises
explicitly calibrated columns derived from the nominal input using
`DefineNominal`. The [CMS recipe guide](../../tutorials/CMS_NATIVE_RECIPES.md)
documents the local compatibility limitation. The late-binding guard stays
active for ordinary `Define`.

A targeted repeat kept the data identity cases and Run 2 identity electrons
in legacy mode while retaining strict mode for Summer22 simulation leptons
and AK8. The non-unity correction and varied-selection assertions passed.
The private CMS source and lock were unchanged.

### Graph and interface checks

- A late binding on a source or intermediate used by a managed definition
  remains rejected. The tests exercise a chain, a varied histogram weight,
  a migration predicate, and packed BDT inputs. Two additional cases now
  reject promoting exact labels to a pair after an axis is booked and
  generating an automatic shift that an existing mapping would hide at nominal.
- Failure during filter lowering leaves the preceding cumulative masks in
  place. The predicate may already have been defined. After a composite
  booking failure, discard the Analyzer and reconstruct the graph. The
  supported boundary and examples are in [systematic authoring](../../SYSTEMATIC_AUTHORING.md#enable-strict-graph-construction).
- The v1.1.0 abstract systematic-manager contract has ten pure virtual methods.
  Its existing virtual signatures carry forward. A representative injected
  manager implementing only those hooks builds and executes a column graph in
  legacy mode. Its inherited strict setter rejects opt-in. A custom manager
  implementing strict mode must enforce binding and axis checks and report
  strict capability. The extension manifest API level remains **1** for this
  source contract. C++ objects, plugins, bindings and extensions require
  rebuilding for the new binary layout.

### Python collection reconciliation

Collected the published v1.1.0 archive and the development baseline candidate with
`python -m pytest --collect-only -q -p no:cacheprovider core/tests/python`
in the same Python 3.12 environment, with each revision's own binding and
Python source. All **1,885 Core IDs** agreed in order. The hash of the
newline-delimited IDs was `4d5a8d19369d7843c2ef476e910f32591de88bc942336c66f02d21dbd2012af0`
for both. `core/tests/python` is unchanged between the releases.

The earlier v1.1.0 temporary test directory contains CMS pytest fixtures.
The local CMS suite adds **45** IDs from `test_authoring.py`,
`test_preflight.py` and `test_rucio_discovery.py`. Its separate replay
passed **45 tests and nine subtests**. The v1.1.0 combined total was
1,930 collected outcomes (1,912 passed and 18 skipped). The prior development baseline
Core-only total was 1,885 (1,872 passed and 13 skipped). Adding the CMS
collection accounts for the 45-ID difference and the nine subtests. The
historical per-test skip record is unavailable, so the five differences in
pass versus skip status cannot be assigned to specific IDs. There is no
Core Python collection loss to restore.

### Targeted qualification results

The follow-up used the same EL9, ROOT 6.40.04, GCC 11.5.0 and Python 3.12
environment. Builds used new directories and local-disk test scratch.

| Runtime source and scope | Commands and results |
| --- | --- |
| `3358ea2374`, Core-only release build with the Analyzer SDK | CMake used `RDF_BUILD_EXTENSIONS=OFF`, `RDF_ENABLE_XRD_ADAPTOR=OFF`, `RDF_BUILD_ANALYZER_SDK=ON` and `BUILD_TESTS=ON`. Eight CTest entries passed, covering the systematic manager and propagation, correction manager, BDT, ONNX, ND histogram manager and native inference with one and two threads. The Python authoring CTest hit its 120-second limit on the shared filesystem. `python core/tests/cpp/test_python_authoring.py` from local scratch against the same binding passed all 30 cases. |
| `3358ea2374`, local CMS 3f4712 | Configured `RDF_REQUIRED_EXTENSIONS=cms`, `RDF_ENABLE_CMS=ON` and `BUILD_TESTS=ON` and rebuilt the binding and fixture executables. The infrastructure, electron, and MET binaries passed **66**, **17**, and **16** checks respectively from local scratch. Jet energy scale, corrected object collections and native authoring passed under CTest. Native object authoring hit the shared-filesystem timeout and passed from local scratch in legacy mode. The strict variant of native authoring passed the non-unity JEC/JER, MET and acceptance checks. The real Summer22 tutorial ran in strict mode with **168 events**, signed generator weights, efficiency shifts and region-specific JES/JER histograms. |
| Installed SDK and initial setup | `cmake --install ... --component AnalyzerSDK` and `--component Python` supplied the C++ and Python runtimes for the AGC replay. The standalone AGC target configured with `-DCMAKE_PREFIX_PATH=<SDK>` and the historical SDK’s package version and built against that prefix. A clean Core configure downloaded CPU ONNX Runtime 1.24.1 with `ONNXRUNTIME_ROOT_DIR` unset. The Apptainer result above still requires CVMFS and records its cached dependencies. |
| `8e19962594`, recommended Python authoring | Ran `examples/python-authoring/analysis.py --mode run`, `examples/systematics-inference/analysis.py --mode run` and `examples/native-signal/author.py` against the clean follow-up module after generating their fixture inputs. All completed with strict mode enabled, including the BDT example's event counts and weighted histogram assertions. |
| `25207cd605`, final Core runtime | Rebuilt `rdfanalyzer`, `testCorrectionManager` and `testSystematicPropagation` in the Core-only configuration. The two suites passed **72** and **30** checks respectively, including strict scalar batch reuse, nominal-only calibrated bindings, late registration and TH1/ND parity with signed weights and migration. |
| `25207cd605`, standalone installed SDK | Installed the `AnalyzerSDK`, `Python` and `PythonController` components into a fresh local prefix, built the installed `analyzer-sdk` CMake example and ran native C++ and Python/Numba from that installation. Both strict graphs processed **168** events in one event loop each, matched the signed sum of **120** and agreed in histogram contents, flows and sumw2 to floating-point precision. |
| `25207cd605`, native CMS production with local CMS 3f4712 | Rebuilt `native_signal` and `rdfanalyzer`. Ran `production.py --prepare --native-exe …` and the tutorial Snakefile with `--cores 2`. `rdfproduction verify --output-index … --merge-receipt … --storage` verified all **four** partitions and both merges. Direct and merged outputs matched in bin contents for **44** physics TH1s and **four** counters, including underflow and overflow. The largest absolute sumw2 difference was `1.14e-13`. The corrected fit model accepted both merged templates and generated the SR and CR cards. The earlier Core-only Rabbit results above remain the fit reproduction evidence. |

The installed SDK, direct runtime, signed-bin and production checks qualify
Core-only use. The coordinated release still requires access to the locked
CMS source and a rebuild and test against it. Public AGC links beyond the
upstream specification depend on the separate project's publication.

The updated documentation rendered with the official GitHub Pages builder.
The final link check covered 136 rendered pages and 134 search entries,
including the CMS gate and reference-analysis anchors. The upstream IRIS-HEP
AGC v2.0.0 release link resolves. Private CMS links remain access-restricted.

### AGC evidence and scope

The separate local AGC checkout contains working-tree changes and unpublished
qualification outputs. Its initial recorded Core candidate is `35a9ed598f`.
The independent CMake project explicitly pins its SDK version. The development baseline
rebuild selects the historical SDK’s package version through `-DAGC_CORE_VERSION` and recompiles against the installed
SDK. The older exact-version rejection is expected CMake behavior.

The small CMS checkpoint uses one SHA-256-verified public file with 36,651
entries. The local replay on the initial candidate compared bare ROOT,
C++ legacy and strict, Python/Numba legacy and strict, and Coffea against
the upstream v2.0.0 processor at
`c37bf595519089fb1f20272721c705a20cd34d24`. All six agreed on the counts
and contents and variances of all 20 slices, including flows. The separate
local AGC working records also show integrated strict inference and the native
histogram helper matching the comparison on the small CMS checkpoint, and
an ATLAS strict checkpoint. Those additional records are local AGC evidence.
The reported 370 GeV boundary migration in the nine-sample comparison
comes from the analysis's float32 versus common64 trijet arithmetic. It is
outside Core's booking and storage contract.

The same upstream oracle passed all five bare and Core routes after a clean
SDK install at runtime revision `3358ea2374`. The maximum absolute residuals
were `1.57e-13` in bin contents and `2.85e-13` in sumw2. The earlier Coffea
comparison used a separate AGC environment. The new driver stopped at the
Coffea route because its Core environment lacked `hist`. The upstream oracle
ran using the existing Coffea environment. It validates the new runs rather
than treating the earlier Coffea artifact as a new execution. The final
scalar-batch patch does not touch the weights used by this bounded replay.

The local AGC full CMS graph comparison booked 242 histogram actions. Two
reverse-order trials of its manual path measured strict-minus-legacy booking
differences of **+31 ms** and **−120 ms**. A separate single checkpoint booked
the same strict physics graph in 292 ms with manual actions and 411 ms with
the helper, with matching outputs. These observations include the graph and
histogram setup and have insufficient controls to isolate strict validation or
helper cost. They establish neither a general overhead bound nor an event-loop
speed claim. The [scalar benchmark above](#performance) isolates a smaller
booking workload.

### Follow-up performance work

1. Profile per-entry transport and histogram filling on a matched varied
   workload with identical contents, flows, sumw2 and output work. Separate
   storage occupancy, action cost and intermediate-vector allocations before
   changing a histogram or object representation.
2. Measure fresh-worker Python/Numba compile time and RSS separately from warm
   execution. Compare persistent workers and versioned kernel artifacts under
   the same CPU, output and lifetime constraints.
3. Compare inference end to end, including feature formation, gating and
   candidate ranking, across the applicable native backends. Keep score,
   winning-candidate and variation-template parity in the acceptance gate.

Keep these investigations out of the patch release. The matched AGC study
compares workloads and frontends. It does not establish third-party adoption
or certification.
