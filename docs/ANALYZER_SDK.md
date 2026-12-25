# Optional installed Analyzer SDK

The optional SDK delivers the existing Analyzer and core manager contracts as
`find_package(RDFAnalyzerCore CONFIG REQUIRED)` and `RDFAnalyzer::Core`.
It adds no Analyzer method, compiler ABI or mandatory plugin/provider interface.
The independently installable `RDFNativeAuthoring` and Python components remain
available.

The SDK supports core-only CPU builds on Linux. CUDA, extension factories and
custom dictionaries retain their checkout build paths. CMS SDK delivery is
separate work.
`RDF_BUILD_ANALYZER_SDK` selects optional installation packaging, not a performance
knob. The SDK bundles the selected CPU ONNX runtime; it requires no GPU provider.

Set `RDF_ENABLE_XRD_ADAPTOR=ON` when configuring to include the adaptor library,
ROOT dictionary and headers in the SDK. The downstream `RDFAnalyzer::Core`
target links the installed library and the installed Python component uses
the same payload. The matching XrdCl runtime remains an external dependency
owned by the ROOT/XRootD environment. The installed library keeps the resolved
external dependency search paths recorded at build time.

Use a private build and prefix with the repository's matching compiler/runtime
environment and an existing ONNX installation to avoid a producer download:

```bash
cmake -S . -B /tmp/rdf-sdk-build \
  -DRDF_BUILD_ANALYZER_SDK=ON -DRDF_BUILD_EXTENSIONS=OFF \
  -DRDF_ENABLE_XRD_ADAPTOR=OFF -DUSE_CUDA=OFF \
  -DONNXRUNTIME_USE_CUDA=OFF -DBUILD_TESTS=OFF \
  -DONNXRUNTIME_ROOT_DIR=/path/to/onnxruntime
cmake --build /tmp/rdf-sdk-build --target analyzerSDKArtifacts --parallel 1
cmake --install /tmp/rdf-sdk-build --prefix /tmp/rdf-sdk-prefix --component AnalyzerSDK
```

An external C++17 consumer uses:

```cmake
find_package(RDFAnalyzerCore CONFIG REQUIRED)
add_executable(my-analysis analysis.cc)
target_link_libraries(my-analysis PRIVATE RDFAnalyzer::Core)
```

Pass the prefix through `CMAKE_PREFIX_PATH`. The package also supports `find_package(RDFAnalyzerCore 1.2.0 EXACT CONFIG REQUIRED)`. Installed CMake and Python metadata record the build revision. The target supplies the core/plugin
static rescan group, required include trees, bundled matching YAML and ONNX
libraries, ROOT components, Boost, zlib, threads and platform dl. ROOT and Boost
must match the producer package versions, and the compiler must match the
recorded producer compiler identity. This initial ABI policy is deliberately
bounded; compatibility with a different compiler/version is not certified.
External ROOT runtime dependencies must be available in the consumer environment.
Finding the SDK performs no download or compilation. Missing archives reject at
configuration with an incomplete-installation diagnostic.

The optional `RDFAnalyzer::NativeAuthoring` target can also be installed using
component `NativeAuthoring`; it remains a separate header-only package. Python
installation uses the existing `Python` component and requires building the
matching `rdfanalyzer` target first.

## Updating C++ consumers

Recompile consumers with the release headers and archives. Analyzer constructors
and `addPlugins` accept maps of `std::shared_ptr<IPluggableManager>`. Individual
`addPlugin` calls accept a shared pointer or a moved unique pointer through the
standard shared-pointer conversion. Include the correctionlib or FastForest
header directly when using its types. Supply friends through `friendConfig` or
`DataManager(config, friends)` before constructing the event graph.

## Run the installed example

Build the consumer under `share/rdfanalyzer/examples/analyzer-sdk` in a separate build directory. Its [instructions](https://github.com/brkronheim/RDFAnalyzerCore/blob/main/examples/analyzer-sdk/README.md) cover direct C++, Python steering and Python-authored event processing. The CPU SDK bundles ONNX Runtime. Supply the matching ROOT, Boost and compiler runtime when relocating the prefix. [Acceptance checks](AUTHORING_ACCEPTANCE.md).

## Deployment preflight

Run these checks inside the actual batch image or on representative execute nodes, after activating the same ROOT and Python environment the job will use. Run `ldd` only on trusted build products. Keep the reports with the worker manifest.

```bash
root-config --version
c++ --version
ldd /path/to/trusted-analysis
ldd /path/to/sdk/python/rdfanalyzer*.so
python -m rdfanalysis doctor --numba
```

Require zero unresolved libraries in the loader reports and a passing doctor. The doctor reports the interpreter and SOABI, ROOT version, native module path, build revision and compiler, and the optional Numba/llvmlite bridge execution. Omit `--numba` for workflows that never use it. Inspect both executables and libraries since ELF RUNPATH entries are specific to each loaded object.

Supply the originating ROOT package and its transitive runtime libraries. The qualified EL9 ROOT build can require `libtbb.so.2`, `libxxhash.so.0`, `libgsl.so.25` and `libgslcblas.so.0`. Use an ABI-compatible environment such as the matching CVMFS stack. A development symlink or a different SONAME does not meet the loader requirement. The Integration Challenge encountered nodes lacking `libtbb.so.2`; checking an execute-node environment catches that failure before staging a full campaign. [Campaign context](performance/CMS_INTEGRATION_CHALLENGE.md)

For the optional adaptor, check `ldd` on `libRDFXrdAdaptor.so` and keep the DSO, dictionary PCM, rootmap and adjacent headers together. Verify a fresh ROOT process can load the installed library and resolve the `RDFXrdFile` dictionary before submitting remote jobs. The adaptor-free SDK avoids a direct XrdCl link closure from Core. The selected ROOT package can still load its own remote I/O plugin on demand.
