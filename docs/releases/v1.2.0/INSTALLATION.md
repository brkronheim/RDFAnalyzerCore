# Build and install the v1.2.0 candidate

Use `08117ac48ab63f5b2ae21485c8a06dc1f330a3f1` and an independent source and build directory. The pinned submodules are recorded in [SOURCE-PINS.json](SOURCE-PINS.json). In a fresh clone that contains the candidate commit, initialize all nested dependencies before configuration.

```bash
git checkout --detach 08117ac48ab63f5b2ae21485c8a06dc1f330a3f1
git submodule update --init --recursive
git submodule status --recursive
source /path/to/qualification-venv/bin/activate
export RDF_CVMFS_ROOT_RELEASE=6.40.04
source env.sh

cmake -S . -B /path/to/build-root -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_C_COMPILER=/usr/bin/gcc -DCMAKE_CXX_COMPILER=/usr/bin/g++ \
  -DPython_EXECUTABLE="$(command -v python)" \
  -DONNXRUNTIME_ROOT_DIR=/path/to/onnxruntime-linux-x64-1.24.1 \
  -DBUILD_TESTS=ON -DBUILD_COMBINE=OFF -DBUILD_COMBINE_HARVESTER=OFF \
  -DRDF_BUILD_EXTENSIONS=OFF -DRDF_ANALYSES=ExampleAnalysis \
  -DRDF_BUILD_ANALYZER_SDK=ON -DRDF_USE_MIMALLOC=ON \
  -DRDF_ENABLE_XRD_ADAPTOR=OFF
cmake --build /path/to/build-root --parallel 8
ctest --test-dir /path/to/build-root --parallel 4 --output-on-failure
cmake --install /path/to/build-root --prefix /path/to/sdk-root --component AnalyzerSDK
cmake --install /path/to/build-root --prefix /path/to/sdk-root --component Python
```

For the enabled variant use a separate build and install prefix, `RDF_ENABLE_XRD_ADAPTOR=ON`, and matching XrdCl headers and library. The qualification used XRootD 5.7.2 with `XRDCL_INCLUDE_DIR` pointing to its `include/xrootd` and `XRDCL_LIBRARY` pointing to its `lib64/libXrdCl.so`. Install any additional SDK components your application uses. A trusted local clone of each pinned Git object can provision the same dependency tree offline. Check that each gitlink resolves exactly and that Core reports a clean source revision at configure time.

The tested toolchain was x86-64 AlmaLinux 9, GCC 11.5.0, ROOT 6.40.04 with the C++17 ABI, Release `-O3 -DNDEBUG`, CMake 3.31.8, Python 3.12.11 (`cpython-312-x86_64-linux-gnu`), Pybind11 3.0.2 development snapshot `3ae5a173c5`, Numba 0.68.1 and llvmlite 0.50.0. The CPU inference SDK contains ONNX Runtime 1.24.1 and FastForest at `557e523f71`. The AGC XGBoost oracle used XGBoost 3.0.5 and Coffea 2026.9.0. Use writable local scratch for the full Python test directory, including the trusted local prepared-input store tests.

## Downstream deployments

Rebuild all native consumers and plugins. Configure with the installed prefix in `CMAKE_PREFIX_PATH` and use `find_package(RDFAnalyzerCore CONFIG REQUIRED)` and `RDFAnalyzer::Core`. The tested provisional pin reports `1.1.1` for consumers that select the package with `EXACT`. Record the Git pin and the executable and binding hashes alongside the analysis and model pins. Inspect executable dependency resolution using the normal loader environment of the target deployment.

Set `PYTHONPATH` to the installed `python` directory with the matching ROOT libraries available. Run `python -m rdfanalysis doctor` from outside the source checkout. The enabled SDK carries the adaptor DSO, ROOT PCM, rootmap and supporting headers. Keep all of them together in the relocated installation. Use standard ROOT for the first independent deployment and choose adaptor settings only for the validated workload and shard layout. [Independent Integration Challenge handoff](../../performance/INTEGRATION_CHALLENGE_SDK.md)
