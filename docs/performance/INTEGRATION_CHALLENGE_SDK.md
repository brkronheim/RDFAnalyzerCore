# Core SDK handoff for the CMS Integration Challenge

The full independent campaign used Core SDK `2b07b1e942dead256ab1f746b3f4e66ab203cee1`. The instructions here reproduce that historical pin. For a new deployment, use the [v1.2.0 installation](../releases/v1.2.0/INSTALLATION.md) and [execute-node preflight](../ANALYZER_SDK.md#deployment-preflight). See the [benchmark and physics summary](CMS_INTEGRATION_CHALLENGE.md).

For serial standard ROOT, the matched AGC plan uses a 32 MiB tree
cache, basket prefetch and ROOT next-file asynchronous open. For a
separate serial adaptor measurement, the matched lookahead recipe uses
`rootInputBackend: xrd-adaptor`, `treeCacheSizeMB: 32`,
`treeCacheAsyncPrefetch: 1`, `treeCachePrefetchNextFile: 1`,
`treeCacheOpenAheadFiles: 2` and `treeCacheAsyncOpenNext: 0`.
The WAN comparison selected one read source and disabled initial
Locate. The multi-site recovery fixtures used distinct replica-aware
settings. For IMT, keep the standard ROOT baseline and use the adaptor
only with ROOT-owned per-slot basket buffers. Master-chain and next-file
lookahead are serial. The exact [qualification record](../releases/v1.2.0/QUALIFICATION.md)
contains the private 2-, 4- and 8-thread evidence.

The stage-two SDK reports package version `1.1.1`, and was qualified with standard ROOT for threaded input. The later development runtime `08117ac48ab63f5b2ae21485c8a06dc1f330a3f1` covers adaptor cleanup and IMT fixture evidence. Keep those historical binaries identified by their actual pins.

## Build a pinned SDK

In a Core checkout that owns the selected Git object, create an independent
detached worktree and configure the core-only installation. The commands
below reproduce the build layout used for qualification. Set
`ONNXRUNTIME_ROOT_DIR` to the matching CPU distribution if CMake cannot
find the archive in its existing dependency location.

```sh
git worktree add --detach ../RDFAnalyzerCore-ic-sdk 2b07b1e942dead256ab1f746b3f4e66ab203cee1
cd ../RDFAnalyzerCore-ic-sdk
git submodule update --init --recursive
export RDF_CVMFS_ROOT_RELEASE=6.40.04
source env.sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
  -DRDF_BUILD_EXTENSIONS=OFF -DRDF_BUILD_ANALYZER_SDK=ON \
  -DRDF_ENABLE_XRD_ADAPTOR=OFF
cmake --build build --parallel
cmake --install build --component AnalyzerSDK --prefix /path/to/pinned/core-sdk
cmake --install build --component Python --prefix /path/to/pinned/core-sdk
```

The external analysis can use
`find_package(RDFAnalyzerCore 1.1.1 EXACT CONFIG REQUIRED)` and link
`RDFAnalyzer::Core`. Point `CMAKE_PREFIX_PATH` at the selected prefix.
Use that prefix's `python` directory for the Python worker and run
`python -m rdfanalysis doctor` in the deployment environment. Record the
SDK commit, executable and binding hashes, ROOT version, compiler ABI,
Python SOABI, and optional XrdCl version alongside the analysis revision
and model/correction checksums. Rebuild native consumers when changing Core
pins across these development stages. Relocated Python bindings must use
the compatible native libraries and ROOT runtime from the same deployment.
See [Analyzer SDK installation](../ANALYZER_SDK.md).

## Authoring and production

- Enable `strictSystematics` and register physical shifted columns and
  selection masks before booking consumers. Cases where an event can enter
  or leave a selection need their variation-specific masks, including
  positive and negative weights. Use `BookHistogramVariationBank` on a
  completed frame for a set of related histograms. The return order is
  request order followed by label order. Existing interleaved authoring
  remains valid. [Histogram bank](../CONFIG_HISTOGRAMS.md)
- Standard ROOT is the default. Its asynchronous open and next-file
  lookahead are serial optimizations. At the pinned SDK, use standard
  ROOT for IMT. An adaptor-enabled SDK can be built separately with
  `RDF_ENABLE_XRD_ADAPTOR=ON` and matched XrdCl headers and libraries.
  For sequential jobs, qualify `rootInputBackend: xrd-adaptor` with the
  actual storage and shard layout before selecting it. The third-stage
  pin uses ROOT-owned per-slot basket buffers for adaptor input under IMT.
  Master-chain input optimization and next-file lookahead remain serial.
  [Input policy](../INPUT_CACHE.md) · [Adaptor configuration](../xrd-adaptor.md)
- Create one Analyzer and one graph per job. Each graph runs once. Native
  authoring and the Python `AnalysisSession` budget paths need distinct
  metadata and output paths for each attempt. The Python session reuses
  process-local compilation and applies lifetime and resource admission
  limits between jobs. Pass verified `metadataAnalysisGitHash` and
  `metadataAnalysisGitDirty` in sealed deployment configs when available.
  [Production observability](../PRODUCTION_OBSERVABILITY.md)
- Treat worker exit and output validation as prerequisites to accepting a
  shard. Reconcile attempts with the manifest's file identifiers and entry
  ranges before merging. A retry may repeat computation while the
  committed output still covers each range exactly once.

The coordinated CMS extension lock has a separate qualification boundary.
The core-only SDK and CMS-shaped AGC input checks do not qualify that exact
CMS extension source. Preserve the Integration Challenge deployment pin and
use a minimal reproducer to evaluate any new Core issue against it.
