# Install and deploy RDFAnalyzer v1.0.0

Use EL9 x86-64, GCC 11.5, C++17 and ROOT 6.40.04. The qualified CVMFS environment uses ABI-matched Python 3.12.11, XrdCl 5.7.2 and ONNX Runtime 1.24.1. Set the ROOT release override before sourcing the repository environment. Use a fresh shell for this runtime. The release's source manifest pins the independent CMS extension and analysis repositories.

After publication, choose a private build and installation directory and run the following. A CERN GitLab account with read access is required for the CMS extension checkout.

```bash
git clone --branch v1.0.0 https://github.com/brkronheim/RDFAnalyzerCore.git
cd RDFAnalyzerCore
git submodule update --init --recursive
git clone ssh://git@gitlab.cern.ch:7999/bkronhei/RDFAnalyzerCMS.git extensions/cms
git -C extensions/cms checkout --detach 1ec1a22a8f42ddd49fd7e27bb46a328d95d8bb51
export RDF_CVMFS_ROOT_RELEASE=6.40.04
source env.sh
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-ci.txt
export RDF_RELEASE_PREFIX="$PWD/install"
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTS=OFF \
  -DRDF_ENABLE_CMS=ON -DRDF_REQUIRED_EXTENSIONS=cms \
  -DRDF_ENABLE_XRD_ADAPTOR=ON -DPython_EXECUTABLE="$(command -v python)" \
  -DCMAKE_INSTALL_PREFIX="$RDF_RELEASE_PREFIX"
cmake --build build --parallel 4
cmake --install build
export PYTHONPATH="$RDF_RELEASE_PREFIX/python${PYTHONPATH:+:$PYTHONPATH}"
python -m rdfproduction runtime-status merge --root --require-root 6.40.04 --module correctionlib
```

To build an analysis in this tree, unpack or clone its pinned companion under `analyses/` and configure `-DRDF_ANALYSES=<analysis-directory-name>` before building its executable. Select only the analysis you intend to run. Use the companion README for its dataset and correction configuration. The portable Rabbit, W50 and Combine paths use the backend runtime recorded with each package. Consult [statistical model packages](../../STATISTICAL_MODEL_PACKAGES.md) before replaying fits.

After publication, the Core GitHub release supplies the checksummed MET
trigger and V+jets source bundles. Download the bundles together with
`SHA256SUMS`. Verify each downloaded bundle against its entry in that file.
Then, from the Core checkout, install the companion you need:

```bash
git clone --branch rdfanalyzer-v1.0.0 /path/to/rdfanalyzer-trigger-v1.0.0.bundle analyses/met-trigger
git clone --branch rdfanalyzer-v1.0.0 /path/to/rdfanalyzer-vjets-v1.0.0.bundle analyses/vjet-njetpt
git clone --branch rdfanalyzer-v1.0.0 https://github.com/brkronheim/rdfAnalyzerStitch.git analyses/rdfAnalyzerStitch
```

Use an empty destination for each companion. If your Core checkout already
contains a tracked analysis at that path, clone to a distinct directory
under `analyses/` and select that directory with `RDF_ANALYSES`. Compare
`git rev-parse HEAD` to [SOURCE-PINS.json](SOURCE-PINS.json).

## Tiny native recipient check

Run this from Core with the environment above. It builds the installed-header example in a private directory and validates the eight-event signed fixture.

```bash
RDF_SMOKE="$PWD/recipient-smoke"
mkdir -p "$RDF_SMOKE"
cmake -S core/native_authoring -B "$RDF_SMOKE/headers"
cmake --install "$RDF_SMOKE/headers" --prefix "$RDF_SMOKE/install" --component NativeAuthoring
cmake -S core/python/controller -B "$RDF_SMOKE/controller"
cmake --install "$RDF_SMOKE/controller" --prefix "$RDF_SMOKE/install" --component PythonController
cmake -S examples/native-results -B "$RDF_SMOKE/example" \
  -DCMAKE_PREFIX_PATH="$RDF_SMOKE/install;$CMAKE_PREFIX_PATH"
cmake --build "$RDF_SMOKE/example" --target rdf-native-results --parallel 2
python examples/native-results/tests/validate.py \
  --executable "$RDF_SMOKE/example/rdf-native-results" --receiver-dir "$RDF_SMOKE/install/python" \
  --output "$RDF_SMOKE/validation" --run
```

## Worker deployment

Use the normal stock controller with a compiled native executable and an authenticated production spec. It resolves the executable's dependency closure, stages local DSOs and dictionary sidecars, and transfers a deterministic shared archive as a regular file. The worker validates the archive SHA-256 and invokes the ELF interpreter with embedded RPATH resolution disabled and a controlled package/runtime library path. Its loader preflight checks that the archived libraries resolve from worker scratch. The pinned ROOT, XrdCl and supporting base libraries still need to be available on the worker, normally through CVMFS. A copied install or packaged analysis executable does not require the original build tree on the worker.

Use `python -m rdfproduction preflight production.yaml` for controller-side staging checks and `python -m rdfproduction prepare production.yaml` to stage a bounded spec without submission. Inspect the staged worker manifest and archive digest referenced by the submission receipt. Check the worker stdout for loader and runtime diagnostics after a bounded execution.

## CERN EOS on lxplus

Use the same stock workflow and put `state_root` and Condor-managed job files under your writable EOS area. Configure `backend: htcondor` and `options.submission_backend: auto`. The calling directory and original spec can be on AFS. Follow the [CERN EosSubmit guide](../../CERN_EOSSUBMIT.md) for the complete fields and commands. Use normal site authentication and, for protected CMS input, a valid CMS proxy.

The controller activates `lxbatch/eossubmit` in its child environment. It checks EOS paths, writes an absolute EOS executable and EOS `initialdir`, and assigns one event log per cluster with per-job stdout, stderr and returned configuration. It rejects unsupported transfer paths before submission. The shared archive is a regular transferred file. Physics products are staged by the worker to the configured output area.

The receipt and console show the accepting schedd, cluster ID and tested command `condor_q -name <schedd> <cluster>`. Plain `condor_q` may query another schedd. Use `eossubmit` to require the profile or `standard` for an ordinary job area. EosSubmit is a CERN experimental facility. Remote history can time out. Retain event logs and accepted output receipts.
