# Install and verify RDFAnalyzerCore

Use a fresh Bash shell on x86-64 EL9 with `/cvmfs/sft.cern.ch`, Git, CMake
(3.19 or later) and outbound access for the initial dependency downloads.
This covers CERN lxplus and matching CVMFS-backed sites or containers. The
qualified v1.0.0 stack is ROOT 6.40.04, GCC 11.5, C++17, Python 3.12.11,
XrdCl 5.7.2 and ONNX Runtime 1.24.1.
[Release installation and exact pins](releases/v1.0.0/INSTALLATION.md).

## Quick start

Use the checkout that contains this tutorial series. For a stable production
installation, follow the versioned release guide above. The tutorial files and
commands are versioned with the checkout that provides them.

From anywhere, clone the repository if you haven't already. If you received a
specific checkout or revision, start in that checkout.

```bash
git clone https://github.com/brkronheim/RDFAnalyzerCore.git
cd RDFAnalyzerCore
```

From the repository root, activate the qualified ROOT release explicitly and
build the Python authoring module and plot renderer. The first build can take
several minutes. CMake downloads its pinned CPU ONNX Runtime automatically.
You can pass `-DONNXRUNTIME_ROOT_DIR=/absolute/path/to/onnxruntime-linux-x64-1.24.1`
when your site provides that package locally.

```bash
export RDF_CORE="$PWD"
git submodule update --init --recursive -- core/extern
export RDF_CVMFS_ROOT_RELEASE=6.40.04
source env.sh
root-config --version
python --version
python -m venv .venv
source .venv/bin/activate
python -m pip install PyYAML numpy

cmake -S . -B build -DBUILD_TESTS=OFF -DRDF_BUILD_EXTENSIONS=OFF \
  -DRDF_ANALYSES=ExampleAnalysis -DPython_EXECUTABLE="$(command -v python)"
cmake --build build --target rdfanalyzer rdf-plot --parallel 4
cmake --install build --prefix "$RDF_CORE/build/install" --component Python
```

`root-config --version` should print `6.40.04`. Python should report
`3.12.11`. Reduce `--parallel 4` if the host has limited build memory.
NumPy, Numba and their optional compiled-kernel support can be installed
with `python -m pip install -r "$RDF_CORE/requirements-python.txt"` when
you need them.

### CMS-enabled build

For CMS analysts with access to the private RDFAnalyzerCMS repository, enable
CMS in the same build. Before running the CMake configure command above, run
`python scripts/fetch_cms.py` from the Core checkout. Replace
`-DRDF_BUILD_EXTENSIONS=OFF` with
`-DRDF_BUILD_EXTENSIONS=ON -DRDF_REQUIRED_EXTENSIONS=cms`. The helper uses the
revision in `extensions/cms.lock.json`. The CMS-only tutorial requires the
extension and matching payloads. The first local plot works while you arrange
extension access. [CMS authentication and local mirrors](CMS_EXTENSION.md#download-and-build).

### Verify the installation and run a local example

In a new shell, set `RDF_CORE` to the absolute path of your checkout and
repeat the environment activation below. You can work outside the checkout
after activation.

```bash
export RDF_CVMFS_ROOT_RELEASE=6.40.04
source "$RDF_CORE/env.sh"
source "$RDF_CORE/.venv/bin/activate"
export PYTHONPATH="$RDF_CORE/build/install/python:$ROOTSYS/lib${PYTHONPATH:+:$PYTHONPATH}"
export PATH="$RDF_CORE/build/core:$PATH"
python -m rdfanalysis doctor
```

The doctor command reads no input data. Check that the interpreter, ROOT and
`rdfanalyzer` paths point to this environment. For CMS add `--cms`.
Add `--numba` after installing the optional authoring requirements to check
compiled Numba execution.

```bash
mkdir -p "$HOME/first-rdf-analysis"
cd "$HOME/first-rdf-analysis"
cp "$RDF_CORE"/examples/signal-analysis/{analysis.py,make_input.py,README.md} .
python make_input.py
python analysis.py inputs/signal.root
rdf-plot --config signal/plots.yaml
```

Expect 168 events and a peak at two jets in `signal/plots/n_jet.png`.
The PDF is beside it. The example generates two small ROOT files locally.
See the [first signal plot](tutorials/SIGNAL_PLOTS.md) tutorial to inspect the
histogram and replace the input. Choose a fresh directory on repeated runs.

## Other installation paths

- **Native C++** uses the same ROOT and compiler setup. For a checkout-linked
  build, add your analysis to `analyses/` and configure `RDF_ANALYSES` to select
  it. For an independent core-only CMake project, use the
  [Analyzer SDK](ANALYZER_SDK.md). The current SDK has a narrower build matrix.
- **Standalone ROOT installation** requires an existing ROOT with development
  headers plus ABI-matched compiler and Python. Activate its `thisroot.sh`
  in a fresh shell and use the CMake commands above. ROOT's CMake package
  chooses the C++ standard. Local dependency paths and compatibility are
  installation-specific. The CVMFS recipe is the onboarding reference.
- **Production** uses the separate [Snakemake controller](tutorials/PRODUCTION.md).
  Install it when you have a checked local analysis.
- **Statistical inference** adds a Combine environment or a dedicated Rabbit
  environment when you reach [your first fit](tutorials/FIRST_FIT.md).
- **Other ROOT configurations** are covered in the
  [authoring compatibility table](AUTHORING_COMPATIBILITY.md) and
  [ROOT 6.42 release candidate notes](ROOT_6_42_UPGRADE.md).

See [troubleshooting](TROUBLESHOOTING.md) for ABI, input, correction and fit
failure recovery. Find the complete progression in the [tutorial map](tutorials/HOME.md).
