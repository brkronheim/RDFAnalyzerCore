# Install the coordinated RDFAnalyzer v1.1.0 release

Use the [installation and first-plot guide](../../GETTING_STARTED.md) for
an ordinary Core-only or CMS-enabled build. The published tag selects this
release. The Core lock selects the exact extension commit, which must be
published before the Core tag becomes installable through the normal route.
Read access to the CERN GitLab CMS repository is required for that extension.
A Core-only analysis needs neither CMS credentials nor calibration assets.

## Verify a candidate from local source

See [the source and runtime pins](SOURCE-PINS.json). Use x86-64 EL9 with ROOT 6.40.04, GCC 11.5, C++17, Python 3.12.11,
XrdCl 5.7.2 and CPU ONNX Runtime 1.24.1. When the CMS release commit is
present in a local Git repository, point the helper to that repository:

```bash
git submodule update --init --recursive -- core/extern
python3 scripts/fetch_cms.py --repository /absolute/path/to/the/CMS/repository
export RDF_CVMFS_ROOT_RELEASE=6.40.04
source env.sh
git rev-parse HEAD
git -C extensions/cms rev-parse HEAD
root-config --version
python --version
```

The helper verifies that an existing destination is at the lock's exact
revision and checks the extension API level. Use an empty destination for
a new checkout. For a remote installation after publication, omit
`--repository`. CMake can also discover an independently checked-out
extension with `-DRDF_EXTENSION_PATHS=/absolute/path/to/the/CMS/worktree`.
Verify the revision yourself when using this override.

Choose the [checkout-linked C++ path](../../tutorials/NATIVE_CPP.md)
for CMS or the [installed Core-only C++ SDK](../../ANALYZER_SDK.md)
for a standalone native project. Use an independent build directory when
changing ROOT, the compiler or the extension pairing. The optional Python
authoring package exposes `rdfanalyzer.__version__`; the renderer provides
`rdf-plot --version`. Both should identify 1.1.0.

## Run the release tests

Activate ROOT first, then create or activate a virtual environment using
that Python. Before configuring CMake for the test build, install
`python -m pip install -r requirements-ci.txt` in the environment used
by CMake and CTest. That dependency set includes requests and matplotlib.
When running checkout tests against local bindings, make both the built
extension directory and `core/python` available on `PYTHONPATH`.

Use trusted machine-local scratch for transient test files on systems
with NFS home directories. For example, run:

```bash
export TMPDIR="$(mktemp -d /tmp/rdf-v110-tests.XXXXXXXX)"
ctest --test-dir build --output-on-failure
python -m pytest -q -rs --basetemp "$TMPDIR/pytest" core/tests/python
```

The prepared-input test checks its local filesystem custody contract. The
optional private-mount test additionally needs `bwrap` and an execute-visible
fixture path on ext4 or XFS outside `/tmp` and `/var/tmp`. Pass that path via
`--basetemp` and point `RDF_INSTALLED_EXECUTE_PREFLIGHT` at the installed
controller. For relocated Snakemake plots and native analysis tests, install
the controller and matching Python components into the same test prefix.
Run the test process in an environment with `requirements-ci.txt` installed.
For the native Rabbit/Combine compatibility tests, run pytest from the Rabbit
environment and point `RDF_COMBINE_PYTHON` at the Combine interpreter. Pytest
reports optional test settings with `-rs`.

## Verify installation products

Run the [local first-plot checkpoint](../../GETTING_STARTED.md#verify-the-installation-and-run-a-local-example)
from outside the framework tree. It uses a deterministic input and saves a
PNG and PDF with no correction asset or statistical backend. Continue with
[the native CMS recipes](../../tutorials/CMS_NATIVE_RECIPES.md) after choosing
the actual dataset campaign and NanoAOD version. Enable the appropriate
calibrations in the analysis and keep the default strict calibration
policy during production validation. Install Combine or Rabbit when you
reach the [fit tutorial](../../tutorials/FIRST_FIT.md).
