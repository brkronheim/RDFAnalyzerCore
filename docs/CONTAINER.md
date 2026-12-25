# Evaluate Core in an EL9 container

You can use Apptainer with the unpacked CMS EL9 build environment on OSG
CVMFS. Bind CERN CVMFS for ROOT and supporting libraries, and bind your
checkout read/write for the build. A Core-only run needs no CMS repository,
grid credentials, or calibration data. Git and the initial dependency
downloads still need network access.

This is a clean contained **source build** that uses institutional software
from CVMFS. The mounted CVMFS trees, Core source, and downloaded dependencies
are required at the steps shown here. Standalone portable images and prebuilt
Core distributions are separate installation routes.

From a local checkout of the candidate or a published release on an x86-64
CVMFS host with Apptainer:

```bash
export RDF_CORE="$PWD"
apptainer shell --cleanenv --containall \
  --bind /cvmfs:/cvmfs:ro --bind "$RDF_CORE:$RDF_CORE" --pwd "$RDF_CORE" \
  /cvmfs/singularity.opensciencegrid.org/cmssw/cms:rhel9-x86_64
```

The evaluated image was AlmaLinux 9.8 with CMS image build checksum
`56a20a8b36c6059c2d742fad38899e5f`. Check
`/.singularity.d/labels.json` because the CVMFS image path can advance.
The image identifies the upstream OCI digest as
`sha256:b30f83d22fc77109b6a9088e9be5d353f8218825dda3f9419b764100f82497ce`.

Inside the container, use the [Core-only build](GETTING_STARTED.md#quick-start)
with a fresh build directory, `RDF_CVMFS_ROOT_RELEASE=6.40.04`, and
`-DRDF_ENABLE_XRD_ADAPTOR=OFF` for local evaluation. Then run
[doctor and the first plot](GETTING_STARTED.md#verify-the-installation-and-run-a-local-example)
in a writable directory under the bind, such as `first-rdf-analysis` under
the checkout. Use the same container and ROOT environment to run your build.
For CMS builds, start with [CMS installation](CMS_EXTENSION.md#download-and-build)
and verify payload and grid paths explicitly for the chosen analysis.

Leave `ONNXRUNTIME_ROOT_DIR` unset on a fresh build to let CMake download
the pinned CPU runtime. On a site with a local copy, set
`-DONNXRUNTIME_ROOT_DIR=/path/to/onnxruntime-linux-x64-1.24.1`. Keep an
installed Python binding in its install prefix with the adjacent `lib/`
directory. When staging the binding alone, make the matching ONNX Runtime
libraries available on the worker's loader path.

See [qualification](releases/development-baseline/QUALIFICATION.md) for the tested container
steps. Docker and Podman have separate runtime and mount requirements.
