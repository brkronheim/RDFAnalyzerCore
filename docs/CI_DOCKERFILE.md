CI runner Dockerfile for self-hosted GitHub Actions runner

This repository includes a Dockerfile for the self-hosted GitHub Actions runner used
in CI/testing. The image purpose is to provide a reproducible environment with
preinstalled native build dependencies. CI installs Python packages from
`requirements-ci.txt` into a virtual environment for each job.

File
- `docker/gh-runner.Dockerfile` — base image used for the self-hosted runner.

Key features
- Ubuntu 24.04 base
- Preinstalled: ROOT (binary distribution), CMake, Boost, TBB, build-essential
- Python 3.12 with pip and venv support for Snakemake 9 and PyROOT
- System libraries useful for building Python packages: OpenBLAS, LAPACK, gfortran
- XRootD client headers and libraries for the default adaptor, plus GSL, Vdt and xxHash for ROOT
- GitHub Actions runner bundle included for convenience

The repository's **CI Build** workflow runs on pushes and pull requests
targeting `main`, `dev`, and `release/v1.1.0`. The runner registration is shared
by these branches.

## Build and start the runners

Run these commands from the repository root on the Docker host. Enable Docker
at boot and build and check the new image before stopping the old runners.

{% raw %}
```bash
sudo systemctl enable --now docker.service
sudo docker ps -a --format 'table {{.Names}}\t{{.Image}}\t{{.Status}}'
sudo docker build --pull -t gh-runner -f docker/gh-runner.Dockerfile docker
sudo docker run --rm --entrypoint python3 gh-runner -c \
  'import sys, ROOT; assert sys.version_info[:2] == (3, 12); print(sys.version, ROOT.gROOT.GetVersion())'
```
{% endraw %}

The following example replaces `gh-runner-1` and `gh-runner-2`. Check that both
runners are idle in GitHub before stopping them. Enter a GitHub token with
repository Administration write permission. `read` keeps it out of shell history.

```bash
read -rsp 'GitHub runner PAT: ' GITHUB_PAT
printf '\n'
export GITHUB_PAT
sudo docker stop gh-runner-1 gh-runner-2 && \
  sudo --preserve-env=GITHUB_PAT bash docker/startupContainer.sh --force 2
unset GITHUB_PAT
```

The `--force` option removes and recreates the named containers from the new
image. On a fresh host, omit `docker stop` and run the launcher without `--force`.

Docker's `always` restart policy brings the containers back at boot and after
an ephemeral runner finishes a job. Each container requests a new registration
token on startup, so its PAT must remain valid. Once started, check container
logs and confirm the runners appear online in the repository's Actions settings.

Each runner uses its container's writable layer for `_work` and recreates that
directory before it registers. Rebuild the image and recreate the containers
with the current launcher to remove a previous `_work` tmpfs mount.

{% raw %}
```bash
systemctl is-enabled docker.service
sudo docker inspect --format '{{.HostConfig.RestartPolicy.Name}}' gh-runner-1
sudo docker inspect --format '{{.HostConfig.RestartPolicy.Name}}' gh-runner-2
for runner in gh-runner-1 gh-runner-2; do
  sudo docker logs --tail 30 "$runner"
done
```
{% endraw %}

## Image notes

- The Dockerfile sets `PYTHONPATH=$ROOTSYS/lib` so the system `python3` can
  import PyROOT from the ROOT binary distribution. The image build checks
  both the Python import and a CMake consumer that links and runs a one-row
  ROOT RDataFrame.
- The Core CI workflow passes its virtual environment's interpreter to CMake
  so the binding build, CTest, and the installed authoring check use the same Python.
- The image also provides a writable default Python environment for older workflows
  that call `pip` directly.
- The top-level CMake now enables `POSITION_INDEPENDENT_CODE` so static libs
  can be safely linked into the Python extension module in CI.

## CERN GitLab CMS tests

The CMS `release/v1.1.0` branch and `rdfanalyzer-v1.1.0` tag select the paired
Core `release/v1.1.0` branch and ROOT 6.40.04 in CERN GitLab. Other CMS refs
default to Core `dev`. Set `RDF_CORE_REF` to test a different Core branch or tag.
The job installs
`requirements-ci.txt` from the selected Core checkout, including the Python
authoring dependencies used by `CmsNativeAuthoringTest`.
