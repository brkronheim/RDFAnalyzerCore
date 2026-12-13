FROM ubuntu:24.04

# Install build tools, ROOT dependencies and Python (pip)
RUN apt-get update && apt-get install -y \
    curl \
    git \
    ca-certificates \
    build-essential \
    sudo \
    jq \
    libicu74 \
    cmake \
    zlib1g-dev \
    wget \
    libtbb12 \
    libtbb-dev \
    libboost-all-dev \
    libgif-dev \
    libgsl-dev \
    libssl-dev \
    libvdt-dev \
    libx11-dev \
    libxext-dev \
    libxft-dev \
    libxpm-dev \
    libxrootd-client-dev \
    libxxhash-dev \
    # Python + build deps for numpy/numba
    python3 \
    python3-dev \
    python3-pip \
    python3-venv \
    libopenblas-dev \
    liblapack-dev \
    gfortran \
    && rm -rf /var/lib/apt/lists/*

# Create runner user
RUN useradd -m runner && echo "runner ALL=(ALL) NOPASSWD:ALL" >> /etc/sudoers

WORKDIR /home/runner

# Older workflows install dependencies with pip directly. Give them a writable
# Python environment while keeping the distro interpreter available as /usr/bin/python3.
RUN python3 -m venv /home/runner/ci-python

# GitHub Actions runner
RUN curl -fsSL -o runner.tar.gz https://github.com/actions/runner/releases/download/v2.338.2/actions-runner-linux-x64-2.338.2.tar.gz \
    && echo 'baebf204307bac6193480852732f0aba2ae97b6c5597c244f4d5558390147c40  runner.tar.gz' | sha256sum -c - \
    && tar xzf runner.tar.gz \
    && rm runner.tar.gz

# ROOT binary distribution
RUN curl -fsSL -o root.tar.gz https://root.cern/download/root_v6.40.04.Linux-ubuntu24.04-x86_64-gcc13.3.tar.gz \
    && tar xzf root.tar.gz \
    && rm root.tar.gz

# Persist ROOT environment
ENV ROOTSYS=/home/runner/root
ENV PATH=/home/runner/ci-python/bin:$ROOTSYS/bin:$PATH
ENV LD_LIBRARY_PATH=$ROOTSYS/lib
# Make PyROOT importable by the system Python used in this image.  ROOT's
# Python extension modules live under $ROOTSYS/lib and must be on PYTHONPATH.
ENV PYTHONPATH=$ROOTSYS/lib

# Verify PyROOT at build time (smoke test) to fail fast if Python/ROOT mismatch
RUN python3 -c "import ROOT; print('PyROOT OK —', ROOT.gROOT.GetVersion())"

# Check that a CMake consumer can resolve ROOT's exported native dependencies.
RUN mkdir root-cmake-check \
    && printf '%s\n' 'cmake_minimum_required(VERSION 3.19)' \
        'project(RootCMakeCheck LANGUAGES CXX)' \
        'find_package(ROOT REQUIRED)' \
        'set(CMAKE_CXX_STANDARD "${ROOT_CXX_STANDARD}")' \
        'add_executable(root_check main.cc)' \
        'target_link_libraries(root_check PRIVATE ROOT::ROOTDataFrame)' \
        > root-cmake-check/CMakeLists.txt \
    && printf '%s\n' '#include <ROOT/RDataFrame.hxx>' \
        'int main() { return *ROOT::RDataFrame(1).Count() == 1 ? 0 : 1; }' \
        > root-cmake-check/main.cc \
    && cmake -S root-cmake-check -B root-cmake-check/build \
    && cmake --build root-cmake-check/build \
    && root-cmake-check/build/root_check \
    && rm -rf root-cmake-check

# Startup script
COPY start.sh .

# Permissions before dropping root
RUN chown -R runner:runner /home/runner && chmod +x start.sh

USER runner

RUN ./bin/Runner.Listener --version

ENTRYPOINT ["./start.sh"]
