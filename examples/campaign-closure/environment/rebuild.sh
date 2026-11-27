#!/bin/bash
set -eu
cd /work
python3 /campaign/environment/sources.py /campaign/source /work/src
# The compact AGC replay consumer is an explicitly archived generated source.
mkdir src/core/analyses/campaign_model
cp /campaign/model/source/CMakeLists.txt /campaign/model/source/model_worker.cc src/core/analyses/campaign_model/
cmake -S src/core -B build '-DRDF_ANALYSES=vjet-njetpt;campaign_model' -DRDF_REQUIRED_EXTENSIONS=cms \
    -DRDF_BUILD_ANALYZER_SDK=OFF -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_EXPORT_COMPILE_COMMANDS=ON -DONNXRUNTIME_ROOT_DIR=/campaign/environment/onnx \
    -DBUILD_TESTS=OFF -DFETCHCONTENT_FULLY_DISCONNECTED=ON
cmake --build build --target vjet_njetpt campaign_model -j "${RDF_RELEASE_BUILD_JOBS:-10}"
