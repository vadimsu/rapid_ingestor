#!/bin/bash
set -e

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
# shellcheck disable=SC1091
. "$script_dir/scripts/package_manager.sh"

ri_install_build_prerequisites

# Download and extract Protobuf v36.2 source
curl -LO https://github.com/protocolbuffers/protobuf/releases/download/v35.0/protobuf-35.0.zip
unzip -o protobuf-35.0.zip
cd protobuf-35.0
# Configure, build, and install both Abseil and Protobuf into /usr/local
#cmake -B build \
#  -DCMAKE_INSTALL_PREFIX=/usr/local \
#  -DCMAKE_BUILD_TYPE=Release \
#  -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
#  -Dprotobuf_BUILD_TESTS=OFF
cmake -S . -B build \
  -DCMAKE_BUILD_TYPE=Release \
  -DBUILD_SHARED_LIBS=OFF \
  -Dprotobuf_BUILD_TESTS=OFF \
  -Dprotobuf_BUILD_EXAMPLES=OFF \
  -Dprotobuf_BUILD_CONFORMANCE=OFF \
  -Dprotobuf_BUILD_LIBPROTOC=ON \
  -Dprotobuf_BUILD_LIBUPB=ON
#  -DCMAKE_POSITION_INDEPENDENT_CODE=ON \

cmake --build build --parallel
ri_run_as_root cmake --install build
if command -v ldconfig >/dev/null 2>&1; then
	ri_run_as_root ldconfig
fi
