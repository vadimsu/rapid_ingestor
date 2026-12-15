#!/bin/bash
set -e

export PROTOC_BIN=${PROTOC_BIN:-"$HOME/.local/bin/protoc"}
echo 'reinstalling protoc'
./reinstall_protoc.sh
#echo 'generating otel protobuf'
#./generate_proto.sh
echo 'reinstalling absl'
./reinstall_absl.sh
echo 'building nghttp2'
cd nghttp2
git submodule update --init
autoreconf -i
automake
autoconf
./configure
make
cd ..
rm -rf generated
echo 'generating otel protobuf'
./generate_proto.sh
echo 'building rapi_ingestor'
export seastar_dir=./seastar
export path_to_app=$(pwd)
cmake -DCMAKE_SKIP_RPATH=TRUE -DCMAKE_PREFIX_PATH="$seastar_dir/build/release;$seastar_dir/build/release/_cooking/installed" -DCMAKE_MODULE_PATH=$seastar_dir/cmake $path_to_app
make VERBOSE=1
