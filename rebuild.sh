#!/bin/bash
cd seastar
./configure.py --mode=release --without-tests --without-apps --without-demos --c++-standard=20 --enable-io_uring --cflags="-include span"
ninja -C build/release
cd ..
./build.sh
