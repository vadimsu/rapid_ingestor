#!/bin/bash
set -e

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
# shellcheck disable=SC1091
. "$script_dir/scripts/package_manager.sh"

ri_install_absl_package
