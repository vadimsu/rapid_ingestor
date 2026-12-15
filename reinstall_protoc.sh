#!/bin/bash
set -e

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
# shellcheck disable=SC1091
. "$script_dir/scripts/package_manager.sh"

ri_install_protoc_prerequisites

# Download protoc 36.2 for Linux x86_64
curl -LO https://github.com/protocolbuffers/protobuf/releases/download/v35.0/protoc-35.0-linux-x86_64.zip

protoc_prefix=${PROTOC_PREFIX:-"$HOME/.local"}
mkdir -p "$protoc_prefix"

# Install into a user-writable prefix by default. Set PROTOC_PREFIX=/usr/local
# when a system-wide installation is intentional and sudo is configured.
unzip -o protoc-35.0-linux-x86_64.zip -d "$protoc_prefix" bin/protoc 'include/*'

# Ensure permissions are set properly
chmod +x "$protoc_prefix/bin/protoc"
rm protoc-35.0-linux-x86_64.zip

hash -r
echo "Installed $protoc_prefix/bin/protoc"
"$protoc_prefix/bin/protoc" --version
