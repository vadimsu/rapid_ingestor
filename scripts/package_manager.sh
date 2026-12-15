#!/bin/bash

set -e

ri_package_manager=

ri_detect_package_manager() {
	local distro_id=
	if [ -r /etc/os-release ]; then
		# shellcheck disable=SC1091
		. /etc/os-release
		distro_id=${ID:-}
	fi

	case "$distro_id" in
		debian|ubuntu|linuxmint|pop)
			command -v apt-get >/dev/null 2>&1 && ri_package_manager=apt-get
			;;
		fedora|rhel|centos|rocky|almalinux)
			if command -v dnf >/dev/null 2>&1; then
				ri_package_manager=dnf
			elif command -v yum >/dev/null 2>&1; then
				ri_package_manager=yum
			fi
			;;
		arch|manjaro)
			command -v pacman >/dev/null 2>&1 && ri_package_manager=pacman
			;;
		opensuse*|sles)
			command -v zypper >/dev/null 2>&1 && ri_package_manager=zypper
			;;
		alpine)
			command -v apk >/dev/null 2>&1 && ri_package_manager=apk
			;;
	esac

	if [ -z "$ri_package_manager" ]; then
		echo "Unsupported Linux distribution or package manager." >&2
		echo "Supported managers: apt-get, dnf/yum, pacman, zypper, apk." >&2
		return 1
	fi
}

ri_run_as_root() {
	if [ "$(id -u)" -eq 0 ]; then
		"$@"
	elif command -v sudo >/dev/null 2>&1; then
		sudo "$@"
	else
		echo "This operation requires root privileges or sudo: $*" >&2
		return 1
	fi
}

ri_install_packages() {
	[ -n "$ri_package_manager" ] || ri_detect_package_manager
	case "$ri_package_manager" in
		apt-get)
			local missing=()
			local package=
			for package in "$@"; do
				if ! dpkg-query -W -f='${Status}' "$package" 2>/dev/null |
					grep -q '^install ok installed$'; then
					missing+=("$package")
				fi
			done
			if [ "${#missing[@]}" -eq 0 ]; then
				return 0
			fi
			if ri_run_as_root apt-get install -y "${missing[@]}"; then
				return 0
			fi
			# Refresh indexes only when an install using the existing indexes
			# was insufficient. APT errors from unrelated third-party sources
			# remain visible instead of being bypassed insecurely.
			ri_run_as_root apt-get update
			ri_run_as_root apt-get install -y "${missing[@]}"
			;;
		dnf|yum)
			ri_run_as_root "$ri_package_manager" install -y "$@"
			;;
		pacman)
			ri_run_as_root pacman -Sy --needed --noconfirm "$@"
			;;
		zypper)
			ri_run_as_root zypper --non-interactive install "$@"
			;;
		apk)
			ri_run_as_root apk add "$@"
			;;
	esac
}

ri_install_build_prerequisites() {
	[ -n "$ri_package_manager" ] || ri_detect_package_manager
	case "$ri_package_manager" in
		apt-get) ri_install_packages build-essential cmake git curl unzip ;;
		dnf|yum) ri_install_packages gcc-c++ make cmake git curl unzip ;;
		pacman) ri_install_packages base-devel cmake git curl unzip ;;
		zypper) ri_install_packages gcc-c++ make cmake git curl unzip ;;
		apk) ri_install_packages build-base cmake git curl unzip ;;
	esac
}

ri_install_protoc_prerequisites() {
	[ -n "$ri_package_manager" ] || ri_detect_package_manager
	ri_install_packages curl unzip
}

ri_install_absl_package() {
	[ -n "$ri_package_manager" ] || ri_detect_package_manager
	case "$ri_package_manager" in
		apt-get) ri_install_packages libabsl-dev ;;
		dnf|yum|zypper) ri_install_packages abseil-cpp-devel ;;
		pacman) ri_install_packages abseil ;;
		apk) ri_install_packages abseil-dev ;;
	esac
}
