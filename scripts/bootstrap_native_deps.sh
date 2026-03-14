#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="${MMOSERVER_NATIVE_DEPS_ROOT:-/tmp/mmo_native_deps/root}"
PKG_DIR="${ROOT_DIR%/root}/pkgs"
BASE_URL="${MMOSERVER_UBUNTU_ARCHIVE_URL:-https://archive.ubuntu.com/ubuntu}"

packages=(
    "pool/universe/m/mariadb/libmariadb-dev_10.11.14-0ubuntu0.24.04.1_amd64.deb"
    "pool/universe/m/mariadb/libmariadb-dev-compat_10.11.14-0ubuntu0.24.04.1_amd64.deb"
    "pool/universe/m/mariadb/libmariadb3_10.11.14-0ubuntu0.24.04.1_amd64.deb"
    "pool/universe/libr/librdkafka/librdkafka-dev_2.3.0-1build2_amd64.deb"
    "pool/universe/libr/librdkafka/librdkafka1_2.3.0-1build2_amd64.deb"
    "pool/universe/libr/librdkafka/librdkafka%2b%2b1_2.3.0-1build2_amd64.deb"
)

mkdir -p "${PKG_DIR}" "${ROOT_DIR}"

for package in "${packages[@]}"; do
    filename="$(basename "${package}")"
    if [[ ! -f "${PKG_DIR}/${filename}" ]]; then
        env -u http_proxy -u https_proxy -u HTTP_PROXY -u HTTPS_PROXY -u ALL_PROXY -u all_proxy \
            curl -fL "${BASE_URL}/${package}" -o "${PKG_DIR}/${filename}"
    fi
done

rm -rf "${ROOT_DIR:?}"/*
for deb in "${PKG_DIR}"/*.deb; do
    dpkg-deb -x "${deb}" "${ROOT_DIR}"
done

echo "native deps ready at ${ROOT_DIR}"
