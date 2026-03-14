#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="${MMOSERVER_PROTOBUF_DEPS_ROOT:-/tmp/mmo_protobuf_deps/root}"
PKG_DIR="${ROOT_DIR%/root}/pkgs"
BASE_URL="${MMOSERVER_UBUNTU_ARCHIVE_URL:-https://archive.ubuntu.com/ubuntu}"

packages=(
    "pool/universe/p/protobuf/protobuf-compiler_3.21.12-8.2ubuntu0.3_amd64.deb"
    "pool/main/p/protobuf/libprotobuf-dev_3.21.12-8.2ubuntu0.3_amd64.deb"
    "pool/main/p/protobuf/libprotobuf32t64_3.21.12-8.2ubuntu0.3_amd64.deb"
    "pool/main/p/protobuf/libprotobuf-lite32t64_3.21.12-8.2ubuntu0.3_amd64.deb"
    "pool/main/p/protobuf/libprotoc32t64_3.21.12-8.2ubuntu0.3_amd64.deb"
    "pool/universe/p/protobuf/python3-protobuf_3.21.12-8.2ubuntu0.3_amd64.deb"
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

echo "protobuf deps ready at ${ROOT_DIR}"
