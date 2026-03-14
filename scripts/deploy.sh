#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${ROOT_DIR}/build"
BIN_DIR="${ROOT_DIR}/bin"
BACKUP_DIR="${ROOT_DIR}/backup"
SERVICE_NAME="mmo_server"

mkdir -p "${BUILD_DIR}" "${BIN_DIR}" "${BACKUP_DIR}"

cmake -S "${ROOT_DIR}" -B "${BUILD_DIR}" -G Ninja
cmake --build "${BUILD_DIR}"

if pgrep -f "${SERVICE_NAME}" >/dev/null 2>&1; then
    pkill -f "${SERVICE_NAME}" || true
fi

if [[ -f "${BIN_DIR}/${SERVICE_NAME}" ]]; then
    cp "${BIN_DIR}/${SERVICE_NAME}" "${BACKUP_DIR}/${SERVICE_NAME}.$(date +%Y%m%d%H%M%S)"
fi

cp "${BUILD_DIR}/${SERVICE_NAME}" "${BIN_DIR}/${SERVICE_NAME}"
nohup "${BIN_DIR}/${SERVICE_NAME}" --config "${ROOT_DIR}/lua/match_config.lua" > "${ROOT_DIR}/logs/${SERVICE_NAME}.out" 2>&1 &

sleep 10

if ! pgrep -f "${SERVICE_NAME}" >/dev/null 2>&1; then
    "${ROOT_DIR}/scripts/rollback.sh"
    exit 1
fi

echo "deploy success"
