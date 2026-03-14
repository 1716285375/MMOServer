#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_DIR="${ROOT_DIR}/bin"
BACKUP_DIR="${ROOT_DIR}/backup"
SERVICE_NAME="mmo_server"

LATEST_BACKUP="$(ls -1t "${BACKUP_DIR}/${SERVICE_NAME}".* 2>/dev/null | head -n 1 || true)"
if [[ -z "${LATEST_BACKUP}" ]]; then
    echo "no backup found"
    exit 1
fi

pkill -f "${SERVICE_NAME}" || true
cp "${LATEST_BACKUP}" "${BIN_DIR}/${SERVICE_NAME}"
nohup "${BIN_DIR}/${SERVICE_NAME}" --config "${ROOT_DIR}/lua/match_config.lua" > "${ROOT_DIR}/logs/${SERVICE_NAME}.out" 2>&1 &

echo "rollback to ${LATEST_BACKUP}"
