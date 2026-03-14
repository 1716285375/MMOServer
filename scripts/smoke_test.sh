#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HOST="${1:-127.0.0.1}"
PORT="${2:-7777}"
PROTOBUF_PYTHON_ROOT="${MMOSERVER_PROTOBUF_PYTHON_ROOT:-/tmp/mmo_protobuf_deps/root/usr/lib/python3/dist-packages}"

if [ ! -d "${PROTOBUF_PYTHON_ROOT}/google" ]; then
    "${ROOT_DIR}/scripts/bootstrap_protobuf_deps.sh"
fi

MMOSERVER_PROTOBUF_PYTHON_ROOT="${PROTOBUF_PYTHON_ROOT}" python3 "${ROOT_DIR}/tools/mock_client.py" smoke \
    --host "${HOST}" \
    --port "${PORT}" \
    --timeout 20.0 \
    --match-timeout 25.0 \
    --mail-wait 2.0 \
    --server-binary "${ROOT_DIR}/build/mmo_server"
