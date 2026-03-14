#!/usr/bin/env bash

set -euo pipefail

CONTAINER_NAME="${CONTAINER_NAME:-mmo-redis}"
REDIS_IMAGE="${REDIS_IMAGE:-redis:7.2-alpine}"
REDIS_PORT="${REDIS_PORT:-6379}"

start_container() {
    docker run -d \
        --name "${CONTAINER_NAME}" \
        -p "${REDIS_PORT}:6379" \
        "${REDIS_IMAGE}" \
        redis-server --save "" --appendonly no >/dev/null
}

if docker ps -a --format '{{.Names}}' | grep -qx "${CONTAINER_NAME}"; then
    docker start "${CONTAINER_NAME}" >/dev/null
else
    start_container
fi

echo "waiting for redis..."
for _ in $(seq 1 30); do
    if docker exec "${CONTAINER_NAME}" redis-cli ping >/dev/null 2>&1; then
        echo "redis ready on port ${REDIS_PORT}"
        exit 0
    fi
    sleep 1
done

echo "redis did not become ready in time" >&2
exit 1
