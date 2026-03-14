#!/usr/bin/env bash

set -euo pipefail

CONTAINER_NAME="${KAFKA_CONTAINER_NAME:-mmo-kafka}"
IMAGE_NAME="${KAFKA_IMAGE_NAME:-apache/kafka@sha256:c89f315cff967322c5d2021434b32271393cb193aa7ec1d43e97341924e57069}"
BOOTSTRAP_SERVER="${KAFKA_BOOTSTRAP_SERVER:-127.0.0.1:9092}"
CLUSTER_ID="${KAFKA_CLUSTER_ID:-4L6g3nShT-eMCtK--X86sw}"

if docker ps --format '{{.Names}}' | grep -qx "${CONTAINER_NAME}"; then
    echo "[INFO] kafka container ${CONTAINER_NAME} already running"
else
    if docker ps -a --format '{{.Names}}' | grep -qx "${CONTAINER_NAME}"; then
        echo "[INFO] starting existing kafka container ${CONTAINER_NAME}"
        docker start "${CONTAINER_NAME}" >/dev/null
    else
        echo "[INFO] creating kafka container ${CONTAINER_NAME}"
        docker run -d \
            --name "${CONTAINER_NAME}" \
            -p 9092:9092 \
            -e CLUSTER_ID="${CLUSTER_ID}" \
            -e KAFKA_NODE_ID=1 \
            -e KAFKA_PROCESS_ROLES=broker,controller \
            -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093 \
            -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://${BOOTSTRAP_SERVER} \
            -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
            -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093 \
            -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
            -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
            -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
            -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
            -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
            -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
            "${IMAGE_NAME}" >/dev/null
    fi
fi

echo "[INFO] waiting for kafka bootstrap at ${BOOTSTRAP_SERVER}"
for _ in $(seq 1 60); do
    if docker exec "${CONTAINER_NAME}" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP_SERVER}" --list >/dev/null 2>&1; then
        echo "[INFO] kafka is ready"
        exit 0
    fi
    sleep 1
done

echo "[ERROR] kafka did not become ready in time" >&2
exit 1
