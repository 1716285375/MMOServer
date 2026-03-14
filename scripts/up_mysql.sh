#!/usr/bin/env bash

set -euo pipefail

CONTAINER_NAME="${CONTAINER_NAME:-mmo-mysql}"
MYSQL_ROOT_PASSWORD="${MYSQL_ROOT_PASSWORD:-root}"
MYSQL_DATABASE="${MYSQL_DATABASE:-mmo}"
MYSQL_PORT="${MYSQL_PORT:-3306}"
MYSQL_APP_USER="${MYSQL_APP_USER:-mmo}"
MYSQL_APP_PASSWORD="${MYSQL_APP_PASSWORD:-mmo}"
MYSQL_IMAGE="${MYSQL_IMAGE:-mysql:8.0}"
MYSQL_DEFAULT_AUTH_PLUGIN="${MYSQL_DEFAULT_AUTH_PLUGIN:-caching_sha2_password}"

start_container() {
    docker run -d \
        --name "${CONTAINER_NAME}" \
        -e MYSQL_ROOT_PASSWORD="${MYSQL_ROOT_PASSWORD}" \
        -e MYSQL_DATABASE="${MYSQL_DATABASE}" \
        -p "${MYSQL_PORT}:3306" \
        "${MYSQL_IMAGE}" \
        --default-authentication-plugin="${MYSQL_DEFAULT_AUTH_PLUGIN}" >/dev/null
}

detect_default_auth_plugin() {
    docker exec "${CONTAINER_NAME}" mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" --batch --skip-column-names -e \
        "SELECT @@default_authentication_plugin;" 2>/dev/null | tail -n 1
}

if docker ps -a --format '{{.Names}}' | grep -qx "${CONTAINER_NAME}"; then
    docker start "${CONTAINER_NAME}" >/dev/null
else
    start_container
fi

echo "waiting for mysql..."
for _ in $(seq 1 60); do
    if docker exec "${CONTAINER_NAME}" mysqladmin ping -proot --silent >/dev/null 2>&1; then
        current_auth="$(detect_default_auth_plugin || true)"
        if [[ "${current_auth}" != "${MYSQL_DEFAULT_AUTH_PLUGIN}" ]]; then
            echo "recreating ${CONTAINER_NAME} with ${MYSQL_DEFAULT_AUTH_PLUGIN}"
            docker rm -f "${CONTAINER_NAME}" >/dev/null
            start_container
            continue
        fi

        docker exec "${CONTAINER_NAME}" mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" -e \
            "CREATE USER IF NOT EXISTS '${MYSQL_APP_USER}'@'%' IDENTIFIED WITH ${MYSQL_DEFAULT_AUTH_PLUGIN} BY '${MYSQL_APP_PASSWORD}';
             ALTER USER '${MYSQL_APP_USER}'@'%' IDENTIFIED WITH ${MYSQL_DEFAULT_AUTH_PLUGIN} BY '${MYSQL_APP_PASSWORD}';
             GRANT ALL PRIVILEGES ON *.* TO '${MYSQL_APP_USER}'@'%';
             FLUSH PRIVILEGES;" >/dev/null
        echo "mysql ready on port ${MYSQL_PORT}"
        exit 0
    fi
    sleep 2
done

echo "mysql did not become ready in time" >&2
exit 1
