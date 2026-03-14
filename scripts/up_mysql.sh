#!/usr/bin/env bash

set -euo pipefail

CONTAINER_NAME="${CONTAINER_NAME:-mmo-mysql}"
MYSQL_ROOT_PASSWORD="${MYSQL_ROOT_PASSWORD:-root}"
MYSQL_DATABASE="${MYSQL_DATABASE:-mmo}"
MYSQL_PORT="${MYSQL_PORT:-3306}"
MYSQL_APP_USER="${MYSQL_APP_USER:-mmo}"
MYSQL_APP_PASSWORD="${MYSQL_APP_PASSWORD:-mmo}"
MYSQL_IMAGE="${MYSQL_IMAGE:-mysql@sha256:271aa4b4c84411d52790b340039dc6cea8637ab273546ff15639a77fae6b29f6}"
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

wait_for_mysql_sql() {
    for _ in $(seq 1 60); do
        current_auth="$(detect_default_auth_plugin || true)"
        if [[ -n "${current_auth}" ]]; then
            printf '%s\n' "${current_auth}"
            return 0
        fi
        sleep 2
    done
    return 1
}

if docker ps -a --format '{{.Names}}' | grep -qx "${CONTAINER_NAME}"; then
    docker start "${CONTAINER_NAME}" >/dev/null
else
    start_container
fi

echo "waiting for mysql..."
recreated_for_auth_mismatch=0

while true; do
    current_auth="$(wait_for_mysql_sql || true)"
    if [[ -z "${current_auth}" ]]; then
        echo "mysql did not become ready in time" >&2
        exit 1
    fi

    if [[ "${current_auth}" != "${MYSQL_DEFAULT_AUTH_PLUGIN}" ]]; then
        if [[ "${recreated_for_auth_mismatch}" -eq 1 ]]; then
            echo "mysql auth plugin mismatch: expected ${MYSQL_DEFAULT_AUTH_PLUGIN}, got ${current_auth}" >&2
            exit 1
        fi
        echo "recreating ${CONTAINER_NAME} with ${MYSQL_DEFAULT_AUTH_PLUGIN}"
        docker rm -f "${CONTAINER_NAME}" >/dev/null
        start_container
        recreated_for_auth_mismatch=1
        continue
    fi

    docker exec "${CONTAINER_NAME}" mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" -e \
        "CREATE USER IF NOT EXISTS '${MYSQL_APP_USER}'@'%' IDENTIFIED WITH ${MYSQL_DEFAULT_AUTH_PLUGIN} BY '${MYSQL_APP_PASSWORD}';
         ALTER USER '${MYSQL_APP_USER}'@'%' IDENTIFIED WITH ${MYSQL_DEFAULT_AUTH_PLUGIN} BY '${MYSQL_APP_PASSWORD}';
         GRANT ALL PRIVILEGES ON *.* TO '${MYSQL_APP_USER}'@'%';
         FLUSH PRIVILEGES;" >/dev/null
    echo "mysql ready on port ${MYSQL_PORT}"
    exit 0
done

echo "mysql did not become ready in time" >&2
exit 1
