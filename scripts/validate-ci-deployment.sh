#!/usr/bin/env bash

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

echo "=== DOCKER DEPLOYMENT CONFIGURATION VALIDATION ==="

WORK_DIR="$(mktemp -d)"
trap 'rm -rf -- "$WORK_DIR"' EXIT

mkdir -p "$WORK_DIR/secrets"

export MYSQL_ROOT_PASSWORD=ci-placeholder
export MYSQL_PASSWORD=ci-placeholder
export AIRFLOW_DB_PASSWORD=ci-placeholder
export AIRFLOW_SECRET_KEY=ci-placeholder
export SNOWFLAKE_ENV_FILE="$WORK_DIR/snowflake.env"
export ECOMMERCE_SECRETS_DIR="$WORK_DIR/secrets"

cat > "$WORK_DIR/docker.env" <<'EOF'
MYSQL_ROOT_PASSWORD=ci-placeholder
MYSQL_PASSWORD=ci-placeholder
AIRFLOW_DB_PASSWORD=ci-placeholder
AIRFLOW_SECRET_KEY=ci-placeholder
EOF

cat > "$SNOWFLAKE_ENV_FILE" <<'EOF'
SNOWFLAKE_ACCOUNT=ci-placeholder
SNOWFLAKE_USER=ci-placeholder
SNOWFLAKE_DATABASE=C360_DEV
SNOWFLAKE_ROLE=C360_DEV_ROLE
SNOWFLAKE_WAREHOUSE=ECOMMERCE_WH
SNOWFLAKE_AUTH_MODE=keypair
DBT_TARGET=dev
EOF

for secret in \
    airflow_fernet_key \
    airflow_webserver_secret \
    rsa_key.p8 \
    passphrase.txt
do
    printf '%s\n' 'ci-placeholder' \
        > "$ECOMMERCE_SECRETS_DIR/$secret"
    chmod 600 "$ECOMMERCE_SECRETS_DIR/$secret"
done

echo "[PASS] Temporary synthetic configuration created"

docker compose version

COMPOSE_ARGS=(
    --env-file "$WORK_DIR/docker.env"
    --project-name ecommerce-ci
    -f docker/docker-compose.yml
)

docker compose "${COMPOSE_ARGS[@]}" config --quiet

echo "[PASS] Base Compose configuration"

docker compose "${COMPOSE_ARGS[@]}" \
    -f docker/docker-compose.secure.yml \
    config --quiet

echo "[PASS] Secure Compose configuration"

for dockerfile in \
    docker/Dockerfile.airflow \
    docker/Dockerfile.cdc
do
    test -s "$dockerfile"
    echo "[PASS] Dockerfile exists: $dockerfile"
done

for template in \
    docker/config/docker.dev.env.example \
    docker/config/snowflake.dev.env.example \
    docker/config/snowflake.dev.keypair.env.example \
    docker/config/snowflake.test.env.example \
    docker/config/snowflake.prod.env.example
do
    test -s "$template"
    echo "[PASS] Environment template exists: $template"
done

for script in scripts/*.sh
do
    bash -n "$script"
    echo "[PASS] Bash syntax: $script"
done

echo ""
echo "DOCKER CONFIGURATION VALIDATION: PASSED"
