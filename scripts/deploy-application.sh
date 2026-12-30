#!/usr/bin/env bash

set -Eeuo pipefail

MODE="${1:---plan}"

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "$SCRIPT_DIR/.." && pwd)"

DEPLOYMENT_ROOT="/opt/ecommerce"
CONFIG_DIR="$DEPLOYMENT_ROOT/config"
SECRETS_DIR="$DEPLOYMENT_ROOT/secrets"

BASE_COMPOSE="$REPO_ROOT/docker/docker-compose.yml"
SECURE_COMPOSE="$REPO_ROOT/docker/docker-compose.secure.yml"

DOCKER_ENV_FILE="$CONFIG_DIR/docker.dev.env"
SNOWFLAKE_ENV_FILE="$CONFIG_DIR/snowflake.dev.env"

PROJECT_NAME="ecommerce-dev"

log() {
    printf '\n[INFO] %s\n' "$*"
}

fail() {
    printf '\n[ERROR] %s\n' "$*" >&2
    exit 1
}

trap 'printf "\n[ERROR] Deployment failed at line %s\n" "$LINENO" >&2' ERR

case "$MODE" in
    --plan|--validate|--apply)
        ;;
    *)
        fail "Usage: deploy-application.sh [--plan|--validate|--apply]"
        ;;
esac

log "E-commerce application deployment"

echo "Environment: DEV"
echo "Execution mode: $MODE"
echo "Repository root: $REPO_ROOT"
echo "Deployment root: $DEPLOYMENT_ROOT"
echo "Compose project: $PROJECT_NAME"

REQUIRED_FILES=(
    "$BASE_COMPOSE"
    "$SECURE_COMPOSE"
    "$REPO_ROOT/docker/Dockerfile.airflow"
    "$REPO_ROOT/docker/Dockerfile.cdc"
    "$REPO_ROOT/docker/config/snowflake.dev.keypair.env.example"
)

for file in "${REQUIRED_FILES[@]}"; do
    [[ -f "$file" && -s "$file" ]] ||
        fail "Required application file missing or empty: $file"
done

log "Required application files verified"

if [[ "$MODE" == "--plan" ]]; then
    log "Application deployment plan"

    echo "Base Compose: $BASE_COMPOSE"
    echo "Secure Compose: $SECURE_COMPOSE"
    echo "Docker environment: $DOCKER_ENV_FILE"
    echo "Snowflake environment: $SNOWFLAKE_ENV_FILE"
    echo "Secrets directory: $SECRETS_DIR"
    echo "Snowflake authentication: keypair"
    echo "Snowflake database: C360_DEV"
    echo "Snowflake role: C360_DEV_ROLE"

    echo "Required secret files:"
    echo "  airflow_fernet_key"
    echo "  airflow_webserver_secret"
    echo "  rsa_key.p8"
    echo "  passphrase.txt"

    echo "Deployment stages:"
    echo "  1. Validate Linux runtime"
    echo "  2. Validate Docker and Compose"
    echo "  3. Validate environment and secret files"
    echo "  4. Validate merged Compose configuration"
    echo "  5. Build application images"
    echo "  6. Start application services"
    echo "  7. Verify deployment health"

    log "Plan completed. No containers created or modified."
    exit 0
fi

# Actual deployment remains blocked until the Phase 3
# authentication and runtime validation requirements are met.

if [[ "$MODE" == "--apply" ]]; then
    fail "Apply mode is disabled pending secure deployment readiness."
fi

[[ "$EUID" -eq 0 ]] ||
    fail "Runtime validation requires sudo."

[[ -f /etc/os-release ]] ||
    fail "Cannot identify operating system."

source /etc/os-release

[[ "$ID" == "ubuntu" && "$VERSION_ID" == "24.04" ]] ||
    fail "Ubuntu 24.04 LTS is required."

command -v docker >/dev/null ||
    fail "Docker is not installed."

docker compose version >/dev/null ||
    fail "Docker Compose plugin is unavailable."

docker info >/dev/null ||
    fail "Docker daemon is unavailable."

log "Docker runtime verified"

for file in "$DOCKER_ENV_FILE" "$SNOWFLAKE_ENV_FILE"; do
    [[ -f "$file" && -s "$file" ]] ||
        fail "Required environment file missing or empty: $file"
done

REQUIRED_SECRETS=(
    "airflow_fernet_key"
    "airflow_webserver_secret"
    "rsa_key.p8"
    "passphrase.txt"
)

for secret in "${REQUIRED_SECRETS[@]}"; do
    [[ -f "$SECRETS_DIR/$secret" && -s "$SECRETS_DIR/$secret" ]] ||
        fail "Required secret file missing or empty: $secret"
done

log "Environment and secret file availability verified"

log "Executing deployment security preflight"

bash "$SCRIPT_DIR/deployment-preflight.sh"

log "Deployment security preflight completed"

export ECOMMERCE_SECRETS_DIR="$SECRETS_DIR"
export SNOWFLAKE_ENV_FILE

# Use a restricted process environment to prevent inherited
# variables from overriding validated deployment configuration.

COMPOSE=(
    env -i
    "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
    "HOME=/root"
    "DOCKER_HOST=unix:///var/run/docker.sock"
    "ECOMMERCE_SECRETS_DIR=$SECRETS_DIR"
    "SNOWFLAKE_ENV_FILE=$SNOWFLAKE_ENV_FILE"
    docker compose
    --project-name "$PROJECT_NAME"
    --env-file "$DOCKER_ENV_FILE"
    -f "$BASE_COMPOSE"
    -f "$SECURE_COMPOSE"
)

log "Validating merged secure Compose configuration"

"${COMPOSE[@]}" config --quiet

log "Configured application services"

"${COMPOSE[@]}" config --services

log "Preliminary runtime validation completed."
echo "No containers created or modified."
echo "Live authentication and secret permissions remain to be validated."
