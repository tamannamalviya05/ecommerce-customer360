#!/usr/bin/env bash

set -Eeuo pipefail

DEPLOYMENT_ROOT="/opt/ecommerce"
CONFIG_DIR="$DEPLOYMENT_ROOT/config"
SECRETS_DIR="$DEPLOYMENT_ROOT/secrets"

DOCKER_ENV_FILE="$CONFIG_DIR/docker.dev.env"
SNOWFLAKE_ENV_FILE="$CONFIG_DIR/snowflake.dev.env"

log() {
    printf '[INFO] %s\n' "$*"
}

fail() {
    printf '[ERROR] %s\n' "$*" >&2
    exit 1
}

# Read literal environment values without sourcing files
# or executing their contents.

read_env_value() {
    local file="$1"
    local key="$2"

    awk -v key="$key" '
        index($0, key "=") == 1 {
            count++
            value = substr($0, length(key) + 2)
            sub(/\r$/, "", value)
        }
        END {
            if (count != 1) {
                exit 1
            }
            print value
        }
    ' "$file"
}

require_value() {
    local file="$1"
    local key="$2"
    local expected="$3"
    local actual

    actual="$(read_env_value "$file" "$key")" ||
        fail "Missing or duplicate variable: $key"

    [[ "$actual" == "$expected" ]] ||
        fail "Invalid environment configuration: $key"

    log "PASS: $key"
}

require_nonempty() {
    local file="$1"
    local key="$2"
    local actual

    actual="$(read_env_value "$file" "$key")" ||
        fail "Missing or duplicate variable: $key"

    [[ -n "${actual//[[:space:]]/}" ]] ||
        fail "Empty required variable: $key"

    case "${actual^^}" in
        *CHANGE_ME*|*REPLACE_ME*|*YOUR_PASSWORD*|*YOUR_ACCOUNT*|*YOUR_USER*)
            fail "Placeholder detected: $key"
            ;;
    esac

    log "PASS: $key is configured"
}

validate_private_file() {
    local file="$1"
    local mode
    local owner

    [[ -f "$file" && ! -L "$file" && -s "$file" ]] ||
        fail "Missing, empty or symbolic-link file: $file"

    owner="$(stat -c '%u' "$file")"
    mode="$(stat -c '%a' "$file")"

    [[ "$owner" == "0" ]] ||
        fail "File must be owned by root: $file"

    case "$mode" in
        400|600)
            ;;
        *)
            fail "Expected permission 400 or 600: $file"
            ;;
    esac

    log "PASS: Private file permissions: $(basename "$file")"
}

[[ "$EUID" -eq 0 ]] ||
    fail "Deployment preflight requires sudo."

log "Starting DEV deployment preflight"

for directory in "$DEPLOYMENT_ROOT" "$CONFIG_DIR" "$SECRETS_DIR"; do
    [[ -d "$directory" && ! -L "$directory" ]] ||
        fail "Invalid deployment directory: $directory"

    [[ "$(stat -c '%u' "$directory")" == "0" ]] ||
        fail "Directory must be owned by root: $directory"

    mode="$(stat -c '%a' "$directory")"

    case "$mode" in
        700|750)
            ;;
        *)
            fail "Unsafe deployment directory permissions: $directory"
            ;;
    esac
done

[[ "$(stat -c '%a' "$SECRETS_DIR")" == "700" ]] ||
    fail "Secrets directory must have permission 700."

log "PASS: Deployment directory permissions"

validate_private_file "$DOCKER_ENV_FILE"
validate_private_file "$SNOWFLAKE_ENV_FILE"

log "Validating Docker environment"

require_nonempty "$DOCKER_ENV_FILE" "MYSQL_ROOT_PASSWORD"
require_nonempty "$DOCKER_ENV_FILE" "MYSQL_PASSWORD"
require_nonempty "$DOCKER_ENV_FILE" "AIRFLOW_DB_PASSWORD"

require_value "$DOCKER_ENV_FILE" \
    "SNOWFLAKE_ENV_FILE" "$SNOWFLAKE_ENV_FILE"

require_value "$DOCKER_ENV_FILE" \
    "ECOMMERCE_SECRETS_DIR" "$SECRETS_DIR"

log "Validating Snowflake DEV environment"

require_value "$SNOWFLAKE_ENV_FILE" "DBT_TARGET" "dev"

require_value "$SNOWFLAKE_ENV_FILE" \
    "SNOWFLAKE_DATABASE" "C360_DEV"

require_value "$SNOWFLAKE_ENV_FILE" \
    "SNOWFLAKE_ROLE" "C360_DEV_ROLE"

require_value "$SNOWFLAKE_ENV_FILE" \
    "SNOWFLAKE_WAREHOUSE" "ECOMMERCE_WH"

require_value "$SNOWFLAKE_ENV_FILE" \
    "SNOWFLAKE_AUTH_MODE" "keypair"

require_value "$SNOWFLAKE_ENV_FILE" \
    "ALLOW_LOCAL_DEV_DOTENV" "false"

require_nonempty "$SNOWFLAKE_ENV_FILE" "SNOWFLAKE_ACCOUNT"
require_nonempty "$SNOWFLAKE_ENV_FILE" "SNOWFLAKE_USER"

if grep -Eq '^[[:space:]]*(SNOWFLAKE_PASSWORD|DBT_ENV_SECRET_SNOWFLAKE_PASSWORD)[[:space:]]*=' \
    "$SNOWFLAKE_ENV_FILE"; then
    fail "Password authentication variables are not permitted."
fi

log "PASS: No Snowflake password authentication variables"

log "Validating host secret file permissions"

REQUIRED_SECRETS=(
    "airflow_fernet_key"
    "airflow_webserver_secret"
    "rsa_key.p8"
    "passphrase.txt"
)

for secret in "${REQUIRED_SECRETS[@]}"; do
    validate_private_file "$SECRETS_DIR/$secret"
done

log "Host-level deployment preflight passed."

echo "Container secret readability remains unverified."
echo "Live Snowflake authentication remains unverified."
echo "No containers created or modified."
