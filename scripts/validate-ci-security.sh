#!/usr/bin/env bash

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

echo "=== REPOSITORY SECURITY VALIDATION ==="

FAILED=0

TRACKED_FILES="$(mktemp)"
trap 'rm -f -- "$TRACKED_FILES"' EXIT

git ls-files -z > "$TRACKED_FILES"

while IFS= read -r -d '' file
do
    case "$file" in
        *.example)
            continue
            ;;
    esac

    case "$file" in
        .env|.env.*|*/.env|*/.env.*|*.env|\
        *.pem|*.key|*.p8|*.p12|*.pfx|\
        passphrase|*/passphrase|\
        passphrase.txt|*/passphrase.txt|\
        secrets/*|*/secrets/*|\
        .ecommerce-secrets/*|*/.ecommerce-secrets/*|\
        .streamlit/secrets.toml|*/.streamlit/secrets.toml|\
        airflow_fernet_key|*/airflow_fernet_key|\
        airflow_webserver_secret|*/airflow_webserver_secret|\
        docker/mysql-connector.json|\
        docker/debezium-config-backup.json)
            printf '[FAIL] Sensitive tracked file: %q\n' "$file"
            FAILED=1
            ;;
    esac
done < "$TRACKED_FILES"

if [[ "$FAILED" -ne 0 ]]; then
    echo "REPOSITORY SECURITY VALIDATION: FAILED"
    exit 1
fi

echo "[PASS] No prohibited sensitive file paths tracked"

for file in .gitignore .dockerignore
do
    test -s "$file"
    echo "[PASS] Protection file available: $file"
done

echo ""
echo "REPOSITORY SECURITY VALIDATION: PASSED"
