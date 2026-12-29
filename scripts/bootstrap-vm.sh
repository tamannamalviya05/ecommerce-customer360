#!/usr/bin/env bash

set -Eeuo pipefail

MODE="${1:---plan}"
DEPLOYMENT_ROOT="/opt/ecommerce"
EXPECTED_OS="ubuntu"
EXPECTED_VERSION="24.04"

log() {
    printf '\n[INFO] %s\n' "$*"
}

fail() {
    printf '\n[ERROR] %s\n' "$*" >&2
    exit 1
}

trap 'printf "\n[ERROR] Bootstrap failed at line %s\n" "$LINENO" >&2' ERR

case "$MODE" in
    --plan|--apply)
        ;;
    *)
        fail "Usage: bootstrap-vm.sh [--plan|--apply]"
        ;;
esac

log "E-commerce VM bootstrap"
echo "Execution mode: $MODE"
echo "Target OS: Ubuntu 24.04 LTS"
echo "Deployment root: $DEPLOYMENT_ROOT"

if [[ "$MODE" == "--plan" ]]; then
    log "Planned installation steps"

    echo "1. Validate Ubuntu operating system"
    echo "2. Install required system packages"
    echo "3. Configure official Docker repository"
    echo "4. Install Docker Engine and Compose"
    echo "5. Enable Docker service"
    echo "6. Create secure deployment directories"
    echo "7. Verify Docker installation"

    log "Plan completed. No system changes made."
    exit 0
fi

[[ "$EUID" -eq 0 ]] || fail "Apply mode requires sudo."

[[ -f /etc/os-release ]] || fail "Cannot identify operating system."

source /etc/os-release

[[ "$ID" == "$EXPECTED_OS" ]] ||
    fail "Only Ubuntu is supported."

[[ "$VERSION_ID" == "$EXPECTED_VERSION" ]] ||
    fail "Ubuntu 24.04 LTS is required."

export DEBIAN_FRONTEND=noninteractive

log "Installing system prerequisites"

apt-get update

apt-get install -y \
    ca-certificates \
    curl \
    git \
    openssl

log "Configuring official Docker repository"

install -m 0755 -d /etc/apt/keyrings

curl --fail --silent --show-error --location \
    --retry 3 \
    https://download.docker.com/linux/ubuntu/gpg \
    -o /etc/apt/keyrings/docker.asc

chmod 0644 /etc/apt/keyrings/docker.asc

ARCH="$(dpkg --print-architecture)"
CODENAME="${UBUNTU_CODENAME:-$VERSION_CODENAME}"

cat > /etc/apt/sources.list.d/docker.sources <<EOF
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: ${CODENAME}
Components: stable
Architectures: ${ARCH}
Signed-By: /etc/apt/keyrings/docker.asc
EOF

log "Installing Docker Engine and Compose"

apt-get update

apt-get install -y \
    docker-ce \
    docker-ce-cli \
    containerd.io \
    docker-buildx-plugin \
    docker-compose-plugin

log "Enabling Docker service"

systemctl enable --now docker

log "Creating deployment directories"

install -d -o root -g root -m 0750 "$DEPLOYMENT_ROOT"
install -d -o root -g root -m 0750 "$DEPLOYMENT_ROOT/app"
install -d -o root -g root -m 0750 "$DEPLOYMENT_ROOT/config"
install -d -o root -g root -m 0700 "$DEPLOYMENT_ROOT/secrets"
install -d -o root -g root -m 0750 "$DEPLOYMENT_ROOT/logs"
install -d -o root -g root -m 0750 "$DEPLOYMENT_ROOT/backups"

log "Verifying Docker installation"

docker --version
docker compose version
systemctl is-active --quiet docker
docker info >/dev/null

log "Deployment directory permissions"

stat -c '%a %U:%G %n' \
    "$DEPLOYMENT_ROOT" \
    "$DEPLOYMENT_ROOT/app" \
    "$DEPLOYMENT_ROOT/config" \
    "$DEPLOYMENT_ROOT/secrets" \
    "$DEPLOYMENT_ROOT/logs" \
    "$DEPLOYMENT_ROOT/backups"

log "VM bootstrap completed successfully."
