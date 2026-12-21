#!/usr/bin/env bash
set -Eeuo pipefail

readonly SERVICE_USER="artifact-server"
readonly SERVICE_GROUP="artifact-server"
readonly ARTIFACT_ROOT="/srv/artifacts"
readonly ARTIFACT_PATH="${ARTIFACT_ROOT}/update.bin"
readonly NGINX_SITE="/etc/nginx/sites-available/artifact-server"
readonly NGINX_ENABLED="/etc/nginx/sites-enabled/artifact-server"
readonly NGINX_DROPIN_DIR="/etc/systemd/system/nginx.service.d"
readonly NGINX_DROPIN="${NGINX_DROPIN_DIR}/10-artifact-server-limits.conf"
readonly SERVER_BINARY="/usr/local/bin/artifact-server"

if [[ "$(id -u)" -ne 0 ]]; then
    printf 'Run this script with sudo from the repository checkout.\n' >&2
    exit 1
fi

BUILD_USER="${BUILD_USER:-${SUDO_USER:-}}"
if [[ -z "${BUILD_USER}" || "${BUILD_USER}" == "root" ]]; then
    printf 'Set BUILD_USER to the non-root checkout owner, or run through sudo.\n' >&2
    exit 1
fi

BUILD_ACCOUNT="$(getent passwd "${BUILD_USER}" || true)"
if [[ -z "${BUILD_ACCOUNT}" ]]; then
    printf 'Cannot find build user %s.\n' "${BUILD_USER}" >&2
    exit 1
fi
IFS=: read -r _ _ _ _ _ BUILD_HOME _ <<< "${BUILD_ACCOUNT}"
if [[ -z "${BUILD_HOME}" || ! -d "${BUILD_HOME}" ]]; then
    printf 'Cannot find a home directory for build user %s.\n' "${BUILD_USER}" >&2
    exit 1
fi

REPO_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
readonly REPO_ROOT
readonly USER_CARGO_BIN="${BUILD_HOME}/.cargo/bin"
readonly BUILD_PATH="${USER_CARGO_BIN}:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

temporary_binary=""
temporary_artifact=""
cleanup() {
    [[ -z "${temporary_binary}" ]] || rm -f -- "${temporary_binary}"
    [[ -z "${temporary_artifact}" ]] || rm -f -- "${temporary_artifact}"
}
trap cleanup EXIT

install_if_absent_or_identical() {
    local source="$1"
    local destination="$2"
    local mode="$3"

    if [[ -L "${destination}" ]]; then
        printf 'Refusing to install through configuration symlink: %s\n' "${destination}" >&2
        return 1
    fi
    if [[ -e "${destination}" ]]; then
        if cmp -s -- "${source}" "${destination}"; then
            printf 'Keeping matching configuration %s\n' "${destination}"
            return
        fi
        printf 'Refusing to replace different existing configuration: %s\n' "${destination}" >&2
        printf 'Review or back up that file before installing this deployment config.\n' >&2
        return 1
    fi
    install -o root -g root -m "${mode}" -- "${source}" "${destination}"
}

printf 'Installing Ubuntu packages...\n'
apt-get update
DEBIAN_FRONTEND=noninteractive apt-get install -y \
    build-essential ca-certificates curl nginx pkg-config \
    certbot python3-certbot-nginx

if [[ ! -x "${USER_CARGO_BIN}/rustup" ]]; then
    printf 'Installing stable Rust through rustup for %s...\n' "${BUILD_USER}"
    runuser --user "${BUILD_USER}" -- env \
        HOME="${BUILD_HOME}" USER="${BUILD_USER}" PATH="${BUILD_PATH}" \
        bash -o pipefail -c \
        'curl --proto =https --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable'
fi

runuser --user "${BUILD_USER}" -- env \
    HOME="${BUILD_HOME}" USER="${BUILD_USER}" PATH="${BUILD_PATH}" \
    "${USER_CARGO_BIN}/rustup" toolchain install stable

if ! runuser --user "${BUILD_USER}" -- test -w "${REPO_ROOT}"; then
    printf 'Build user %s cannot write build output under %s.\n' "${BUILD_USER}" "${REPO_ROOT}" >&2
    exit 1
fi

printf 'Building the native release server...\n'
runuser --user "${BUILD_USER}" -- env \
    HOME="${BUILD_HOME}" USER="${BUILD_USER}" PATH="${BUILD_PATH}" \
    bash -c 'cd "$1" && cargo +stable build --release --locked -j 1' _ "${REPO_ROOT}"

if ! getent group "${SERVICE_GROUP}" >/dev/null; then
    groupadd --system "${SERVICE_GROUP}"
fi
if ! id "${SERVICE_USER}" >/dev/null 2>&1; then
    useradd --system --gid "${SERVICE_GROUP}" --no-create-home \
        --home-dir /nonexistent --shell /usr/sbin/nologin "${SERVICE_USER}"
elif [[ "$(id -gn "${SERVICE_USER}")" != "${SERVICE_GROUP}" ]]; then
    usermod --gid "${SERVICE_GROUP}" "${SERVICE_USER}"
fi

temporary_binary="$(mktemp /usr/local/bin/.artifact-server.XXXXXX)"
install -o root -g root -m 0755 \
    "${REPO_ROOT}/target/release/artifact-server" "${temporary_binary}"
mv -fT -- "${temporary_binary}" "${SERVER_BINARY}"
temporary_binary=""

if [[ -L "${ARTIFACT_ROOT}" ]]; then
    printf 'Refusing to use symlink artifact directory %s.\n' "${ARTIFACT_ROOT}" >&2
    exit 1
fi
install -d -o root -g "${SERVICE_GROUP}" -m 0750 "${ARTIFACT_ROOT}"
if [[ -L "${ARTIFACT_PATH}" ]]; then
    printf 'Refusing to use symlink artifact path %s.\n' "${ARTIFACT_PATH}" >&2
    exit 1
elif [[ -e "${ARTIFACT_PATH}" ]]; then
    if [[ ! -f "${ARTIFACT_PATH}" ]]; then
        printf 'Existing artifact path is not a regular file: %s\n' "${ARTIFACT_PATH}" >&2
        exit 1
    fi
    printf 'Keeping existing published artifact %s\n' "${ARTIFACT_PATH}"
else
    temporary_artifact="$(mktemp "${ARTIFACT_ROOT}/.update.bin.XXXXXX")"
    dd if=/dev/urandom of="${temporary_artifact}" bs=1M count=128 iflag=fullblock status=progress
    chown root:"${SERVICE_GROUP}" "${temporary_artifact}"
    chmod 0640 "${temporary_artifact}"
    if ! mv -nT -- "${temporary_artifact}" "${ARTIFACT_PATH}"; then
        printf 'Could not publish sample artifact.\n' >&2
        exit 1
    fi
    if [[ -e "${temporary_artifact}" ]]; then
        rm -f -- "${temporary_artifact}"
        printf 'Another artifact appeared during setup; retained the published file.\n'
    else
        printf 'Published a 128 MiB random sample artifact.\n'
    fi
    temporary_artifact=""
fi
chown root:"${SERVICE_GROUP}" "${ARTIFACT_PATH}"
chmod 0640 "${ARTIFACT_PATH}"

install_if_absent_or_identical \
    "${REPO_ROOT}/deployment/artifact-server.service" \
    /etc/systemd/system/artifact-server.service 0644
install_if_absent_or_identical \
    "${REPO_ROOT}/deployment/nginx.conf" "${NGINX_SITE}" 0644

if [[ -e "${NGINX_ENABLED}" || -L "${NGINX_ENABLED}" ]]; then
    if [[ ! -L "${NGINX_ENABLED}" ]] || [[ "$(readlink -f -- "${NGINX_ENABLED}")" != "${NGINX_SITE}" ]]; then
        printf 'Refusing to replace existing Nginx entry %s.\n' "${NGINX_ENABLED}" >&2
        exit 1
    fi
else
    ln -s -- "${NGINX_SITE}" "${NGINX_ENABLED}"
fi

install -d -o root -g root -m 0755 "${NGINX_DROPIN_DIR}"
install_if_absent_or_identical \
    "${REPO_ROOT}/deployment/nginx-override.conf" "${NGINX_DROPIN}" 0644

systemctl daemon-reload
systemctl enable artifact-server.service nginx.service
if systemctl is-active --quiet artifact-server.service; then
    systemctl restart artifact-server.service
else
    systemctl start artifact-server.service
fi

nginx -t
if systemctl is-active --quiet nginx.service; then
    systemctl reload nginx.service
else
    systemctl start nginx.service
fi

printf '\nDeployment files installed. Certbot will now prompt for certificate details.\n'
printf 'After confirming DNS and inbound ports, run: sudo certbot --nginx -d server.barmanji.com\n'
printf 'The initial Nginx config serves HTTP only and contains no certificate paths.\n'
