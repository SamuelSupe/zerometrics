#!/bin/sh
# ZeroMetrics POSIX ops installer
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh | sudo sh
#   curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh | sudo sh -s -- --version v0.7.0 --systemd
set -eu

REPO="SamuelSupe/zerometrics"
VERSION="latest"
INSTALL_DIR="/usr/local/bin"
SYSTEMD="0"
ROLE="standalone"
FROM_TAR=""
DRY_RUN="0"
UNINSTALL="0"

SYSTEMD_DIR="${ZM_SYSTEMD_DIR:-/etc/systemd/system}"
ETC_DIR="${ZM_ETC_DIR:-/etc/zerometrics}"
DEFAULT_ENV_FILE="${ZM_DEFAULT_ENV_FILE:-/etc/default/zerometrics}"
DATA_DIR="${ZM_DATA_DIR:-/var/lib/zerometrics}"
LOG_DIR="${ZM_LOG_DIR:-/var/log/zerometrics}"

BINARIES="zerometrics zm-storage zm-insert zm-select zm-ops zmmigrate"
SERVICES="zerometrics zerometrics-storage zerometrics-insert zerometrics-select"

usage() {
    cat <<'EOF'
ZeroMetrics Installer (Linux x86_64 / aarch64)

Usage:
  install.sh [OPTIONS]

Options:
  --version <vX.Y.Z|latest>       Release version to install (default: latest)
  --dir <path>                    Binary installation directory (default: /usr/local/bin)
  --systemd                       Install systemd unit, config, env, user & data directories
  --role <standalone|storage|insert|select>
                                  Systemd service role to install (default: standalone)
  --from-tar <file.tar.gz>        Offline / air-gapped install from a local release tarball
  --dry-run                       Print planned actions without modifying the system
  --uninstall                     Remove installed binaries and systemd units (preserves data)
  -h, --help                      Show this help message

Examples:
  # Install latest release binaries to /usr/local/bin
  curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh | sudo sh

  # Install v0.7.0 with hardened standalone systemd service
  install.sh --version v0.7.0 --systemd

  # Air-gapped install of storage node role from local tarball
  install.sh --from-tar ./zerometrics-0.7.0-linux-aarch64.tar.gz --systemd --role storage
EOF
}

log() {
    printf '[zerometrics-install] %s\n' "$*"
}

err() {
    printf '[zerometrics-install] ERROR: %s\n' "$*" >&2
    exit 1
}

run_cmd() {
    if [ "$DRY_RUN" = "1" ]; then
        printf '[dry-run]'
        for arg in "$@"; do
            printf ' %s' "$arg"
        done
        printf '\n'
        return 0
    fi
    "$@"
}

detect_platform() {
    os="$(uname -s)"
    if [ "$os" != "Linux" ]; then
        err "ZeroMetrics binaries target Linux; detected OS: ${os}"
    fi
    raw_arch="$(uname -m)"
    case "$raw_arch" in
        x86_64|amd64) ARCH="x86_64" ;;
        aarch64|arm64) ARCH="aarch64" ;;
        *) err "Unsupported CPU architecture: ${raw_arch} (expected x86_64 or aarch64)" ;;
    esac
}

http_get() {
    url="$1"
    dest="$2"
    if command -v curl >/dev/null 2>&1; then
        curl -fsSL --retry 3 --connect-timeout 15 "$url" -o "$dest"
    elif command -v wget >/dev/null 2>&1; then
        wget -qO "$dest" "$url"
    else
        err "Neither curl nor wget is installed"
    fi
}

sha256_of() {
    file="$1"
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$file" | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$file" | awk '{print $1}'
    else
        err "Neither sha256sum nor shasum is installed; cannot verify checksum"
    fi
}

verify_sha256_file() {
    tarball="$1"
    sumfile="$2"
    expected="$(awk 'NF>=1 {print $1; exit}' "$sumfile")"
    if [ -z "$expected" ]; then
        err "Empty checksum file: ${sumfile}"
    fi
    actual="$(sha256_of "$tarball")"
    if [ "$actual" != "$expected" ]; then
        err "SHA-256 mismatch for ${tarball}: expected ${expected}, got ${actual}"
    fi
    log "Verified SHA-256: ${actual}"
}

resolve_version() {
    if [ "$VERSION" != "latest" ]; then
        case "$VERSION" in
            v*) TAG="$VERSION"; VER_NUM="${VERSION#v}" ;;
            *)  TAG="v${VERSION}"; VER_NUM="$VERSION" ;;
        esac
        return 0
    fi
    if [ "$DRY_RUN" = "1" ]; then
        TAG="v0.7.0"
        VER_NUM="0.7.0"
        log "Dry-run: would query https://api.github.com/repos/${REPO}/releases/latest (showing example ${TAG})"
        return 0
    fi
    api_tmp="${TMP_DIR}/release.json"
    http_get "https://api.github.com/repos/${REPO}/releases/latest" "$api_tmp"
    TAG="$(sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' "$api_tmp" | head -n 1)"
    if [ -z "$TAG" ]; then
        err "Failed to resolve latest release tag from GitHub API; pass --version <vX.Y.Z>"
    fi
    VER_NUM="${TAG#v}"
    log "Resolved latest release: ${TAG}"
}

role_unit_name() {
    case "$ROLE" in
        standalone) printf 'zerometrics.service\n' ;;
        storage)    printf 'zerometrics-storage.service\n' ;;
        insert)     printf 'zerometrics-insert.service\n' ;;
        select)     printf 'zerometrics-select.service\n' ;;
        *) err "Invalid --role '${ROLE}' (expected: standalone, storage, insert, or select)" ;;
    esac
}

ensure_system_account() {
    if [ "$DRY_RUN" = "1" ]; then
        log "[dry-run] Ensure system group/user 'zerometrics' and directories ${DATA_DIR}, ${LOG_DIR}, ${ETC_DIR}"
        return 0
    fi
    if ! getent group zerometrics >/dev/null 2>&1; then
        if command -v groupadd >/dev/null 2>&1; then
            groupadd --system zerometrics
        elif command -v addgroup >/dev/null 2>&1; then
            addgroup --system zerometrics
        fi
    fi
    if ! getent passwd zerometrics >/dev/null 2>&1; then
        nologin="/usr/sbin/nologin"
        [ -x "$nologin" ] || nologin="/sbin/nologin"
        [ -x "$nologin" ] || nologin="/bin/false"
        if command -v useradd >/dev/null 2>&1; then
            useradd --system --gid zerometrics --home-dir "$DATA_DIR" --no-create-home --shell "$nologin" --comment "ZeroMetrics daemon" zerometrics
        elif command -v adduser >/dev/null 2>&1; then
            adduser --system --ingroup zerometrics --home "$DATA_DIR" --no-create-home --shell "$nologin" zerometrics
        fi
    fi
    install -d -m 0750 -o zerometrics -g zerometrics "$DATA_DIR" "${DATA_DIR}/state" "$LOG_DIR"
    install -d -m 0750 -o root -g zerometrics "$ETC_DIR" "${ETC_DIR}/auth"
    if [ ! -f "${ETC_DIR}/auth/issuer.key" ]; then
        umask 027
        dd if=/dev/urandom of="${ETC_DIR}/auth/issuer.key" bs=32 count=1 2>/dev/null
        chown root:zerometrics "${ETC_DIR}/auth/issuer.key"
        chmod 0640 "${ETC_DIR}/auth/issuer.key"
        log "Generated standalone JWT signing secret at ${ETC_DIR}/auth/issuer.key"
    fi
}

install_systemd_files() {
    src_root="$1"
    unit_name="$(role_unit_name)"
    ensure_system_account

    src_systemd="${src_root}/packaging/systemd"
    if [ ! -d "$src_systemd" ]; then
        err "Archive does not contain packaging/systemd/; cannot configure --systemd"
    fi

    if [ ! -f "${ETC_DIR}/zerometrics.yaml" ]; then
        run_cmd install -m 0640 "${src_systemd}/zerometrics.yaml" "${ETC_DIR}/zerometrics.yaml"
        if [ "$DRY_RUN" = "0" ] && getent group zerometrics >/dev/null 2>&1; then
            chown root:zerometrics "${ETC_DIR}/zerometrics.yaml"
        fi
        log "Installed default configuration to ${ETC_DIR}/zerometrics.yaml"
    else
        log "Preserving existing ${ETC_DIR}/zerometrics.yaml"
    fi

    if [ ! -f "$DEFAULT_ENV_FILE" ]; then
        env_parent="$(dirname "$DEFAULT_ENV_FILE")"
        run_cmd mkdir -p "$env_parent"
        run_cmd install -m 0644 "${src_systemd}/zerometrics.env" "$DEFAULT_ENV_FILE"
        log "Installed environment defaults to ${DEFAULT_ENV_FILE}"
    else
        log "Preserving existing ${DEFAULT_ENV_FILE}"
    fi

    run_cmd mkdir -p "$SYSTEMD_DIR"
    unit_src="${src_systemd}/${unit_name}"
    unit_dst="${SYSTEMD_DIR}/${unit_name}"
    if [ "$DRY_RUN" = "1" ]; then
        log "[dry-run] Install systemd unit ${unit_dst} (ExecStart pointing to ${INSTALL_DIR})"
        log "[dry-run] systemctl daemon-reload"
    else
        unit_tmp="${TMP_DIR}/${unit_name}"
        sed "s|ExecStart=/usr/bin/|ExecStart=${INSTALL_DIR}/|g" "$unit_src" > "$unit_tmp"
        install -m 0644 "$unit_tmp" "$unit_dst"
        log "Installed systemd unit: ${unit_dst}"
        if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
            systemctl daemon-reload || true
        fi
    fi
}

do_uninstall() {
    log "Uninstalling ZeroMetrics from ${INSTALL_DIR}"
    removed_unit=0
    if [ "$(id -u)" -eq 0 ] && command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
        for svc in $SERVICES; do
            if systemctl is-active --quiet "${svc}.service" 2>/dev/null; then
                run_cmd systemctl stop "${svc}.service" >/dev/null 2>&1 || true
            fi
            if systemctl is-enabled --quiet "${svc}.service" 2>/dev/null; then
                run_cmd systemctl disable "${svc}.service" >/dev/null 2>&1 || true
            fi
        done
    fi
    for svc in $SERVICES; do
        unit_file="${SYSTEMD_DIR}/${svc}.service"
        if [ -f "$unit_file" ]; then
            run_cmd rm -f "$unit_file"
            log "Removed ${unit_file}"
            removed_unit=1
        fi
    done
    if [ "$removed_unit" = "1" ] && [ "$(id -u)" -eq 0 ] && command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
        run_cmd systemctl daemon-reload >/dev/null 2>&1 || true
    fi
    for bin in $BINARIES; do
        target="${INSTALL_DIR}/${bin}"
        if [ -f "$target" ]; then
            run_cmd rm -f "$target"
            log "Removed ${target}"
        fi
    done
    log "Uninstall complete. Configuration (${ETC_DIR}) and data (${DATA_DIR}) were preserved."
}

while [ "$#" -gt 0 ]; do
    case "$1" in
        --version)
            [ "$#" -ge 2 ] || err "--version requires a value"
            VERSION="$2"; shift 2 ;;
        --dir)
            [ "$#" -ge 2 ] || err "--dir requires a value"
            INSTALL_DIR="$2"; shift 2 ;;
        --systemd)
            SYSTEMD="1"; shift ;;
        --role)
            [ "$#" -ge 2 ] || err "--role requires a value"
            ROLE="$2"; shift 2 ;;
        --from-tar)
            [ "$#" -ge 2 ] || err "--from-tar requires a path"
            FROM_TAR="$2"; shift 2 ;;
        --dry-run)
            DRY_RUN="1"; shift ;;
        --uninstall)
            UNINSTALL="1"; shift ;;
        -h|--help)
            usage; exit 0 ;;
        *)
            err "Unknown option: $1 (use --help for usage)" ;;
    esac
done

role_unit_name >/dev/null

if [ "$UNINSTALL" = "1" ]; then
    do_uninstall
    exit 0
fi

detect_platform

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/zerometrics-install.XXXXXX")"
trap 'rm -rf "$TMP_DIR"' EXIT INT TERM

if [ -n "$FROM_TAR" ]; then
    [ -f "$FROM_TAR" ] || err "Tarball not found: ${FROM_TAR}"
    TARBALL="$FROM_TAR"
    if [ -f "${FROM_TAR}.sha256" ]; then
        verify_sha256_file "$TARBALL" "${FROM_TAR}.sha256"
    else
        log "No ${FROM_TAR}.sha256 sidecar found; proceeding with local archive ${TARBALL}"
    fi
else
    resolve_version
    ARCHIVE="zerometrics-${VER_NUM}-linux-${ARCH}.tar.gz"
    BASE_URL="https://github.com/${REPO}/releases/download/${TAG}"
    TARBALL="${TMP_DIR}/${ARCHIVE}"
    SUMFILE="${TMP_DIR}/${ARCHIVE}.sha256"
    if [ "$DRY_RUN" = "1" ]; then
        log "[dry-run] Would download ${BASE_URL}/${ARCHIVE}"
        log "[dry-run] Would verify SHA-256 against ${BASE_URL}/${ARCHIVE}.sha256"
        log "[dry-run] Would install binaries (${BINARIES}) to ${INSTALL_DIR}"
        if [ "$SYSTEMD" = "1" ]; then
            unit_name="$(role_unit_name)"
            log "[dry-run] Would configure systemd unit ${SYSTEMD_DIR}/${unit_name}, ${ETC_DIR}/zerometrics.yaml, ${DEFAULT_ENV_FILE}, user 'zerometrics', and ${DATA_DIR}"
        fi
        exit 0
    fi
    log "Downloading ${BASE_URL}/${ARCHIVE}"
    http_get "${BASE_URL}/${ARCHIVE}" "$TARBALL"
    http_get "${BASE_URL}/${ARCHIVE}.sha256" "$SUMFILE"
    verify_sha256_file "$TARBALL" "$SUMFILE"
fi

EXTRACT_DIR="${TMP_DIR}/extract"
mkdir -p "$EXTRACT_DIR"
tar -xzf "$TARBALL" -C "$EXTRACT_DIR"

SRC_ROOT=""
for d in "$EXTRACT_DIR"/*; do
    if [ -d "$d" ] && [ -f "${d}/zerometrics" ]; then
        SRC_ROOT="$d"
        break
    fi
done
if [ -z "$SRC_ROOT" ] && [ -f "${EXTRACT_DIR}/zerometrics" ]; then
    SRC_ROOT="$EXTRACT_DIR"
fi
[ -n "$SRC_ROOT" ] || err "Archive does not contain a zerometrics binary"

if [ -f "${SRC_ROOT}/SHA256SUMS" ] && command -v sha256sum >/dev/null 2>&1; then
    (cd "$SRC_ROOT" && sha256sum -c --quiet SHA256SUMS)
    log "Verified internal archive SHA256SUMS"
fi

run_cmd mkdir -p "$INSTALL_DIR"
installed_count=0
for bin in $BINARIES; do
    if [ -f "${SRC_ROOT}/${bin}" ]; then
        run_cmd install -m 0755 "${SRC_ROOT}/${bin}" "${INSTALL_DIR}/${bin}"
        log "Installed ${INSTALL_DIR}/${bin}"
        installed_count=$((installed_count + 1))
    fi
done
[ "$installed_count" -gt 0 ] || err "No binaries installed from ${TARBALL}"

if [ "$SYSTEMD" = "1" ]; then
    install_systemd_files "$SRC_ROOT"
fi

if [ "$DRY_RUN" = "1" ]; then
    log "Dry-run complete (no files were modified)."
else
    log "ZeroMetrics installed successfully (${installed_count} binaries in ${INSTALL_DIR})."
    if [ "$SYSTEMD" = "1" ]; then
        unit_name="$(role_unit_name)"
        log "Enable & start with: sudo systemctl enable --now ${unit_name}"
    fi
fi
