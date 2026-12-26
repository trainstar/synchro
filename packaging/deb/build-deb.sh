#!/usr/bin/env bash
# Build a Debian (.deb) package for postgresql-<PG_MAJOR>-synchro-pg on amd64 or arm64.
set -euo pipefail

PG_MAJOR="${PG_MAJOR:-18}"
ARCH="${DEB_ARCH:-$(dpkg --print-architecture)}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
EXT_DIR="${ROOT_DIR}/extensions/synchro-pg"
PG_CONFIG="${PG_CONFIG:-/usr/lib/postgresql/${PG_MAJOR}/bin/pg_config}"
OUT_DIR="${OUT_DIR:-${ROOT_DIR}/dist/deb}"

if [ ! -x "${PG_CONFIG}" ]; then
    echo "pg_config not found at ${PG_CONFIG}" >&2
    exit 1
fi

VERSION="$(awk -F'"' '/^version = / { print $2; exit }' "${ROOT_DIR}/extensions/Cargo.toml")"
if [ -z "${VERSION}" ]; then
    echo "could not determine extension version from extensions/Cargo.toml" >&2
    exit 1
fi

# Debian package versions use '~' for pre-release suffixes so 0.4.0~rc.5 < 0.4.0.
DEB_VERSION="${VERSION//-/\~}"
PKG_NAME="postgresql-${PG_MAJOR}-synchro-pg"
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "${WORK_DIR}"' EXIT

STAGE_DIR="${WORK_DIR}/stage"
PKG_ROOT="${WORK_DIR}/${PKG_NAME}_${DEB_VERSION}_${ARCH}"

(
    cd "${EXT_DIR}"
    cargo pgrx package \
        --pg-config "${PG_CONFIG}" \
        --no-default-features \
        --features "pg${PG_MAJOR}" \
        --out-dir "${STAGE_DIR}"
)

mkdir -p "${PKG_ROOT}/DEBIAN"
cp -a "${STAGE_DIR}/." "${PKG_ROOT}/"

cat > "${PKG_ROOT}/DEBIAN/control" <<EOF
Package: ${PKG_NAME}
Version: ${DEB_VERSION}
Section: database
Priority: optional
Architecture: ${ARCH}
Depends: postgresql-${PG_MAJOR}, libc6
Maintainer: Trainstar <dev@trainstar.com>
Homepage: https://github.com/trainstar/synchro
Description: Synchro offline-first sync extension for PostgreSQL ${PG_MAJOR}
 PostgreSQL extension providing WAL-backed scope materialization,
 compare-and-swap push conflict resolution, and live wakeup notifications.
EOF

mkdir -p "${OUT_DIR}"
DEB_PATH="${OUT_DIR}/${PKG_NAME}_${DEB_VERSION}_${ARCH}.deb"
dpkg-deb --root-owner-group --build "${PKG_ROOT}" "${DEB_PATH}"
echo "Built ${DEB_PATH}"
