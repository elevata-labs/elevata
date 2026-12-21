#!/usr/bin/env bash
set -euo pipefail

VENV="/opt/airflow/elevata_venv"
PYTHON="${VENV}/bin/python"
SECURITY_CONSTRAINTS="/opt/airflow/elevata-security-constraints.txt"

# The complete base environment is built into the image; do not silently
# replace it with an incomplete venv at runtime.
if [ ! -x "${PYTHON}" ] || [ ! -f "${SECURITY_CONSTRAINTS}" ]; then
  echo "Missing elevata runtime or security constraints. Rebuild the Airflow example image." >&2
  exit 1
fi

# Check before downloads, then also apply the security floor when the backend
# requirements have not changed. Already-satisfied packages are not upgraded.
"${PYTHON}" -c 'import sys; sys.exit(0 if sys.version_info[:2] == (3, 14) and sys.version_info >= (3, 14, 10) else "Python 3.14.10 or later in the 3.14 series is required")'
"${PYTHON}" -m pip install --no-cache-dir --constraint "${SECURITY_CONSTRAINTS}" pip certifi

#
# NOTE:
# - Compose `env_file:` provides runtime env vars inside the container.
# - Keep defaults here (not in docker-compose `environment:`), otherwise Compose
#   will override values from env_file during variable substitution.
#

# Defaults (only if not set via env_file / user env)
DIALECT="${ELEVATA_SQL_DIALECT:-databricks}"
PROFILE="${ELEVATA_PROFILE:-dev}"
TARGET_SYSTEM="${ELEVATA_TARGET_SYSTEM:-dwh}"

# IMPORTANT:
# Export the resolved values so they are visible to:
# - `docker compose exec ...`
# - Airflow task subprocesses
# - anything that relies on environment variables
export ELEVATA_SQL_DIALECT="${DIALECT}"
export ELEVATA_PROFILE="${PROFILE}"
export ELEVATA_TARGET_SYSTEM="${TARGET_SYSTEM}"
export ELEVATA_VENV_DIR="${ELEVATA_VENV_DIR:-${VENV}}"
export ELEVATA_CMD="${ELEVATA_CMD:-${VENV}/bin/python /opt/elevata/core/manage.py}"

echo "[elevata] ELEVATA_SQL_DIALECT=${DIALECT}"
echo "[elevata] ELEVATA_PROFILE=${PROFILE}"
echo "[elevata] ELEVATA_TARGET_SYSTEM=${TARGET_SYSTEM}"
echo "[elevata] ELEVATA_VENV_DIR=${ELEVATA_VENV_DIR}"
echo "[elevata] ELEVATA_CMD=${ELEVATA_CMD}"

REQ="/opt/elevata/requirements/${DIALECT}.txt"

# Make STAMP filename safe even if DIALECT contains weird chars
STAMP_DIALECT="$(echo "${DIALECT}" | tr -cs 'A-Za-z0-9._-' '_')"
STAMP="/opt/airflow/.elevata_backend_${STAMP_DIALECT}.installed"

if [ -n "${DIALECT}" ] && [ -f "${REQ}" ]; then
  if [ ! -f "${STAMP}" ] || [ "${REQ}" -nt "${STAMP}" ] || [ "${SECURITY_CONSTRAINTS}" -nt "${STAMP}" ]; then
    echo "Installing backend requirements for ${DIALECT} into ${VENV}"
    "${PYTHON}" -m pip install --no-cache-dir --constraint "${SECURITY_CONSTRAINTS}" -r "${REQ}"
    "${PYTHON}" -m pip check
    date > "${STAMP}"
  else
    echo "Backend requirements for ${DIALECT} already installed (stamp: ${STAMP})"
  fi
else
  echo "No backend requirements for ${DIALECT:-<none>}"
fi
 
"${PYTHON}" -m pip check
exec /entrypoint "$@"
