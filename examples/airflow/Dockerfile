# elevata – Airflow example image
# Copyright (c) 2026 elevata Ilona Tag
# Licensed under the AGPL-3.0 License.
#
# This Dockerfile is part of the optional Airflow example and is not required
# to run elevata itself.


FROM apache/airflow:3.4.1-python3.14

ARG INSTALL_MSSQL_ODBC=1

USER root

# Refresh system CAs even when the optional Microsoft driver is disabled.
RUN set -eux; \
  apt-get update; \
  apt-get install -y --no-install-recommends ca-certificates; \
  update-ca-certificates --fresh; \
  apt-get clean; \
  rm -rf /var/lib/apt/lists/*

# Optional: Install SQL Server ODBC driver (msodbcsql18).
# Disabled by setting --build-arg INSTALL_MSSQL_ODBC=0
RUN if [ "$INSTALL_MSSQL_ODBC" = "1" ]; then set -eux; \
  apt-get update; \
  apt-get install -y --no-install-recommends \
    curl \
    gnupg \
    apt-transport-https \
    unixodbc \
    unixodbc-dev \
    libgssapi-krb5-2 \
  ; \
  rm -f /etc/apt/sources.list.d/*microsoft* || true; \
  rm -f /etc/apt/sources.list.d/*Microsoft* || true; \
  (grep -RIl "packages\.microsoft\.com" /etc/apt/sources.list.d || true) | xargs -r rm -f || true; \
  if [ -f /etc/apt/sources.list ]; then sed -i '/packages\.microsoft\.com/d' /etc/apt/sources.list; fi; \
  rm -f /usr/share/keyrings/microsoft-prod.gpg || true; \
  rm -f /etc/apt/keyrings/microsoft.gpg || true; \
  rm -f /etc/apt/trusted.gpg.d/microsoft*.gpg || true; \
  . /etc/os-release; \
  case "${ID}:${VERSION_ID}" in \
    debian:13|dhi:13) ;; \
    *) echo "Unsupported Microsoft ODBC base distribution: ${ID} ${VERSION_ID}" >&2; exit 1 ;; \
  esac; \
  curl -fsSL "https://packages.microsoft.com/config/debian/${VERSION_ID}/packages-microsoft-prod.deb" -o /tmp/packages-microsoft-prod.deb; \
  dpkg -i /tmp/packages-microsoft-prod.deb; \
  rm -f /tmp/packages-microsoft-prod.deb; \
  apt-get update; \
  ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18; \
  apt-get clean; \
  rm -rf /var/lib/apt/lists/*; \
fi

USER airflow

COPY examples/airflow/entrypoint.sh /entrypoint.sh
USER root
RUN set -eux; \
  sed -i 's/\r$//' /entrypoint.sh; \
  chmod 0755 /entrypoint.sh

# Keep both independent Python environments above the eMudhra security floor.
COPY examples/airflow/security-constraints.txt /opt/airflow/elevata-security-constraints.txt

USER airflow

# Verify the interpreter before any Python package download. The patched ssl
# module provides defence in depth even if a bundled CA store is older.
RUN python -c 'import sys; sys.exit(0 if sys.version_info[:2] == (3, 14) and sys.version_info >= (3, 14, 10) else "Python 3.14.10 or later in the 3.14 series is required")' && \
  python -m pip install --no-cache-dir \
    --constraint /opt/airflow/elevata-security-constraints.txt \
    "apache-airflow==3.4.1" pip certifi && \
  python -m pip check

ENTRYPOINT ["/entrypoint.sh"]

ARG ELEVATA_REQ_BASE=requirements/base.txt
 
COPY requirements/ /tmp/requirements/
 
RUN python -m venv /opt/airflow/elevata_venv && \
  /opt/airflow/elevata_venv/bin/python -m pip install --no-cache-dir \
    --constraint /opt/airflow/elevata-security-constraints.txt pip certifi && \
  /opt/airflow/elevata_venv/bin/python -m pip install --no-cache-dir \
    --constraint /opt/airflow/elevata-security-constraints.txt \
    -r "/tmp/requirements/$(basename "${ELEVATA_REQ_BASE}")" && \
  /opt/airflow/elevata_venv/bin/python -m pip check
