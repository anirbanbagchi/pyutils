#!/bin/bash
# ─────────────────────────────────────────────────────────────────────────────
# Databricks Cluster Init Script
# File: scripts/databricks-init.sh
#
# Purpose:
#   1. Install Microsoft ODBC Driver 18 for SQL Server (required for MSSQLConnector)
#   2. Configure pip to authenticate to the Azure Artifacts private feed
#   3. Install pyutils-de and the required database driver extras
#
# Setup:
#   Upload this script to DBFS:
#     dbfs cp scripts/databricks-init.sh dbfs:/cluster-init/pyutils-init.sh
#
#   Reference in Databricks cluster configuration:
#     Advanced Options > Init Scripts > DBFS: /cluster-init/pyutils-init.sh
#
# Secrets required (store via Databricks CLI or UI):
#   Secret scope: pyutils-scope
#   Secret key:   azure-artifacts-pat   (Azure DevOps Personal Access Token with
#                                         Packaging > Read scope)
#
# Customize:
#   - FEED_ORG: your Azure DevOps organization name
#   - FEED_NAME: your Azure Artifacts feed name
#   - PACKAGE_VERSION: pin to a specific version or use "latest"
#   - EXTRAS: which database drivers to install ([mssql], [postgres], [mysql], [all])
# ─────────────────────────────────────────────────────────────────────────────

set -euo pipefail

FEED_ORG="yourorg"
FEED_NAME="pyutils-feed"
PACKAGE_VERSION="0.1.0"       # Pin to a specific version for reproducibility
EXTRAS="mssql,postgres,mysql"  # Install all three RDBMS drivers + DynamoDB (always included)

log() {
    echo "[pyutils-init] $(date '+%Y-%m-%d %H:%M:%S') $*"
}

# ── 1. Install Microsoft ODBC Driver 18 for SQL Server ─────────────────────
log "Installing MSSQL ODBC Driver 18..."
if ! odbcinst -q -d -n "ODBC Driver 18 for SQL Server" &>/dev/null; then
    curl -sSL https://packages.microsoft.com/keys/microsoft.asc | apt-key add -
    curl -sSL \
        "https://packages.microsoft.com/config/ubuntu/$(lsb_release -rs)/prod.list" \
        -o /etc/apt/sources.list.d/mssql-release.list
    apt-get update -q
    ACCEPT_EULA=Y apt-get install -y msodbcsql18 unixodbc-dev
    log "ODBC Driver 18 installed."
else
    log "ODBC Driver 18 already present, skipping."
fi

# ── 2. Resolve the Azure Artifacts PAT from Databricks Secrets ─────────────
log "Resolving Azure Artifacts PAT from Databricks secrets..."
# Try to get the PAT from Databricks secrets (available during init scripts via CLI)
FEED_PAT=""
if command -v databricks &>/dev/null; then
    FEED_PAT=$(databricks secrets get-bytes \
        --scope pyutils-scope \
        --key azure-artifacts-pat 2>/dev/null | tr -d '[:space:]' || true)
fi

if [ -z "$FEED_PAT" ] && [ -n "${AZURE_ARTIFACTS_PAT:-}" ]; then
    FEED_PAT="$AZURE_ARTIFACTS_PAT"
    log "Using PAT from AZURE_ARTIFACTS_PAT environment variable."
fi

if [ -z "$FEED_PAT" ]; then
    log "WARNING: No Azure Artifacts PAT found. Attempting unauthenticated install."
    FEED_URL="https://pkgs.dev.azure.com/${FEED_ORG}/_packaging/${FEED_NAME}/pypi/simple/"
else
    FEED_URL="https://${FEED_ORG}:${FEED_PAT}@pkgs.dev.azure.com/${FEED_ORG}/_packaging/${FEED_NAME}/pypi/simple/"
    log "Azure Artifacts feed authenticated."
fi

# ── 3. Install pyutils-de ───────────────────────────────────────────────────
log "Installing pyutils-de[${EXTRAS}]==${PACKAGE_VERSION}..."
/databricks/python/bin/pip install \
    --quiet \
    --index-url "${FEED_URL}" \
    --extra-index-url "https://pypi.org/simple/" \
    "pyutils-de[${EXTRAS}]==${PACKAGE_VERSION}"

log "pyutils-de installed successfully."

# ── 4. Verify installation ──────────────────────────────────────────────────
INSTALLED_VERSION=$(/databricks/python/bin/python -c \
    "import pyutils; print(pyutils.__version__)" 2>/dev/null || echo "FAILED")

if [ "$INSTALLED_VERSION" = "$PACKAGE_VERSION" ]; then
    log "Verification passed: pyutils-de==$INSTALLED_VERSION"
else
    log "ERROR: Version mismatch or import failed. Got: $INSTALLED_VERSION"
    exit 1
fi
