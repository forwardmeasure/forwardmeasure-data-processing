#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_NAME="${1:-base}"

echo "Validating helmfile environment: ${ENV_NAME}"
helmfile -f "${SCRIPT_DIR}/helmfile.yaml.gotmpl" -e "${ENV_NAME}" template --include-crds | yq -e '.' >/dev/null
echo "OK: ${ENV_NAME} rendered valid Kubernetes YAML."
