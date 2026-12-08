#!/usr/bin/env bash
set -euo pipefail

workflow=".github/workflows/release.yml"
if ! grep -Eq '^[[:space:]]+compile-generator:[[:space:]]+true[[:space:]]*$' "$workflow"; then
  echo "SLSA provenance must compile its generator when the workflow is pinned by commit SHA" >&2
  exit 1
fi
