#!/usr/bin/env bash
set -euo pipefail

workflow=".github/workflows/release.yml"
if ! grep -Eq '^[[:space:]]+compile-generator:[[:space:]]+true[[:space:]]*$' "$workflow"; then
  echo "SLSA provenance must compile its generator when the workflow is pinned by commit SHA" >&2
  exit 1
fi

repair=".github/workflows/repair-provenance.yml"
if [ ! -f "$repair" ]; then
  echo "Missing provenance-only repair workflow for an existing image digest" >&2
  exit 1
fi
if ! grep -Eq '^[[:space:]]+compile-generator:[[:space:]]+true[[:space:]]*$' "$repair"; then
  echo "Provenance repair must also compile the SHA-pinned generator" >&2
  exit 1
fi
