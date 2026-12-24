#!/usr/bin/env bash
# This test intentionally matches literal shell and GitHub expressions.
# shellcheck disable=SC2016
set -euo pipefail

workflow=".github/workflows/release.yml"
ci=".github/workflows/ci.yaml"
recovery="hack/release-recovery.sh"

fail() {
  echo "$*" >&2
  exit 1
}

require_literal() {
  local file=$1 text=$2
  grep -Fq -- "$text" "$file" || fail "Missing required text in $file: $text"
}

if ! grep -Eq '^[[:space:]]+compile-generator:[[:space:]]+true[[:space:]]*$' "$workflow"; then
  fail "SLSA provenance must compile its generator when the workflow is pinned by commit SHA"
fi

repair=".github/workflows/repair-provenance.yml"
if [ ! -f "$repair" ]; then
  fail "Missing provenance-only repair workflow for an existing image digest"
fi
if ! grep -Eq '^[[:space:]]+compile-generator:[[:space:]]+true[[:space:]]*$' "$repair"; then
  fail "Provenance repair must also compile the SHA-pinned generator"
fi

# Fixed-target recovery contract. This workflow intentionally has no PR trigger.
if grep -Eq '^[[:space:]]+pull_request:' "$workflow"; then
  fail "release.yml must never run publication from pull_request"
fi
require_literal "$workflow" 'workflow_dispatch:'
require_literal "$workflow" 'confirmation:'
require_literal "$workflow" 'PUBLISH v0.7.2 AT f5ba2e49bec00cb4cc08f554ca63424208ce578b'
require_literal "$workflow" 'RECOVERY_COMMIT: f5ba2e49bec00cb4cc08f554ca63424208ce578b'
require_literal "$workflow" 'RECOVERY_TREE: 9286d25b5b98ff5b506853d08ec774a32c25d3fc'
require_literal "$workflow" 'RECOVERY_VERSION: 0.7.2'
require_literal "$workflow" 'RECOVERY_TAG: v0.7.2'
require_literal "$workflow" 'group: release-main'
require_literal "$workflow" 'cancel-in-progress: false'
require_literal "$workflow" 'actions: read'
require_literal "$workflow" 'skip-github-pull-request: true'
require_literal "$workflow" "if: github.event_name == 'push'"
require_literal "$workflow" "if: github.event_name == 'workflow_dispatch'"
require_literal "$workflow" 'release-recovery.sh" preflight'
require_literal "$workflow" 'release-recovery.sh" finalize-release'
require_literal "$workflow" 'finalize-release:'
require_literal "$workflow" 'verify-publication:'
require_literal "$workflow" 'release-recovery.sh" verify'
require_literal "$workflow" 'org.opencontainers.image.revision='
require_literal "$workflow" 'git archive "$SHA"'
require_literal "$workflow" 'context: ${{ steps.release-context.outputs.path }}'
require_literal "$workflow" "steps.image-state.outputs.exists == 'false'"
require_literal "$workflow" "steps.signature.outputs.exists == 'false'"
require_literal "$workflow" "steps.sbom.outputs.exists == 'false'"
require_literal "$workflow" 'needs.image.outputs.provenance_exists'
require_literal "$workflow" "needs.image.outputs.provenance_exists != 'true'"
require_literal "$workflow" 'cosign-release: v3.1.5'
require_literal "$workflow" 'cosign-release: v2.2.3'
current_cosign_install_count=$(grep -Fc 'cosign-release: v3.1.5' "$workflow")
[ "$current_cosign_install_count" -eq 2 ] || fail "image and final verification must retain cosign v3.1.5"
legacy_cosign_install_count=$(grep -Fc 'cosign-release: v2.2.3' "$workflow")
[ "$legacy_cosign_install_count" -eq 2 ] || fail "image and final verification need separate legacy cosign installs"
legacy_cosign_path_count=$(grep -Fc 'SLSA_COSIGN: ${{ runner.temp }}/cosign-v2.2.3/cosign' "$workflow")
[ "$legacy_cosign_path_count" -eq 2 ] || fail "SLSA discovery and final verification need the legacy cosign path"
current_cosign_path_count=$(grep -Fc 'export PATH="${{ runner.temp }}/cosign-v3.1.5:$PATH"' "$workflow")
[ "$current_cosign_path_count" -eq 2 ] || fail "mixed verification must keep cosign v3.1.5 first on PATH"
finalize_marker_count=$(grep -Fc 'RECOVERY_FINALIZED: ${{ needs.finalize-release.result }}' "$workflow")
[ "$finalize_marker_count" -eq 2 ] || fail "image and manifests need same-run finalize provenance"

# Recovery tools come from the reviewed workflow commit in a separate checkout;
# the f5ba2e source tree intentionally predates the helper.
require_literal "$workflow" 'path: .recovery-tools'
tool_checkout_count=$(grep -Fc 'ref: ${{ github.sha }}' "$workflow")
[ "$tool_checkout_count" -ge 5 ] || fail "each downstream recovery job needs an immutable recovery-tools checkout"
require_literal "$workflow" '.recovery-tools/hack/release-recovery.sh'

# verify/finalize/image/manifests/final verification all check out the release
# output SHA, never the later dispatch merge commit by default.
checkout_count=$(grep -Fc 'ref: ${{ needs.release.outputs.sha }}' "$workflow")
[ "$checkout_count" -ge 5 ] || fail "expected at least five immutable release-SHA checkouts, got $checkout_count"
full_fetch_count=$(grep -Fc 'fetch-depth: 0' "$workflow")
[ "$full_fetch_count" -ge 6 ] || fail "expected full history for preflight and all release-SHA checkouts"

# No recovery path may use manual Git tags, forceful registry operations, or
# Release asset replacement. Release creation itself remains the reviewed API.
if grep -Eq 'git[[:space:]]+(tag|push)[[:space:]]' "$workflow"; then
  fail "manual Git tag/push is forbidden in release.yml"
fi
if grep -Fq -- '--clobber' "$workflow"; then
  fail "Release asset clobber is forbidden"
fi
if grep -Fq -- '--force' "$workflow"; then
  fail "forceful publication is forbidden"
fi
if grep -Eq 'kubectl[[:space:]]+(apply|create|replace|patch)' "$workflow"; then
  fail "release recovery must not mutate a cluster"
fi

require_literal "$recovery" 'EXPECTED_PRIOR_RECOVERY_RUN_ID=51666414468'
require_literal "$recovery" 'SLSA_GENERATOR_REF=f7dd8c54c2067bafc12ca7a55595d5ee9b75204a'
require_literal "$recovery" '.predicate.builder.id == $builder'
require_literal "$recovery" 'validate_recovery_run_json() {'
require_literal "$recovery" '.event == "workflow_dispatch"'
require_literal "$recovery" '.path == ".github/workflows/release.yml"'
require_literal "$recovery" '.head_branch == "main"'
require_literal "$recovery" 'verify_prior_recovery_run || return 1'
require_literal "$recovery" 'install_asset_error_indicates_absence'
require_literal "$recovery" 'chart_error_indicates_absence'

require_literal "$ci" 'hack/release-recovery_test.sh'
require_literal "$ci" 'go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.9'

runbook="docs/release.md"
require_literal "$runbook" 'Recovering v0.7.2 after a missed push event'
require_literal "$runbook" 'gh pr checks "$RECOVERY_PR" --repo "$REPO" --watch'
require_literal "$runbook" 'gh workflow run release.yml'
require_literal "$runbook" 'hack/release-recovery.sh verify'
require_literal "$runbook" 'Origin.Ref'
require_literal "$runbook" 'SLSA_COSIGN'
require_literal "$runbook" 'cosign@v2.2.3'
require_literal "$runbook" 'refs/heads/main'
require_literal "$runbook" 'go mod download -json'
require_literal "$runbook" 'Preserve #106 for the next release'
require_literal "$runbook" 'Deterministic correction after partial publication'
require_literal "$runbook" '51647384729'
require_literal "$runbook" '51666414468'
require_literal "$runbook" 'no assets to download'
require_literal "$runbook" 'gh pr view 106'
require_literal "$runbook" 'The user—not the agent—must merge'
if grep -Eq 'gh[[:space:]]+pr[[:space:]]+close[[:space:]]+106' "$runbook"; then
  fail "recovery runbook must preserve #106 for the normal later release"
fi
if grep -Eq '^[[:space:]]*gh pr checks.*--required' "$runbook"; then
  fail "runbook must watch all checks, not a possibly empty required-check set"
fi
if grep -Fq 'Origin.Hash == $sha and .Origin.Ref ==' "$runbook"; then
  fail "Go verification must not require Origin.Ref to equal the release tag"
fi

echo "Release workflow safety checks passed."
