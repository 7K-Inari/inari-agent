#!/usr/bin/env bash
# Guarded, fixed-target recovery for the v0.7.2 release. The verify subcommand
# is read-only; every other subcommand is intended for the reviewed workflow.
set -euo pipefail

readonly EXPECTED_REPOSITORY=7K-Inari/inari-agent
readonly EXPECTED_RELEASE_COMMIT=f5ba2e49bec00cb4cc08f554ca63424208ce578b
readonly EXPECTED_RELEASE_TREE=9286d25b5b98ff5b506853d08ec774a32c25d3fc
readonly EXPECTED_SOURCE_MERGE=707a32d8010f9143e19c3d6c8b6a72d63dfe5cc9
readonly EXPECTED_RELEASE_PR_HEAD=da731ee0d729ee97bc3b50802507704a0abded59
readonly EXPECTED_RELEASE_PR_BRANCH=release-please--branches--main
readonly EXPECTED_VERSION=0.7.2
readonly EXPECTED_TAG=v0.7.2
readonly EXPECTED_CONFIRMATION="PUBLISH v0.7.2 AT $EXPECTED_RELEASE_COMMIT"
readonly EXPECTED_IMAGE=ghcr.io/7k-inari/inari-agent
readonly EXPECTED_CHART=oci://ghcr.io/7k-inari/charts/inari-agent
readonly EXPECTED_CHART_REPOSITORY=oci://ghcr.io/7k-inari/charts
readonly EXPECTED_MODULE=github.com/7K-Inari/inari-agent
readonly RELEASE_WORKFLOW_IDENTITY="https://github.com/$EXPECTED_REPOSITORY/.github/workflows/release.yml@refs/heads/main"
readonly SLSA_GENERATOR_PATH=.github/workflows/generator_container_slsa3.yml
readonly SLSA_GENERATOR_REF=f7dd8c54c2067bafc12ca7a55595d5ee9b75204a
readonly SLSA_GENERATOR_IDENTITY="https://github.com/slsa-framework/slsa-github-generator/$SLSA_GENERATOR_PATH@$SLSA_GENERATOR_REF"
readonly SLSA_GENERATOR_IDENTITY_RE="^https://github[.]com/slsa-framework/slsa-github-generator/[.]github/workflows/generator_container_slsa3[.]yml@$SLSA_GENERATOR_REF$"
# Run 51666414468 generated SLSA at this reviewed recovery workflow commit.
# Its run metadata must be fetched and validated before this source is accepted;
# the constant alone is never sufficient provenance evidence.
readonly EXPECTED_PRIOR_RECOVERY_RUN_ID=51666414468
readonly EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT=fd0c92b3523e99afb388e9a773924cc7c266a486

fail() {
  echo "release-recovery: $*" >&2
  return 1
}

require_commands() {
  local command_name
  for command_name in "$@"; do
    command -v "$command_name" >/dev/null 2>&1 || {
      fail "missing required command: $command_name"
      return 1
    }
  done
}

assert_dispatch_authorized() {
  [ "${GITHUB_EVENT_NAME:-}" = workflow_dispatch ] || {
    fail "recovery requires workflow_dispatch"
    return 1
  }
  [ "${GITHUB_REF:-}" = refs/heads/main ] || {
    fail "recovery must be dispatched on refs/heads/main"
    return 1
  }
  [ "${GITHUB_REPOSITORY:-}" = "$EXPECTED_REPOSITORY" ] || {
    fail "unexpected repository: ${GITHUB_REPOSITORY:-}"
    return 1
  }
  [ "${CONFIRMATION:-}" = "$EXPECTED_CONFIRMATION" ] || {
    fail "confirmation does not match the fixed v0.7.2 release commit"
    return 1
  }
  [ -n "${GITHUB_TRIGGERING_ACTOR:-}" ] || {
    fail "missing triggering actor"
    return 1
  }

  local role
  role=$(gh api "repos/$EXPECTED_REPOSITORY/collaborators/$GITHUB_TRIGGERING_ACTOR/permission" --jq .permission) || {
    fail "cannot determine triggering actor permission"
    return 1
  }
  case "$role" in
    admin|maintain) ;;
    *)
      fail "triggering actor $GITHUB_TRIGGERING_ACTOR has $role permission; admin or maintain required"
      return 1
      ;;
  esac
}

validate_checks_json() {
  local json=$1 owner=$2
  jq -e --arg owner "$owner" '
    . as $pr |
    (["lint", "test", "build", "helm-chart", "footprint-guard", "kind-e2e"] |
      all(. as $name |
        any($pr.statusCheckRollup[]?;
          .name == $name and .status == "COMPLETED" and .conclusion == "SUCCESS")))
  ' <<<"$json" >/dev/null || {
    fail "$owner does not have all six successful required checks"
    return 1
  }
}

validate_source_pr_json() {
  local json=$1
  jq -e --arg merge "$EXPECTED_SOURCE_MERGE" '
    .number == 110 and .state == "MERGED" and .baseRefName == "main" and
    .mergeCommit.oid == $merge and (.mergedAt != null)
  ' <<<"$json" >/dev/null || {
    fail "source PR #110 evidence does not match the reviewed merge"
    return 1
  }
  validate_checks_json "$json" "source PR #110"
}

validate_original_release_checks_json() {
  local json=$1
  jq -e --arg head "$EXPECTED_RELEASE_PR_HEAD" '
    [.check_runs[]? | select(.head_sha == $head)] as $checks |
    ["lint", "test", "build", "helm-chart", "footprint-guard", "kind-e2e"] |
    all(. as $name |
      [$checks[] | select(.name == $name)] as $matching |
      ($matching | length == 1) and
      any($matching[]; .status == "completed" and .conclusion == "success"))
  ' <<<"$json" >/dev/null || {
    fail "original release PR head da731ee lacks exactly one successful historical run of each required check"
    return 1
  }
}

validate_release_pr_json() {
  local json=$1 resume=$2
  jq -e --arg branch "$EXPECTED_RELEASE_PR_BRANCH" --arg resume "$resume" '
    .number == 106 and .baseRefName == "main" and .headRefName == $branch and
    .mergeCommit == null and .mergedAt == null and
    (if $resume == "true" then
       (.state == "OPEN" or .state == "CLOSED")
     else
       .state == "OPEN" and
       any(.labels[]?; .name == "autorelease: pending")
     end)
  ' <<<"$json" >/dev/null || {
    fail "current release PR #106 is not the expected unmerged release-please branch state"
    return 1
  }
}

extract_release_notes() {
  local changelog=$1
  awk -v version="$EXPECTED_VERSION" '
    BEGIN { heading = "## [" version "]"; found = 0; count = 0 }
    !found && index($0, heading) == 1 {
      found = 1
      lines[count++] = $0
      next
    }
    found && /^## \[/ { found = 2 }
    found == 1 { lines[count++] = $0 }
    END {
      while (count > 0 && lines[count - 1] == "") count--
      for (i = 0; i < count; i++) print lines[i]
    }
  ' "$changelog"
}

assert_immutable_checkout() {
  local head tree
  head=$(git rev-parse HEAD)
  tree=$(git rev-parse 'HEAD^{tree}')
  [ "$head" = "$EXPECTED_RELEASE_COMMIT" ] || {
    fail "checkout HEAD is $head, expected $EXPECTED_RELEASE_COMMIT"
    return 1
  }
  [ "$tree" = "$EXPECTED_RELEASE_TREE" ] || {
    fail "checkout tree is $tree, expected $EXPECTED_RELEASE_TREE"
    return 1
  }
}

assert_release_commit() {
  local commit tree parents subject files
  commit=$(git rev-parse --verify "$EXPECTED_RELEASE_COMMIT^{commit}")
  [ "$commit" = "$EXPECTED_RELEASE_COMMIT" ] || {
    fail "release commit resolved unexpectedly: $commit"
    return 1
  }
  tree=$(git rev-parse "$EXPECTED_RELEASE_COMMIT^{tree}")
  [ "$tree" = "$EXPECTED_RELEASE_TREE" ] || {
    fail "release tree mismatch: $tree"
    return 1
  }
  parents=$(git show -s --format=%P "$EXPECTED_RELEASE_COMMIT")
  [ "$parents" = "$EXPECTED_SOURCE_MERGE" ] || {
    fail "release commit parent mismatch: $parents"
    return 1
  }
  subject=$(git show -s --format=%s "$EXPECTED_RELEASE_COMMIT")
  [ "$subject" = 'chore(main): release 0.7.2 (#106)' ] || {
    fail "release commit subject mismatch: $subject"
    return 1
  }
  if git diff --quiet "$EXPECTED_SOURCE_MERGE" "$EXPECTED_RELEASE_COMMIT"; then
    fail "refusing to use an empty release commit"
    return 1
  fi
  files=$(git diff --name-only "$EXPECTED_SOURCE_MERGE" "$EXPECTED_RELEASE_COMMIT")
  [ "$files" = $'.release-please-manifest.json\nCHANGELOG.md' ] || {
    fail "release commit changed unexpected files: $files"
    return 1
  }
  git show "$EXPECTED_RELEASE_COMMIT:.release-please-manifest.json" |
    jq -e --arg version "$EXPECTED_VERSION" '.["."] == $version' >/dev/null || {
      fail "release manifest does not contain $EXPECTED_VERSION"
      return 1
    }

  local notes changelog
  changelog=$(mktemp)
  notes=$(mktemp)
  git show "$EXPECTED_RELEASE_COMMIT:CHANGELOG.md" >"$changelog"
  extract_release_notes "$changelog" >"$notes"
  if ! grep -Fq '#103' "$notes" || ! grep -Fq '#110' "$notes"; then
    fail "release notes do not contain both #103 and #110"
    return 1
  fi
  [ "$(git show "$EXPECTED_RELEASE_COMMIT:CHANGELOG.md" | grep -c '^## \[0\.7\.2\]')" = 1 ] || {
    fail "CHANGELOG must contain exactly one 0.7.2 section"
    return 1
  }

  local pr_tree pr_parents
  pr_tree=$(git rev-parse "$EXPECTED_RELEASE_PR_HEAD^{tree}")
  pr_parents=$(git show -s --format=%P "$EXPECTED_RELEASE_PR_HEAD")
  if [ "$pr_tree" != "$EXPECTED_RELEASE_TREE" ] || [ "$pr_parents" != "$EXPECTED_SOURCE_MERGE" ]; then
    fail "release PR head no longer has the reviewed tree/parent"
    return 1
  fi

  git merge-base --is-ancestor "$EXPECTED_RELEASE_COMMIT" origin/main || {
    fail "main does not contain the fixed release commit"
    return 1
  }
}

api_error_indicates_absence() {
  local error=$1
  awk '
    /^[[:space:]]*$/ { next }
    {
      if ($0 ~ /^[[:space:]]*gh: (Not Found|Package not found[.]) \(HTTP 404\)[[:space:]]*$/) found = 1
      else invalid = 1
    }
    END {
      if (found && !invalid) exit 0
      exit 1
    }
  ' "$error"
}

api_optional() {
  local endpoint=$1 output=$2 error
  error=$(mktemp)
  if gh api "$endpoint" >"$output" 2>"$error"; then
    rm -f "$error"
    return 0
  fi
  if api_error_indicates_absence "$error"; then
    : >"$output"
    rm -f "$error"
    return 2
  fi
  cat "$error" >&2
  rm -f "$error"
  return 1
}

refresh_release_state() {
  local tag_file release_file status
  tag_file=$(mktemp)
  release_file=$(mktemp)
  TAG_EXISTS=false
  RELEASE_EXISTS=false
  TAG_JSON=
  RELEASE_JSON=

  if api_optional "repos/$EXPECTED_REPOSITORY/git/ref/tags/$EXPECTED_TAG" "$tag_file"; then
    TAG_EXISTS=true
    TAG_JSON=$(cat "$tag_file")
  else
    status=$?
    [ "$status" -eq 2 ] || return "$status"
  fi
  if api_optional "repos/$EXPECTED_REPOSITORY/releases/tags/$EXPECTED_TAG" "$release_file"; then
    RELEASE_EXISTS=true
    RELEASE_JSON=$(cat "$release_file")
  else
    status=$?
    [ "$status" -eq 2 ] || return "$status"
  fi
  rm -f "$tag_file" "$release_file"
}

validate_tag_json() {
  local tag_json=$1
  jq -e --arg tag "$EXPECTED_TAG" --arg sha "$EXPECTED_RELEASE_COMMIT" '
    .ref == ("refs/tags/" + $tag) and .object.type == "commit" and .object.sha == $sha
  ' <<<"$tag_json" >/dev/null || {
    fail "v0.7.2 tag is absent, annotated, or points to the wrong commit"
    return 1
  }
}

validate_remote_release_json() {
  local tag_json=$1 release_json=$2 notes_file=$3 actual_body expected_body
  validate_tag_json "$tag_json" || return 1
  jq -e --arg tag "$EXPECTED_TAG" --arg sha "$EXPECTED_RELEASE_COMMIT" '
    .tag_name == $tag and .name == $tag and .target_commitish == $sha and
    .draft == false and .prerelease == false and
    .author.login == "github-actions[bot]"
  ' <<<"$release_json" >/dev/null || {
    fail "v0.7.2 Release metadata conflicts with the reviewed release"
    return 1
  }
  actual_body=$(jq -r .body <<<"$release_json")
  expected_body=$(cat "$notes_file")
  [ "$actual_body" = "$expected_body" ] || {
    fail "v0.7.2 Release notes differ from the f5ba2e CHANGELOG section"
    return 1
  }
}

assert_current_release_valid() {
  local notes_file=$1
  if [ "$TAG_EXISTS" != true ] || [ "$RELEASE_EXISTS" != true ]; then
    fail "release read-back did not find both the tag and Release"
    return 1
  fi
  validate_remote_release_json "$TAG_JSON" "$RELEASE_JSON" "$notes_file"
}

prior_recovery_attempt() {
  if [ "${GITHUB_RUN_ATTEMPT:-1}" -gt 1 ] 2>/dev/null; then
    return 0
  fi
  local current=${GITHUB_RUN_ID:-0}
  gh api "repos/$EXPECTED_REPOSITORY/actions/runs?event=workflow_dispatch&per_page=100" |
    jq -e --argjson current "$current" '
      any(.workflow_runs[]?;
        .path == ".github/workflows/release.yml" and .id != $current)
    ' >/dev/null
}

package_tag_present() {
  local package_name=$1 tag=$2 output status
  output=$(mktemp)
  if api_optional "orgs/7K-Inari/packages/container/$package_name/versions?per_page=100" "$output"; then
    if jq -e --arg tag "$tag" '
      any(.[]?; .metadata.container.tags[]? == $tag)
    ' "$output" >/dev/null; then
      status=0
    else
      status=$?
      if [ "$status" -eq 1 ]; then
        status=2
      else
        status=1
      fi
    fi
    rm -f "$output"
    return "$status"
  else
    status=$?
  fi
  rm -f "$output"
  return "$status"
}

assert_no_orphaned_artifacts() {
  local present status
  if package_tag_present inari-agent "$EXPECTED_TAG"; then
    present=true
  else
    status=$?
    [ "$status" -eq 2 ] || {
      fail "could not inventory GHCR package state"
      return 1
    }
    present=false
  fi
  if [ "$present" = true ] && [ "$RELEASE_EXISTS" != true ]; then
    fail "stable GHCR tag exists without a valid Release"
    return 1
  fi

  if package_tag_present charts%2Finari-agent "$EXPECTED_VERSION"; then
    present=true
  else
    status=$?
    [ "$status" -eq 2 ] || {
      fail "could not inventory OCI chart package state"
      return 1
    }
    present=false
  fi
  if [ "$present" = true ] && [ "$RELEASE_EXISTS" != true ]; then
    fail "stable OCI chart exists without a valid Release"
    return 1
  fi
}

assert_no_newer_stable_release() {
  gh api "repos/$EXPECTED_REPOSITORY/releases?per_page=100" |
    jq -e '
      [ .[] | select(.draft == false and .prerelease == false) |
        .tag_name | select(test("^v[0-9]+\\.[0-9]+\\.[0-9]+$")) |
        capture("^v(?<major>[0-9]+)\\.(?<minor>[0-9]+)\\.(?<patch>[0-9]+)$") |
        map_values(tonumber) |
        select(.major > 0 or .minor > 7 or (.minor == 7 and .patch > 2))
      ] | length == 0
    ' >/dev/null || {
      fail "a newer stable Release exists; refusing out-of-order latest publication"
      return 1
    }

  # A tag without a Release still conflicts with moving latest backward. Slurp
  # paginated responses so every page is checked as one JSON array of arrays.
  gh api --paginate --slurp \
    "repos/$EXPECTED_REPOSITORY/git/matching-refs/tags/v?per_page=100" |
    jq -e '
      [ .[][] | .ref |
        select(test("^refs/tags/v[0-9]+\\.[0-9]+\\.[0-9]+$")) |
        capture("^refs/tags/v(?<major>[0-9]+)\\.(?<minor>[0-9]+)\\.(?<patch>[0-9]+)$") |
        map_values(tonumber) |
        select(.major > 0 or .minor > 7 or (.minor == 7 and .patch > 2))
      ] | length == 0
    ' >/dev/null || {
      fail "a newer stable tag exists; refusing out-of-order latest publication"
      return 1
    }
}

preflight() {
  require_commands gh git jq
  assert_dispatch_authorized
  git fetch --no-tags origin main
  git fetch --no-tags origin "$EXPECTED_RELEASE_PR_HEAD"
  assert_release_commit

  local source_pr release_pr original_checks resume=false
  source_pr=$(gh pr view 110 --json number,state,baseRefName,mergeCommit,mergedAt,statusCheckRollup)
  release_pr=$(gh pr view 106 --json number,state,baseRefName,headRefName,mergeCommit,mergedAt,labels)
  validate_source_pr_json "$source_pr"

  gh api "repos/$EXPECTED_REPOSITORY/actions/runs?head_sha=$EXPECTED_RELEASE_COMMIT&per_page=100" |
    jq -e '.total_count == 0' >/dev/null || {
      fail "a workflow run now exists for f5ba2e; stop for duplicate review"
      return 1
    }

  refresh_release_state
  if [ "$TAG_EXISTS" = true ] || [ "$RELEASE_EXISTS" = true ]; then
    resume=true
    # A successful finalize-release in this run already passed the initial
    # no-conflict preflight and created or exactly validated this state. Only
    # genuinely preexisting state needs provenance from an earlier run/attempt.
    if [ "${RECOVERY_FINALIZED:-}" != success ]; then
      prior_recovery_attempt || {
        fail "existing release state has no current-finalize or prior recovery provenance"
        return 1
      }
    fi
  fi
  if [ "$RELEASE_EXISTS" = true ] && [ "$TAG_EXISTS" != true ]; then
    fail "Release exists without its tag; refusing to repair by retagging"
    return 1
  fi
  if [ "$TAG_EXISTS" = true ]; then
    validate_tag_json "$TAG_JSON"
  fi
  if [ "$TAG_EXISTS" = true ] && [ "$RELEASE_EXISTS" = true ]; then
    local notes_file
    notes_file=$(mktemp)
    git show "$EXPECTED_RELEASE_COMMIT:CHANGELOG.md" | {
      local changelog
      changelog=$(mktemp)
      cat >"$changelog"
      extract_release_notes "$changelog" >"$notes_file"
    }
    assert_current_release_valid "$notes_file"
  fi

  original_checks=$(gh api \
    "repos/$EXPECTED_REPOSITORY/commits/$EXPECTED_RELEASE_PR_HEAD/check-runs?per_page=100")
  validate_original_release_checks_json "$original_checks"
  validate_release_pr_json "$release_pr" "$resume"
  assert_no_newer_stable_release
  assert_no_orphaned_artifacts
}

ensure_release() {
  require_commands gh git jq
  preflight

  local notes_file create_status=0
  notes_file="${RUNNER_TEMP:-$(mktemp -d)}/v0.7.2-release-notes.md"
  extract_release_notes CHANGELOG.md >"$notes_file"
  refresh_release_state

  if [ "$TAG_EXISTS" = true ] && [ "$RELEASE_EXISTS" = true ]; then
    assert_current_release_valid "$notes_file"
    return 0
  fi
  if [ "$RELEASE_EXISTS" = true ]; then
    fail "cannot create a Release that already exists without its tag"
    return 1
  fi

  if [ "$TAG_EXISTS" = true ]; then
    gh release create "$EXPECTED_TAG" \
      --repo "$EXPECTED_REPOSITORY" \
      --verify-tag \
      --target "$EXPECTED_RELEASE_COMMIT" \
      --title "$EXPECTED_TAG" \
      --latest \
      --notes-file "$notes_file" || create_status=$?
  else
    gh release create "$EXPECTED_TAG" \
      --repo "$EXPECTED_REPOSITORY" \
      --target "$EXPECTED_RELEASE_COMMIT" \
      --title "$EXPECTED_TAG" \
      --latest \
      --notes-file "$notes_file" || create_status=$?
  fi

  # A timeout/502 may have created the Release. Never retry the mutation;
  # reconcile by reading both objects and accepting only the exact target.
  refresh_release_state
  assert_current_release_valid "$notes_file" || {
    if [ "$create_status" -ne 0 ]; then
      fail "Release create returned $create_status and exact read-back proof is absent"
    fi
    return 1
  }
}

validate_image_index_json() {
  local index=$1
  jq -e '
    (([.manifests[]? | select(.platform.os == "linux") | .platform.architecture] |
      sort) == ["amd64", "arm64"]) and
    all(.manifests[]?;
      ((.platform.os == "linux") and
       (.platform.architecture == "amd64" or .platform.architecture == "arm64")) or
      (.platform.os == "unknown" and .platform.architecture == "unknown")
    )
  ' <<<"$index" >/dev/null || {
    fail "image index must contain exactly linux/amd64 and linux/arm64 runtime platforms"
    return 1
  }
}

validate_image_config_json() {
  local config=$1
  jq -e --arg sha "$EXPECTED_RELEASE_COMMIT" '
    .config.Labels["org.opencontainers.image.revision"] == $sha
  ' <<<"$config" >/dev/null || {
    fail "image config does not bind the immutable f5ba2e source revision"
    return 1
  }
}

image_state() {
  require_commands crane jq
  local digest='' exists=false error latest index config architecture
  error=$(mktemp)
  if digest=$(crane digest "$EXPECTED_IMAGE:$EXPECTED_TAG" 2>"$error"); then
    exists=true
  elif grep -Eiq '404|manifest[ _]unknown|name[ _]unknown' "$error"; then
    digest=
  else
    cat "$error" >&2
    fail "could not resolve image state"
    return 1
  fi
  rm -f "$error"

  if [ "$exists" = true ]; then
    index=$(crane manifest "$EXPECTED_IMAGE@$digest")
    validate_image_index_json "$index"
    for architecture in amd64 arm64; do
      config=$(crane config --platform "linux/$architecture" "$EXPECTED_IMAGE@$digest")
      validate_image_config_json "$config"
    done
    latest=$(crane digest "$EXPECTED_IMAGE:latest")
    [ "$latest" = "$digest" ] || {
      fail "latest digest differs from v0.7.2; refusing to retag"
      return 1
    }
  fi

  local output=${GITHUB_OUTPUT:-/dev/stdout}
  {
    echo "exists=$exists"
    echo "digest=$digest"
  } >>"$output"
}

signature_state() {
  require_commands cosign
  local digest=$1 exists=false error
  error=$(mktemp)
  if cosign verify \
      --certificate-oidc-issuer https://token.actions.githubusercontent.com \
      --certificate-identity "$RELEASE_WORKFLOW_IDENTITY" \
      "$EXPECTED_IMAGE@$digest" >/dev/null 2>"$error"; then
    exists=true
  elif ! grep -Eqi 'no matching signatures|no signatures found|signature not found' "$error"; then
    cat "$error" >&2
    fail "image signature verification failed for an unexpected reason"
    return 1
  fi
  rm -f "$error"
  echo "exists=$exists" >>"${GITHUB_OUTPUT:-/dev/stdout}"
}

validate_sbom_statements_json() {
  local statements=$1 digest=$2
  jq -e \
    --arg image "$EXPECTED_IMAGE" \
    --arg digest "${digest#sha256:}" \
    --arg predicate 'https://spdx.dev/Document' '
    any(.[];
      (any(.subject[]?; .name == $image and .digest.sha256 == $digest)) and
      .predicateType == $predicate
    )
  ' <<<"$statements" >/dev/null || {
    fail "SBOM attestation does not bind the released image digest and SPDX predicate"
    return 1
  }
}

sbom_state() {
  require_commands cosign jq
  local digest=$1 exists=false output error any_output any_error statements
  output=$(mktemp)
  error=$(mktemp)
  any_output=$(mktemp)
  any_error=$(mktemp)

  if cosign verify-attestation --type spdxjson \
      --certificate-oidc-issuer https://token.actions.githubusercontent.com \
      --certificate-identity "$RELEASE_WORKFLOW_IDENTITY" \
      "$EXPECTED_IMAGE@$digest" >"$output" 2>"$error"; then
    statements=$(decode_attestation_output "$output") || {
      rm -f "$output" "$error" "$any_output" "$any_error"
      fail "could not decode verified SBOM attestation"
      return 1
    }
    validate_sbom_statements_json "$statements" "$digest" || {
      rm -f "$output" "$error" "$any_output" "$any_error"
      return 1
    }
    exists=true
  else
    # An any-identity success proves a conflicting SBOM exists; it is never
    # accepted as release evidence. Only matching absence errors from both
    # identity filters confirm that generation is safe.
    if cosign verify-attestation --type spdxjson \
        --certificate-oidc-issuer https://token.actions.githubusercontent.com \
        --certificate-identity-regexp '.*' \
        "$EXPECTED_IMAGE@$digest" >"$any_output" 2>"$any_error"; then
      cat "$error" >&2
      rm -f "$output" "$error" "$any_output" "$any_error"
      fail "SBOM attestation exists but its release workflow identity does not match"
      return 1
    fi
    if ! attestation_error_indicates_absence "$error" ||
        ! attestation_error_indicates_absence "$any_error"; then
      cat "$error" "$any_error" >&2
      rm -f "$output" "$error" "$any_output" "$any_error"
      fail "SBOM attestation verification failed for an unexpected reason"
      return 1
    fi
  fi
  rm -f "$output" "$error" "$any_output" "$any_error"
  echo "exists=$exists" >>"${GITHUB_OUTPUT:-/dev/stdout}"
}

validate_recovery_run_json() {
  local json=$1 run_id=$2 expected_sha=${3:-}
  [[ "$run_id" =~ ^[0-9]+$ ]] || {
    fail "recovery run ID must be numeric"
    return 1
  }
  jq -e --argjson run_id "$run_id" --arg sha "$expected_sha" --arg repo "$EXPECTED_REPOSITORY" '
    .id == $run_id and
    .event == "workflow_dispatch" and
    .path == ".github/workflows/release.yml" and
    .head_branch == "main" and
    .repository.full_name == $repo and
    .head_repository.full_name == $repo and
    (.head_sha | test("^[0-9a-f]{40}$")) and
    ($sha == "" or .head_sha == $sha)
  ' <<<"$json" >/dev/null || {
    fail "workflow run is not the expected same-repository release.yml main dispatch evidence"
    return 1
  }
}

fetch_recovery_run_json() {
  local run_id=$1 token=${GH_TOKEN:-${GITHUB_TOKEN:-}}
  [[ "$run_id" =~ ^[0-9]+$ ]] || {
    fail "recovery run ID must be numeric"
    return 1
  }
  local args=(
    --fail --silent --show-error
    --header 'Accept: application/vnd.github+json'
    --header 'X-GitHub-Api-Version: 2022-11-28'
  )
  if [ -n "$token" ]; then
    args+=(--header "Authorization: Bearer $token")
  fi
  curl "${args[@]}" "https://api.github.com/repos/$EXPECTED_REPOSITORY/actions/runs/$run_id"
}

verify_prior_recovery_run() {
  require_commands curl jq
  local run_json
  run_json=$(fetch_recovery_run_json "$EXPECTED_PRIOR_RECOVERY_RUN_ID") || {
    fail "could not fetch prior recovery run $EXPECTED_PRIOR_RECOVERY_RUN_ID"
    return 1
  }
  validate_recovery_run_json "$run_json" \
    "$EXPECTED_PRIOR_RECOVERY_RUN_ID" "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT"
}

slsa_statements_match_workflow() {
  local statements=$1 digest=$2 workflow_sha=$3
  jq -e \
    --arg image "$EXPECTED_IMAGE" \
    --arg digest "${digest#sha256:}" \
    --arg workflow "$workflow_sha" \
    --arg builder "$SLSA_GENERATOR_IDENTITY" '
    any(.[];
      (any(.subject[]?; .name == $image and .digest.sha256 == $digest)) and
      .predicate.builder.id == $builder and
      (.predicate.invocation.configSource.uri |
        startswith("git+https://github.com/7K-Inari/inari-agent@")) and
      (.predicate.invocation.configSource.digest.sha1 == $workflow) and
      (.predicate.invocation.configSource.entryPoint == ".github/workflows/release.yml")
    )
  ' <<<"$statements" >/dev/null
}

validate_slsa_statements_json() {
  local statements=$1 digest=$2 workflow_sha=$3
  if slsa_statements_match_workflow "$statements" "$digest" "$workflow_sha"; then
    return 0
  fi

  # The fixed incident has one prior SLSA-producing run. Accept its source only
  # after all statement fields match and the API proves the expected run ID is
  # a same-repository release.yml workflow_dispatch on main at that exact SHA.
  if [ "$workflow_sha" != "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT" ] &&
      slsa_statements_match_workflow "$statements" "$digest" "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT"; then
    verify_prior_recovery_run || return 1
    return 0
  fi

  fail "SLSA provenance does not bind the image digest and current or verified prior recovery run"
  return 1
}

validate_go_download_json() {
  local json=$1 commit=${2:-$EXPECTED_RELEASE_COMMIT} tag=${3:-$EXPECTED_TAG}
  jq -e --arg tag "$tag" --arg sha "$commit" '
    .Version == $tag and
    .Origin.Hash == $sha and
    ((.Origin.Ref? // "") | test("^refs/.+")) and
    ((.Sum? // "") | test("^h1:[A-Za-z0-9+/=]+$")) and
    ((.GoModSum? // "") | test("^h1:[A-Za-z0-9+/=]+$"))
  ' <<<"$json" >/dev/null || {
    fail "Go module version/hash/ref/checksum validation failed"
    return 1
  }
}

verify_go() {
  local commit=$EXPECTED_RELEASE_COMMIT tag=$EXPECTED_TAG
  require_commands go jq
  local work first second
  work=$(mktemp -d)
  first="$work/first.json"
  second="$work/second.json"
  (
    cd "$work"
    GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org \
      GOPRIVATE='' GONOPROXY='' GONOSUMDB='' GOFLAGS='' \
      GOMODCACHE="$work/modcache-one" GOCACHE="$work/buildcache-one" \
      go mod download -json "$EXPECTED_MODULE@$tag"
  ) >"$first"
  (
    cd "$work"
    GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org \
      GOPRIVATE='' GONOPROXY='' GONOSUMDB='' GOFLAGS='' \
      GOMODCACHE="$work/modcache-two" GOCACHE="$work/buildcache-two" \
      go mod download -json "$EXPECTED_MODULE@$tag"
  ) >"$second"
  validate_go_download_json "$(cat "$first")" "$commit" "$tag"
  validate_go_download_json "$(cat "$second")" "$commit" "$tag"
  jq -e --slurpfile other "$second" '
    .Sum == $other[0].Sum and .GoModSum == $other[0].GoModSum
  ' "$first" >/dev/null || {
    fail "independent clean-cache Go content checksums differ"
    return 1
  }
  jq '{Version, Origin, Sum, GoModSum}' "$first"
}

normal_release_outputs() {
  [ "${GITHUB_REPOSITORY:-}" = "$EXPECTED_REPOSITORY" ] || {
    fail "normal release repository mismatch"
    return 1
  }
  local output=${GITHUB_OUTPUT:-/dev/stdout}
  if [ "${RP_RELEASE_CREATED:-false}" != true ]; then
    echo "publish=false" >>"$output"
    return 0
  fi
  [ "${RP_SHA:-}" = "${GITHUB_SHA:-}" ] || {
    fail "normal release-please sha does not equal the push commit"
    return 1
  }
  [[ "${RP_SHA:-}" =~ ^[0-9a-f]{40}$ ]] || {
    fail "normal release sha is not a full lowercase Git SHA"
    return 1
  }
  [[ "${RP_VERSION:-}" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] || {
    fail "normal release version is not semver"
    return 1
  }
  [ "${RP_TAG_NAME:-}" = "v$RP_VERSION" ] || {
    fail "normal release tag/version outputs disagree"
    return 1
  }
  {
    echo "publish=true"
    echo "tag_name=$RP_TAG_NAME"
    echo "version=$RP_VERSION"
    echo "sha=$RP_SHA"
  } >>"$output"
}

decode_attestation_output() {
  local output=$1
  jq -R -s '
    [scan("\"payload\"\\s*:\\s*\"([^\"]+)\"") |
      .[0] | @base64d | fromjson]
  ' "$output"
}

slsa_workflow_sha() {
  if [ -n "${RUN_ID:-}" ]; then
    require_commands curl jq
    local run_json
    run_json=$(fetch_recovery_run_json "$RUN_ID") || {
      fail "could not fetch current verification run $RUN_ID"
      return 1
    }
    validate_recovery_run_json "$run_json" "$RUN_ID" || return 1
    jq -r .head_sha <<<"$run_json"
    return 0
  fi
  if [ -n "${GITHUB_SHA:-}" ]; then
    [[ "$GITHUB_SHA" =~ ^[0-9a-f]{40}$ ]] || {
      fail "GITHUB_SHA is not a full lowercase Git SHA"
      return 1
    }
    printf '%s\n' "$GITHUB_SHA"
    return 0
  fi
  fail "set RUN_ID to verify the actual recovery workflow source"
  return 1
}

require_slsa_cosign() {
  [ -n "${SLSA_COSIGN:-}" ] || {
    fail "set SLSA_COSIGN to the pinned cosign v2.2.3 binary"
    return 1
  }
  command -v "$SLSA_COSIGN" >/dev/null 2>&1 || {
    fail "legacy SLSA cosign binary is not executable: $SLSA_COSIGN"
    return 1
  }
}

attestation_error_indicates_predicate_absence() {
  local error=$1
  grep -Eqi 'none of the attestations matched (the )?predicate type' "$error"
}

attestation_error_indicates_identity_failure() {
  local error=$1
  grep -Eqi 'failed to verify certificate identity|no matching CertificateIdentity' "$error"
}

attestation_error_indicates_absence() {
  local error=$1
  # Every non-empty stderr line must be allowlisted absence evidence. Bare
  # phrases permit only an optional trailing colon and reviewed cosign prefixes;
  # predicate mismatches permit only the requested type and found predicate URI
  # character list. Certificate explanations, registry errors, and mixed output fail.
  local pattern='^[[:space:]]*((Error: |error during command execution: |main.go:[0-9]+: error during command execution: |no matching attestations: )*)(none of the attestations matched (the )?predicate type:?|none of the attestations matched (the )?predicate type:[[:space:]]*(spdxjson|slsaprovenance),[[:space:]]*found:[[:space:]]*[A-Za-z0-9:/?#._+=,@%-]*|(no matching attestations|no attestations found|attestation not found):?)[[:space:]]*$'
  awk -v pattern="$pattern" '
    /^[[:space:]]*$/ { next }
    {
      if ($0 ~ pattern) found = 1
      else invalid = 1
    }
    END {
      if (found && !invalid) exit 0
      exit 1
    }
  ' "$error"
}

# Return 0 for a valid statement, 2 for confirmed absence, and 1 for every
# conflict/error. A second read with an any-identity filter distinguishes an
# absent predicate from a present attestation with the wrong generator identity;
# the any-identity result is never accepted as verification evidence.
slsa_verify_with_binary() {
  local binary=$1 digest=$2 workflow_sha=$3
  local output error any_output any_error statements
  output=$(mktemp)
  error=$(mktemp)
  any_output=$(mktemp)
  any_error=$(mktemp)

  if "$binary" verify-attestation --type slsaprovenance \
      --certificate-oidc-issuer https://token.actions.githubusercontent.com \
      --certificate-identity-regexp "$SLSA_GENERATOR_IDENTITY_RE" \
      "$EXPECTED_IMAGE@$digest" >"$output" 2>"$error"; then
    statements=$(decode_attestation_output "$output") || {
      rm -f "$output" "$error" "$any_output" "$any_error"
      fail "could not decode verified SLSA attestation"
      return 1
    }
    validate_slsa_statements_json "$statements" "$digest" "$workflow_sha" || {
      rm -f "$output" "$error" "$any_output" "$any_error"
      return 1
    }
    rm -f "$output" "$error" "$any_output" "$any_error"
    return 0
  fi

  if "$binary" verify-attestation --type slsaprovenance \
      --certificate-oidc-issuer https://token.actions.githubusercontent.com \
      --certificate-identity-regexp '.*' \
      "$EXPECTED_IMAGE@$digest" >"$any_output" 2>"$any_error"; then
    cat "$error" >&2
    rm -f "$output" "$error" "$any_output" "$any_error"
    fail "SLSA attestation exists but its generator identity does not match"
    return 1
  fi

  if attestation_error_indicates_absence "$error" && attestation_error_indicates_absence "$any_error"; then
    rm -f "$output" "$error" "$any_output" "$any_error"
    return 2
  fi

  # Cosign v3 can reject the generator identity on a signature-only image
  # before evaluating the predicate. Only an explicit any-identity predicate
  # mismatch independently proves absence here; both identity failures and all
  # registry/malformed/ambiguous errors remain fatal.
  if attestation_error_indicates_identity_failure "$error" &&
      attestation_error_indicates_predicate_absence "$any_error" &&
      attestation_error_indicates_absence "$any_error"; then
    rm -f "$output" "$error" "$any_output" "$any_error"
    return 2
  fi

  cat "$error" "$any_error" >&2
  rm -f "$output" "$error" "$any_output" "$any_error"
  fail "SLSA verification failed for an unexpected reason"
  return 1
}

# The pinned generator's cosign v2.2.3 writes legacy attestation tags, while
# cosign v3.1.5 reads current OCI referrers. Prefer legacy deterministically,
# then inspect current storage; never rewrite or move either representation.
verify_slsa_mixed() {
  local digest=$1 workflow_sha=$2 status
  require_commands cosign jq || return 1
  require_slsa_cosign || return 1

  if slsa_verify_with_binary "$SLSA_COSIGN" "$digest" "$workflow_sha"; then
    return 0
  else
    status=$?
  fi
  [ "$status" -eq 2 ] || return "$status"

  if slsa_verify_with_binary cosign "$digest" "$workflow_sha"; then
    return 0
  else
    status=$?
  fi
  return "$status"
}

provenance_state() {
  local digest=$1 exists=false workflow_sha status
  workflow_sha=$(slsa_workflow_sha)
  if verify_slsa_mixed "$digest" "$workflow_sha"; then
    exists=true
  else
    status=$?
    [ "$status" -eq 2 ] || return "$status"
  fi
  echo "exists=$exists" >>"${GITHUB_OUTPUT:-/dev/stdout}"
}

verify_slsa() {
  local digest=$1 workflow_sha status
  workflow_sha=$(slsa_workflow_sha)
  if verify_slsa_mixed "$digest" "$workflow_sha"; then
    return 0
  else
    status=$?
  fi
  if [ "$status" -eq 2 ]; then
    fail "SLSA provenance is missing from both legacy and current storage"
    return 1
  fi
  return "$status"
}

prepare_release_artifacts() {
  require_commands git make kustomize helm jq
  local actual_tree
  actual_tree=$(git rev-parse "$EXPECTED_RELEASE_COMMIT^{tree}")
  [ "$actual_tree" = "$EXPECTED_RELEASE_TREE" ] || {
    fail "artifact source tree mismatch: $actual_tree"
    return 1
  }

  RECOVERY_ARTIFACT_DIR=$(mktemp -d)
  local source="$RECOVERY_ARTIFACT_DIR/source"
  mkdir -p "$source"
  git archive "$EXPECTED_RELEASE_COMMIT" | tar -x -C "$source"
  make -C "$source" manifests
  sed -i "s|ghcr.io/7k-inari/inari-agent:latest|$EXPECTED_IMAGE:$EXPECTED_TAG|" "$source/dist/install.yaml"
  "$source/hack/check-footprint.sh" --manifest "$source/dist/install.yaml"
  sed -i "s/^version:.*/version: $EXPECTED_VERSION/" "$source/charts/inari-agent/Chart.yaml"
  sed -i "s/^appVersion:.*/appVersion: \"$EXPECTED_TAG\"/" "$source/charts/inari-agent/Chart.yaml"
  helm package "$source/charts/inari-agent" -d "$RECOVERY_ARTIFACT_DIR"

  EXPECTED_INSTALL="$source/dist/install.yaml"
  EXPECTED_CHART_TGZ="$RECOVERY_ARTIFACT_DIR/inari-agent-$EXPECTED_VERSION.tgz"
  EXPECTED_NOTES="$RECOVERY_ARTIFACT_DIR/notes.md"
  extract_release_notes "$source/CHANGELOG.md" >"$EXPECTED_NOTES"
}

install_asset_error_indicates_absence() {
  local error=$1
  awk '
    /^[[:space:]]*$/ { next }
    {
      if ($0 ~ /^[[:space:]]*(no assets to download|no assets match|no matching assets)[[:space:]]*$/) found = 1
      else invalid = 1
    }
    END {
      if (found && !invalid) exit 0
      exit 1
    }
  ' "$error"
}

reconcile_install_asset() {
  require_commands gh
  local work error
  work=$(mktemp -d)
  error=$(mktemp)
  if gh release download "$EXPECTED_TAG" --repo "$EXPECTED_REPOSITORY" \
      --pattern install.yaml --dir "$work" 2>"$error"; then
    cmp -s "$EXPECTED_INSTALL" "$work/install.yaml" || {
      fail "existing install.yaml differs from the immutable release render; refusing to clobber"
      return 1
    }
    rm -f "$error"
    return 0
  fi
  if ! install_asset_error_indicates_absence "$error"; then
    cat "$error" >&2
    fail "could not inspect install.yaml Release asset"
    return 1
  fi
  rm -f "$error"
  gh release upload "$EXPECTED_TAG" "$EXPECTED_INSTALL" --repo "$EXPECTED_REPOSITORY"
}

chart_normalized_equal() {
  local expected=$1 remote=$2 work
  work=$(mktemp -d)
  mkdir -p "$work/expected" "$work/remote"
  tar -xzf "$expected" -C "$work/expected"
  tar -xzf "$remote" -C "$work/remote"
  diff -r "$work/expected/inari-agent" "$work/remote/inari-agent" >/dev/null
}

validate_chart_archive() {
  local archive=$1 rendered count
  helm lint "$archive"
  rendered=$(helm template inari-agent "$archive" --set image.tag="$EXPECTED_TAG")
  count=$(grep -Fc "image: \"$EXPECTED_IMAGE:$EXPECTED_TAG\"" <<<"$rendered" || true)
  [ "$count" -eq 2 ] || {
    fail "chart must render agent and tunnel-agent with $EXPECTED_TAG"
    return 1
  }
}

chart_error_indicates_absence() {
  local error=$1
  awk '
    /^[[:space:]]*$/ { next }
    {
      exact = $0 ~ /^[[:space:]]*Error: failed to perform "FetchReference" on source: ghcr[.]io\/7k-inari\/charts\/inari-agent:0[.]7[.]2: not found[[:space:]]*$/
      registry = $0 ~ /^[[:space:]]*Error: (failed to perform "[A-Za-z]+" on source: )?ghcr[.]io\/7k-inari\/charts\/inari-agent(:0[.]7[.]2)?: ((MANIFEST_UNKNOWN|NAME_UNKNOWN): )?(manifest unknown|name unknown)(; map\[[^]]*\])?[[:space:]]*$/
      if (exact || registry) found = 1
      else invalid = 1
    }
    END {
      if (found && !invalid) exit 0
      exit 1
    }
  ' "$error"
}

reconcile_chart() {
  require_commands helm
  local work remote error
  work=$(mktemp -d)
  error=$(mktemp)
  remote="$work/inari-agent-$EXPECTED_VERSION.tgz"
  if helm pull "$EXPECTED_CHART" --version "$EXPECTED_VERSION" --destination "$work" 2>"$error"; then
    chart_normalized_equal "$EXPECTED_CHART_TGZ" "$remote" || {
      fail "existing OCI chart differs from the immutable release package; refusing to overwrite"
      return 1
    }
    validate_chart_archive "$remote"
    rm -f "$error"
    return 0
  fi
  if ! chart_error_indicates_absence "$error"; then
    cat "$error" >&2
    fail "could not inspect OCI chart state"
    return 1
  fi
  rm -f "$error"
  validate_chart_archive "$EXPECTED_CHART_TGZ"
  printf '%s' "${GH_TOKEN:-${GITHUB_TOKEN:-}}" |
    helm registry login ghcr.io -u "${GITHUB_ACTOR:-github-actions[bot]}" --password-stdin
  helm push "$EXPECTED_CHART_TGZ" "$EXPECTED_CHART_REPOSITORY"
}

reconcile_manifests() {
  preflight
  prepare_release_artifacts
  reconcile_install_asset
  reconcile_chart
}

verify_release_identity() {
  require_commands gh git jq
  local remote_sha tag_json release_json notes_file
  remote_sha=$(git ls-remote origin "refs/tags/$EXPECTED_TAG" | awk 'NR == 1 {print $1}')
  [ "$remote_sha" = "$EXPECTED_RELEASE_COMMIT" ] || {
    fail "public Git tag does not peel to $EXPECTED_RELEASE_COMMIT"
    return 1
  }
  tag_json=$(gh api "repos/$EXPECTED_REPOSITORY/git/ref/tags/$EXPECTED_TAG")
  release_json=$(gh api "repos/$EXPECTED_REPOSITORY/releases/tags/$EXPECTED_TAG")
  notes_file=$(mktemp)
  git show "$EXPECTED_RELEASE_COMMIT:CHANGELOG.md" >"$notes_file.changelog"
  extract_release_notes "$notes_file.changelog" >"$notes_file"
  validate_remote_release_json "$tag_json" "$release_json" "$notes_file"
  jq -e 'any(.assets[]?; .name == "install.yaml")' <<<"$release_json" >/dev/null || {
    fail "GitHub Release is missing install.yaml"
    return 1
  }
  gh api repos/$EXPECTED_REPOSITORY/releases/latest |
    jq -e --arg tag "$EXPECTED_TAG" '.tag_name == $tag' >/dev/null || {
      fail "v0.7.2 is not the public latest Release"
      return 1
    }
}

verify_manifest_and_chart() {
  require_commands gh helm
  prepare_release_artifacts
  local work remote rendered
  work=$(mktemp -d)
  gh release download "$EXPECTED_TAG" --repo "$EXPECTED_REPOSITORY" \
    --pattern install.yaml --dir "$work"
  cmp -s "$EXPECTED_INSTALL" "$work/install.yaml" || {
    fail "public install.yaml differs from the immutable release render"
    return 1
  }
  remote="$work/inari-agent-$EXPECTED_VERSION.tgz"
  helm pull "$EXPECTED_CHART" --version "$EXPECTED_VERSION" --destination "$work"
  chart_normalized_equal "$EXPECTED_CHART_TGZ" "$remote" || {
    fail "public OCI chart differs from the immutable release package"
    return 1
  }
  validate_chart_archive "$remote"
}

verify_publication() {
  require_commands gh git jq crane cosign helm go make kustomize curl
  local digest run_url release_url
  verify_release_identity
  image_state >/dev/null
  digest=$(crane digest "$EXPECTED_IMAGE:$EXPECTED_TAG")
  cosign verify \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com \
    --certificate-identity "$RELEASE_WORKFLOW_IDENTITY" \
    "$EXPECTED_IMAGE@$digest"
  cosign verify-attestation --type spdxjson \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com \
    --certificate-identity "$RELEASE_WORKFLOW_IDENTITY" \
    "$EXPECTED_IMAGE@$digest"
  verify_slsa "$digest"
  verify_go
  verify_manifest_and_chart
  release_url="https://github.com/$EXPECTED_REPOSITORY/releases/tag/$EXPECTED_TAG"
  run_url=
  if [ -n "${RUN_ID:-}" ]; then
    run_url="https://github.com/$EXPECTED_REPOSITORY/actions/runs/$RUN_ID"
  fi
  jq -n \
    --arg repository "$EXPECTED_REPOSITORY" \
    --arg tag "$EXPECTED_TAG" \
    --arg commit "$EXPECTED_RELEASE_COMMIT" \
    --arg tree "$EXPECTED_RELEASE_TREE" \
    --arg image "$EXPECTED_IMAGE@$digest" \
    --arg chart "$EXPECTED_CHART:$EXPECTED_VERSION" \
    --arg release "$release_url" \
    --arg run "$run_url" \
    '{result:"verified",repository:$repository,tag:$tag,commit:$commit,tree:$tree,image:$image,chart:$chart,release:$release,run:$run}'
}

usage() {
  cat >&2 <<'EOF'
usage: hack/release-recovery.sh <preflight|assert-checkout|normal-outputs|finalize-release|image-state|signature-state|sbom-state|provenance-state|reconcile-manifests|verify>
Only the fixed, reviewed v0.7.2 recovery target is supported.
EOF
}

main() {
  case "${1:-}" in
    preflight) preflight ;;
    assert-checkout) assert_immutable_checkout ;;
    normal-outputs) normal_release_outputs ;;
    finalize-release) ensure_release ;;
    image-state) image_state ;;
    signature-state)
      [ $# -eq 2 ] || { usage; return 1; }
      signature_state "$2"
      ;;
    sbom-state)
      [ $# -eq 2 ] || { usage; return 1; }
      sbom_state "$2"
      ;;
    provenance-state)
      [ $# -eq 2 ] || { usage; return 1; }
      provenance_state "$2"
      ;;
    reconcile-manifests) reconcile_manifests ;;
    verify) verify_publication ;;
    *)
      usage
      return 1
      ;;
  esac
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
