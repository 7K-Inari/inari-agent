#!/usr/bin/env bash
# Guarded, fixed-target recovery for the v0.7.2 release. The verify subcommand
# is read-only; every other subcommand is intended for the reviewed workflow.
set -euo pipefail

readonly EXPECTED_REPOSITORY=7K-Inari/inari-agent
readonly EXPECTED_RELEASE_COMMIT=f5ba2e49bec00cb4cc08f554ca63424208ce578b
readonly EXPECTED_RELEASE_TREE=9286d25b5b98ff5b506853d08ec774a32c25d3fc
readonly EXPECTED_SOURCE_MERGE=707a32d8010f9143e19c3d6c8b6a72d63dfe5cc9
readonly EXPECTED_RELEASE_PR_HEAD=da731ee0d729ee97bc3b50802507704a0abded59
readonly EXPECTED_VERSION=0.7.2
readonly EXPECTED_TAG=v0.7.2
readonly EXPECTED_CONFIRMATION="PUBLISH v0.7.2 AT $EXPECTED_RELEASE_COMMIT"
readonly EXPECTED_IMAGE=ghcr.io/7k-inari/inari-agent
readonly EXPECTED_CHART=oci://ghcr.io/7k-inari/charts/inari-agent
readonly EXPECTED_MODULE=github.com/7K-Inari/inari-agent
readonly RELEASE_WORKFLOW_IDENTITY="https://github.com/$EXPECTED_REPOSITORY/.github/workflows/release.yml@refs/heads/main"
readonly SLSA_GENERATOR_PATH=.github/workflows/generator_container_slsa3.yml
readonly SLSA_GENERATOR_IDENTITY="https://github.com/slsa-framework/slsa-github-generator/$SLSA_GENERATOR_PATH"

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

validate_release_pr_json() {
  local json=$1 resume=$2 associated=$3
  jq -e --arg head "$EXPECTED_RELEASE_PR_HEAD" \
    --arg resume "$resume" --arg associated "$associated" '
    .number == 106 and .baseRefName == "main" and
    .mergeCommit == null and .mergedAt == null and
    (if $resume == "true" then
       (.state == "OPEN" or .state == "CLOSED") and $associated == "true"
     else
       .state == "OPEN" and .headRefOid == $head and
       any(.labels[]?; .name == "autorelease: pending")
     end)
  ' <<<"$json" >/dev/null || {
    fail "release PR #106 state/head is not the reviewed unmerged evidence"
    return 1
  }
  validate_checks_json "$json" "release PR #106"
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
  grep -Fq '#103' "$notes" && grep -Fq '#110' "$notes" || {
    fail "release notes do not contain both #103 and #110"
    return 1
  }
  [ "$(git show "$EXPECTED_RELEASE_COMMIT:CHANGELOG.md" | grep -c '^## \[0\.7\.2\]')" = 1 ] || {
    fail "CHANGELOG must contain exactly one 0.7.2 section"
    return 1
  }

  local pr_tree pr_parents
  pr_tree=$(git rev-parse "$EXPECTED_RELEASE_PR_HEAD^{tree}")
  pr_parents=$(git show -s --format=%P "$EXPECTED_RELEASE_PR_HEAD")
  [ "$pr_tree" = "$EXPECTED_RELEASE_TREE" ] && [ "$pr_parents" = "$EXPECTED_SOURCE_MERGE" ] || {
    fail "release PR head no longer has the reviewed tree/parent"
    return 1
  }

  git merge-base --is-ancestor "$EXPECTED_RELEASE_COMMIT" origin/main || {
    fail "main does not contain the fixed release commit"
    return 1
  }
}

api_optional() {
  local endpoint=$1 output=$2 error
  error=$(mktemp)
  if gh api "$endpoint" >"$output" 2>"$error"; then
    rm -f "$error"
    return 0
  fi
  if grep -Eq '(^|[^0-9])404([^0-9]|$)|Not Found' "$error"; then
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

validate_remote_release_json() {
  local tag_json=$1 release_json=$2 notes_file=$3 actual_body expected_body
  jq -e --arg tag "$EXPECTED_TAG" --arg sha "$EXPECTED_RELEASE_COMMIT" '
    .ref == ("refs/tags/" + $tag) and .object.type == "commit" and .object.sha == $sha
  ' <<<"$tag_json" >/dev/null || {
    fail "v0.7.2 tag is absent, annotated, or points to the wrong commit"
    return 1
  }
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
  [ "$TAG_EXISTS" = true ] && [ "$RELEASE_EXISTS" = true ] || {
    fail "release read-back did not find both the tag and Release"
    return 1
  }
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
    jq -e --arg tag "$tag" '
      any(.[]?; .metadata.container.tags[]? == $tag)
    ' "$output" >/dev/null
    status=$?
    rm -f "$output"
    return "$status"
  fi
  status=$?
  rm -f "$output"
  return "$status"
}

assert_no_orphaned_artifacts() {
  local present
  if package_tag_present inari-agent "$EXPECTED_TAG"; then
    present=true
  else
    present=false
  fi
  if [ "$present" = true ] && [ "$RELEASE_EXISTS" != true ]; then
    fail "stable GHCR tag exists without a valid Release"
    return 1
  fi

  present=false
  if package_tag_present charts%2Finari-agent "$EXPECTED_VERSION"; then
    present=true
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
      fail "a newer stable release exists; refusing out-of-order latest publication"
      return 1
    }
}

preflight() {
  require_commands gh git jq
  assert_dispatch_authorized
  git fetch --no-tags origin main
  git fetch --no-tags origin "$EXPECTED_RELEASE_PR_HEAD"
  assert_release_commit

  local source_pr release_pr associated=false resume=false
  source_pr=$(gh pr view 110 --json number,state,baseRefName,mergeCommit,mergedAt,statusCheckRollup)
  release_pr=$(gh pr view 106 --json number,state,baseRefName,headRefOid,mergeCommit,mergedAt,labels,statusCheckRollup)
  validate_source_pr_json "$source_pr"

  gh api "repos/$EXPECTED_REPOSITORY/actions/runs?head_sha=$EXPECTED_RELEASE_COMMIT&per_page=100" |
    jq -e '.total_count == 0' >/dev/null || {
      fail "a workflow run now exists for f5ba2e; stop for duplicate review"
      return 1
    }

  refresh_release_state
  if [ "$TAG_EXISTS" = true ] || [ "$RELEASE_EXISTS" = true ]; then
    resume=true
    prior_recovery_attempt || {
      fail "existing release state has no prior recovery dispatch/rerun provenance"
      return 1
    }
  fi
  if [ "$RELEASE_EXISTS" = true ] && [ "$TAG_EXISTS" != true ]; then
    fail "Release exists without its tag; refusing to repair by retagging"
    return 1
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

  if [ "$resume" = true ] && [ "$(jq -r .headRefOid <<<"$release_pr")" != "$EXPECTED_RELEASE_PR_HEAD" ]; then
    if gh api "repos/$EXPECTED_REPOSITORY/commits/$EXPECTED_RELEASE_PR_HEAD/pulls" |
        jq -e 'any(.[]?; .number == 106)' >/dev/null; then
      associated=true
    fi
  elif [ "$resume" = true ]; then
    associated=true
  fi
  validate_release_pr_json "$release_pr" "$resume" "$associated"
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
      unique | sort) == ["amd64", "arm64"])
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
  local digest= exists=false error latest index config architecture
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

sbom_state() {
  require_commands cosign
  local digest=$1 exists=false error
  error=$(mktemp)
  if cosign verify-attestation --type spdxjson \
      --certificate-oidc-issuer https://token.actions.githubusercontent.com \
      --certificate-identity "$RELEASE_WORKFLOW_IDENTITY" \
      "$EXPECTED_IMAGE@$digest" >/dev/null 2>"$error"; then
    exists=true
  elif ! grep -Eqi 'no matching attestations|no attestations found|attestation not found' "$error"; then
    cat "$error" >&2
    fail "SBOM attestation verification failed for an unexpected reason"
    return 1
  fi
  rm -f "$error"
  echo "exists=$exists" >>"${GITHUB_OUTPUT:-/dev/stdout}"
}

validate_slsa_statements_json() {
  local statements=$1 digest=$2 workflow_sha=$3
  jq -e \
    --arg image "$EXPECTED_IMAGE" \
    --arg digest "${digest#sha256:}" \
    --arg workflow "$workflow_sha" \
    --arg builder "$SLSA_GENERATOR_IDENTITY" '
    any(.[];
      (any(.subject[]?; .name == $image and .digest.sha256 == $digest)) and
      (.predicate.builder.id | startswith($builder)) and
      (.predicate.invocation.configSource.uri |
        startswith("git+https://github.com/7K-Inari/inari-agent@")) and
      (.predicate.invocation.configSource.digest.sha1 == $workflow) and
      (.predicate.invocation.configSource.entryPoint == ".github/workflows/release.yml")
    )
  ' <<<"$statements" >/dev/null || {
    fail "SLSA provenance does not bind the image digest and actual recovery workflow commit"
    return 1
  }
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
  local commit=${1:-$EXPECTED_RELEASE_COMMIT} tag=${2:-$EXPECTED_TAG}
  require_commands go jq
  local work first second
  work=$(mktemp -d)
  first="$work/first.json"
  second="$work/second.json"
  (
    cd "$work"
    GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org \
      GOPRIVATE= GONOPROXY= GONOSUMDB= GOFLAGS= \
      GOMODCACHE="$work/modcache-one" GOCACHE="$work/buildcache-one" \
      go mod download -json "$EXPECTED_MODULE@$tag"
  ) >"$first"
  (
    cd "$work"
    GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org \
      GOPRIVATE= GONOPROXY= GONOSUMDB= GOFLAGS= \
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

usage() {
  cat >&2 <<'EOF'
usage: hack/release-recovery.sh <preflight|finalize-release|image-state|verify>
Only the fixed, reviewed v0.7.2 recovery target is supported.
EOF
}

main() {
  case "${1:-}" in
    preflight) preflight ;;
    finalize-release) ensure_release ;;
    image-state) image_state ;;
    verify)
      fail "public verification requires the complete artifact set; workflow wiring is not present"
      return 1
      ;;
    *)
      usage
      return 1
      ;;
  esac
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
