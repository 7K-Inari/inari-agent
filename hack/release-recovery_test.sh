#!/usr/bin/env bash
set -euo pipefail

# The runbook exports run/provenance variables for public verification; never
# let them leak into offline state machines. Any unmocked curl is a hard failure
# rather than a possible network fallback (subshell fixtures replace this trap).
unset RUN_ID GITHUB_SHA GITHUB_RUN_ID GITHUB_RUN_ATTEMPT GITHUB_OUTPUT SLSA_COSIGN GH_TOKEN GITHUB_TOKEN
curl() {
  printf 'unexpected offline network access: curl %s\n' "$*" >&2
  return 99
}
export -f curl

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
HELPER="$ROOT/hack/release-recovery.sh"
TEST_TMP=$(mktemp -d)
trap 'rm -rf "$TEST_TMP"' EXIT

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

[ -f "$HELPER" ] || fail "release recovery helper is missing: $HELPER"
# shellcheck source=hack/release-recovery.sh
source "$HELPER"

assert_eq() {
  local expected=$1 actual=$2 message=${3:-values differ}
  [ "$expected" = "$actual" ] || fail "$message: expected [$expected], got [$actual]"
}

assert_file_contains() {
  local file=$1 text=$2
  grep -Fq -- "$text" "$file" || fail "$file does not contain [$text]"
}

expect_failure() {
  local message=$1
  shift
  local output="$TEST_TMP/expected-failure.log"
  if "$@" >"$output" 2>&1; then
    fail "$message: command unexpectedly succeeded"
  fi
}

six_checks_json() {
  jq -n '[
    {name:"lint",status:"COMPLETED",conclusion:"SUCCESS"},
    {name:"test",status:"COMPLETED",conclusion:"SUCCESS"},
    {name:"build",status:"COMPLETED",conclusion:"SUCCESS"},
    {name:"helm-chart",status:"COMPLETED",conclusion:"SUCCESS"},
    {name:"footprint-guard",status:"COMPLETED",conclusion:"SUCCESS"},
    {name:"kind-e2e",status:"COMPLETED",conclusion:"SUCCESS"}
  ]'
}

source_pr_json() {
  jq -n --argjson checks "$(six_checks_json)" '{
    number:110,
    state:"MERGED",
    baseRefName:"main",
    mergeCommit:{oid:"707a32d8010f9143e19c3d6c8b6a72d63dfe5cc9"},
    mergedAt:"2026-12-23T22:43:47Z",
    statusCheckRollup:$checks
  }'
}

release_pr_json() {
  jq -n '{
    number:106,
    state:"OPEN",
    baseRefName:"main",
    headRefName:"release-please--branches--main",
    headRefOid:"da731ee0d729ee97bc3b50802507704a0abded59",
    mergeCommit:null,
    mergedAt:null,
    labels:[{name:"autorelease: pending"}],
    statusCheckRollup:[]
  }'
}

original_release_check_runs_json() {
  six_checks_json | jq --arg head "$EXPECTED_RELEASE_PR_HEAD" '{
    total_count:6,
    check_runs:[.[] | {
      name:.name,
      head_sha:$head,
      status:(.status | ascii_downcase),
      conclusion:(.conclusion | ascii_downcase)
    }]
  }'
}

valid_tag_json() {
  jq -n '{
    ref:"refs/tags/v0.7.2",
    object:{type:"commit",sha:"f5ba2e49bec00cb4cc08f554ca63424208ce578b"}
  }'
}

valid_release_json() {
  local notes
  notes=$(cat "$TEST_TMP/notes.md")
  jq -n --arg body "$notes" '{
    tag_name:"v0.7.2",
    name:"v0.7.2",
    target_commitish:"f5ba2e49bec00cb4cc08f554ca63424208ce578b",
    draft:false,
    prerelease:false,
    author:{login:"github-actions[bot]"},
    body:$body,
    assets:[{name:"install.yaml"}]
  }'
}

qualifying_recovery_run_json() {
  jq -n \
    --argjson run_id "$EXPECTED_PRIOR_RECOVERY_RUN_ID" \
    --arg sha "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT" \
    --arg repo "$EXPECTED_REPOSITORY" '{
      id:$run_id,
      event:"workflow_dispatch",
      path:".github/workflows/release.yml",
      head_branch:"main",
      head_sha:$sha,
      status:"completed",
      conclusion:"failure",
      repository:{full_name:$repo},
      head_repository:{full_name:$repo}
    }'
}

sbom_statement_json() {
  local digest=$1
  jq -n --arg image "$EXPECTED_IMAGE" --arg digest "${digest#sha256:}" '{
    _type:"https://in-toto.io/Statement/v0.1",
    predicateType:"https://spdx.dev/Document",
    subject:[{name:$image,digest:{sha256:$digest}}],
    predicate:{SPDXID:"SPDXRef-DOCUMENT",spdxVersion:"SPDX-2.3"}
  }'
}

attestation_output_json() {
  local statement=$1 payload
  payload=$(printf '%s' "$statement" | base64 -w0)
  jq -n --arg payload "$payload" '{payload:$payload}'
}

wrong_issuer_attestation_error() {
  cat <<'EOF'
Error: no matching attestations: failed to verify certificate identity: no matching CertificateIdentity found, last error: expected issuer value "https://example.invalid", got "https://token.actions.githubusercontent.com"
failed to verify certificate identity: no matching CertificateIdentity found, last error: expected issuer value "https://example.invalid", got "https://token.actions.githubusercontent.com"
error during command execution: no matching attestations: failed to verify certificate identity: no matching CertificateIdentity found, last error: expected issuer value "https://example.invalid", got "https://token.actions.githubusercontent.com"
failed to verify certificate identity: no matching CertificateIdentity found, last error: expected issuer value "https://example.invalid", got "https://token.actions.githubusercontent.com"
EOF
}

wrong_identity_attestation_error() {
  cat <<'EOF'
Error: no matching attestations: failed to verify certificate identity: no matching CertificateIdentity found, last error: expected SAN value "https://github.com/7K-Inari/inari-agent/.github/workflows/untrusted.yml@refs/heads/main", got "https://github.com/7K-Inari/inari-agent/.github/workflows/release.yml@refs/heads/main"
failed to verify certificate identity: no matching CertificateIdentity found, last error: expected SAN value "https://github.com/7K-Inari/inari-agent/.github/workflows/untrusted.yml@refs/heads/main", got "https://github.com/7K-Inari/inari-agent/.github/workflows/release.yml@refs/heads/main"
error during command execution: no matching attestations: failed to verify certificate identity: no matching CertificateIdentity found, last error: expected SAN value "https://github.com/7K-Inari/inari-agent/.github/workflows/untrusted.yml@refs/heads/main", got "https://github.com/7K-Inari/inari-agent/.github/workflows/release.yml@refs/heads/main"
failed to verify certificate identity: no matching CertificateIdentity found, last error: expected SAN value "https://github.com/7K-Inari/inari-agent/.github/workflows/untrusted.yml@refs/heads/main", got "https://github.com/7K-Inari/inari-agent/.github/workflows/release.yml@refs/heads/main"
EOF
}

write_changelog() {
  cat >"$TEST_TMP/CHANGELOG.md" <<'EOF'
# Changelog

## [0.7.2](https://github.com/7K-Inari/inari-agent/compare/v0.7.1...v0.7.2) (2026-12-23)

### Bug Fixes

* registration reset (#103)
* pin api (#110)

## [0.7.1](https://example.test/v0.7.1) (2026-12-17)

* older change
EOF
  extract_release_notes "$TEST_TMP/CHANGELOG.md" >"$TEST_TMP/notes.md"
}

# Model the immutable Git evidence instead of depending on the runner's clone.
# GitHub Actions uses a one-commit checkout by default, and the historical
# release-PR head is not necessarily on any fetched branch.
mock_release_commit_git() {
  case "$*" in
    "rev-parse --verify ${EXPECTED_RELEASE_COMMIT}^{commit}")
      printf '%s\n' "$EXPECTED_RELEASE_COMMIT"
      ;;
    "rev-parse ${EXPECTED_RELEASE_COMMIT}^{tree}"|"rev-parse ${EXPECTED_RELEASE_PR_HEAD}^{tree}")
      printf '%s\n' "$EXPECTED_RELEASE_TREE"
      ;;
    "show -s --format=%P ${EXPECTED_RELEASE_COMMIT}"|"show -s --format=%P ${EXPECTED_RELEASE_PR_HEAD}")
      printf '%s\n' "$EXPECTED_SOURCE_MERGE"
      ;;
    "show -s --format=%s ${EXPECTED_RELEASE_COMMIT}")
      printf '%s\n' 'chore(main): release 0.7.2 (#106)'
      ;;
    "diff --quiet ${EXPECTED_SOURCE_MERGE} ${EXPECTED_RELEASE_COMMIT}")
      return 1
      ;;
    "diff --name-only ${EXPECTED_SOURCE_MERGE} ${EXPECTED_RELEASE_COMMIT}")
      printf '%s\n' '.release-please-manifest.json' 'CHANGELOG.md'
      ;;
    "show ${EXPECTED_RELEASE_COMMIT}:.release-please-manifest.json")
      printf '%s\n' '{".":"0.7.2"}'
      ;;
    "show ${EXPECTED_RELEASE_COMMIT}:CHANGELOG.md")
      cat "$TEST_TMP/CHANGELOG.md"
      ;;
    "merge-base --is-ancestor ${EXPECTED_RELEASE_COMMIT} origin/main")
      return 0
      ;;
    *)
      printf 'unexpected mocked git command: %s\n' "$*" >&2
      return 1
      ;;
  esac
}

assert_release_commit_with_mock() (
  write_changelog
  git() { mock_release_commit_git "$@"; }
  assert_release_commit
)

assert_release_commit_without_main() (
  write_changelog
  git() {
    if [ "$1" = merge-base ]; then return 1; fi
    mock_release_commit_git "$@"
  }
  assert_release_commit
)

assert_release_commit_with_bad_original_tree() (
  write_changelog
  git() {
    if [ "$*" = "rev-parse ${EXPECTED_RELEASE_PR_HEAD}^{tree}" ]; then
      printf '%s\n' 0000000000000000000000000000000000000000
      return 0
    fi
    mock_release_commit_git "$@"
  }
  assert_release_commit
)

assert_release_commit_with_bad_original_parent() (
  write_changelog
  git() {
    if [ "$*" = "show -s --format=%P ${EXPECTED_RELEASE_PR_HEAD}" ]; then
      printf '%s\n' 0000000000000000000000000000000000000000
      return 0
    fi
    mock_release_commit_git "$@"
  }
  assert_release_commit
)

test_authorization() {
  local output="$TEST_TMP/authorization.out"
  (
    gh() {
      [ "$1 $2" = "api repos/7K-Inari/inari-agent/collaborators/release-maintainer/permission" ] || return 1
      [ "$3 $4" = "--jq .permission" ] || return 1
      echo admin
    }
    GITHUB_EVENT_NAME=workflow_dispatch
    GITHUB_REF=refs/heads/main
    GITHUB_REPOSITORY=7K-Inari/inari-agent
    GITHUB_TRIGGERING_ACTOR=release-maintainer
    CONFIRMATION=$EXPECTED_CONFIRMATION
    assert_dispatch_authorized
  ) >"$output"

  expect_failure "wrong confirmation" bash -c "
    source '$HELPER'
    gh() { echo admin; }
    GITHUB_EVENT_NAME=workflow_dispatch
    GITHUB_REF=refs/heads/main
    GITHUB_REPOSITORY=7K-Inari/inari-agent
    GITHUB_TRIGGERING_ACTOR=release-maintainer
    CONFIRMATION='PUBLISH v0.7.2'
    assert_dispatch_authorized
  "

  expect_failure "writer is not maintainer" bash -c "
    source '$HELPER'
    gh() { echo write; }
    GITHUB_EVENT_NAME=workflow_dispatch
    GITHUB_REF=refs/heads/main
    GITHUB_REPOSITORY=7K-Inari/inari-agent
    GITHUB_TRIGGERING_ACTOR=release-maintainer
    CONFIRMATION=\$EXPECTED_CONFIRMATION
    assert_dispatch_authorized
  "

  expect_failure "push cannot use dispatch recovery" bash -c "
    source '$HELPER'
    gh() { echo admin; }
    GITHUB_EVENT_NAME=push
    GITHUB_REF=refs/heads/main
    GITHUB_REPOSITORY=7K-Inari/inari-agent
    GITHUB_TRIGGERING_ACTOR=release-maintainer
    CONFIRMATION=\$EXPECTED_CONFIRMATION
    assert_dispatch_authorized
  "
}

test_pr_evidence() {
  validate_source_pr_json "$(source_pr_json)"
  validate_release_pr_json "$(release_pr_json)" false
  validate_original_release_checks_json "$(original_release_check_runs_json)"

  local missing_check
  missing_check=$(source_pr_json | jq 'del(.statusCheckRollup[] | select(.name == "kind-e2e"))')
  expect_failure "source PR missing kind-e2e" validate_source_pr_json "$missing_check"

  local wrong_merge
  wrong_merge=$(source_pr_json | jq '.mergeCommit.oid = "0000000000000000000000000000000000000000"')
  expect_failure "source PR wrong merge" validate_source_pr_json "$wrong_merge"

  local merged_release_pr
  merged_release_pr=$(release_pr_json | jq '.state = "MERGED" | .mergeCommit = {oid:"f5ba2e49bec00cb4cc08f554ca63424208ce578b"} | .mergedAt = "now"')
  expect_failure "release PR must remain unmerged" validate_release_pr_json "$merged_release_pr" false
  expect_failure "merged release PR must remain invalid on resume" validate_release_pr_json "$merged_release_pr" true

  # The current release-please head is mutable later-release state. Neither its
  # SHA nor its empty rollup is evidence for the fixed v0.7.2 release.
  local changed_head
  changed_head=$(release_pr_json | jq '.headRefOid = "1111111111111111111111111111111111111111"')
  validate_release_pr_json "$changed_head" false
  validate_release_pr_json "$changed_head" true

  local closed_resume
  closed_resume=$(jq '.state = "CLOSED"' <<<"$changed_head")
  expect_failure "initial release PR must be open" validate_release_pr_json "$closed_resume" false
  validate_release_pr_json "$closed_resume" true

  local wrong_branch
  wrong_branch=$(release_pr_json | jq '.headRefName = "arbitrary-source"')
  expect_failure "current PR must remain on release-please branch" validate_release_pr_json "$wrong_branch" false

  local wrong_base
  wrong_base=$(release_pr_json | jq '.baseRefName = "other"')
  expect_failure "current PR must target main" validate_release_pr_json "$wrong_base" false
  expect_failure "initial current PR must remain autorelease pending" validate_release_pr_json \
    "$(release_pr_json | jq '.labels = []')" false

  local historical_checks
  historical_checks=$(original_release_check_runs_json)
  expect_failure "original head missing historical kind-e2e" validate_original_release_checks_json \
    "$(jq 'del(.check_runs[] | select(.name == "kind-e2e"))' <<<"$historical_checks")"
  expect_failure "original head wrong historical check conclusion" validate_original_release_checks_json \
    "$(jq '(.check_runs[] | select(.name == "test") | .conclusion) = "failure"' <<<"$historical_checks")"
  expect_failure "historical check from another head is not evidence" validate_original_release_checks_json \
    "$(jq '(.check_runs[] | select(.name == "lint") | .head_sha) = "0000000000000000000000000000000000000000"' <<<"$historical_checks")"
  expect_failure "duplicate historical check is ambiguous" validate_original_release_checks_json \
    "$(jq '.check_runs += [.check_runs[] | select(.name == "build")]' <<<"$historical_checks")"
}

test_recovery_run_evidence() {
  local valid
  valid=$(qualifying_recovery_run_json)
  validate_recovery_run_json "$valid" \
    "$EXPECTED_PRIOR_RECOVERY_RUN_ID" "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT"

  expect_failure "unknown run ID" validate_recovery_run_json \
    "$(jq '.id = 0' <<<"$valid")" \
    "$EXPECTED_PRIOR_RECOVERY_RUN_ID" "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT"
  expect_failure "unknown run head" validate_recovery_run_json \
    "$(jq '.head_sha = "0000000000000000000000000000000000000000"' <<<"$valid")" \
    "$EXPECTED_PRIOR_RECOVERY_RUN_ID" "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT"
  expect_failure "push run is not recovery provenance" validate_recovery_run_json \
    "$(jq '.event = "push"' <<<"$valid")" \
    "$EXPECTED_PRIOR_RECOVERY_RUN_ID" "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT"
  expect_failure "non-main run is not recovery provenance" validate_recovery_run_json \
    "$(jq '.head_branch = "feature/recovery"' <<<"$valid")" \
    "$EXPECTED_PRIOR_RECOVERY_RUN_ID" "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT"
  expect_failure "non-release workflow is not recovery provenance" validate_recovery_run_json \
    "$(jq '.path = ".github/workflows/ci.yaml"' <<<"$valid")" \
    "$EXPECTED_PRIOR_RECOVERY_RUN_ID" "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT"
  expect_failure "other repository run is not recovery provenance" validate_recovery_run_json \
    "$(jq '.repository.full_name = "other/repository"' <<<"$valid")" \
    "$EXPECTED_PRIOR_RECOVERY_RUN_ID" "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT"
  expect_failure "other head repository run is not recovery provenance" validate_recovery_run_json \
    "$(jq '.head_repository.full_name = "other/repository"' <<<"$valid")" \
    "$EXPECTED_PRIOR_RECOVERY_RUN_ID" "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT"
  expect_failure "malformed run JSON" validate_recovery_run_json \
    'not-json' "$EXPECTED_PRIOR_RECOVERY_RUN_ID" "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT"

  # Local verification resolves RUN_ID through the same strict run evidence;
  # it never trusts an arbitrary supplied SHA or non-main/non-release run.
  (
    GITHUB_SHA=1111111111111111111111111111111111111111
    RUN_ID=999
    curl() {
      qualifying_recovery_run_json | jq --arg sha 2222222222222222222222222222222222222222 \
        '.id = 999 | .head_sha = $sha'
    }
    assert_eq 2222222222222222222222222222222222222222 "$(slsa_workflow_sha)" "local RUN_ID workflow SHA"
  )
  expect_failure "local RUN_ID rejects push evidence" bash -c "
    source '$HELPER'
    GITHUB_SHA=
    RUN_ID=999
    curl() { qualifying_recovery_run_json | jq '.id = 999 | .event = \"push\"'; }
    slsa_workflow_sha
  "
  expect_failure "local RUN_ID API failure" bash -c "
    source '$HELPER'
    GITHUB_SHA=
    RUN_ID=999
    curl() { echo 'API unavailable' >&2; return 1; }
    slsa_workflow_sha
  "
}

test_notes_and_release_validation() {
  write_changelog
  grep -Fq '## [0.7.2]' "$TEST_TMP/notes.md" || fail "notes heading missing"
  grep -Fq '#103' "$TEST_TMP/notes.md" || fail "notes omit #103"
  grep -Fq '#110' "$TEST_TMP/notes.md" || fail "notes omit #110"
  if grep -Fq 'older change' "$TEST_TMP/notes.md"; then
    fail "notes include another release"
  fi

  validate_remote_release_json "$(valid_tag_json)" "$(valid_release_json)" "$TEST_TMP/notes.md"
  expect_failure "wrong tag target" validate_remote_release_json \
    "$(valid_tag_json | jq '.object.sha = "0000000000000000000000000000000000000000"')" \
    "$(valid_release_json)" "$TEST_TMP/notes.md"
  expect_failure "draft release" validate_remote_release_json \
    "$(valid_tag_json)" "$(valid_release_json | jq '.draft = true')" "$TEST_TMP/notes.md"
  expect_failure "wrong notes" validate_remote_release_json \
    "$(valid_tag_json)" "$(valid_release_json | jq '.body = "wrong"')" "$TEST_TMP/notes.md"
}

# Install a gh function backed by files so tests can model a mutating API call
# followed by an independent read-back. The log proves create is never retried.
install_release_gh_mock() {
  local state=$1 mode=$2
  gh() {
    if [ "$1" = release ] && [ "$2" = create ]; then
      printf '%s\n' "$*" >>"$state/create.log"
      if [ "$mode" = 502-ambiguous ]; then
        return 1
      fi
      valid_tag_json >"$state/tag.json"
      valid_release_json >"$state/release.json"
      if [ "$mode" = 502-created ]; then
        return 1
      fi
      return 0
    fi
    return 1
  }
  refresh_release_state() {
    if [ -f "$state/tag.json" ]; then
      TAG_EXISTS=true
      TAG_JSON=$(cat "$state/tag.json")
    else
      TAG_EXISTS=false
      TAG_JSON=
    fi
    if [ -f "$state/release.json" ]; then
      RELEASE_EXISTS=true
      RELEASE_JSON=$(cat "$state/release.json")
    else
      RELEASE_EXISTS=false
      RELEASE_JSON=
    fi
  }
  preflight() { :; }
}

run_ensure_release() {
  local state=$1 mode=$2
  (
    cd "$TEST_TMP"
    install_release_gh_mock "$state" "$mode"
    RUNNER_TEMP="$state"
    ensure_release
  )
}

test_release_state_machine() {
  write_changelog

  local state="$TEST_TMP/release-new"
  mkdir -p "$state"
  run_ensure_release "$state" success
  assert_eq 1 "$(wc -l <"$state/create.log")" "new release create count"
  assert_file_contains "$state/create.log" --target
  assert_file_contains "$state/create.log" "$EXPECTED_RELEASE_COMMIT"
  assert_file_contains "$state/create.log" --latest

  state="$TEST_TMP/release-tag-only"
  mkdir -p "$state"
  valid_tag_json >"$state/tag.json"
  run_ensure_release "$state" success
  assert_eq 1 "$(wc -l <"$state/create.log")" "tag-only release create count"
  assert_file_contains "$state/create.log" --verify-tag

  state="$TEST_TMP/release-existing"
  mkdir -p "$state"
  valid_tag_json >"$state/tag.json"
  valid_release_json >"$state/release.json"
  run_ensure_release "$state" success
  [ ! -e "$state/create.log" ] || fail "existing release was created again"

  state="$TEST_TMP/release-502-created"
  mkdir -p "$state"
  run_ensure_release "$state" 502-created
  assert_eq 1 "$(wc -l <"$state/create.log")" "ambiguous create must reconcile once"

  state="$TEST_TMP/release-502-ambiguous"
  mkdir -p "$state"
  expect_failure "ambiguous create without read-back proof" run_ensure_release "$state" 502-ambiguous
  assert_eq 1 "$(wc -l <"$state/create.log")" "ambiguous create must not retry"
}

test_image_validation() {
  local index
  index=$(jq -n '{manifests:[
    {platform:{os:"linux",architecture:"amd64"}},
    {platform:{os:"linux",architecture:"arm64"}},
    {platform:{os:"unknown",architecture:"unknown"}}
  ]}')
  validate_image_index_json "$index"
  expect_failure "missing arm64" validate_image_index_json \
    "$(echo "$index" | jq 'del(.manifests[] | select(.platform.architecture == "arm64"))')"
  expect_failure "duplicate amd64 is ambiguous" validate_image_index_json \
    "$(echo "$index" | jq '.manifests += [.manifests[] | select(.platform.architecture == "amd64")]')"
  expect_failure "duplicate arm64 is ambiguous" validate_image_index_json \
    "$(echo "$index" | jq '.manifests += [.manifests[] | select(.platform.architecture == "arm64")]')"
  expect_failure "extra Linux platform is rejected" validate_image_index_json \
    "$(echo "$index" | jq '.manifests += [{platform:{os:"linux",architecture:"s390x"}}]')"
  expect_failure "unexpected non-Linux runtime platform is rejected" validate_image_index_json \
    "$(echo "$index" | jq '.manifests += [{platform:{os:"darwin",architecture:"arm64"}}]')"
  expect_failure "malformed attestation platform is rejected" validate_image_index_json \
    "$(echo "$index" | jq '.manifests += [{platform:{os:"unknown",architecture:"amd64"}}]')"

  local config
  config=$(jq -n --arg sha "$EXPECTED_RELEASE_COMMIT" '{config:{Labels:{"org.opencontainers.image.revision":$sha}}}')
  validate_image_config_json "$config"
  expect_failure "wrong image source revision" validate_image_config_json \
    "$(echo "$config" | jq '.config.Labels["org.opencontainers.image.revision"] = "bad"')"

  local output="$TEST_TMP/image-output"
  (
    crane() {
      echo "manifest unknown" >&2
      return 1
    }
    GITHUB_OUTPUT="$output"
    image_state
  )
  assert_eq false "$(grep '^exists=' "$output" | cut -d= -f2)" "missing image state"

  local digest=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
  local expected_index="$index" expected_config="$config" expected_digest="$digest"
  output="$TEST_TMP/image-existing-output"
  (
    crane() {
      case "$1" in
        digest) echo "$expected_digest" ;;
        manifest) echo "$expected_index" ;;
        config) echo "$expected_config" ;;
        *) return 1 ;;
      esac
    }
    GITHUB_OUTPUT="$output"
    image_state
  )
  assert_eq true "$(grep '^exists=' "$output" | cut -d= -f2)" "existing image state"
  assert_file_contains "$output" "$digest"

  if (
    crane() {
      case "$1" in
        digest)
          if [[ "$*" = *':latest' ]]; then
            echo sha256:1111111111111111111111111111111111111111111111111111111111111111
          else
            echo "$expected_digest"
          fi
          ;;
        manifest) echo "$expected_index" ;;
        config) echo "$expected_config" ;;
      esac
    }
    GITHUB_OUTPUT="$TEST_TMP/image-wrong-latest-output"
    image_state
  ) >"$TEST_TMP/image-wrong-latest.log" 2>&1; then
    fail "different latest digest was accepted"
  fi
}

test_slsa_validation() {
  local digest=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
  local workflow=1111111111111111111111111111111111111111
  local statement
  statement=$(jq -n --arg image "$EXPECTED_IMAGE" --arg digest "${digest#sha256:}" --arg workflow "$workflow" --arg builder "$SLSA_GENERATOR_IDENTITY" '[{
    subject:[{name:$image,digest:{sha256:$digest}}],
    predicate:{
      builder:{id:$builder},
      invocation:{configSource:{
        uri:"git+https://github.com/7K-Inari/inari-agent@refs/heads/main.git",
        digest:{sha1:$workflow},
        entryPoint:".github/workflows/release.yml"
      }}
    }
  }]')
  validate_slsa_statements_json "$statement" "$digest" "$workflow"
  expect_failure "SLSA wrong workflow source" validate_slsa_statements_json \
    "$(echo "$statement" | jq '.[0].predicate.invocation.configSource.digest.sha1 = "0000000000000000000000000000000000000000"')" \
    "$digest" "$workflow"
  expect_failure "SLSA wrong subject" validate_slsa_statements_json "$statement" \
    sha256:1111111111111111111111111111111111111111111111111111111111111111 "$workflow"
  expect_failure "SLSA wrong generator" validate_slsa_statements_json \
    "$(jq '.[0].predicate.builder.id = "https://example.invalid/untrusted-builder"' <<<"$statement")" \
    "$digest" "$workflow"
  expect_failure "SLSA generator suffix is not the pinned builder" validate_slsa_statements_json \
    "$(jq --arg builder "${SLSA_GENERATOR_IDENTITY}.evil" '.[0].predicate.builder.id = $builder' <<<"$statement")" \
    "$digest" "$workflow"
  expect_failure "SLSA tag ref is not the exact pinned generator SHA" validate_slsa_statements_json \
    "$(jq --arg builder "${SLSA_GENERATOR_IDENTITY%@*}@refs/tags/v2.1.0" '.[0].predicate.builder.id = $builder' <<<"$statement")" \
    "$digest" "$workflow"
  expect_failure "SLSA generator path lookalike is rejected" validate_slsa_statements_json \
    "$(jq --arg builder "${SLSA_GENERATOR_IDENTITY/.yml@/.yml.evil@}" '.[0].predicate.builder.id = $builder' <<<"$statement")" \
    "$digest" "$workflow"
  expect_failure "SLSA generator ref suffix is rejected" validate_slsa_statements_json \
    "$(jq --arg builder "${SLSA_GENERATOR_IDENTITY}deadbeef" '.[0].predicate.builder.id = $builder' <<<"$statement")" \
    "$digest" "$workflow"
  expect_failure "SLSA wrong repository" validate_slsa_statements_json \
    "$(jq '.[0].predicate.invocation.configSource.uri = "git+https://github.com/other/repository@refs/heads/main"' <<<"$statement")" \
    "$digest" "$workflow"

  local error_file="$TEST_TMP/attestation-absence-error"
  wrong_issuer_attestation_error >"$error_file"
  expect_failure "wrong issuer is not attestation absence" attestation_error_indicates_absence "$error_file"
  wrong_identity_attestation_error >"$error_file"
  expect_failure "wrong identity is not attestation absence" attestation_error_indicates_absence "$error_file"

  # Real cosign v2.2.3 legacy absence includes a trailing colon and main.go
  # prefix. The v3 bare form uses Error/error during command execution prefixes.
  printf 'Error: no matching attestations: \nmain.go:74: error during command execution: no matching attestations: \n' >"$error_file"
  attestation_error_indicates_absence "$error_file" || fail "legacy bare absence was rejected"
  printf 'Error: no matching attestations\nerror during command execution: no matching attestations\n' >"$error_file"
  attestation_error_indicates_absence "$error_file" || fail "current bare absence was rejected"
  printf 'Error: no attestations found\n' >"$error_file"
  attestation_error_indicates_absence "$error_file" || fail "no-attestations-found absence was rejected"
  printf 'attestation not found\n' >"$error_file"
  attestation_error_indicates_absence "$error_file" || fail "attestation-not-found absence was rejected"
  printf 'Error: none of the attestations matched the predicate type: spdxjson, found: https://sigstore.dev/cosign/sign/v1\n' >"$error_file"
  attestation_error_indicates_absence "$error_file" || fail "explicit predicate absence was rejected"
  printf 'Error: none of the attestations matched the predicate type: slsaprovenance, found: https://sigstore.dev/cosign/sign/v1,https://spdx.dev/Document\n' >"$error_file"
  attestation_error_indicates_absence "$error_file" || fail "predicate URI list absence was rejected"
  printf 'Error: none of the attestations matched the predicate type: spdxjson; failed to verify certificate identity\n' >"$error_file"
  expect_failure "same-line predicate/identity error is rejected" attestation_error_indicates_absence "$error_file"
  printf 'Error: none of the attestations matched the predicate type: spdxjson, found: https://sigstore.dev/cosign/sign/v1; authentication failed\n' >"$error_file"
  expect_failure "same-line predicate/auth suffix is rejected" attestation_error_indicates_absence "$error_file"
  printf 'Error: no matching attestations: registry unavailable\n' >"$error_file"
  expect_failure "bare absence prefix with error explanation is rejected" attestation_error_indicates_absence "$error_file"
  printf 'Error: no matching attestations\nregistry unavailable\n' >"$error_file"
  expect_failure "bare absence mixed with registry error is rejected" attestation_error_indicates_absence "$error_file"
  printf 'Error: none of the attestations matched the predicate type: spdxjson\nregistry unavailable\n' >"$error_file"
  expect_failure "predicate absence mixed with registry error is rejected" attestation_error_indicates_absence "$error_file"
  printf 'registry unavailable\nError: none of the attestations matched the predicate type: spdxjson, found: https://sigstore.dev/cosign/sign/v1\n' >"$error_file"
  expect_failure "reverse registry/predicate mixed error is rejected" attestation_error_indicates_absence "$error_file"
  : >"$error_file"
  expect_failure "empty stderr is not absence" attestation_error_indicates_absence "$error_file"
}

valid_go_download_json() {
  jq -n '{
    Version:"v0.7.2",
    Origin:{Hash:"f5ba2e49bec00cb4cc08f554ca63424208ce578b",Ref:"refs/tags/v0.7.2"},
    Sum:"h1:abcdefABCDEF0123456789+/=",
    GoModSum:"h1:1234567890abcdefABCDEF+/="
  }'
}

test_go_verification() {
  validate_go_download_json "$(valid_go_download_json)"
  validate_go_download_json "$(valid_go_download_json | jq '.Origin.Ref = "refs/heads/main"')"
  validate_go_download_json "$(valid_go_download_json | jq '.Origin.Ref = "refs/recovery/reviewed"')"
  expect_failure "Go wrong hash" validate_go_download_json \
    "$(valid_go_download_json | jq '.Origin.Hash = "0000000000000000000000000000000000000000"')"
  expect_failure "Go wrong version" validate_go_download_json \
    "$(valid_go_download_json | jq '.Version = "v0.7.3"')"
  expect_failure "Go malformed ref" validate_go_download_json \
    "$(valid_go_download_json | jq '.Origin.Ref = "main"')"
  expect_failure "Go missing checksum" validate_go_download_json \
    "$(valid_go_download_json | jq '.Sum = ""')"
  expect_failure "Go missing go.mod checksum" validate_go_download_json \
    "$(valid_go_download_json | jq 'del(.GoModSum)')"
}

test_immutable_checkout() {
  (
    git() {
      case "$*" in
        'rev-parse HEAD') echo "$EXPECTED_RELEASE_COMMIT" ;;
        'rev-parse HEAD^{tree}') echo "$EXPECTED_RELEASE_TREE" ;;
        *) return 1 ;;
      esac
    }
    assert_immutable_checkout
  )
  expect_failure "wrong checkout commit" bash -c "
    source '$HELPER'
    git() {
      case \"\$*\" in
        'rev-parse HEAD') echo 0000000000000000000000000000000000000000 ;;
        'rev-parse HEAD^{tree}') echo '$EXPECTED_RELEASE_TREE' ;;
      esac
    }
    assert_immutable_checkout
  "
}

export TEST_TMP
export -f source_pr_json release_pr_json six_checks_json original_release_check_runs_json valid_tag_json valid_release_json
export -f sbom_statement_json attestation_output_json wrong_issuer_attestation_error wrong_identity_attestation_error qualifying_recovery_run_json

test_extended_contract_surface() {
  declare -F validate_tag_json >/dev/null || fail "validate_tag_json is not implemented"
  declare -F normal_release_outputs >/dev/null || fail "normal_release_outputs is not implemented"
  declare -F provenance_state >/dev/null || fail "provenance_state is not implemented"
  declare -F reconcile_install_asset >/dev/null || fail "reconcile_install_asset is not implemented"
  declare -F reconcile_chart >/dev/null || fail "reconcile_chart is not implemented"
  declare -F reconcile_manifests >/dev/null || fail "reconcile_manifests is not implemented"
  declare -F verify_publication >/dev/null || fail "verify_publication is not implemented"
}

test_preflight_conflict_guards() {
  assert_release_commit_with_mock
  expect_failure "rewritten main loses release containment" assert_release_commit_without_main
  expect_failure "original release PR tree is immutable" assert_release_commit_with_bad_original_tree
  expect_failure "original release PR parent is immutable" assert_release_commit_with_bad_original_parent

  expect_failure "existing Release requires recovery history" bash -c "
    source '$HELPER'
    assert_dispatch_authorized() { :; }
    assert_release_commit() { :; }
    git() { :; }
    source_pr=\$(cat /dev/null)
    gh() {
      case \"\$*\" in
        'pr view 110 '*) source_pr_json ;;
        'pr view 106 '*) release_pr_json ;;
        'api repos/7K-Inari/inari-agent/actions/runs?head_sha='*) echo '{\"total_count\":0}' ;;
        *) return 1 ;;
      esac
    }
    refresh_release_state() {
      TAG_EXISTS=true
      RELEASE_EXISTS=true
      TAG_JSON=\$(valid_tag_json)
      RELEASE_JSON=\$(valid_release_json)
    }
    prior_recovery_attempt() { return 1; }
    preflight
  "

  # After this run's finalize-release succeeds, its exact Release is valid
  # same-run state, not an unexplained preexisting artifact. A rewritten current
  # head and empty old-commit PR association must not affect original evidence.
  # The deliberately failing prior-history stub proves that path is not consulted.
  bash -c "
    source '$HELPER'
    assert_dispatch_authorized() { :; }
    assert_release_commit() { :; }
    git() { :; }
    gh() {
      case \"\$*\" in
        'pr view 110 '*) source_pr_json ;;
        'pr view 106 '*) release_pr_json | jq '.headRefOid = \"1111111111111111111111111111111111111111\"' ;;
        'api repos/7K-Inari/inari-agent/actions/runs?head_sha='*) echo '{\"total_count\":0}' ;;
        'api repos/7K-Inari/inari-agent/commits/da731ee0d729ee97bc3b50802507704a0abded59/check-runs?per_page=100') original_release_check_runs_json ;;
        'api repos/7K-Inari/inari-agent/commits/da731ee0d729ee97bc3b50802507704a0abded59/pulls') echo '[]' ;;
        *) return 1 ;;
      esac
    }
    refresh_release_state() {
      TAG_EXISTS=true
      RELEASE_EXISTS=true
      TAG_JSON=\$(valid_tag_json)
      RELEASE_JSON=\$(valid_release_json)
    }
    assert_current_release_valid() { :; }
    prior_recovery_attempt() { return 1; }
    assert_no_newer_stable_release() { :; }
    assert_no_orphaned_artifacts() { :; }
    RECOVERY_FINALIZED=success
    preflight
  " || fail "same-run finalized Release was rejected without prior history"

  # A genuinely preexisting Release still needs prior recovery provenance. A
  # closed-unmerged current PR is resumable, while historical da731ee check-runs
  # remain authoritative and its empty commit association is never consulted.
  bash -c "
    source '$HELPER'
    assert_dispatch_authorized() { :; }
    assert_release_commit() { :; }
    git() { :; }
    gh() {
      case \"\$*\" in
        'pr view 110 '*) source_pr_json ;;
        'pr view 106 '*) release_pr_json | jq '.state = \"CLOSED\" | .headRefOid = \"1111111111111111111111111111111111111111\"' ;;
        'api repos/7K-Inari/inari-agent/actions/runs?head_sha='*) echo '{\"total_count\":0}' ;;
        'api repos/7K-Inari/inari-agent/commits/da731ee0d729ee97bc3b50802507704a0abded59/check-runs?per_page=100') original_release_check_runs_json ;;
        'api repos/7K-Inari/inari-agent/commits/da731ee0d729ee97bc3b50802507704a0abded59/pulls') echo '[]' ;;
        *) return 1 ;;
      esac
    }
    refresh_release_state() {
      TAG_EXISTS=true
      RELEASE_EXISTS=true
      TAG_JSON=\$(valid_tag_json)
      RELEASE_JSON=\$(valid_release_json)
    }
    assert_current_release_valid() { :; }
    prior_recovery_attempt() { return 0; }
    assert_no_newer_stable_release() { :; }
    assert_no_orphaned_artifacts() { :; }
    preflight
  " || fail "closed-unmerged resume with provenance and historical checks was rejected"

  # A historical-check API failure is not absence. Run in an independent Bash
  # process so errexit has the same semantics as the workflow helper invocation.
  expect_failure "historical check API failure blocks Release creation" bash -c "
    source '$HELPER'
    assert_dispatch_authorized() { :; }
    assert_release_commit() { :; }
    git() { :; }
    refresh_release_state() {
      TAG_EXISTS=false
      RELEASE_EXISTS=false
      TAG_JSON=
      RELEASE_JSON=
    }
    gh() {
      case \"\$*\" in
        'pr view 110 '*) source_pr_json ;;
        'pr view 106 '*) release_pr_json ;;
        'api repos/7K-Inari/inari-agent/actions/runs?head_sha='*) echo '{\"total_count\":0}' ;;
        'api repos/7K-Inari/inari-agent/commits/da731ee0d729ee97bc3b50802507704a0abded59/check-runs?per_page=100')
          echo 'historical check API 500' >&2
          return 1
          ;;
        'release create'*)
          echo create >>'$TEST_TMP/historical-check-api-create.log'
          return 0
          ;;
        *) return 1 ;;
      esac
    }
    ensure_release
  "
  [ ! -e "$TEST_TMP/historical-check-api-create.log" ] ||
    fail "historical check API failure allowed a Release mutation"

  expect_failure "newer stable release blocks latest recovery" bash -c "
    source '$HELPER'
    gh() {
      case \"\$*\" in
        'api repos/7K-Inari/inari-agent/releases?per_page=100')
          echo '[{\"tag_name\":\"v0.7.3\",\"draft\":false,\"prerelease\":false}]'
          ;;
        'api --paginate --slurp repos/7K-Inari/inari-agent/git/matching-refs/tags/v?per_page=100') echo '[[]]' ;;
        *) return 1 ;;
      esac
    }
    assert_no_newer_stable_release
  "

  expect_failure "newer stable tag without Release blocks latest recovery" bash -c "
    source '$HELPER'
    gh() {
      case \"\$*\" in
        'api repos/7K-Inari/inari-agent/releases?per_page=100') echo '[]' ;;
        'api --paginate --slurp repos/7K-Inari/inari-agent/git/matching-refs/tags/v?per_page=100')
          echo '[[{\"ref\":\"refs/tags/v0.7.3\"}]]'
          ;;
        *) return 1 ;;
      esac
    }
    assert_no_newer_stable_release
  "

  bash -c "
    source '$HELPER'
    gh() {
      case \"\$*\" in
        'api repos/7K-Inari/inari-agent/releases?per_page=100')
          echo '[{\"tag_name\":\"v0.7.2\",\"draft\":false,\"prerelease\":false}]'
          ;;
        'api --paginate --slurp repos/7K-Inari/inari-agent/git/matching-refs/tags/v?per_page=100')
          echo '[[{\"ref\":\"refs/tags/v0.7.2\"},{\"ref\":\"refs/tags/v0.7.2-edge\"}]]'
          ;;
        *) return 1 ;;
      esac
    }
    assert_no_newer_stable_release
  " || fail "current stable release/tag or prerelease tag was rejected"

  expect_failure "orphan image is rejected" bash -c "
    source '$HELPER'
    RELEASE_EXISTS=false
    package_tag_present() { return 0; }
    assert_no_orphaned_artifacts
  "

  expect_failure "package API errors are not absence" bash -c "
    source '$HELPER'
    RELEASE_EXISTS=false
    package_tag_present() { return 1; }
    assert_no_orphaned_artifacts
  "

  bash -c "
    source '$HELPER'
    api_optional() { return 2; }
    if package_tag_present inari-agent v0.7.2; then
      exit 1
    else
      status=\$?
    fi
    [ \"\$status\" -eq 2 ]
  " || fail "404 package absence did not preserve status 2"

  bash -c "
    source '$HELPER'
    api_optional() { return 1; }
    if package_tag_present inari-agent v0.7.2; then
      exit 1
    else
      status=\$?
    fi
    [ \"\$status\" -eq 1 ]
  " || fail "package API failure did not preserve status 1"

  expect_failure "original commit workflow run requires review" bash -c "
    source '$HELPER'
    assert_dispatch_authorized() { :; }
    assert_release_commit() { :; }
    git() { :; }
    gh() {
      case \"\$*\" in
        'pr view 110 '*) source_pr_json ;;
        'pr view 106 '*) release_pr_json ;;
        'api repos/7K-Inari/inari-agent/actions/runs?head_sha='*) echo '{\"total_count\":1}' ;;
        *) return 1 ;;
      esac
    }
    preflight
  "
}

assert_api_optional_failure_status() (
  local expected=$1 message=$2
  local output="$TEST_TMP/api-optional.out" status
  gh() { printf '%s\n' "$message" >&2; return 1; }
  if api_optional repos/7K-Inari/inari-agent/example "$output" 2>/dev/null; then
    status=0
  else
    status=$?
  fi
  assert_eq "$expected" "$status" "api_optional status for [$message]"
)

test_missing_object_error_classification() {
  assert_api_optional_failure_status 2 'gh: Not Found (HTTP 404)'
  assert_api_optional_failure_status 2 'gh: Package not found. (HTTP 404)'
  assert_api_optional_failure_status 1 'Not Found'
  assert_api_optional_failure_status 1 'authentication failed while resolving HTTP 404'
  assert_api_optional_failure_status 1 'gh: authentication failed (HTTP 404)'
  assert_api_optional_failure_status 1 'gh: Resource not accessible by integration (HTTP 404)'
  assert_api_optional_failure_status 1 $'gh: Not Found (HTTP 404)\ngh: Resource not accessible by integration (HTTP 403)'
  assert_api_optional_failure_status 1 $'gh: Resource not accessible by integration (HTTP 403)\ngh: Not Found (HTTP 404)'
  assert_api_optional_failure_status 1 'gh: Not Found (HTTP 404); authentication failed'
  assert_api_optional_failure_status 1 'authentication failed: gh: Not Found (HTTP 404)'
  assert_api_optional_failure_status 1 'gh: HTTP 401: Requires authentication'
  assert_api_optional_failure_status 1 'gh: Resource not accessible by integration (HTTP 403)'
  assert_api_optional_failure_status 1 'gh: HTTP 500: internal failure'

  local error="$TEST_TMP/missing-object-error"
  printf 'no assets to download\n' >"$error"
  install_asset_error_indicates_absence "$error" || fail "real zero-asset gh response was rejected"
  printf 'no assets match\n' >"$error"
  install_asset_error_indicates_absence "$error" || fail "targeted gh asset absence was rejected"
  printf 'no matching assets\n' >"$error"
  install_asset_error_indicates_absence "$error" || fail "matching-asset gh absence was rejected"
  printf 'Not Found\n' >"$error"
  expect_failure "generic install Not Found is not asset absence" install_asset_error_indicates_absence "$error"
  printf 'HTTP 404\n' >"$error"
  expect_failure "install HTTP 404 is not an asset pattern miss" install_asset_error_indicates_absence "$error"
  printf 'no assets to download\nHTTP 403: forbidden\n' >"$error"
  expect_failure "mixed install absence/auth error fails closed" install_asset_error_indicates_absence "$error"

  printf 'Error: failed to perform "FetchReference" on source: ghcr.io/7k-inari/charts/inari-agent:0.7.2: not found\n' >"$error"
  chart_error_indicates_absence "$error" || fail "real Helm v4 chart absence was rejected"
  printf 'Error: ghcr.io/7k-inari/charts/inari-agent:0.7.2: MANIFEST_UNKNOWN: manifest unknown\n' >"$error"
  chart_error_indicates_absence "$error" || fail "registry chart manifest absence was rejected"
  printf 'Error: failed to perform "Pull" on source: ghcr.io/7k-inari/charts/inari-agent:0.7.2: MANIFEST_UNKNOWN: manifest unknown; map[Tag:0.7.2]\n' >"$error"
  chart_error_indicates_absence "$error" || fail "registry chart map absence was rejected"
  printf 'not found\n' >"$error"
  expect_failure "generic chart not-found is not absence" chart_error_indicates_absence "$error"
  printf 'Error: failed to perform "FetchReference" on source: ghcr.io/other/charts/inari-agent:0.7.2: not found\n' >"$error"
  expect_failure "other chart not-found is not release absence" chart_error_indicates_absence "$error"
  printf 'Error: failed to perform "FetchReference" on source: ghcr.io/7k-inari/charts/inari-agent:0.7.2: unauthorized\n' >"$error"
  expect_failure "chart auth error is not absence" chart_error_indicates_absence "$error"
  printf 'Error: failed to perform "FetchReference" on source: ghcr.io/7k-inari/charts/inari-agent:0.7.2: not found\nHTTP 403: forbidden\n' >"$error"
  expect_failure "mixed chart absence/auth error fails closed" chart_error_indicates_absence "$error"
  printf 'HTTP 403: forbidden\nError: failed to perform "FetchReference" on source: ghcr.io/7k-inari/charts/inari-agent:0.7.2: not found\n' >"$error"
  expect_failure "reverse mixed chart auth/absence error fails closed" chart_error_indicates_absence "$error"
  printf 'Error: unauthorized while reading ghcr.io/7k-inari/charts/inari-agent:0.7.2: MANIFEST_UNKNOWN: manifest unknown\n' >"$error"
  expect_failure "same-line chart auth/manifest error fails closed" chart_error_indicates_absence "$error"
  printf 'Error: ghcr.io/7k-inari/charts/inari-agent:0.7.2: MANIFEST_UNKNOWN: manifest unknown; authentication failed\n' >"$error"
  expect_failure "same-line chart manifest/auth suffix fails closed" chart_error_indicates_absence "$error"
}

test_signature_and_sbom_state() {
  local output="$TEST_TMP/signature-output"
  local digest=sha256:849477b8c34a5c437b0a0d2dd61a64a407e86463e4bde3f3720c34763445af1c
  local statement verified_output
  statement=$(sbom_statement_json "$digest")
  verified_output=$(attestation_output_json "$statement")

  (
    cosign() { return 0; }
    GITHUB_OUTPUT="$output"
    signature_state sha256:abc
  )
  assert_eq true "$(grep '^exists=' "$output" | cut -d= -f2)" "valid signature state"

  output="$TEST_TMP/signature-missing-output"
  (
    cosign() { echo 'no matching signatures' >&2; return 1; }
    GITHUB_OUTPUT="$output"
    signature_state sha256:abc
  )
  assert_eq false "$(grep '^exists=' "$output" | cut -d= -f2)" "missing signature state"

  output="$TEST_TMP/sbom-output"
  (
    cosign() { echo 'no matching attestations' >&2; return 1; }
    GITHUB_OUTPUT="$output"
    sbom_state sha256:abc
  )
  assert_eq false "$(grep '^exists=' "$output" | cut -d= -f2)" "missing SBOM state"

  # Exact v3.1.5 stderr from run 51647384729: a signed image with no SPDX
  # attestation is absent, not an unexpected error. Both identity filters agree.
  output="$TEST_TMP/sbom-signature-only-output"
  (
    cosign() {
      echo 'none of the attestations matched the predicate type: spdxjson, found: https://sigstore.dev/cosign/sign/v1' >&2
      return 1
    }
    GITHUB_OUTPUT="$output"
    sbom_state "$digest"
  )
  assert_eq false "$(grep '^exists=' "$output" | cut -d= -f2)" "signature-only SBOM state"

  # A valid expected-identity SPDX statement is accepted without an
  # any-identity read and is bound to the exact image digest/predicate.
  output="$TEST_TMP/sbom-valid-output"
  (
    cosign() {
      if [[ "$*" == *'--certificate-identity-regexp'* ]]; then
        echo 'unexpected any-identity read for valid SPDX' >&2
        return 1
      fi
      printf '%s\n' "$verified_output"
    }
    GITHUB_OUTPUT="$output"
    sbom_state "$digest"
  )
  assert_eq true "$(grep '^exists=' "$output" | cut -d= -f2)" "valid existing SBOM state"

  # Any-identity success is conflict evidence only: it must never turn a wrong
  # workflow identity into exists=false (generate) or exists=true (accept).
  expect_failure "wrong-identity SBOM is not absence" bash -c "
    source '$HELPER'
    digest='$digest'
    verified_output=\$(attestation_output_json \"\$(sbom_statement_json \"\$digest\")\")
    cosign() {
      if [[ \"\$*\" == *'--certificate-identity-regexp'* ]]; then
        printf '%s\n' \"\$verified_output\"
        return 0
      fi
      echo 'no matching attestations: failed to verify certificate identity' >&2
      return 1
    }
    GITHUB_OUTPUT='$TEST_TMP/sbom-wrong-identity-output'
    sbom_state \"\$digest\"
  "
  [ ! -e "$TEST_TMP/sbom-wrong-identity-output" ] || fail "wrong-identity SBOM produced a mutation decision"

  # Real cosign v3.1.5 stderr where both expected and any-identity reads reject
  # certificate identity/issuer must never become an SBOM generation decision.
  wrong_issuer_attestation_error >"$TEST_TMP/sbom-wrong-issuer.err"
  expect_failure "both SBOM reads reject wrong issuer" bash -c "
    source '$HELPER'
    cosign() {
      echo call >>'$TEST_TMP/sbom-wrong-issuer.calls'
      cat '$TEST_TMP/sbom-wrong-issuer.err' >&2
      return 1
    }
    GITHUB_OUTPUT='$TEST_TMP/sbom-wrong-issuer-output'
    sbom_state '$digest'
  "
  [ ! -e "$TEST_TMP/sbom-wrong-issuer-output" ] || fail "wrong-issuer SBOM produced exists output"
  assert_eq 2 "$(wc -l <"$TEST_TMP/sbom-wrong-issuer.calls")" "wrong-issuer SBOM read count"

  wrong_identity_attestation_error >"$TEST_TMP/sbom-both-wrong-identity.err"
  expect_failure "both SBOM reads reject wrong identity" bash -c "
    source '$HELPER'
    cosign() {
      echo call >>'$TEST_TMP/sbom-both-wrong-identity.calls'
      cat '$TEST_TMP/sbom-both-wrong-identity.err' >&2
      return 1
    }
    GITHUB_OUTPUT='$TEST_TMP/sbom-both-wrong-identity-output'
    sbom_state '$digest'
  "
  [ ! -e "$TEST_TMP/sbom-both-wrong-identity-output" ] || fail "both-rejected SBOM identity produced exists output"
  assert_eq 2 "$(wc -l <"$TEST_TMP/sbom-both-wrong-identity.calls")" "both-rejected SBOM identity read count"

  for mixed_kind in identity auth; do
    if [ "$mixed_kind" = identity ]; then
      suffix='failed to verify certificate identity'
    else
      suffix='authentication failed'
    fi
    printf 'Error: none of the attestations matched the predicate type: spdxjson, found: https://sigstore.dev/cosign/sign/v1; %s\n' "$suffix" \
      >"$TEST_TMP/sbom-same-line-$mixed_kind.err"
    expect_failure "both SBOM reads reject same-line $mixed_kind errors" bash -c "
      source '$HELPER'
      cosign() {
        echo call >>'$TEST_TMP/sbom-same-line-$mixed_kind.calls'
        cat '$TEST_TMP/sbom-same-line-$mixed_kind.err' >&2
        return 1
      }
      GITHUB_OUTPUT='$TEST_TMP/sbom-same-line-$mixed_kind-output'
      sbom_state '$digest'
    "
    [ ! -e "$TEST_TMP/sbom-same-line-$mixed_kind-output" ] || fail "same-line $mixed_kind SBOM error produced exists output"
    assert_eq 2 "$(wc -l <"$TEST_TMP/sbom-same-line-$mixed_kind.calls")" "same-line $mixed_kind SBOM read count"
  done

  expect_failure "wrong-subject SBOM is rejected" bash -c "
    source '$HELPER'
    digest='$digest'
    wrong_statement=\$(sbom_statement_json \"\$digest\" | jq '.subject[0].digest.sha256 = \"0000000000000000000000000000000000000000000000000000000000000000\"')
    verified_output=\$(attestation_output_json \"\$wrong_statement\")
    cosign() { printf '%s\n' \"\$verified_output\"; }
    GITHUB_OUTPUT='$TEST_TMP/sbom-wrong-subject-output'
    sbom_state \"\$digest\"
  "
  [ ! -e "$TEST_TMP/sbom-wrong-subject-output" ] || fail "wrong-subject SBOM produced a mutation decision"

  expect_failure "malformed verified SBOM output is rejected" bash -c "
    source '$HELPER'
    cosign() { echo 'not-json'; }
    GITHUB_OUTPUT='$TEST_TMP/sbom-malformed-output'
    sbom_state '$digest'
  "
  [ ! -e "$TEST_TMP/sbom-malformed-output" ] || fail "malformed SBOM produced a mutation decision"

  expect_failure "unexpected SBOM API error" bash -c "
    source '$HELPER'
    cosign() { echo 'registry unavailable' >&2; return 1; }
    GITHUB_OUTPUT='$TEST_TMP/unexpected-sbom-output'
    sbom_state '$digest'
  "
  [ ! -e "$TEST_TMP/unexpected-sbom-output" ] || fail "SBOM API failure produced a mutation decision"

  expect_failure "unexpected signature error" bash -c "
    source '$HELPER'
    cosign() { echo 'registry unavailable' >&2; return 1; }
    GITHUB_OUTPUT='$TEST_TMP/unexpected-signature-output'
    signature_state sha256:abc
  "

  test_partial_publication_resume
}

# Compose the current real state: signed image with valid SBOM/SLSA but no
# install.yaml or chart. Two complete resume passes must reuse every signed
# artifact and mutate only the missing asset/chart once.
# shellcheck disable=SC2317
test_partial_publication_resume() (
  local digest=sha256:849477b8c34a5c437b0a0d2dd61a64a407e86463e4bde3f3720c34763445af1c
  local workflow=$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT
  local corrected_workflow=2222222222222222222222222222222222222222
  local state="$TEST_TMP/signed-image-partial-resume"
  local expected_index expected_config sbom_statement sbom_output slsa_statement slsa_payload
  mkdir -p "$state"

  expected_index=$(jq -n '{manifests:[
    {platform:{os:"linux",architecture:"amd64"}},
    {platform:{os:"linux",architecture:"arm64"}},
    {platform:{os:"unknown",architecture:"unknown"}}
  ]}')
  expected_config=$(jq -n --arg sha "$EXPECTED_RELEASE_COMMIT" \
    '{config:{Labels:{"org.opencontainers.image.revision":$sha}}}')
  sbom_statement=$(sbom_statement_json "$digest")
  sbom_output=$(attestation_output_json "$sbom_statement")
  slsa_statement=$(jq -n --arg image "$EXPECTED_IMAGE" --arg digest "${digest#sha256:}" --arg workflow "$workflow" --arg builder "$SLSA_GENERATOR_IDENTITY" '{
    subject:[{name:$image,digest:{sha256:$digest}}],
    predicate:{
      builder:{id:$builder},
      invocation:{configSource:{
        uri:"git+https://github.com/7K-Inari/inari-agent@refs/heads/main.git",
        digest:{sha1:$workflow},
        entryPoint:".github/workflows/release.yml"
      }}
    }
  }')
  slsa_payload=$(printf '%s' "$slsa_statement" | base64 -w0)

  echo expected >"$state/install.yaml"
  make_chart_archive "$state/chart-source" "$state/chart.tgz" 'version: 0.7.2'
  EXPECTED_INSTALL="$state/install.yaml"
  EXPECTED_CHART_TGZ="$state/chart.tgz"
  RUN_ID=
  GITHUB_RUN_ID=
  GITHUB_RUN_ATTEMPT=
  GH_TOKEN=
  GITHUB_TOKEN=
  GITHUB_SHA="$corrected_workflow"
  SLSA_COSIGN=legacy_cosign
  : >"$state/sbom.valid"
  : >"$state/slsa.valid"
  : >"$state/mutations.log"

  crane() {
    case "$1" in
      digest) printf '%s\n' "$digest" ;;
      manifest) printf '%s\n' "$expected_index" ;;
      config) printf '%s\n' "$expected_config" ;;
      *) return 1 ;;
    esac
  }

  cosign() {
    if [ "$1" = verify ]; then
      return 0
    fi
    if [ "$1" = sign ]; then
      echo image-sign >>"$state/mutations.log"
      return 1
    fi
    if [ "$1" = attest ]; then
      echo sbom-attest >>"$state/mutations.log"
      : >"$state/sbom.valid"
      return 0
    fi
    if [[ "$*" == *'--type spdxjson'* ]]; then
      if [ -f "$state/sbom.valid" ]; then
        printf '%s\n' "$sbom_output"
        return 0
      fi
      echo 'none of the attestations matched the predicate type: spdxjson, found: https://sigstore.dev/cosign/sign/v1' >&2
      return 1
    fi
    if [[ "$*" == *'--type slsaprovenance'* ]]; then
      echo 'no matching attestations: none of the attestations matched the predicate type' >&2
      return 1
    fi
    return 1
  }

  curl() {
    printf '%s\n' "${!#}" >>"$state/curl.calls"
    qualifying_recovery_run_json
  }

  legacy_cosign() {
    if [ -f "$state/slsa.valid" ]; then
      jq -n --arg payload "$slsa_payload" '{payload:$payload}'
      return 0
    fi
    echo 'no matching attestations' >&2
    return 1
  }

  gh() {
    if [ "$1 $2" = 'release download' ]; then
      if [ ! -f "$state/install.published" ]; then
        echo 'no assets to download' >&2
        return 1
      fi
      local dir
      while [ $# -gt 0 ]; do
        if [ "$1" = --dir ]; then dir=$2; break; fi
        shift
      done
      cp "$EXPECTED_INSTALL" "$dir/install.yaml"
      return 0
    fi
    if [ "$1 $2" = 'release upload' ]; then
      echo install-upload >>"$state/mutations.log"
      : >"$state/install.published"
      return 0
    fi
    return 1
  }

  helm() {
    case "$1" in
      pull)
        if [ ! -f "$state/chart.published" ]; then
          echo 'Error: failed to perform "FetchReference" on source: ghcr.io/7k-inari/charts/inari-agent:0.7.2: not found' >&2
          return 1
        fi
        local dir
        while [ $# -gt 0 ]; do
          if [ "$1" = --destination ]; then dir=$2; break; fi
          shift
        done
        cp "$EXPECTED_CHART_TGZ" "$dir/inari-agent-0.7.2.tgz"
        ;;
      registry) return 0 ;;
      push)
        echo chart-push >>"$state/mutations.log"
        : >"$state/chart.published"
        ;;
      lint) return 0 ;;
      template)
        printf 'image: "%s:%s"\n' "$EXPECTED_IMAGE" "$EXPECTED_TAG"
        printf 'image: "%s:%s"\n' "$EXPECTED_IMAGE" "$EXPECTED_TAG"
        ;;
      *) return 1 ;;
    esac
  }

  run_image_resume_stage() {
    local image_output="$state/image-state.out"
    local signature_output="$state/signature-state.out"
    local sbom_output_file="$state/sbom-state.out"
    local provenance_output="$state/provenance-state.out"
    : >"$image_output"
    : >"$signature_output"
    : >"$sbom_output_file"
    : >"$provenance_output"

    GITHUB_OUTPUT="$image_output" image_state
    if [ "$(grep '^exists=' "$image_output" | cut -d= -f2)" = false ]; then
      echo image-build-push >>"$state/mutations.log"
    fi

    GITHUB_OUTPUT="$signature_output" signature_state "$digest"
    if [ "$(grep '^exists=' "$signature_output" | cut -d= -f2)" = false ]; then
      cosign sign --yes "$EXPECTED_IMAGE@$digest"
    fi

    GITHUB_OUTPUT="$sbom_output_file" sbom_state "$digest"
    if [ "$(grep '^exists=' "$sbom_output_file" | cut -d= -f2)" = false ]; then
      echo sbom-generate >>"$state/mutations.log"
      cosign attest --yes --predicate sbom.spdx.json --type spdxjson "$EXPECTED_IMAGE@$digest"
    fi

    GITHUB_OUTPUT="$provenance_output" provenance_state "$digest"
    if [ "$(grep '^exists=' "$provenance_output" | cut -d= -f2)" = false ]; then
      echo slsa-generate >>"$state/mutations.log"
      : >"$state/slsa.valid"
    fi
  }

  run_image_resume_stage
  run_image_resume_stage

  assert_eq 2 "$(wc -l <"$state/curl.calls")" "composed prior-run API calls stayed in the fixture"
  if ! grep -Fxq 'https://api.github.com/repos/7K-Inari/inari-agent/actions/runs/51666414468' "$state/curl.calls"; then
    fail "composed resume did not use the expected mocked prior-run endpoint"
  fi

  assert_eq 0 "$(grep -c '^sbom-generate$' "$state/mutations.log" || true)" "composed SBOM generation count"
  assert_eq 0 "$(grep -c '^sbom-attest$' "$state/mutations.log" || true)" "composed SBOM attestation count"
  assert_eq 0 "$(grep -c '^slsa-generate$' "$state/mutations.log" || true)" "composed SLSA generation count"
  if grep -Eq '^(image-build-push|image-sign)$' "$state/mutations.log"; then
    fail "composed resume rebuilt/repushed or re-signed the existing image"
  fi

  reconcile_install_asset
  reconcile_chart
  reconcile_install_asset
  reconcile_chart
  assert_eq 1 "$(grep -c '^install-upload$' "$state/mutations.log")" "composed install upload count"
  assert_eq 1 "$(grep -c '^chart-push$' "$state/mutations.log")" "composed chart push count"
  assert_eq 0 "$(grep -c '^sbom-attest$' "$state/mutations.log" || true)" "composed rerun added an SBOM duplicate"
  assert_eq 0 "$(grep -c '^slsa-generate$' "$state/mutations.log" || true)" "composed rerun added an SLSA duplicate"

  run_final_verifier_mock legacy "$slsa_payload" "$digest" "$corrected_workflow" "$state/final.json" 999
  grep -Fq '"result": "verified"' "$state/final.json" || fail "composed partial resume failed final verification"
  assert_eq 2 "$(wc -l <"$state/final.json.curl")" "final verifier used only mocked current/prior run APIs"
  grep -Fxq 'https://api.github.com/repos/7K-Inari/inari-agent/actions/runs/999' "$state/final.json.curl" ||
    fail "final verifier did not validate the new RUN_ID in the fixture"
  grep -Fxq 'https://api.github.com/repos/7K-Inari/inari-agent/actions/runs/51666414468' "$state/final.json.curl" ||
    fail "final verifier did not validate prior provenance in the fixture"
)

# Mock binaries and no-op tool requirements are invoked indirectly by the helper.
# shellcheck disable=SC2317
run_final_verifier_mock() (
  local mock_storage=$1 mock_payload=$2 mock_digest=$3 mock_workflow=$4 mock_output=$5
  local mock_run_id=${6:-}
  legacy_cosign() {
    if [ "$mock_storage" = legacy ]; then
      jq -n --arg payload "$mock_payload" '{payload:$payload}'
      return 0
    fi
    echo 'no matching attestations' >&2
    return 1
  }
  cosign() {
    if [ "$1" = verify ]; then
      printf 'signature\n' >>"$mock_output.cosign3"
      return 0
    fi
    if [[ "$*" == *'--type spdxjson'* ]]; then
      printf 'sbom\n' >>"$mock_output.cosign3"
      return 0
    fi
    if [[ "$*" == *'--type slsaprovenance'* ]]; then
      printf 'slsa\n' >>"$mock_output.cosign3"
      if [ "$mock_storage" = current ]; then
        jq -n --arg payload "$mock_payload" '{payload:$payload}'
        return 0
      fi
      echo 'no matching attestations: none of the attestations matched the predicate type' >&2
      return 1
    fi
    return 1
  }
  curl() {
    local url=${!#}
    printf '%s\n' "$url" >>"$mock_output.curl"
    if [[ "$url" == *"/actions/runs/$EXPECTED_PRIOR_RECOVERY_RUN_ID" ]]; then
      qualifying_recovery_run_json
    elif [ -n "$mock_run_id" ] && [[ "$url" == *"/actions/runs/$mock_run_id" ]]; then
      qualifying_recovery_run_json | jq --argjson run_id "$mock_run_id" --arg sha "$mock_workflow" \
        '.id = $run_id | .head_sha = $sha'
    else
      echo "unexpected run API URL: $url" >&2
      return 1
    fi
  }
  crane() { printf '%s\n' "$mock_digest"; }
  helm() { :; }
  go() { :; }
  make() { :; }
  kustomize() { :; }
  verify_release_identity() { :; }
  image_state() { :; }
  verify_go() { :; }
  verify_manifest_and_chart() { :; }
  SLSA_COSIGN=legacy_cosign
  GITHUB_SHA="$mock_workflow"
  RUN_ID=
  if [ -n "$mock_run_id" ]; then
    GITHUB_SHA=
    RUN_ID="$mock_run_id"
  fi
  GITHUB_OUTPUT="$mock_output.state"
  verify_publication >"$mock_output"
)

# Mock binaries in this state matrix are invoked indirectly by the helper.
# shellcheck disable=SC2317
test_provenance_state() {
  local digest=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
  local workflow=1111111111111111111111111111111111111111
  local statement payload output state
  statement=$(jq -n --arg image "$EXPECTED_IMAGE" --arg digest "${digest#sha256:}" --arg workflow "$workflow" --arg builder "$SLSA_GENERATOR_IDENTITY" '{
    subject:[{name:$image,digest:{sha256:$digest}}],
    predicate:{
      builder:{id:$builder},
      invocation:{configSource:{
        uri:"git+https://github.com/7K-Inari/inari-agent@refs/heads/main.git",
        digest:{sha1:$workflow},
        entryPoint:".github/workflows/release.yml"
      }}
    }
  }')
  payload=$(printf '%s' "$statement" | base64 -w0)

  # Valid legacy state is discovered by v2.2.3 without invoking v3 SLSA reads.
  output="$TEST_TMP/provenance-legacy-output"
  state="$TEST_TMP/provenance-legacy-v3.log"
  (
    legacy_cosign() { jq -n --arg payload "$payload" '{payload:$payload}'; }
    cosign() { echo unexpected >>"$state"; return 1; }
    SLSA_COSIGN=legacy_cosign
    GITHUB_OUTPUT="$output"
    GITHUB_SHA="$workflow"
    provenance_state "$digest"
  )
  assert_eq true "$(grep '^exists=' "$output" | cut -d= -f2)" "valid legacy provenance state"
  [ ! -e "$state" ] || fail "legacy provenance unexpectedly used v3 SLSA discovery"

  # Run 51666414468 generated provenance at the reviewed fd0c92b workflow
  # commit. A later helper-only correction has a new GITHUB_SHA but must reuse
  # that exact prior statement without invoking v3 or generating another one.
  local prior_payload
  prior_payload=$(jq --arg prior "$EXPECTED_PRIOR_RECOVERY_WORKFLOW_COMMIT" \
    '.predicate.invocation.configSource.digest.sha1 = $prior' <<<"$statement" | base64 -w0)
  output="$TEST_TMP/provenance-reviewed-prior-output"
  state="$TEST_TMP/provenance-reviewed-prior-v3.log"
  (
    legacy_cosign() { jq -n --arg payload "$prior_payload" '{payload:$payload}'; }
    cosign() { echo unexpected >>"$state"; return 1; }
    curl() { qualifying_recovery_run_json; }
    SLSA_COSIGN=legacy_cosign
    GITHUB_OUTPUT="$output"
    GITHUB_SHA=2222222222222222222222222222222222222222
    provenance_state "$digest"
  )
  assert_eq true "$(grep '^exists=' "$output" | cut -d= -f2)" "reviewed prior recovery provenance state"
  [ ! -e "$state" ] || fail "reviewed prior provenance unexpectedly used v3 SLSA discovery"

  # A valid signed prior statement is still not reusable when its qualifying
  # run metadata cannot be fetched. No exists decision or v3 fallback is allowed.
  output="$TEST_TMP/provenance-prior-api-error-output"
  state="$TEST_TMP/provenance-prior-api-error-v3.log"
  if (
    legacy_cosign() { jq -n --arg payload "$prior_payload" '{payload:$payload}'; }
    cosign() { echo unexpected >>"$state"; return 1; }
    curl() { echo 'API unavailable' >&2; return 1; }
    SLSA_COSIGN=legacy_cosign
    GITHUB_OUTPUT="$output"
    GITHUB_SHA=2222222222222222222222222222222222222222
    provenance_state "$digest"
  ) >"$TEST_TMP/provenance-prior-api-error.log" 2>&1; then
    fail "prior provenance was accepted despite run API failure"
  fi
  [ ! -e "$output" ] || fail "prior run API failure produced a provenance mutation decision"
  [ ! -e "$state" ] || fail "prior run API failure unexpectedly used v3 SLSA discovery"

  # Missing storage resumes through exactly one generator; subsequent legacy
  # states and a complete rerun require no further generator invocation.
  output="$TEST_TMP/provenance-generation-output"
  state="$TEST_TMP/provenance-generation-state"
  local generator_log="$TEST_TMP/provenance-generator.log"
  (
    legacy_cosign() {
      if [ -f "$state" ]; then
        jq -n --arg payload "$payload" '{payload:$payload}'
        return 0
      fi
      echo 'no matching attestations' >&2
      return 1
    }
    cosign() { echo 'no matching attestations: none of the attestations matched the predicate type' >&2; return 1; }
    SLSA_COSIGN=legacy_cosign
    GITHUB_OUTPUT="$output"
    GITHUB_SHA="$workflow"
    provenance_state "$digest"
    printf 'generator\n' >>"$generator_log"
    : >"$state"
    provenance_state "$digest"
    provenance_state "$digest"
  )
  assert_eq false "$(head -n 1 "$output" | cut -d= -f2)" "initial missing provenance state"
  assert_eq true "$(tail -n 1 "$output" | cut -d= -f2)" "generated legacy provenance state"
  assert_eq 1 "$(wc -l <"$generator_log")" "generator count after initial generation and rerun"

  # A valid current OCI-referrers attestation is accepted only after legacy
  # absence, preserving deterministic support for current partial/future state.
  output="$TEST_TMP/provenance-current-output"
  (
    legacy_cosign() { echo 'no matching attestations' >&2; return 1; }
    cosign() { jq -n --arg payload "$payload" '{payload:$payload}'; }
    SLSA_COSIGN=legacy_cosign
    GITHUB_OUTPUT="$output"
    GITHUB_SHA="$workflow"
    provenance_state "$digest"
  )
  assert_eq true "$(grep '^exists=' "$output" | cut -d= -f2)" "valid current provenance state"

  # Wrong subject and wrong generator identity fail closed rather than becoming
  # a missing state that could trigger another generator mutation.
  local wrong_payload
  wrong_payload=$(printf '%s' "$statement" | jq '.subject[0].digest.sha256 = "0000000000000000000000000000000000000000000000000000000000000000"' | base64 -w0)
  if (
    legacy_cosign() { jq -n --arg payload "$wrong_payload" '{payload:$payload}'; }
    cosign() { return 1; }
    SLSA_COSIGN=legacy_cosign
    GITHUB_OUTPUT="$TEST_TMP/provenance-wrong-subject-output"
    GITHUB_SHA="$workflow"
    provenance_state "$digest"
  ) >"$TEST_TMP/provenance-wrong-subject.log" 2>&1; then
    fail "wrong-subject legacy provenance was accepted"
  fi

  local arbitrary_payload
  arbitrary_payload=$(jq '.predicate.invocation.configSource.digest.sha1 = "3333333333333333333333333333333333333333"' <<<"$statement" | base64 -w0)
  state="$TEST_TMP/provenance-arbitrary-source-api.log"
  if (
    legacy_cosign() { jq -n --arg payload "$arbitrary_payload" '{payload:$payload}'; }
    cosign() { return 1; }
    curl() { echo unexpected >>"$state"; qualifying_recovery_run_json; }
    SLSA_COSIGN=legacy_cosign
    GITHUB_OUTPUT="$TEST_TMP/provenance-arbitrary-source-output"
    GITHUB_SHA=2222222222222222222222222222222222222222
    provenance_state "$digest"
  ) >"$TEST_TMP/provenance-arbitrary-source.log" 2>&1; then
    fail "arbitrary configSource provenance was accepted"
  fi
  [ ! -e "$state" ] || fail "arbitrary configSource unexpectedly consulted prior-run API"

  if (
    legacy_cosign() {
      if [[ "$*" == *"--certificate-identity-regexp .*"* ]]; then
        jq -n --arg payload "$payload" '{payload:$payload}'
        return 0
      fi
      echo 'no matching attestations: failed to verify certificate identity' >&2
      return 1
    }
    cosign() { return 1; }
    SLSA_COSIGN=legacy_cosign
    GITHUB_OUTPUT="$TEST_TMP/provenance-wrong-identity-output"
    GITHUB_SHA="$workflow"
    provenance_state "$digest"
  ) >"$TEST_TMP/provenance-wrong-identity.log" 2>&1; then
    fail "wrong-identity legacy provenance was accepted"
  fi

  # Both legacy expected/any reads rejecting with the real certificate errors
  # is a conflict, never absence. Current-storage fallback must not be reached.
  wrong_issuer_attestation_error >"$TEST_TMP/slsa-wrong-issuer.err"
  expect_failure "both SLSA reads reject wrong issuer" bash -c "
    source '$HELPER'
    legacy_cosign() {
      echo call >>'$TEST_TMP/slsa-wrong-issuer.calls'
      cat '$TEST_TMP/slsa-wrong-issuer.err' >&2
      return 1
    }
    cosign() { echo unexpected >>'$TEST_TMP/slsa-wrong-issuer-current.calls'; return 1; }
    SLSA_COSIGN=legacy_cosign
    GITHUB_OUTPUT='$TEST_TMP/slsa-wrong-issuer-output'
    GITHUB_SHA='$workflow'
    provenance_state '$digest'
  "
  [ ! -e "$TEST_TMP/slsa-wrong-issuer-output" ] || fail "wrong-issuer SLSA produced exists output"
  [ ! -e "$TEST_TMP/slsa-wrong-issuer-current.calls" ] || fail "wrong-issuer SLSA unexpectedly used current fallback"
  assert_eq 2 "$(wc -l <"$TEST_TMP/slsa-wrong-issuer.calls")" "wrong-issuer SLSA read count"

  wrong_identity_attestation_error >"$TEST_TMP/slsa-both-wrong-identity.err"
  expect_failure "both SLSA reads reject wrong identity" bash -c "
    source '$HELPER'
    legacy_cosign() {
      echo call >>'$TEST_TMP/slsa-both-wrong-identity.calls'
      cat '$TEST_TMP/slsa-both-wrong-identity.err' >&2
      return 1
    }
    cosign() { echo unexpected >>'$TEST_TMP/slsa-both-wrong-identity-current.calls'; return 1; }
    SLSA_COSIGN=legacy_cosign
    GITHUB_OUTPUT='$TEST_TMP/slsa-both-wrong-identity-output'
    GITHUB_SHA='$workflow'
    provenance_state '$digest'
  "
  [ ! -e "$TEST_TMP/slsa-both-wrong-identity-output" ] || fail "both-rejected SLSA identity produced exists output"
  [ ! -e "$TEST_TMP/slsa-both-wrong-identity-current.calls" ] || fail "both-rejected SLSA identity unexpectedly used current fallback"
  assert_eq 2 "$(wc -l <"$TEST_TMP/slsa-both-wrong-identity.calls")" "both-rejected SLSA identity read count"

  for mixed_kind in identity auth; do
    if [ "$mixed_kind" = identity ]; then
      suffix='failed to verify certificate identity'
    else
      suffix='authentication failed'
    fi
    printf 'Error: none of the attestations matched the predicate type: slsaprovenance, found: https://sigstore.dev/cosign/sign/v1; %s\n' "$suffix" \
      >"$TEST_TMP/slsa-same-line-$mixed_kind.err"
    expect_failure "both SLSA reads reject same-line $mixed_kind errors" bash -c "
      source '$HELPER'
      legacy_cosign() {
        echo call >>'$TEST_TMP/slsa-same-line-$mixed_kind.calls'
        cat '$TEST_TMP/slsa-same-line-$mixed_kind.err' >&2
        return 1
      }
      cosign() { echo unexpected >>'$TEST_TMP/slsa-same-line-$mixed_kind-current.calls'; return 1; }
      SLSA_COSIGN=legacy_cosign
      GITHUB_OUTPUT='$TEST_TMP/slsa-same-line-$mixed_kind-output'
      GITHUB_SHA='$workflow'
      provenance_state '$digest'
    "
    [ ! -e "$TEST_TMP/slsa-same-line-$mixed_kind-output" ] || fail "same-line $mixed_kind SLSA error produced exists output"
    [ ! -e "$TEST_TMP/slsa-same-line-$mixed_kind-current.calls" ] || fail "same-line $mixed_kind SLSA unexpectedly used current fallback"
    assert_eq 2 "$(wc -l <"$TEST_TMP/slsa-same-line-$mixed_kind.calls")" "same-line $mixed_kind SLSA read count"
  done

  # Real v3 wording on a signature-only image: the expected generator identity
  # rejects the signature certificate, then any-identity explicitly proves the
  # SLSA predicate absent. Only that independent predicate evidence is absence.
  printf '%s\n' \
    'Error: no matching attestations: failed to verify certificate identity: no matching CertificateIdentity found, last error: expected SAN value to match regex "^https://github[.]com/slsa-framework/slsa-github-generator/[.]github/workflows/generator_container_slsa3[.]yml@", got "https://github.com/7K-Inari/inari-agent/.github/workflows/release.yml@refs/heads/main"' \
    'error during command execution: no matching attestations: failed to verify certificate identity' >"$TEST_TMP/slsa-current-identity.err"
  printf '%s\n' \
    'Error: none of the attestations matched the predicate type: slsaprovenance, found: https://sigstore.dev/cosign/sign/v1' \
    'error during command execution: none of the attestations matched the predicate type: slsaprovenance, found: https://sigstore.dev/cosign/sign/v1' >"$TEST_TMP/slsa-current-absence.err"
  output="$TEST_TMP/provenance-current-signature-only-output"
  (
    legacy_cosign() {
      printf 'Error: no matching attestations: \nmain.go:74: error during command execution: no matching attestations: \n' >&2
      return 1
    }
    cosign() {
      echo call >>"$TEST_TMP/slsa-current-signature-only.calls"
      if [[ "$*" == *'--certificate-identity-regexp .*'* ]]; then
        cat "$TEST_TMP/slsa-current-absence.err" >&2
      else
        cat "$TEST_TMP/slsa-current-identity.err" >&2
      fi
      return 1
    }
    SLSA_COSIGN=legacy_cosign
    GITHUB_OUTPUT="$output"
    GITHUB_SHA="$workflow"
    provenance_state "$digest"
  )
  assert_eq false "$(grep '^exists=' "$output" | cut -d= -f2)" "current signature-only SLSA absence"
  assert_eq 2 "$(wc -l <"$TEST_TMP/slsa-current-signature-only.calls")" "current signature-only SLSA read count"

  # The v3-only failure mode cannot silently return to the old behavior.
  if (
    cosign() { jq -n --arg payload "$payload" '{payload:$payload}'; }
    GITHUB_OUTPUT="$TEST_TMP/provenance-unset-output"
    GITHUB_SHA="$workflow"
    provenance_state "$digest"
  ) >"$TEST_TMP/provenance-unset.log" 2>&1; then
    fail "provenance verification accepted an unset legacy cosign path"
  fi

  # Compose v3 signature/SPDX success with each SLSA storage format through the
  # real final-verifier orchestration.
  output="$TEST_TMP/final-verification-legacy.json"
  run_final_verifier_mock legacy "$payload" "$digest" "$workflow" "$output"
  grep -Fq '"result": "verified"' "$output" || fail "legacy composed final verification failed"
  output="$TEST_TMP/final-verification-current.json"
  run_final_verifier_mock current "$payload" "$digest" "$workflow" "$output"
  grep -Fq '"result": "verified"' "$output" || fail "current composed final verification failed"
  for output in "$TEST_TMP/final-verification-legacy.json" "$TEST_TMP/final-verification-current.json"; do
    grep -Fxq signature "$output.cosign3" || fail "final verification skipped v3 signature verification"
    grep -Fxq sbom "$output.cosign3" || fail "final verification skipped v3 SPDX verification"
  done
  if grep -Fxq slsa "$TEST_TMP/final-verification-legacy.json.cosign3"; then
    fail "legacy final verification unexpectedly used v3 SLSA discovery"
  fi
  grep -Fxq slsa "$TEST_TMP/final-verification-current.json.cosign3" >/dev/null || fail "current final verification skipped v3 SLSA discovery"
}

test_go_independent_downloads() {
  local log="$TEST_TMP/go-download.log"
  (
    go() {
      local count=0
      [ ! -f "$log.count" ] || count=$(cat "$log.count")
      count=$((count + 1))
      echo "$count" >"$log.count"
      echo "$GOMODCACHE" >>"$log"
      valid_go_download_json | jq '.Origin.Ref = "refs/heads/main"'
    }
    verify_go >"$TEST_TMP/go-verification-record.json"
  )
  assert_eq 2 "$(wc -l <"$log")" "independent Go download count"
  assert_eq 2 "$(sort -u "$log" | wc -l)" "isolated Go module caches"
  assert_file_contains "$TEST_TMP/go-verification-record.json" 'refs/heads/main'
}

make_chart_archive() {
  local base=$1 archive=$2 text=$3
  mkdir -p "$base/inari-agent/templates"
  printf '%s\n' "$text" >"$base/inari-agent/Chart.yaml"
  echo 'kind: Deployment' >"$base/inari-agent/templates/deployment.yaml"
  tar -C "$base" -czf "$archive" inari-agent
}

test_install_asset_reconciliation() {
  local state="$TEST_TMP/install-identical"
  mkdir -p "$state"
  echo expected >"$state/install.yaml"
  (
    EXPECTED_INSTALL="$state/install.yaml"
    gh() {
      if [ "$1 $2" = 'release download' ]; then
        local dir
        while [ $# -gt 0 ]; do
          if [ "$1" = --dir ]; then dir=$2; break; fi
          shift
        done
        cp "$EXPECTED_INSTALL" "$dir/install.yaml"
        return 0
      fi
      if [ "$1 $2" = 'release upload' ]; then
        echo upload >>"$state/mutations.log"
        return 1
      fi
      return 1
    }
    reconcile_install_asset
  )
  [ ! -e "$state/mutations.log" ] || fail "identical install asset was overwritten"

  state="$TEST_TMP/install-absent"
  mkdir -p "$state"
  echo expected >"$state/install.yaml"
  (
    EXPECTED_INSTALL="$state/install.yaml"
    gh() {
      if [ "$1 $2" = 'release download' ]; then
        echo 'no assets to download' >&2
        return 1
      fi
      if [ "$1 $2" = 'release upload' ]; then
        printf '%s\n' "$*" >>"$state/mutations.log"
        return 0
      fi
      return 1
    }
    reconcile_install_asset
  )
  assert_eq 1 "$(wc -l <"$state/mutations.log")" "missing install upload count"
  if grep -Fq -- --clobber "$state/mutations.log"; then fail "install upload used clobber"; fi

  state="$TEST_TMP/install-conflict"
  mkdir -p "$state"
  echo expected >"$state/install.yaml"
  expect_failure "different install asset is immutable" bash -c "
    source '$HELPER'
    EXPECTED_INSTALL='$state/install.yaml'
    gh() {
      if [ \"\$1 \$2\" = 'release download' ]; then
        while [ \$# -gt 0 ]; do
          if [ \"\$1\" = --dir ]; then dir=\$2; break; fi
          shift
        done
        echo different >\"\$dir/install.yaml\"
        return 0
      fi
      echo mutation >>'$state/mutations.log'
      return 1
    }
    reconcile_install_asset
  "
  [ ! -e "$state/mutations.log" ] || fail "conflicting install asset was overwritten"

  state="$TEST_TMP/install-auth-error"
  mkdir -p "$state"
  echo expected >"$state/install.yaml"
  expect_failure "install inspection auth error is not absence" bash -c "
    source '$HELPER'
    EXPECTED_INSTALL='$state/install.yaml'
    gh() {
      if [ \"\$1 \$2\" = 'release download' ]; then
        echo 'gh: Resource not accessible by integration (HTTP 403)' >&2
        return 1
      fi
      echo mutation >>'$state/mutations.log'
      return 1
    }
    reconcile_install_asset
  "
  [ ! -e "$state/mutations.log" ] || fail "install auth failure allowed a mutation"
}

test_chart_reconciliation() {
  local state="$TEST_TMP/chart-identical"
  mkdir -p "$state"
  make_chart_archive "$state/expected" "$state/chart.tgz" 'version: 0.7.2'
  make_chart_archive "$state/remote" "$state/remote.tgz" 'version: 0.7.2'
  (
    EXPECTED_CHART_TGZ="$state/chart.tgz"
    helm() {
      case "$1" in
        pull) cp "$state/remote.tgz" "${!#}/inari-agent-0.7.2.tgz" ;;
        push) echo push >>"$state/mutations.log"; return 1 ;;
        lint) return 0 ;;
        template)
          printf 'image: "%s:%s"\n' "$EXPECTED_IMAGE" "$EXPECTED_TAG"
          printf 'image: "%s:%s"\n' "$EXPECTED_IMAGE" "$EXPECTED_TAG"
          ;;
        *) return 1 ;;
      esac
    }
    reconcile_chart
  )
  [ ! -e "$state/mutations.log" ] || fail "identical chart was repushed"

  state="$TEST_TMP/chart-absent"
  mkdir -p "$state"
  make_chart_archive "$state/expected" "$state/chart.tgz" 'version: 0.7.2'
  (
    EXPECTED_CHART_TGZ="$state/chart.tgz"
    helm() {
      case "$1" in
        pull) echo 'Error: failed to perform "FetchReference" on source: ghcr.io/7k-inari/charts/inari-agent:0.7.2: not found' >&2; return 1 ;;
        registry) return 0 ;;
        push) printf '%s\n' "$*" >>"$state/mutations.log"; return 0 ;;
        lint) return 0 ;;
        template)
          printf 'image: "%s:%s"\n' "$EXPECTED_IMAGE" "$EXPECTED_TAG"
          printf 'image: "%s:%s"\n' "$EXPECTED_IMAGE" "$EXPECTED_TAG"
          ;;
        *) return 1 ;;
      esac
    }
    reconcile_chart
  )
  assert_eq 1 "$(wc -l <"$state/mutations.log")" "missing chart push count"

  state="$TEST_TMP/chart-conflict"
  mkdir -p "$state"
  make_chart_archive "$state/expected" "$state/chart.tgz" 'version: 0.7.2'
  make_chart_archive "$state/remote" "$state/remote.tgz" 'version: 9.9.9'
  expect_failure "different chart is immutable" bash -c "
    source '$HELPER'
    EXPECTED_CHART_TGZ='$state/chart.tgz'
    helm() {
      case \"\$1\" in
        pull)
          while [ \$# -gt 0 ]; do
            if [ \"\$1\" = --destination ]; then dir=\$2; break; fi
            shift
          done
          cp '$state/remote.tgz' \"\$dir/inari-agent-0.7.2.tgz\"
          ;;
        push) echo push >>'$state/mutations.log'; return 1 ;;
        *) return 0 ;;
      esac
    }
    reconcile_chart
  "
  [ ! -e "$state/mutations.log" ] || fail "conflicting chart was repushed"

  state="$TEST_TMP/chart-auth-error"
  mkdir -p "$state"
  make_chart_archive "$state/expected" "$state/chart.tgz" 'version: 0.7.2'
  expect_failure "chart inspection auth error is not absence" bash -c "
    source '$HELPER'
    EXPECTED_CHART_TGZ='$state/chart.tgz'
    helm() {
      case \"\$1\" in
        pull) echo 'Error: failed to perform \"FetchReference\" on source: ghcr.io/7k-inari/charts/inari-agent:0.7.2: unauthorized' >&2; return 1 ;;
        push) echo push >>'$state/mutations.log'; return 1 ;;
        *) return 0 ;;
      esac
    }
    reconcile_chart
  "
  [ ! -e "$state/mutations.log" ] || fail "chart auth failure allowed a mutation"
}

test_normal_push_outputs() {
  local output="$TEST_TMP/normal-release-output"
  (
    RP_RELEASE_CREATED=true
    RP_TAG_NAME=v9.8.7
    RP_VERSION=9.8.7
    RP_SHA=1111111111111111111111111111111111111111
    GITHUB_SHA="$RP_SHA"
    GITHUB_REPOSITORY=7K-Inari/inari-agent
    GITHUB_OUTPUT="$output"
    normal_release_outputs
  )
  assert_file_contains "$output" 'publish=true'
  assert_file_contains "$output" 'tag_name=v9.8.7'
  assert_file_contains "$output" 'version=9.8.7'
  assert_file_contains "$output" 'sha=1111111111111111111111111111111111111111'

  output="$TEST_TMP/normal-nonrelease-output"
  (
    RP_RELEASE_CREATED=false
    RP_TAG_NAME=
    RP_VERSION=
    RP_SHA=
    GITHUB_SHA=1111111111111111111111111111111111111111
    GITHUB_REPOSITORY=7K-Inari/inari-agent
    GITHUB_OUTPUT="$output"
    normal_release_outputs
  )
  assert_file_contains "$output" 'publish=false'
  if grep -Fq 'tag_name=' "$output"; then fail "non-release push produced a tag output"; fi

  expect_failure "normal release cannot bind a different commit" bash -c "
    source '$HELPER'
    RP_RELEASE_CREATED=true
    RP_TAG_NAME=v9.8.7
    RP_VERSION=9.8.7
    RP_SHA=0000000000000000000000000000000000000000
    GITHUB_SHA=1111111111111111111111111111111111111111
    GITHUB_REPOSITORY=7K-Inari/inari-agent
    GITHUB_OUTPUT='$TEST_TMP/normal-wrong-output'
    normal_release_outputs
  "
}

TESTS=(
  test_extended_contract_surface
  test_normal_push_outputs
  test_authorization
  test_pr_evidence
  test_recovery_run_evidence
  test_notes_and_release_validation
  test_release_state_machine
  test_image_validation
  test_slsa_validation
  test_go_verification
  test_immutable_checkout
  test_preflight_conflict_guards
  test_missing_object_error_classification
  test_signature_and_sbom_state
  test_provenance_state
  test_go_independent_downloads
  test_install_asset_reconciliation
  test_chart_reconciliation
)

for test_name in "${TESTS[@]}"; do
  "$test_name"
  echo "PASS: $test_name"
done

echo "All release recovery tests passed (${#TESTS[@]} groups)."
