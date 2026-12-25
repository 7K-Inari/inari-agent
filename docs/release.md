# Release flow (release-please, PR-only mode)

This follows the canonical Inari release pattern piloted in **inari-api** (M1.2 / W1), adapted
for this repo's publish targets: GHCR image (cosign-signed, SBOM, SLSA), install manifest, and
Helm chart (OCI).

## Overview

```mermaid
flowchart LR
  A[push fix:/feat: to main] --> B[release-please.yml]
  B --> C[Release PR: version bump + CHANGELOG]
  C --> D[ci.yaml required checks gate the PR]
  D --> E[Maintainer merges Release PR]
  E --> F[release.yml release-please job]
  F --> G[tag vX.Y.Z + GitHub Release]
  G --> H[verify: semver, module path, lint/test/footprint]
  H --> I[image: build/push, cosign, SBOM]
  I --> J[provenance: SLSA3]
  I --> K[manifests: install.yaml + chart OCI]
```

1. **Propose** — `.github/workflows/release-please.yml` runs on every push to `main`
   (`googleapis/release-please-action@v4`, `skip-github-release: true`). It ONLY opens or
   updates the Release PR: version bump in `.release-please-manifest.json` and a
   `CHANGELOG.md` diff. It never creates tags or GitHub Releases and never triggers publish.
2. **Human gate** — a maintainer reviews and manually merges the Release PR. The normal CI
   (`ci.yaml`: lint, test, footprint-guard, kind-e2e) runs on the PR via the `pull_request`
   trigger and must be a required check.
3. **Execute** — `.github/workflows/release.yml` runs on push to `main`. Its `release` job uses
   `release-please-action` with `skip-github-pull-request: true`, so it finds the newly merged,
   still-pending Release PR and creates tag `vX.Y.Z` plus the GitHub Release with the changelog
   section as body. It does not open or update a Release PR. The `verify` job then checks semver,
   Go module path versus major version, lint/test/footprint, and the publish jobs run:
   - `image` — multi-arch build/push to `ghcr.io/7k-inari/inari-agent:vX.Y.Z` (`:latest` only
     for stable releases), cosign keyless sign, SBOM generation + attestation.
   - `provenance` — SLSA3 container provenance via slsa-github-generator.
   - `manifests` — renders `dist/install.yaml` pinned to the release image (footprint-checked),
     packages and pushes the Helm chart to `oci://ghcr.io/7k-inari/charts`, and attaches
     `install.yaml` to the GitHub Release.

Per-commit edge images (`edge-<sha>`) stay in `ci.yaml` and are unaffected by releases.

## Why publish jobs live in release.yml

The tag is pushed with `GITHUB_TOKEN` inside a workflow. GitHub does not fire tag-push (or any)
triggers for `GITHUB_TOKEN`-authored events, so a separate `on: push tags: [v*]` workflow
**would never run**. Publish therefore lives inline in `release.yml`. If this repo grows many
publish targets, extract them into reusable workflows invoked via `workflow_call` from
`release.yml` — never via tag triggers.

## Config files

### `release-please-config.json`

```json
{
  "packages": {
    ".": {
      "release-type": "go",
      "changelog-path": "CHANGELOG.md",
      "bump-minor-pre-major": true
    }
  }
}
```

- `release-type: go` — Go module repo; version lives in the manifest only.
- `bump-minor-pre-major: true` — while the repo is at 0.x, `feat:` bumps minor and `fix:`
  bumps patch. **Remove this flag once the repo reaches 1.0.0** (then `feat:` → minor,
  `feat!:` → major per standard SemVer).
- The Helm chart's `Chart.yaml` is NOT managed by release-please; the `manifests` job pins
  `version`/`appVersion` at publish time, so the in-repo chart stays at its seed version.

### `.release-please-manifest.json`

```json
{ ".": "0.1.0" }
```

Seeded with the repo's starting version. Managed by release-please afterwards — never
hand-edit except to seed.

### `.github/workflows/release-please.yml` and `.github/workflows/release.yml`

Copied from the inari-api pilot; publish jobs adjusted for container/chart targets. Do not
rename: `release.yml`'s `detect` job keys off release-please's `chore(main): release` commit
subject.

## Versioning & breaking changes

- Versions are driven entirely by Conventional Commits: `fix:` → patch, `feat:` → minor
  (0.x), `feat!:` / `BREAKING CHANGE:` footer → major.
- At major ≥ 2, `go.mod`'s module path must carry the `/vN` suffix — enforced by the `verify`
  job in `release.yml`.
- Never create or push tags by hand. Never cut a GitHub Release by hand. The tag and Release
  come only from `release.yml`.

## Prerequisites

- GHCR push and cosign keyless signing use the workflow's `GITHUB_TOKEN`
  (`packages: write`, `id-token: write`) — no extra secrets needed.
- PRs created with the default `GITHUB_TOKEN` do **not** trigger `pull_request` workflows
  (GitHub restriction), so `ci.yaml` will not run on the Release PR and a required `ci`
  check would block the merge. Fix: pass a PAT via `with: token: ${{ secrets.RELEASE_PLEASE_TOKEN }}`
  in `release-please.yml` (a fine-grained PAT with contents + pull-requests on this repo),
  which makes the Release PR a normal PR gated by CI like any other.
- `main` branch protection: require the `ci` workflow checks; with the PAT above,
  release-please PRs are normal PRs and are gated the same way.

## Verifying a release

After merging a Release PR:

1. `release.yml` runs; confirm the `detect` job reports the new version.
2. Tag `vX.Y.Z` and a GitHub Release exist, with `install.yaml` attached and the changelog
   section as notes.
3. `crane digest ghcr.io/7k-inari/inari-agent:vX.Y.Z` resolves;
   `cosign verify ghcr.io/7k-inari/inari-agent:vX.Y.Z` succeeds; SBOM attestation and SLSA
   provenance are present (`cosign verify-attestation`).
4. `helm pull oci://ghcr.io/7k-inari/charts/inari-agent --version X.Y.Z` succeeds.
5. A non-release push to main leaves release-please's `release_created` output false — nothing is
   tagged or published; the edge image still ships via `edge.yml`.

## Recovering v0.7.2 after a missed push event

This is a fixed-purpose recovery for one reviewed fault, not a general release mechanism. PR #110
merged as `707a32d8010f9143e19c3d6c8b6a72d63dfe5cc9`. The squash result on main is
`f5ba2e49bec00cb4cc08f554ca63424208ce578b` with tree
`9286d25b5b98ff5b506853d08ec774a32c25d3fc`. PR #106 originally stayed OPEN at
`da731ee0d729ee97bc3b50802507704a0abded59` with no `mergeCommit`/`mergedAt`, and no `release.yml`
run or public v0.7.2 artifact was created. Identical trees prove content equivalence, not
publication.

The normal post-merge release-please run subsequently rewrote #106 on its mutable
`release-please--branches--main` branch to propose the next 0.8.0 release. Its current head and
status rollup are therefore **not** v0.7.2 evidence and are never checked out or used as recovery
source. Original evidence remains immutable: `da731ee` has the expected tree/parent and six
successful historical check-runs fetched directly at that exact SHA. Current #106 is checked only
for the expected release-please branch and open/base-main/unmerged/pending state on initial
recovery; a provenanced resume also accepts closed-unmerged state.

The recovery path in `release.yml` uses only a maintainer-only `workflow_dispatch` with an exact
confirmation phrase. It does not call release-please for recovery: release-please searches merged
pending PRs and cannot discover the still-open #106. After guards and the normal `verify` job pass,
reviewed automation creates the ordinary GitHub Release at the fixed full commit; GitHub creates
the associated lightweight tag through that Release operation. No manual tag, second #106 merge,
empty commit, history rewrite, or substitute 0.7.3 is involved.

The workflow reuses the normal image/sign/SBOM/SLSA/manifests/chart jobs. Every source checkout and
the clean Docker `git archive` context use `f5ba2e`; the helper itself comes from a separate
checkout of the reviewed recovery workflow commit. Existing artifacts are validated by digest or
normalized content and reused. Missing stages resume without force, asset clobber, rebuild/repush,
or duplicate attestation. A 502/timeout is resolved by read-back, never a blind retry.

### Recovery review gates

Main currently has no branch protection or rulesets. Do not use `gh pr checks --required`: it can
select zero checks. Watch **all** checks and make the explicit assertions below. At least one
current maintainer/admin approval must name the same head. Any later head invalidates both review
and checks.

Run from an up-to-date checkout of this recovery PR. Required local tools for later verification:
`gh`, `git`, `jq`, `go`, `crane`, `cosign`, `helm`, `kustomize`, and standard Unix utilities.

```bash
set -euo pipefail
export REPO=7K-Inari/inari-agent
export RELEASE_COMMIT=f5ba2e49bec00cb4cc08f554ca63424208ce578b
export RELEASE_TREE=9286d25b5b98ff5b506853d08ec774a32c25d3fc
export TAG=v0.7.2
export VERSION=0.7.2
export IMAGE=ghcr.io/7k-inari/inari-agent
export CHART=oci://ghcr.io/7k-inari/charts/inari-agent
export CONFIRMATION='PUBLISH v0.7.2 AT f5ba2e49bec00cb4cc08f554ca63424208ce578b'

# Replace only this placeholder with the reviewed recovery PR number.
export RECOVERY_PR=<RECOVERY_PR_NUMBER>
export RECOVERY_HEAD="$(gh pr view "$RECOVERY_PR" --repo "$REPO" --json headRefOid --jq .headRefOid)"
gh pr diff "$RECOVERY_PR" --repo "$REPO"
gh pr view "$RECOVERY_PR" --repo "$REPO" \
  --json number,title,state,headRefOid,baseRefName,reviews,statusCheckRollup,url
gh pr checks "$RECOVERY_PR" --repo "$REPO" --watch

# The head must be unchanged after all checks finish.
test "$(gh pr view "$RECOVERY_PR" --repo "$REPO" --json headRefOid --jq .headRefOid)" = "$RECOVERY_HEAD"
export RECOVERY_EVIDENCE="$(mktemp)"
gh pr view "$RECOVERY_PR" --repo "$REPO" \
  --json headRefOid,statusCheckRollup,reviews >"$RECOVERY_EVIDENCE"

# Six named checks must be green at this head; no check may be failed/pending;
# at least one approval must be recorded against this head.
jq -e --arg head "$RECOVERY_HEAD" '
  . as $pr |
  ($pr.headRefOid == $head) and
  (["lint", "test", "build", "helm-chart", "footprint-guard", "kind-e2e"] |
    all(. as $name |
      any($pr.statusCheckRollup[]?;
        .name == $name and .status == "COMPLETED" and .conclusion == "SUCCESS"))) and
  ((any($pr.statusCheckRollup[]?;
      .status != "COMPLETED" or
      (.conclusion | IN("FAILURE", "CANCELLED", "TIMED_OUT", "ACTION_REQUIRED", "STARTUP_FAILURE", "STALE"))) | not)) and
  (any($pr.reviews[]?; .state == "APPROVED" and .commit.oid == $head))
' "$RECOVERY_EVIDENCE"

# At least one same-head approver must currently have admin or maintain access.
MAINTAINER_APPROVER=
while IFS= read -r REVIEWER; do
  [ -n "$REVIEWER" ] || continue
  ROLE="$(gh api "repos/$REPO/collaborators/$REVIEWER/permission" --jq .permission)"
  if [ "$ROLE" = admin ] || [ "$ROLE" = maintain ]; then
    MAINTAINER_APPROVER="$REVIEWER"
    break
  fi
done < <(jq -r --arg head "$RECOVERY_HEAD" \
  '.reviews[]? | select(.state == "APPROVED" and .commit.oid == $head) | .author.login' \
  "$RECOVERY_EVIDENCE")
test -n "$MAINTAINER_APPROVER"

# Repeat immediately before merging; a new head restarts review and CI.
test "$(gh pr view "$RECOVERY_PR" --repo "$REPO" --json headRefOid --jq .headRefOid)" = "$RECOVERY_HEAD"
```

**The user—not the agent—must merge the reviewed recovery PR.** Never merge #106. After the recovery
PR merges, revalidate the immutable release evidence before the initial dispatch:

```bash
git fetch origin main
git merge-base --is-ancestor "$RELEASE_COMMIT" origin/main
test "$(git rev-parse "$RELEASE_COMMIT^{tree}")" = "$RELEASE_TREE"
test "$(git rev-parse "$RELEASE_COMMIT^")" = 707a32d8010f9143e19c3d6c8b6a72d63dfe5cc9
test -z "$(git ls-remote origin "refs/tags/$TAG")"
gh pr view 106 --repo "$REPO" \
  --json number,state,baseRefName,headRefName,mergeCommit,mergedAt,labels
# Authoritative v0.7.2 PR checks remain at the original immutable head, even
# after release-please advances the current branch for a later version.
gh api "repos/$REPO/commits/da731ee0d729ee97bc3b50802507704a0abded59/check-runs?per_page=100" \
  --jq '.check_runs[] | {name,head_sha,status,conclusion,details_url}'
```

### User-only dispatch and full rerun

Only the user performs this dispatch, after merging the reviewed recovery PR:

```bash
gh workflow run release.yml \
  --repo "$REPO" \
  --ref main \
  -f confirmation="$CONFIRMATION"

# With no other operator dispatching concurrently, identify the new run in this
# list and confirm its event/branch before watching it.
gh run list --repo "$REPO" --workflow release.yml \
  --event workflow_dispatch --branch main --limit 5 \
  --json databaseId,url,headSha,headBranch,event,status,createdAt
export RUN_ID=<THE_NEW_DISPATCH_RUN_ID>
gh run view "$RUN_ID" --repo "$REPO" \
  --json databaseId,url,event,headBranch,headSha,status,conclusion
gh run watch "$RUN_ID" --repo "$REPO" --exit-status
```

If a transient stage fails, inspect it and rerun the **entire same run**. Do not use `--failed`, do
not dispatch another target, and do not delete/retag an artifact:

```bash
gh run view "$RUN_ID" --repo "$REPO" --log-failed
gh run rerun "$RUN_ID" --repo "$REPO"
gh run watch "$RUN_ID" --repo "$REPO" --exit-status
```

A full rerun repeats preflight and reconciles partial publication. Any wrong-target/conflict error
stops recovery for a new reviewed incident decision.

### Deterministic correction after partial publication

Run `51647384729` created the exact v0.7.2 tag/Release and signed multi-arch image, then failed
deterministically at SBOM inspection because cosign's signature-only predicate-mismatch response
was misclassified as an unexpected error. Run `51666414468` reused that image and signature,
generated the SBOM and SLSA provenance, then failed when the assetless Release caused gh to print
`no assets to download`, which the install-asset inspection did not recognize as absence. Neither
install.yaml upload nor chart push ran. These are partial publication states, not successful G1
verification.

A same-run full rerun is only for transient failures with unchanged automation: its immutable
recovery-tools checkout cannot acquire a helper fix. A deterministic correction requires a new
reviewed forward PR with exact-head CI and same-head maintainer/admin approval. After the USER merges
it, the USER makes a **new** explicit fixed-target `workflow_dispatch` on the new `main`; earlier
runs supply recovery provenance. The helper accepts SLSA from the current run or from run
`51666414468` only after fetching that run and verifying its exact head
`fd0c92b3523e99afb388e9a773924cc7c266a486`, `workflow_dispatch` event, release.yml path, main
branch, and same-repository metadata. The statement must also retain the required image subject,
generator identity, repository URI, and entry point. Arbitrary/unknown SHAs, push/non-main runs,
other workflows/repositories, and API failures are rejected. Local `RUN_ID` verification applies
the same qualifying-run checks. This reuses existing SLSA without a duplicate generator call.

Do not use the initial-only no-tag assertion for this resume. The existing tag, Release, image,
signature, SBOM, and reviewed prior SLSA must match the fixed evidence and are reused, while only
missing install/chart stages reconcile. Expected absence accepts only complete known gh asset lines
or the exact OCI chart reference's real not-found/manifest-unknown response. Generic `not found`,
HTTP/API/authentication failures, and mixed absence/error output are not absence. There is no hidden
retry, new target, manual tag, artifact deletion, image rebuild/repush, or duplicate attestation.

### Independent public verification

From an up-to-date main checkout containing the merged recovery PR, run the read-only verifier and
save its output with the workflow run URL. The workflow deliberately uses two pinned cosign binaries:
v3.1.5 for image signatures, SPDX, and current OCI referrers, and a separate v2.2.3 binary for the
pinned generator's legacy `sha256-<digest>.att` SLSA attestation. The verifier checks legacy storage
first and then current storage; it never moves or rewrites either attestation.

For an independent local run, install those exact versions into separate temporary paths. Keep v3.1.5
on `PATH` and set `SLSA_COSIGN` to v2.2.3:

```bash
export COSIGN_V3_DIR="$(mktemp -d)"
export COSIGN_V2_DIR="$(mktemp -d)"
GOBIN="$COSIGN_V3_DIR" go install github.com/sigstore/cosign/v3/cmd/cosign@v3.1.5
GOBIN="$COSIGN_V2_DIR" go install github.com/sigstore/cosign/v2/cmd/cosign@v2.2.3
export PATH="$COSIGN_V3_DIR:$PATH"
export SLSA_COSIGN="$COSIGN_V2_DIR/cosign"
```

Then run:

```bash
hack/release-recovery.sh verify
gh run view "$RUN_ID" --repo "$REPO" --json url,conclusion,jobs
```

The following are the core independent checks. The helper additionally checks exact Release notes,
normalized chart content, SLSA statement contents, and a second clean-cache Go download.

```bash
# Independently prove the Git tag and Release target, separate from Go metadata.
test "$(git ls-remote origin "refs/tags/$TAG" | awk 'NR == 1 {print $1}')" = "$RELEASE_COMMIT"
test "$(gh api "repos/$REPO/git/ref/tags/$TAG" --jq .object.sha)" = "$RELEASE_COMMIT"
gh api "repos/$REPO/releases/tags/$TAG" | jq -e \
  --arg sha "$RELEASE_COMMIT" --arg tag "$TAG" '
  .target_commitish == $sha and .tag_name == $tag and .name == $tag and
  (.draft | not) and (.prerelease | not) and .author.login == "github-actions[bot]" and
  ([.assets[].name] | index("install.yaml") != null)'

# One signed multi-arch index; latest must identify the same digest.
export DIGEST="$(crane digest "$IMAGE:$TAG")"
test "$(crane digest "$IMAGE:latest")" = "$DIGEST"
crane manifest "$IMAGE@$DIGEST" | jq -e '
  ([.manifests[] | select(.platform.os == "linux") | .platform.architecture] |
    unique | sort) == ["amd64", "arm64"]'
for ARCH in amd64 arm64; do
  crane config --platform "linux/$ARCH" "$IMAGE@$DIGEST" | jq -e \
    --arg sha "$RELEASE_COMMIT" \
    '.config.Labels["org.opencontainers.image.revision"] == $sha'
done

cosign verify \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity "https://github.com/$REPO/.github/workflows/release.yml@refs/heads/main" \
  "$IMAGE@$DIGEST"
cosign verify-attestation --type spdxjson \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity "https://github.com/$REPO/.github/workflows/release.yml@refs/heads/main" \
  "$IMAGE@$DIGEST"
# Legacy generator attestation with the separate v2.2.3 binary. The reviewed
# helper additionally performs the deterministic v3 current-storage fallback.
"$SLSA_COSIGN" verify-attestation --type slsaprovenance \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity-regexp \
  '^https://github.com/slsa-framework/slsa-github-generator/[.]github/workflows/generator_container_slsa3[.]yml@' \
  "$IMAGE@$DIGEST"
```

SLSA's `configSource` describes the **actual recovery workflow run that generated the attestation**,
which may have a later merge SHA; it is not a backdated f5ba2e push event. After run `51666414468`,
the verifier accepts either the current qualifying run's source or that prior run's exact reviewed
`fd0c92b` source after the run-metadata checks above, together with the required image subject
digest, generator identity, repository, and entry point. Decoded v0.7.1 and v0.7.2 attestations both
use the exact builder `generator_container_slsa3.yml@f7dd8c54c2067bafc12ca7a55595d5ee9b75204a`;
the verifier requires that full generator identity/ref, not a prefix, tag, or lookalike suffix.
The full-SHA checkout assertions and the
signed OCI revision labels bind the built image to f5ba2e. Never spoof the generator's GitHub context.

Go resolution must use the public proxy and sumdb without a private/direct fallback. Require the
requested version, exact full `Origin.Hash`, and authenticated module/content checksums. Record the
actual `Origin.Ref`: Go may legitimately report `refs/heads/main` or another valid `refs/...` value
for an exact tag, so do **not** require `Origin.Ref == refs/tags/v0.7.2`. The independent Git and
GitHub checks above remain the tag-target proof. The helper repeats the download in a second clean
module cache and compares `Sum`/`GoModSum`.

```bash
export GO_VERIFY_DIR="$(mktemp -d)"
(
  cd "$GO_VERIFY_DIR"
  export GOMODCACHE="$GO_VERIFY_DIR/modcache"
  export GOCACHE="$GO_VERIFY_DIR/buildcache"
  GOPROXY=https://proxy.golang.org GOSUMDB=sum.golang.org \
    GOPRIVATE= GONOPROXY= GONOSUMDB= GOFLAGS= \
    go mod download -json "github.com/7K-Inari/inari-agent@$TAG"
) | tee "$GO_VERIFY_DIR/result.json" | jq -e \
  --arg tag "$TAG" --arg sha "$RELEASE_COMMIT" '
  .Version == $tag and
  .Origin.Hash == $sha and
  ((.Origin.Ref? // "") | test("^refs/.+")) and
  ((.Sum? // "") | test("^h1:[A-Za-z0-9+/=]+$")) and
  ((.GoModSum? // "") | test("^h1:[A-Za-z0-9+/=]+$"))'
jq '{Version, Origin, Sum, GoModSum}' "$GO_VERIFY_DIR/result.json"

# Download only; never apply this manifest to a cluster for release verification.
export ASSET_DIR="$(mktemp -d)"
gh release download "$TAG" --repo "$REPO" --pattern install.yaml --dir "$ASSET_DIR"
grep -F "ghcr.io/7k-inari/inari-agent:v0.7.2" "$ASSET_DIR/install.yaml"

# Verify OCI chart availability, metadata, and both rendered release images.
export CHART_DIR="$(mktemp -d)"
helm pull "$CHART" --version "$VERSION" --destination "$CHART_DIR"
tar -xOf "$CHART_DIR/inari-agent-$VERSION.tgz" inari-agent/Chart.yaml |
  grep -Fx "version: $VERSION"
# Helm may serialize appVersion quoted or unquoted; compare its scalar value.
test "$(tar -xOf "$CHART_DIR/inari-agent-$VERSION.tgz" inari-agent/Chart.yaml |
  awk '/^appVersion:/ {gsub(/"/, "", $2); print $2}')" = "$TAG"
test "$(helm template inari-agent "$CHART_DIR/inari-agent-$VERSION.tgz" \
  --set image.tag="$TAG" | grep -Fc "image: \"$IMAGE:$TAG\"")" -eq 2
```

Every check must pass; a green workflow conclusion alone is insufficient. W6 remains blocked until
this public G1 evidence is complete.

### Preserve #106 for the next release

After successful independent verification, #106 must remain OPEN and UNMERGED as release-please's
normal later-release PR. It now represents 0.8.0; the original immutable v0.7.2 evidence is still
`da731ee0d729ee97bc3b50802507704a0abded59`/`f5ba2e49bec00cb4cc08f554ca63424208ce578b`.
Closing #106 is not a recovery-completion or G1 requirement. Confirm its state read-only:

```bash
gh pr view 106 --repo "$REPO" \
  --json number,state,baseRefName,headRefName,mergeCommit,mergedAt,labels | jq -e '
    .number == 106 and .state == "OPEN" and .baseRefName == "main" and
    .headRefName == "release-please--branches--main" and
    .mergeCommit == null and .mergedAt == null and
    any(.labels[]?; .name == "autorelease: pending")'
```

Do not close or merge #106, do not add `autorelease: tagged` by hand, and do not rewrite its
branch/commit evidence. If #106 unexpectedly becomes merged or otherwise incoherent, stop for a
separate incident decision. Future changes continue through the ordinary release-please PR flow
and a later SemVer. A bad published release is handled by a forward patch release, never by
deleting or retagging v0.7.2 or moving `latest` backward.
