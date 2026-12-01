#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
SCRIPT=hack/release-version.sh
failures=0

check_eq() {
  local name=$1 expected=$2 actual=$3
  if [[ "$actual" == "$expected" ]]; then
    echo "ok: $name"
  else
    printf 'FAIL: %s\nexpected:\n%s\nactual:\n%s\n' "$name" "$expected" "$actual" >&2
    failures=$((failures + 1))
  fi
}

check_rejected() {
  local name=$1
  shift
  if "$SCRIPT" "$@" >/dev/null 2>&1; then
    echo "FAIL: $name" >&2
    failures=$((failures + 1))
  else
    echo "ok: $name"
  fi
}

check_eq "stable channel" stable "$("$SCRIPT" channel 0.7.0)"
check_eq "RC channel" rc "$("$SCRIPT" channel 0.7.0-rc.2)"
check_eq "agent stable tags retain existing aliases" $'example.test/agent:v0.7.0\nexample.test/agent:latest' \
  "$("$SCRIPT" agent-tags example.test/agent 0.7.0)"
check_eq "agent RC image keeps v prefix and drops latest" 'example.test/agent:v0.7.0-rc.2' \
  "$("$SCRIPT" agent-tags example.test/agent 0.7.0-rc.2)"

for version in 0.7.0-rc.0 0.7.0-rc.01 0.7.0-rc 0.7.0-beta.1 edge main-abc latest 0.07.0 '0.7.0;echo-pwned'; do
  check_rejected "reject $version" validate "$version"
done

sha=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
digest=sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
check_eq "manifest records agent source and chart digest" \
  '{"artifacts":{"chart":"'"$digest"'","image":"'"$digest"'"},"channel":"rc","schemaVersion":1,"sourceSha":"'"$sha"'","sourceTag":"v0.7.0-rc.2","version":"0.7.0-rc.2"}' \
  "$("$SCRIPT" manifest 0.7.0-rc.2 "$sha" "image=$digest" "chart=$digest")"
check_rejected "manifest rejects malformed digest" manifest 0.7.0-rc.2 "$sha" chart=latest

if (( failures > 0 )); then
  echo "$failures release-version test(s) failed" >&2
  exit 1
fi
echo "all release-version tests passed"
