#!/usr/bin/env bash
# Proves the release ldflags stamp the connector's version (the spec's Version
# is what Conduit keys a standalone plugin by; an unstamped "(devel)" binary
# breaks pipelines that pin a version). The Go linker silently ignores -X for a
# symbol that does not exist, so a wrong path builds cleanly; this runs
# TestSpecification_VersionStamp with the exact ldflags from .goreleaser.yml,
# the single source of truth, and fails if the spec does not report TAG.
#
# Usage: scripts/check-version-stamp.sh TAG
# With GITHUB_ENV set, it also exports LDFLAGS for the publish build.
set -euo pipefail
tag=${1:?usage: $0 TAG}
cd "$(dirname "$0")/.."
# The one ldflags line of .goreleaser.yml, with its template filled in.
ldflags=$(sed -n 's/^ *- "\(.*-X .*\)"$/\1/p' .goreleaser.yml | head -1)
if [ -z "$ldflags" ]; then
  echo "::error::no -X ldflags line in .goreleaser.yml" >&2
  exit 1
fi
ldflags=${ldflags//\{\{ .Tag \}\}/$tag}
echo "ldflags: $ldflags"
EXPECT_VERSION="$tag" go test -count=1 -run '^TestSpecification_VersionStamp$' -ldflags "$ldflags" .
if [ -n "${GITHUB_ENV:-}" ]; then
  echo "LDFLAGS=$ldflags" >> "$GITHUB_ENV"
fi
