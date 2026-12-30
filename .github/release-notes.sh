#!/usr/bin/env bash
# Prints what CHANGELOG.md says of a release's tag (v0.2.0, say), or fails if the tag is not the version in Cargo.toml or
# the changelog has nothing for it.
set -euo pipefail
cd "$(dirname "$0")/.."

tag=${1:?give the tag}
version=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -n 1)
if [[ "$tag" != "v$version" ]]; then
  echo "::error::The tag is $tag, but Cargo.toml has version $version" >&2
  exit 1
fi

# the lines under the version's underlined heading, up to the next heading: a line is only printed once the one after it
# has been seen not to underline it
notes=$(awk -v version="$version" '
  /^-+$/ && found { ended = 1; exit }
  /^-+$/ && previous == version { found = 1; next }
  found && held { print previous }
  { previous = $0; held = found }
  END { if (held && !ended) print previous }
' CHANGELOG.md | sed '/./,$!d')
if [[ -z "$notes" ]]; then
  echo "::error::CHANGELOG.md has nothing for $version" >&2
  exit 1
fi
echo "$notes"
