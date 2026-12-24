#!/bin/sh
set -eu

# A merge commit can make release-plz check out the PR parent. Require a squash.
test "$(git rev-list --parents -n 1 HEAD | wc -w)" -eq 2
test "$(git rev-parse HEAD)" = "$APPROVED_SHA"
test "$GITHUB_SHA" = "$APPROVED_SHA"
test "$(gh api "repos/$GITHUB_REPOSITORY/commits/main" --jq .sha)" = "$APPROVED_SHA"

conclusion=$(gh run list -w ci.yml -b main -e push -c "$APPROVED_SHA" -L 1 --json conclusion --jq '.[0].conclusion')
test "$conclusion" = success

# Stable releases require Windows support and a separate policy change.
cargo metadata --locked --no-deps --format-version 1 | jq -e '
  [.packages[] | select(.publish != [])] |
  (map(.name) | sort) == ["vitreon", "vitreon-derive", "vitreon-storage"] and
  (map(.version) | unique | length) == 1 and
  all(.version | test("^0[.]1[.]0-alpha[.][1-9][0-9]*$"))'
