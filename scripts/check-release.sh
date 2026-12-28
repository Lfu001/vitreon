#!/bin/sh
set -eu

# A merge commit can make release-plz check out the PR parent. Require a squash.
test "$(git rev-list --parents -n 1 HEAD | wc -w)" -eq 2
test "$(git rev-parse HEAD)" = "$APPROVED_SHA"
test "$GITHUB_SHA" = "$APPROVED_SHA"

# Cargo runs before release-plz, so enforce the release PR gate before any upload.
# The prepare job creates PRs as github-actions[bot] (41898282).
pulls=$(gh api "repos/$GITHUB_REPOSITORY/commits/$APPROVED_SHA/pulls")
printf '%s\n' "$pulls" | jq -e --arg repo "$GITHUB_REPOSITORY" --arg sha "$APPROVED_SHA" '
  length == 1 and (.[0] |
    .merged_at != null and .merge_commit_sha == $sha and
    .base.repo.full_name == $repo and .base.ref == "main" and
    .head.repo.full_name == $repo and (.head.ref | startswith("release-plz-")) and
    .user.id == 41898282)' >/dev/null

conclusion=$(gh run list -w ci.yml -b main -e push -c "$APPROVED_SHA" -L 1 --json conclusion --jq '.[0].conclusion')
test "$conclusion" = success

# Stable releases require Windows support and a separate policy change.
version=$(cargo metadata --locked --no-deps --format-version 1 | jq -er '
  [.packages[] | select(.publish != [])] |
  select((map(.name) | sort) == ["vitreon", "vitreon-derive", "vitreon-storage"] and
    all(.publish == ["crates-io"]) and (map(.version) | unique | length) == 1) |
  .[0].version | select(test("^0[.]1[.]0-alpha[.][1-9][0-9]*$"))')

# release-plz skips existing tags, even when they point at another commit.
tags=$(git tag --list "v$version" "vitreon-derive-v$version" "vitreon-storage-v$version")
test -z "$tags"
test "$(gh api "repos/$GITHUB_REPOSITORY/commits/main" --jq .sha)" = "$APPROVED_SHA"
