#!/usr/bin/env bash
set -euo pipefail

zero=0000000000000000000000000000000000000000
# The repository was created before Conventional Commits were adopted.
legacy_root=785b9c47805231eeeec6439afe648dbf27761c10

if [[ "$COMMIT_TO" == "$zero" ]]; then
  exit 0
fi

require_commit() {
  if ! git cat-file -e "$1^{commit}" 2>/dev/null &&
     ! git fetch --no-tags origin "$1"; then
    echo "Cannot determine the commit range: unable to fetch commit $1." >&2
    exit 1
  fi
}

require_commit "$COMMIT_TO"
if [[ "$COMMIT_FROM" != "$zero" ]]; then
  require_commit "$COMMIT_FROM"
elif [[ "$PUSH_REF" != "refs/heads/$DEFAULT_BRANCH" ]]; then
  default_ref="refs/remotes/origin/$DEFAULT_BRANCH"
  if git show-ref --verify --quiet "$default_ref"; then
    if base=$(git merge-base "$default_ref" "$COMMIT_TO") &&
       [[ "$base" != "$COMMIT_TO" ]]; then
      COMMIT_FROM=$base
    fi
  fi
fi

if [[ "$COMMIT_FROM" != "$zero" ]] && git merge-base "$COMMIT_FROM" "$COMMIT_TO" >/dev/null; then
  npx --no-install commitlint --from "$COMMIT_FROM" --to "$COMMIT_TO"
else
  # commitlint requires a merge base for --from/--to. With unrelated history,
  # Git can still compute the new commits from the two verified endpoints.
  if [[ "$COMMIT_FROM" != "$zero" ]]; then
    commits=$(git rev-list --reverse "$COMMIT_FROM..$COMMIT_TO")
  else
    commits=$(git rev-list --reverse "$COMMIT_TO")
  fi
  [[ -n "$commits" ]] || exit 0
  while IFS= read -r sha; do
    if [[ "$sha" == "$legacy_root" ]]; then
      continue
    fi
    git show -s --format=%B "$sha" | npx --no-install commitlint
  done <<< "$commits"
fi
