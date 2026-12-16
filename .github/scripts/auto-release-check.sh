#!/usr/bin/env bash
# Decides whether a ref can get an automatic patch release.
#
# Usage: auto-release-check.sh [ref]   (default: HEAD)
#
# Looks at every non-merge commit since the last stable tag (vX.Y.Z) reachable
# from the ref. A release is allowed only when every commit is a Renovate
# update: by a bot author, a fix(deps), chore(deps) or ci(deps) commit, and
# with no co-author who is not a bot. At least one must be fix(deps).
# Renovate PRs that a person merged count too, because they were reviewed.
# Any commit of our own is left to an admin.
#
# Environment:
#   BOT_AUTHORS   extended regex of bot author names (default: renovate\[bot\])
#   REPORT_FILE   where to write the Markdown report (default: stdout)
#   GITHUB_OUTPUT step outputs, set by GitHub Actions (optional)
#
# Outputs:
#   decision  release | manual | none
#   notify    true when Renovate updates that ship are waiting for an admin
#   last      last stable tag
#   next      next patch tag
#   sha       commit to tag

set -euo pipefail

ref="${1:-HEAD}"
bot_authors="${BOT_AUTHORS:-renovate\[bot\]}"
report="${REPORT_FILE:-/dev/stdout}"
out="${GITHUB_OUTPUT:-/dev/null}"

allowed='^(fix|chore|ci)\(deps\): '
ships='^fix\(deps\): '
# Older configs typed minor and major updates feat(deps). They still notify.
bot_ships='^(fix|feat)\(deps\)!?: '

sha=$(git rev-parse --verify "${ref}^{commit}")

last=$(git tag --merged "$sha" --list 'v*' --sort=-v:refname \
  | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | head -n1 || true)
if [[ -z "$last" ]]; then
  echo "::error::No stable tag (vX.Y.Z) is reachable from $ref." >&2
  exit 1
fi

IFS=. read -r major minor patch <<< "${last#v}"
next="v${major}.${minor}.$((patch + 1))"

lines=()
blocked=0
shipping=0
bot_pending=0
reasons=()

while IFS=$'\x1f' read -r hash author subject coauthors; do
  [[ -z "$hash" ]] && continue
  short="${hash:0:7}"
  is_bot=false
  [[ "$author" =~ ^(${bot_authors})$ ]] && is_bot=true

  # Squash-merging a Renovate PR that a person pushed to adds that person as
  # Co-authored-by. Their change has not been released by anyone.
  people=()
  while IFS= read -r co; do
    co="${co%%<*}"
    co="${co%"${co##*[![:space:]]}"}"
    co="${co#"${co%%[![:space:]]*}"}"
    [[ -z "$co" || "$co" =~ ^(${bot_authors})$ ]] && continue
    people+=("$co")
  done < <(tr '\035' '\n' <<< "$coauthors")

  if [[ "$is_bot" == true && "$subject" =~ $bot_ships ]]; then
    bot_pending=$((bot_pending + 1))
  fi

  if [[ "$is_bot" != true ]]; then
    blocked=$((blocked + 1))
    lines+=("- ❌ \`$short\` $subject ($author): not a Renovate update")
  elif [[ ! "$subject" =~ $allowed ]]; then
    blocked=$((blocked + 1))
    lines+=("- ❌ \`$short\` $subject ($author): not a fix(deps), chore(deps) or ci(deps) commit")
  elif [[ ${#people[@]} -gt 0 ]]; then
    blocked=$((blocked + 1))
    printf -v who '%s, ' "${people[@]}"
    lines+=("- ❌ \`$short\` $subject ($author): also changed by ${who%, }")
  elif [[ "$subject" =~ $ships ]]; then
    shipping=$((shipping + 1))
    lines+=("- ✅ \`$short\` $subject ($author)")
  else
    lines+=("- ➖ \`$short\` $subject ($author): does not ship")
  fi
done < <(git log --no-merges --reverse \
  --format='%H%x1f%an%x1f%s%x1f%(trailers:key=Co-authored-by,valueonly,separator=%x1d)' \
  "${last}..${sha}")

if git rev-parse -q --verify "refs/tags/${next}" >/dev/null; then
  blocked=$((blocked + 1))
  reasons+=("Tag ${next} already exists but is not on this branch.")
fi

if [[ ${#lines[@]} -eq 0 ]]; then
  decision=none
  result="Nothing has changed since ${last}."
elif [[ $blocked -gt 0 ]]; then
  decision=manual
  result="Not released automatically. An admin decides on the next release."
elif [[ $shipping -eq 0 ]]; then
  decision=none
  result="Nothing to release. No change since ${last} ships."
else
  decision=release
  result="Release ${next}."
fi

notify=false
[[ "$decision" == manual && $bot_pending -gt 0 ]] && notify=true

{
  echo "## Auto-release check"
  echo
  echo "Last stable release: \`${last}\`. Main is at \`${sha:0:7}\`."
  echo
  echo "**${result}**"
  for r in "${reasons[@]+"${reasons[@]}"}"; do echo; echo "$r"; done
  if [[ ${#lines[@]} -gt 0 ]]; then
    echo
    echo "Commits since ${last}:"
    echo
    printf '%s\n' "${lines[@]}"
    echo
    echo "✅ ships, released automatically · ➖ does not ship · ❌ needs an admin"
  fi
} > "$report"

{
  echo "decision=$decision"
  echo "notify=$notify"
  echo "last=$last"
  echo "next=$next"
  echo "sha=$sha"
} >> "$out"
