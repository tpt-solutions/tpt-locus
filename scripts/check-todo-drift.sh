#!/usr/bin/env bash
# check-todo-drift.sh
#
# Guards against the TODO.md checklist silently drifting from reality
# (spec.txt Phase 0 item: "CI check that this TODO.md's checked-off items
# correspond to code that actually exists").
#
# For every item marked `[x]` in TODO.md, this script requires *evidence* in
# the repository that the work was actually done. Evidence is any one of:
#   1. a backtick-quoted relative path in the item text that exists as a file
#      (e.g. "`tpt-locus-core/src/agent/state.rs`"), or
#   2. a source file whose name contains the derived slug, or
#   3. a `TODO-EVIDENCE:<slug>` marker string anywhere in the tree, or
#   4. a file `.todo-evidence/<slug>` committed to the repo.
#
# If a checked item has no evidence, the script exits non-zero and fails CI,
# preventing "checkbox theater".
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TODO="$ROOT/TODO.md"
cd "$ROOT"

slugify() {
  printf '%s' "$1" | tr '[:upper:]' '[:lower:]' \
    | sed -E 's/[^a-z0-9]+/-/g; s/^-+//; s/-+$//'
}

file_exists() {
  [ -e "$1" ]
}

# Does the item text contain a backtick-quoted relative path that exists?
path_evidence() {
  local text="$1"
  # Every `...` span is treated as a candidate path and tested for existence.
  local path
  while IFS= read -r path; do
    [ -z "$path" ] && continue
    if file_exists "$path"; then
      return 0
    fi
  done < <(printf '%s\n' "$text" | grep -oE '`[^`]+`' | tr -d '`')
  return 1
}

slug_evidence() {
  local slug="$1"
  if find . -path ./target -prune -o -type f -name "*${slug}*" -print 2>/dev/null | grep -q .; then
    return 0
  fi
  if grep -rqE "TODO-EVIDENCE:${slug}" --exclude-dir=target --exclude-dir=.git . 2>/dev/null; then
    return 0
  fi
  if [ -f ".todo-evidence/${slug}" ]; then
    return 0
  fi
  return 1
}

if [ ! -f "$TODO" ]; then
  echo "TODO.md not found at $TODO" >&2
  exit 1
fi

checked=0
missing=0
# Accumulate the full item text (may span multiple indented lines).
item=""
flush() {
  if [ -n "$item" ]; then
    text="$item"
    item=""
    if [[ "$text" =~ ^[[:space:]]*-[[:space:]]*\[x\][[:space:]]*(.*)$ ]]; then
      body="${BASH_REMATCH[1]}"
      slug="$(slugify "$body")"
      checked=$((checked + 1))
      if path_evidence "$text" || slug_evidence "$slug"; then
        echo "OK   [$slug] $body"
      else
        echo "MISSING EVIDENCE [$slug] $body" >&2
        missing=$((missing + 1))
      fi
    fi
  fi
}

item_re='^[[:space:]]*-[[:space:]]*\[[ x]\][[:space:]]'
while IFS= read -r line; do
  if [[ "$line" =~ $item_re ]]; then
    flush
    item="$line"
  elif [[ "$line" =~ ^[[:space:]]+ ]] && [ -n "$item" ]; then
    # Continuation line of the current item.
    item="$item"$'\n'"$line"
  else
    item=""
  fi
done < "$TODO"
flush

echo "checked items: $checked"
if [ "$missing" -gt 0 ]; then
  echo "ERROR: $missing checked TODO item(s) have no backing code. Uncheck or add evidence." >&2
  exit 1
fi
echo "TODO drift check passed."
