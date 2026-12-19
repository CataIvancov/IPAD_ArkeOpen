#!/usr/bin/env bash
# Repo hygiene guard for the IPAD monorepo.
#
# Policy (see ops/README.md): git holds code + declarative schema/config only.
# Database DATA, media (PDFs/images), logs, backups, runtime state and real
# secrets live in Google Drive snapshots or on the server, never in git.
#
# Two modes:
#   - CI / regression guard: set BASE_REF to only check files added or changed
#     since that ref (so legacy debt never blocks an unrelated change).
#   - Audit: leave BASE_REF empty to scan every tracked file and list all debt.
#
# Env:
#   BASE_REF   git ref to diff against (empty = scan all tracked files)
#   MAX_BYTES  size ceiling for a single tracked file (default 5 MiB)
set -euo pipefail

MAX_BYTES="${MAX_BYTES:-5242880}"
BASE_REF="${BASE_REF:-}"

if [[ -n "$BASE_REF" ]] && git rev-parse --verify --quiet "${BASE_REF}^{commit}" >/dev/null; then
  mapfile -t files < <(git diff --name-only --diff-filter=ACMR "$BASE_REF"...HEAD)
  mode="files changed since $BASE_REF"
else
  mapfile -t files < <(git ls-files)
  mode="all tracked files"
fi

violations=0
report() { printf '  %-9s %s\n' "[$1]" "$2"; violations=$((violations + 1)); }

for f in "${files[@]}"; do
  [[ -z "$f" ]] && continue
  [[ -e "$f" ]] || continue  # deleted in this diff

  base="$(basename "$f")"

  case "$f" in
    *.pdf | *.PDF)                report media    "$f — PDFs belong in Google Drive" ;;
    *.log | *server_log*.txt)     report log      "$f — logs are runtime output, not source" ;;
    *.bak | *.bak[0-9] | *.orig | *.tmp) report backup "$f — backup/temp file" ;;
    server-runtime-copy/*)        report runtime  "$f — runtime state, not source" ;;
    *.sql.gz | *.dump | *.pgdump) report db-dump  "$f — database dumps belong in Google Drive" ;;
  esac

  # Real secret env files; templates (.example/.dist/.sample/.template) are allowed.
  case "$base" in
    .env | .env.*)
      case "$base" in
        .env.example | .env.dist | .env.sample | .env.template) : ;;
        *) report secret "$f — a real .env must never be committed" ;;
      esac
      ;;
  esac

  size="$(stat -c%s "$f" 2>/dev/null || wc -c <"$f")"
  if ((size > MAX_BYTES)); then
    report oversize "$f — $((size / 1024)) KiB exceeds $((MAX_BYTES / 1024)) KiB (move large data/media to Google Drive)"
  fi
done

echo "repo-hygiene: scanned ${mode} (${#files[@]} files); ${violations} violation(s)"
if ((violations > 0)); then
  echo "" >&2
  echo "FAILED. Move the files above to Google Drive / pg_dump snapshots and keep them out of git." >&2
  exit 1
fi
echo "OK — no hygiene violations."
