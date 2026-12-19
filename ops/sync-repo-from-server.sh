#!/usr/bin/env bash
# Run ON the Biznet VPS. Keeps the GitHub repo up to date from the running
# ArkeOpen/ArkeoGIS app: exports the Hasura schema (which otherwise lives only
# inside the database) and commits source + schema changes.
#
# It NEVER touches database DATA or media — those go to Google Drive via
# backup-databases-to-drive.sh. Safe to run from cron.
#
# Env (override as needed):
#   REPO_DIR         checkout location            (default: $HOME/ipad/ipad_arkeopen)
#   HASURA_DIR       hasura project dir           (default: $REPO_DIR/arke-platform/server/hasura)
#   HASURA_ENDPOINT  running hasura endpoint       (default: http://localhost:8080)
#   HASURA_ADMIN_SECRET  admin secret (export it; never commit it)
#   BRANCH           branch to sync onto          (default: main)
#   SCHEMA_ONLY      "1" to commit schema only, not app source (default: 0)
set -euo pipefail

REPO_DIR="${REPO_DIR:-$HOME/ipad/ipad_arkeopen}"
HASURA_DIR="${HASURA_DIR:-$REPO_DIR/arke-platform/server/hasura}"
HASURA_ENDPOINT="${HASURA_ENDPOINT:-http://localhost:8080}"
BRANCH="${BRANCH:-main}"
SCHEMA_ONLY="${SCHEMA_ONLY:-0}"

cd "$REPO_DIR"
git fetch origin "$BRANCH"
git checkout "$BRANCH"
git pull --ff-only origin "$BRANCH"

# 1. Export Hasura metadata (tracked tables, relationships, permissions) so the
#    database's declarative definition is versioned in git.
if command -v hasura >/dev/null 2>&1; then
  ( cd "$HASURA_DIR" && hasura metadata export \
      --endpoint "$HASURA_ENDPOINT" \
      ${HASURA_ADMIN_SECRET:+--admin-secret "$HASURA_ADMIN_SECRET"} )
else
  echo "WARN: hasura CLI not found; skipping metadata export." >&2
fi

# 2. Stage schema (and, unless SCHEMA_ONLY, app source). .gitignore plus the
#    repo-hygiene guard keep data/media/logs/secrets out.
git add -A arke-platform/server/hasura arke-platform/server/sql
if [ "$SCHEMA_ONLY" != "1" ]; then
  git add -A \
    arke-platform/web-app arke-platform/web-admin \
    arke-platform/server/arkeoserver/src \
    arke-platform/server/docker-compose.yaml \
    arke-platform/scripts \
    arke-platform/package.json arke-platform/package-lock.json 2>/dev/null || true
fi

if git diff --cached --quiet; then
  echo "No schema/source changes to sync."
  exit 0
fi

# Enforce the same hygiene policy locally before pushing.
BASE_REF="origin/$BRANCH" bash "$(dirname "$0")/ci/check-repo-hygiene.sh" || {
  echo "Hygiene check failed; aborting sync. Unstage the offending files." >&2
  exit 1
}

git commit -m "chore(sync): schema + source from server $(date -u +%Y-%m-%dT%H:%MZ)"
git push origin "$BRANCH"
echo "Synced to origin/$BRANCH."
