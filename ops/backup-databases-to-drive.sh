#!/usr/bin/env bash
# Run ON the Biznet VPS. Dumps the IPAD databases and copies the compressed
# dumps to Google Drive with rclone. Database DATA lives in Google Drive
# snapshots, never in git. Safe to run from cron.
#
# The three IPAD databases usually live in two places:
#   - arches_ipad        native PostgreSQL (Arches)
#   - arkeopen, arkeogis Dockerized PostGIS (ArkeOpen/ArkeoGIS)
# If they listen on different host/port, run this script once per instance with
# the matching PGHOST/PGPORT/DBS, or set DBS to the subset for each instance.
#
# Env (override as needed):
#   DBS            space-separated db names   (default: "arches_ipad arkeopen arkeogis")
#   PGHOST/PGPORT  server connection          (default: localhost / 5432)
#   PGUSER         role                        (default: postgres)
#   PGPASSWORD     password (export it, or use ~/.pgpass; never commit it)
#   RCLONE_REMOTE  rclone destination          (default: gdrive:IPAD/db-backups)
#   OUT_DIR        local staging dir           (default: $HOME/ipad/db-backups)
#   RETENTION_DAYS local dumps pruned after N  (default: 30)
set -euo pipefail

DBS="${DBS:-arches_ipad arkeopen arkeogis}"
PGHOST="${PGHOST:-localhost}"
PGPORT="${PGPORT:-5432}"
PGUSER="${PGUSER:-postgres}"
RCLONE_REMOTE="${RCLONE_REMOTE:-gdrive:IPAD/db-backups}"
OUT_DIR="${OUT_DIR:-$HOME/ipad/db-backups}"
RETENTION_DAYS="${RETENTION_DAYS:-30}"
STAMP="$(date -u +%Y%m%d-%H%M%SZ)"

command -v pg_dump >/dev/null || { echo "pg_dump not found" >&2; exit 1; }
command -v rclone  >/dev/null || { echo "rclone not found (configure a Google Drive remote first)" >&2; exit 1; }

mkdir -p "$OUT_DIR"

for db in $DBS; do
  out="$OUT_DIR/${db}-${STAMP}.sql.gz"
  echo "Dumping ${db} -> ${out}"
  pg_dump -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" \
    --no-owner --no-privileges "$db" | gzip -9 >"$out"
done

echo "Uploading ${STAMP} dumps to ${RCLONE_REMOTE}"
rclone copy "$OUT_DIR" "$RCLONE_REMOTE" --include "*-${STAMP}.sql.gz"

# Drive holds the archive; prune local staging after the retention window.
find "$OUT_DIR" -name '*.sql.gz' -type f -mtime +"$RETENTION_DAYS" -delete
echo "Backup complete."
