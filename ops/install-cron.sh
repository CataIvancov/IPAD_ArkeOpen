#!/usr/bin/env bash
# Install (or update/remove) the IPAD ops cron jobs on the Biznet VPS.
#
# Run this ONCE on the server (it cannot be run from a Cloud Agent — it has to
# execute on the box that holds the apps and databases). It is idempotent:
# re-running replaces the managed block instead of duplicating it.
#
# Secrets are kept in a sourced env file (chmod 600), never written into the
# crontab text (which `crontab -l` would expose).
#
# Usage:
#   bash ops/install-cron.sh             # install or update the cron block
#   bash ops/install-cron.sh --show      # print what would be installed; no change
#   bash ops/install-cron.sh --uninstall # remove the managed cron block
#
# Env overrides:
#   REPO_DIR         repo checkout      (default: $HOME/ipad/ipad_arkeopen)
#   CONFIG_DIR       secrets dir        (default: $HOME/.config/ipad)
#   LOG_DIR          cron log dir       (default: $HOME/ipad)
#   BACKUP_SCHEDULE  cron expr          (default: "15 2 * * *" — nightly 02:15)
#   SYNC_SCHEDULE    cron expr          (default: "0 * * * *"  — hourly)
set -euo pipefail

REPO_DIR="${REPO_DIR:-$HOME/ipad/ipad_arkeopen}"
CONFIG_DIR="${CONFIG_DIR:-$HOME/.config/ipad}"
LOG_DIR="${LOG_DIR:-$HOME/ipad}"
BACKUP_SCHEDULE="${BACKUP_SCHEDULE:-15 2 * * *}"
SYNC_SCHEDULE="${SYNC_SCHEDULE:-0 * * * *}"

OPS_ENV="$CONFIG_DIR/ops.env"
BEGIN="# >>> IPAD ops (managed by ops/install-cron.sh) >>>"
END="# <<< IPAD ops (managed by ops/install-cron.sh) <<<"

mode="install"
case "${1:-}" in
  --uninstall) mode="uninstall" ;;
  --show)      mode="show" ;;
  "")          mode="install" ;;
  *) echo "Unknown argument: $1 (use --show or --uninstall)" >&2; exit 2 ;;
esac

build_block() {
  cat <<EOF
$BEGIN
# Nightly database snapshot to Google Drive
$BACKUP_SCHEDULE . "$OPS_ENV"; /bin/bash "$REPO_DIR/ops/backup-databases-to-drive.sh" >> "$LOG_DIR/backup.log" 2>&1
# Hourly Hasura schema export + push (schema only)
$SYNC_SCHEDULE . "$OPS_ENV"; SCHEMA_ONLY=1 /bin/bash "$REPO_DIR/ops/sync-repo-from-server.sh" >> "$LOG_DIR/sync.log" 2>&1
$END
EOF
}

# Print the current crontab with any existing managed block removed.
current_without_block() {
  crontab -l 2>/dev/null | awk -v b="$BEGIN" -v e="$END" '
    $0==b {skip=1}
    skip==0 {print}
    $0==e {skip=0}
  '
}

print_block_from_crontab() {
  crontab -l 2>/dev/null | awk -v b="$BEGIN" -v e="$END" '$0==b{p=1} p{print} $0==e{p=0}'
}

if [ "$mode" = "show" ]; then
  echo "REPO_DIR   = $REPO_DIR"
  echo "CONFIG_DIR = $CONFIG_DIR   (secrets in $OPS_ENV)"
  echo "LOG_DIR    = $LOG_DIR"
  echo
  echo "Cron block that would be installed:"
  build_block
  exit 0
fi

if [ "$mode" = "uninstall" ]; then
  # Capture fully before writing so reading and replacing never race.
  new_crontab="$(current_without_block)"
  printf '%s\n' "$new_crontab" | crontab -
  echo "Removed IPAD ops cron block."
  exit 0
fi

# ---- install / update ----
for s in backup-databases-to-drive.sh sync-repo-from-server.sh; do
  [ -f "$REPO_DIR/ops/$s" ] || { echo "Not found: $REPO_DIR/ops/$s  (set REPO_DIR to the repo checkout)" >&2; exit 1; }
done

mkdir -p "$LOG_DIR" "$CONFIG_DIR"
chmod 700 "$CONFIG_DIR"

# Create the secrets template once; never overwrite a filled-in file.
if [ ! -f "$OPS_ENV" ]; then
  ( umask 077
    cat > "$OPS_ENV" <<EOF
# IPAD ops secrets — sourced by cron. chmod 600. NEVER commit this file.
# Fill in the empty values below before the jobs can succeed.
export REPO_DIR="$REPO_DIR"
export HASURA_ENDPOINT="http://localhost:8080"
export HASURA_ADMIN_SECRET=""
export PGHOST="localhost"
export PGPORT="5432"
export PGUSER="postgres"
export PGPASSWORD=""
export RCLONE_REMOTE="gdrive:IPAD/db-backups"
EOF
  )
  chmod 600 "$OPS_ENV"
  echo "Created secrets template: $OPS_ENV  (edit it and fill in the values)"
else
  echo "Keeping existing secrets file: $OPS_ENV"
fi

# Warn (do not fail) about tools the jobs need.
for t in crontab pg_dump rclone hasura; do
  command -v "$t" >/dev/null 2>&1 || echo "WARN: '$t' not on PATH — install it before the jobs can run." >&2
done

# Capture the full new crontab before writing so reading the old one and
# replacing it can never race (keeps any unrelated existing entries intact).
new_crontab="$(current_without_block; build_block)"
printf '%s\n' "$new_crontab" | crontab -

echo "Installed/updated IPAD ops cron block:"
print_block_from_crontab
echo
echo "Next steps on the server:"
echo "  1. Edit $OPS_ENV and fill in HASURA_ADMIN_SECRET / PGPASSWORD (and adjust the rest)."
echo "  2. Ensure rclone has a Google Drive remote: rclone config"
echo "  3. Done — cron runs the jobs on schedule, no IDE connection needed."
