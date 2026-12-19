# IPAD repo sync & backup automation

This folder holds the "keep GitHub and the server in sync" automation for the
IPAD project. It encodes one rule:

> **git holds code + declarative schema/config only.** Database DATA, media
> (PDFs/images), logs, backups, runtime state and real secrets live in Google
> Drive snapshots or on the server — never in git.

There are two layers: one runs in GitHub automatically, one runs on the VPS.

## 1. GitHub Actions — hygiene guard (runs automatically)

`.github/workflows/repo-hygiene.yml` runs on every pull request and every push
to `main`. It calls `ci/check-repo-hygiene.sh`, which fails the build if a
**newly added or changed** file is a PDF/media, a log, a backup/temp file,
runtime state, a database dump, a real `.env`, or larger than 5 MiB. Only files
changed relative to the base are checked, so existing legacy files never block
an unrelated change.

Run the same check locally:

```bash
# Audit everything currently tracked (lists existing debt):
bash ops/ci/check-repo-hygiene.sh

# Regression mode — only what this branch adds vs main:
BASE_REF=origin/main bash ops/ci/check-repo-hygiene.sh
```

## 2. VPS cron scripts (run on Biznet, where the apps and data live)

GitHub Actions cannot reach the private VPS or its databases, so the "pull from
the running apps" half runs on the server itself. Install these as cron jobs
once, via the Remote-SSH session or directly on the box.

### `sync-repo-from-server.sh` — schema + source → GitHub

Exports the Hasura schema (which otherwise only exists inside the database) and
commits source + schema changes. It runs the hygiene guard before pushing.

```bash
export HASURA_ADMIN_SECRET='…'          # never commit this
REPO_DIR="$HOME/ipad/ipad_arkeopen" \
  bash ops/sync-repo-from-server.sh
# schema only (leave app-source commits to humans):
SCHEMA_ONLY=1 bash ops/sync-repo-from-server.sh
```

### `backup-databases-to-drive.sh` — pg_dump → Google Drive

Dumps `arches_ipad`, `arkeopen`, `arkeogis` and copies the compressed dumps to
Google Drive with rclone. Set up an rclone Google Drive remote first
(`rclone config`), then:

```bash
export PGPASSWORD='…'                    # or use ~/.pgpass; never commit it
RCLONE_REMOTE='gdrive:IPAD/db-backups' \
  bash ops/backup-databases-to-drive.sh
```

If Arches' `arches_ipad` runs on a different PostgreSQL instance than the
Dockerized ArkeOpen pair, run the script once per instance with the matching
`PGHOST`/`PGPORT`/`DBS`.

### Example crontab

```cron
# Nightly DB snapshot to Google Drive at 02:15 server time
15 2 * * *  PGPASSWORD='…' RCLONE_REMOTE='gdrive:IPAD/db-backups' /bin/bash $HOME/ipad/ipad_arkeopen/ops/backup-databases-to-drive.sh >> $HOME/ipad/backup.log 2>&1

# Hourly schema export + push (schema only)
0 * * * *   SCHEMA_ONLY=1 HASURA_ADMIN_SECRET='…' /bin/bash $HOME/ipad/ipad_arkeopen/ops/sync-repo-from-server.sh >> $HOME/ipad/sync.log 2>&1
```

## Security notes

- Secrets (`HASURA_ADMIN_SECRET`, `PGPASSWORD`) are passed via environment or
  `~/.pgpass`, never committed. The hygiene guard blocks real `.env` files.
- The scripts push to `main` by default; set `BRANCH` to push to a branch and
  open PRs instead if you want review before changes land.
