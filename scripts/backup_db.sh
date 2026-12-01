#!/bin/sh
# Consistent online backup of the SQLite database inside the running container.
# Keeps 30 days of backups in the /data/backups volume directory.
# Cron example (daily at 03:15):
#   15 3 * * * cd /path/to/diachronicon && ./scripts/backup_db.sh >> backup.log 2>&1
# Copy one out of the volume:
#   docker compose cp web:/data/backups/<file>.db ./
set -e
cd "$(dirname "$0")/.."

STAMP=$(date +%Y-%m-%d-%H%M)
docker compose exec -T web sh -c "
    sqlite3 /data/diachronicon.db \".backup '/data/backups/diachronicon-$STAMP.db'\" &&
    sqlite3 /data/backups/diachronicon-$STAMP.db 'PRAGMA integrity_check;' &&
    find /data/backups -name 'diachronicon-*.db' -mtime +30 -delete
"
echo "backup written: /data/backups/diachronicon-$STAMP.db"
