#!/bin/sh
# Put a database file (a backup, or a copy of another installation's DB) into
# the running site's volume, safely:
#   ./scripts/replace_db.sh path/to/diachronicon.db
# Checks the file, stops the site, keeps the current DB as backups/before-replace-*.db,
# copies the new one in, removes stale side files, starts the site again.
set -e
cd "$(dirname "$0")/.."

SRC="$1"
if [ -z "$SRC" ] || [ ! -f "$SRC" ]; then
    echo "usage: $0 <database file>"; exit 1
fi

SRC=$(realpath "$SRC")
# a one-off container of the same image sees the same /data volume and has sqlite3
run() { docker compose run --rm --no-deps -T -v "$SRC":/incoming.db:ro --entrypoint sh web -c "$1"; }

CHECK=$(run 'sqlite3 "file:/incoming.db?immutable=1" "PRAGMA quick_check;" 2>&1 | head -3' || true)
if [ "$CHECK" != "ok" ]; then
    echo "$SRC is not a healthy SQLite database: $CHECK"; exit 1
fi

STAMP=$(date +%Y-%m-%d-%H%M)
docker compose stop web
run "
    set -e
    mkdir -p /data/backups
    if [ -f /data/diachronicon.db ]; then cp /data/diachronicon.db /data/backups/before-replace-$STAMP.db; fi
    rm -f /data/diachronicon.db-wal /data/diachronicon.db-shm /data/diachronicon.db-journal
    cp /incoming.db /data/diachronicon.db.tmp
    mv /data/diachronicon.db.tmp /data/diachronicon.db
    sqlite3 /data/diachronicon.db 'PRAGMA journal_mode=DELETE;' >/dev/null
    echo 'database replaced; previous one kept as /data/backups/before-replace-$STAMP.db'
"
docker compose start web
