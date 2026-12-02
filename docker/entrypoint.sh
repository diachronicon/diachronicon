#!/bin/sh
# Prepare /data (persistent volume), check and migrate the DB, start the app.
set -e

DB_PATH="${DB_PATH:-/data/diachronicon.db}"
DATA_DIR="$(dirname "$DB_PATH")"
mkdir -p "$DATA_DIR" "$DATA_DIR/backups"

# Disk space: SQLite cannot write safely on a full disk
FREE_MB=$(df -Pm "$DATA_DIR" | awk 'NR==2 {print $4}')
if [ "${FREE_MB:-0}" -lt 200 ]; then
    echo "entrypoint: WARNING: only ${FREE_MB} MB free on the data volume's disk"
    echo "            (docker system df / docker image prune / docker builder prune free space)"
fi

if [ ! -f "$DB_PATH" ]; then
    echo "entrypoint: no database at $DB_PATH, copying the seed database"
    # side files without their database are orphans; replayed onto a new
    # database they corrupt it
    rm -f "$DB_PATH-wal" "$DB_PATH-shm" "$DB_PATH-journal"
    cp /app/seed/diachronicon.db "$DB_PATH.tmp"
    mv "$DB_PATH.tmp" "$DB_PATH"          # atomic: never a half-copied database
fi

# Refuse to start on a damaged database (and say how to recover) instead of
# failing deep inside a migration with a long traceback
CHECK=$(sqlite3 "$DB_PATH" "PRAGMA quick_check;" 2>&1 | head -3 || true)
if [ "$CHECK" != "ok" ]; then
    cat <<MSG
entrypoint: ERROR: the database $DB_PATH is damaged:
    $CHECK
Files in $DATA_DIR:
$(ls -la "$DATA_DIR")
Free disk space: ${FREE_MB} MB

Recovery (on the host, in the project directory):
  * restore a backup:      ./scripts/replace_db.sh <backup.db>
                           (backups: docker compose run --rm --entrypoint ls web -la /data/backups)
  * or start from the seed (deletes everything in the volume!):
                           docker compose down -v && docker compose up -d
The site does not start until the database is readable.
MSG
    sleep 30          # avoid a tight restart loop
    exit 1
fi

# Single-file journal (converts databases created in WAL mode)
sqlite3 "$DB_PATH" "PRAGMA journal_mode=DELETE;" >/dev/null

alembic -c migrations/alembic.ini upgrade head

# Re-embed for semantic search if the stored vectors are missing or were made
# by a different model (e.g. after a model change). Never blocks the start.
flask embeddings ensure || echo "entrypoint: WARNING: could not update the semantic index; run 'flask embeddings rebuild'"

exec "$@"
