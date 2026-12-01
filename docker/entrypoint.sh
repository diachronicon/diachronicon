#!/bin/sh
# Prepare /data (persistent volume), migrate the DB, then start the app.
set -e

DB_PATH="${DB_PATH:-/data/diachronicon.db}"
mkdir -p "$(dirname "$DB_PATH")" /data/backups

if [ ! -f "$DB_PATH" ]; then
    echo "entrypoint: no database at $DB_PATH, copying the seed database"
    cp /app/seed/diachronicon.db "$DB_PATH"
fi

alembic -c migrations/alembic.ini upgrade head

exec "$@"
