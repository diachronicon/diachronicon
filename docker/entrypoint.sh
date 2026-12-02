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

# Re-embed for semantic search if the stored vectors are missing or were made
# by a different model (e.g. after a model change). Never blocks the start.
flask embeddings ensure || echo "entrypoint: WARNING: could not update the semantic index; run 'flask embeddings rebuild'"

exec "$@"
