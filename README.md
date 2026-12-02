# Диахроникон

A Flask site that publishes the Diachronicon database, the history of Russian
constructions (source → syntactic and semantic changes, with attestation dates
and corpus examples), and lets annotators add and edit constructions.

- **Public site**: home page, search, one page per construction with a timeline of its
  changes, and `/about`. Search combines filters (formula built from blocks, meaning,
  change level, type, dates and more; every dropdown is filled from the current data)
  with semantic search by free text. Every search is a shareable link.
- **Annotation** (`/annotation/`, annotators and admins only): create a construction,
  or open an existing one, in a form with autosave and validation, then publish it.
  Visitors only ever see published constructions.

## Layout

| Path | What it is |
|---|---|
| `app/main/` | home page, `/about`, `/api/constructions` |
| `app/search/engine.py` | search: URL parameters → validated query → results |
| `app/search/formula_search.py` | formula blocks: parsing formulas (optional groups, alternatives), matching, block vocabulary |
| `app/search/vocab.py` | dropdown vocabularies (meanings, syntactic functions…) from messy cells |
| `app/search/` (other) | construction page, timeline plot, semantic search |
| `app/search/visibility.py` | who sees unpublished constructions (staff only) |
| `app/annotation/` | annotation routes, form data model + validation (`form_data.py`), publishing (`publish.py`), taxonomy (`constants.py`) |
| `app/annotation/llm.py`, `parser.py` | LLM-assisted annotation; kept but switched off |
| `app/auth/` | login, roles, `flask users …` commands |
| `app/formula.py` | formula tokeniser → `FormulaElement` rows (shared by importer and publisher) |
| `app/update_db/update.py` | bulk import from the xlsx workbook |
| `migrations/` | Alembic migrations |
| `diachronicon.db` | the database (SQLite). In Docker it is only the **seed** for a new volume |

## Local development

```sh
conda activate diachronicon            # or: python -m venv .venv && pip install -r requirements-dev.txt
alembic -c migrations/alembic.ini upgrade head
FLASK_DEBUG=1 flask --app runserver run
```

`FLASK_DEBUG=1` allows running without `SECRET_KEY`. Create an account with
`flask --app runserver users create <name> <email> --role annotator`.

Tests never touch `diachronicon.db`: each test gets its own migrated copy. Semantic-search
tests need the model files (~290 MB, downloaded once into the Hugging Face cache):
`python app/search/embedding_model.py`.

```sh
python -m pytest
```

## Annotation workflow

1. **Аннотирование → + Новая конструкция**, or **Редактировать** on a construction page
   (or in the list on `/annotation/`). Editing an existing construction opens a draft.
   There is at most one open draft per construction, and others see who is editing it.
2. The form autosaves. Errors (block publishing) and warnings (don't) are listed at the
   top and highlighted. Level, type and subtype offer the vocabulary from the `chinstr`
   sheet; **другое…** allows any other value.
3. **Предшествующие изменения** is the former-change column: tick the changes this one
   follows. Publishing turns the ticks into the change graph.
4. **Опубликовать** writes the construction to the public tables immediately. A published
   draft stays as a read-only record. To change the construction again, click
   **Редактировать** again.

Planned, and already prepared: an admin review queue. With
`ANNOTATION_REQUIRE_REVIEW=1`, submit puts the draft into the `submitted` state instead
of publishing. An admin "approve" view then only needs to call
`app.annotation.publish.publish_draft()`. The pre-edit state of each edit is kept in
`annotation_draft.base_snapshot` for showing a diff.

Tags were dropped from the project. The tag tables stay in the database but are not
shown or edited anywhere.

## Deployment (Docker)

```sh
cp .env.example .env        # set SECRET_KEY (python -c "import secrets; print(secrets.token_hex(32))")
docker compose up -d --build
docker compose exec web flask users create <name> <email> --role annotator
```

- The app listens on `127.0.0.1:8000`. Put a reverse proxy in front for HTTPS and set
  `SESSION_COOKIE_SECURE=1` in `.env`. A minimal Caddyfile:
  ```
  diachronicon.example.org {
      reverse_proxy 127.0.0.1:8000
  }
  ```
- Data lives in the `diachronicon-data` volume (`/data/diachronicon.db`). On the first
  start the seed database from the image is copied there. Every start runs the Alembic
  migrations. Rebuilding or upgrading the image never overwrites the volume.
- The image is about 0.85 GB, including the embedding model for semantic search
  (`paraphrase-multilingual-mpnet-base-v2`, int8-quantised, run with ONNX Runtime; no
  PyTorch). See `app/search/embedding_model.py`.
- Memory: about 100–120 MB until the first semantic search; then the model is loaded
  (~1.5 s) and the container uses about 0.7 GB. The cap (`DIACHRONICON_MEM_LIMIT`,
  default `900m`, minimum ~700m) must stay **below** the server's RAM. A 2 GB server is
  enough.
- The database is one SQLite file (`/data/diachronicon.db`, rollback journal). On start the
  container checks it; a damaged file stops the start with a short message and recovery
  steps. Never copy files into `/data` by hand while the site runs; use `replace_db.sh`.
- When the model changes, the container re-embeds the database on its next start
  (`flask embeddings ensure` in the entrypoint, ~15 s).

### Operations

| Task | Command |
|---|---|
| Logs | `docker compose logs -f web` |
| Accounts | `docker compose exec web flask users list / create / set-password / deactivate` |
| Backup | `./scripts/backup_db.sh` (online SQLite backup into `/data/backups`, 30 days kept; put it in cron) |
| Copy a backup out | `docker compose cp web:/data/backups/<file>.db ./` |
| Restore a backup / bring in another database | `./scripts/replace_db.sh <file.db>` (checks it, keeps the current DB in `backups/`, restarts) |
| Start over from the seed (deletes all data!) | `docker compose down -v && docker compose up -d` |
| Rebuild the semantic index | `docker compose exec web flask embeddings rebuild` (publishing refreshes one construction automatically) |
| Update the code | `git pull && docker compose up -d --build` |

## Configuration (environment)

| Variable | Default | |
|---|---|---|
| `SECRET_KEY` | required | session signing |
| `DATABASE_URL` | `sqlite:///…/diachronicon.db` | `sqlite:////data/diachronicon.db` in Docker |
| `SESSION_COOKIE_SECURE` | `0` | set to `1` behind HTTPS |
| `ANNOTATION_REQUIRE_REVIEW` | `0` | `1` = submit waits for admin review |
| `ANNOTATION_LLM_ENABLED` | `0` | LLM panel and route; needs `requirements-llm.txt` |
| `EMBED_ON_PUBLISH` | `1` | re-embed a construction right after publishing |
| `LOG_LEVEL` | `INFO` | |
| `FLASK_LOGGING_FILE` | `logs/base.log` | empty = stderr only (Docker) |
