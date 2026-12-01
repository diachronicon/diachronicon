from __future__ import annotations
import logging
import os
import sys
from logging.config import fileConfig
from sqlalchemy import engine_from_config, pool
from alembic import context

_here = os.path.dirname(os.path.abspath(__file__))
_project_root = os.path.dirname(_here)
if _project_root not in sys.path:
    sys.path.insert(0, _project_root)

from app.models import Base        # noqa: E402  (after sys.path tweak)
from config import Config          # noqa: E402

config = context.config

# Set up Python logging from the ini file
if config.config_file_name:
    fileConfig(config.config_file_name, disable_existing_loggers=False)

logger = logging.getLogger('alembic.env')

# An explicitly configured URL (tests, scripts) wins over the app config
if not config.get_main_option('sqlalchemy.url'):
    config.set_main_option(
        'sqlalchemy.url', Config.SQLALCHEMY_DATABASE_URI.replace('%', '%%'))

# Target metadata for --autogenerate support
target_metadata = Base.metadata

def run_migrations_offline() -> None:
    """Run migrations without a live database connection ('offline' mode).

    Useful for generating SQL scripts to review before applying.
    """
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        # render_as_batch is required for SQLite to support ALTER TABLE operations
        render_as_batch=True,
        compare_type=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations against a live connection ('online' mode, the default)."""

    connectable = engine_from_config(
        config.get_section(config.config_ini_section),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    with connectable.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            # render_as_batch is required for SQLite ALTER TABLE support
            render_as_batch=True,
            compare_type=True,
        )
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()