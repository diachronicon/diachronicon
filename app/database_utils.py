import logging
from typing import Tuple, Dict, Any, Optional

import sqlalchemy
from sqlalchemy import create_engine, event
from sqlalchemy.orm import scoped_session, sessionmaker
from sqlalchemy.pool import StaticPool

logger = logging.getLogger(f"diachronicon.{__name__}")


def init_db(Base, engine: sqlalchemy.engine.Engine):
    # import all modules here that might define models so that
    # they will be registered properly on the metadata.
    import app.models  # noqa: F401
    Base.metadata.create_all(bind=engine)


def _is_sqlite_memory(uri: str) -> bool:
    return uri.startswith('sqlite') and (
        uri.endswith(':memory:') or uri in ('sqlite://', 'sqlite:///')
    )


def _set_sqlite_pragmas(dbapi_connection, connection_record):
    """Classic rollback journal: the database is a single file whenever no
    write is in progress, so it can be copied and backed up safely (WAL mode
    keeps a side file, and a stale one replayed onto a replaced database
    corrupts it). busy_timeout makes a writer wait for a lock instead of
    failing immediately; at this site's write volume that is plenty."""
    cursor = dbapi_connection.cursor()
    cursor.execute("PRAGMA busy_timeout=5000")
    cursor.execute("PRAGMA foreign_keys=OFF")
    cursor.close()


def make_database(
    sqlalchemy_uri: str, sqlalchemy_echo: bool = False,
    sqlalchemy_echo_pool: Any = None,
    future: bool = True, session_maker_options: Dict[str, Any] = None,
    do_init=False
) -> Tuple[sqlalchemy.engine.Engine, sqlalchemy.orm.scoped_session,
           Optional["Base"]]:
    if session_maker_options is None:
        session_maker_options = dict(autocommit=False, autoflush=False)

    engine_kwargs: Dict[str, Any] = dict(echo=bool(sqlalchemy_echo), future=future)
    if _is_sqlite_memory(sqlalchemy_uri):
        # One shared connection so every session sees the same in-memory DB
        engine_kwargs.update(
            poolclass=StaticPool,
            connect_args={'check_same_thread': False},
        )
    elif sqlalchemy_uri.startswith('sqlite'):
        engine_kwargs.update(connect_args={'check_same_thread': False})

    engine = create_engine(sqlalchemy_uri, **engine_kwargs)

    if sqlalchemy_uri.startswith('sqlite') and not _is_sqlite_memory(sqlalchemy_uri):
        event.listen(engine, 'connect', _set_sqlite_pragmas)

    if not sqlalchemy_echo:
        logging.getLogger("sqlalchemy").setLevel(logging.ERROR)

    Session = scoped_session(
        sessionmaker(bind=engine, **session_maker_options)
    )

    import app.models  # noqa: F401
    from app.models import Base
    Base.query = Session.query_property()

    if do_init:
        init_db(Base, engine)

    return engine, Session, Base


def get_default_database() -> Tuple[
    sqlalchemy.engine.Engine, sqlalchemy.orm.scoped_session
]:
    from config import Config

    engine, db_session, _ = make_database(
        Config.SQLALCHEMY_DATABASE_URI,
        sqlalchemy_echo=Config.SQLALCHEMY_ECHO,
    )

    return engine, db_session
