"""Process-wide engine and scoped session.

They are created by ``init_database()``, which ``create_app()`` calls with the
app's own ``SQLALCHEMY_DATABASE_URI``, so a test config really gets its own
database. Code outside a request (``find_unique``, CLI) reads
``app.database.engine`` at call time, so it always sees the current engine.
"""
import typing as T

import sqlalchemy
from sqlalchemy.orm import scoped_session

from app.database_utils import make_database

engine: T.Optional[sqlalchemy.engine.Engine] = None
db_session: T.Optional[scoped_session] = None
_uri: T.Optional[str] = None


def init_database(uri: str, echo: bool = False):
    """(Re)bind the module-level engine and session to *uri*."""
    global engine, db_session, _uri
    if engine is not None and uri == _uri:
        return engine, db_session

    if db_session is not None:
        db_session.remove()
    if engine is not None:
        engine.dispose()

    engine, db_session, _ = make_database(uri, sqlalchemy_echo=echo)
    _uri = uri
    return engine, db_session
