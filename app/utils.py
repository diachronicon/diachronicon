import typing as T

from sqlalchemy import select
from sqlalchemy.exc import OperationalError

from app.models import DBModel
import app.database


def read_lines(path, mode='r', encoding='utf-8'):
    with open(path, mode, encoding=encoding) as f:
        return [line.strip() for line in f.read().split('\n')]


def filter_ban_na(item: T.Any):
    return item is not None


def apply_filter(
    data: T.List[T.Any], filter: T.Optional[T.Callable[[T.Any], bool]] = None
) -> T.List[T.Any]:
    if filter:
        data = [item for item in data if filter(item)]
    return data


def find_unique(
    model: DBModel,
    field: str,
    filter: T.Optional[T.Callable[[T.Any], bool]] = filter_ban_na,
    engine=None,
    cache: T.Dict[T.Tuple[str, DBModel, str], T.List[T.Any]] = {},
) -> T.List[str]:
    """Return a sorted list of distinct non-null values for *field* on *model*.

    Returns an empty list instead of raising if the database file does not yet
    exist or the table has not been created — this allows Flask to start on a
    fresh environment before the first migration has been run.  The cache is
    populated on the first successful call so subsequent calls are free.
    """
    if engine is None:
        engine = app.database.engine
    if engine is None:
        return []

    key = (str(engine.url), model, field)
    if key in cache:
        return apply_filter(cache[key], filter)

    col = getattr(model, field)
    stmt = select(col.distinct()).order_by(col)

    try:
        with engine.connect() as conn:
            results = conn.execute(stmt).scalars().all()
    except OperationalError:
        # Database file missing, table not yet created, or migration not run.
        # Return an empty list so Flask can start; datalists will be empty
        # until the database is initialised and the server is restarted.
        return []

    cache[key] = results
    return apply_filter(results, filter)