"""Who may see unpublished (draft) constructions.

Anonymous visitors see only ``Construction.is_published``; annotators and
admins also see drafts. Every public query over constructions goes through
``only_visible()``.
"""
import typing as T

from flask import current_app, has_request_context
from sqlalchemy import select

from app.auth.utils import is_staff
from app.models import Construction


def can_see_unpublished() -> bool:
    return has_request_context() and is_staff()


def only_visible(stmt):
    """Add the publication filter to a statement that already involves Construction."""
    if can_see_unpublished():
        return stmt
    return stmt.where(Construction.is_published.is_(True))


def is_visible(construction: T.Optional[Construction]) -> bool:
    if construction is None:
        return False
    return bool(construction.is_published) or can_see_unpublished()


def visible_unique(column) -> T.List[T.Any]:
    """Distinct non-empty values of *column* over constructions the viewer may see.

    Used for <datalist> suggestions; evaluated per request so newly published
    constructions show up immediately.
    """
    model = column.class_
    stmt = select(column).distinct().where(column.is_not(None)).order_by(column)
    if model is Construction:
        stmt = stmt.select_from(Construction)
    else:
        stmt = stmt.join(Construction, Construction.id == model.construction_id)
    stmt = only_visible(stmt)
    with current_app.engine.connect() as conn:
        return [v for v in conn.execute(stmt).scalars() if v != '']
