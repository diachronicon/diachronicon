import typing as T
from typing import Tuple, List, Dict, Union, Type, Optional

from datetime import datetime
import logging
import re

from flask import current_app
from flask import render_template, abort, request, redirect
from markupsafe import (
    Markup,
    escape,
)
from sqlalchemy import (
    select,
)
from sqlalchemy.orm import (
    selectinload,
    joinedload,
    Session
)

from app.models import (
    Construction,
    Change,
    GeneralInfo,
    Constraint,
    FormulaElement,
    ConstructionVariant
)
from app.search import bp
from app.search.visibility import is_visible
from app.search.plotting import (
    NO_DATE,
    ConstructionChangesPlot,
    ConstructionSequentialChangesPlot,
)

from app.debug_log import make_debug
_debug = make_debug(__name__)


logger = logging.getLogger(f"diachronicon.{__name__}")
# logger.setLevel(logging.ERROR)
# logger.handlers.clear()
# logger.addHandler(logging.NullHandler())


def parse_year(year: Union[str, int, None], left_bias=0.0):
    """Parse year string into datetime

    :param year:
    :param left_bias:
    :return:
    """
    if not year or year == '-':
        return None
    if isinstance(year, int) or year.isnumeric():
        return year
    if '-' in year:
        if year.endswith('-ые'):
            return int(year.split('-')[0])

        left, right = [int(part) for part in year.split('-')]
        return int(left + (right-left) * (1-left_bias))

    logger.debug(f"unsupported year type: {year}")
    return None


def prepare_graph_data(changes, skip_empty=True):
    """Update dates and

    :param changes:
    :return:
    """
    changes_data = {}
    _debug("changes:", changes)

    for change in changes:
        level_data = changes_data.setdefault(change.level, {})
        presence = {}

        for field in ('first_attested', 'last_attested'):
            year = Change.parse_year(getattr(change, field))
            value = datetime(year, 1, 1) if year else NO_DATE

            # level_data = changes_data.setdefault(change.level, {})
            presence[field] = value != NO_DATE
            level_data.setdefault(field, []).append(value)

        if skip_empty and not any(present for present in presence.values()):
            for field in ('first_attested', 'last_attested'):
                level_data[field].pop()

    return changes_data


# def is_dict_empty(d: T.Dict[str, T.Any]) -> bool:
#     res = True
#     for key, val in d.items():
#         if isinstance(val, dict):
#             _res = is_dict_empty(val)
#             res |= _res
#         elif isinstance(val, dict):
#             for item in val:
                

def add_examples_highlight(
    example_text: str, orig_hl_symb = "*", orig_hl_symb_n_repeat = 2,
    opening_token = r'<mark class="construction">',
    closing_token = r"</mark>"
):
    # Escape first: the text comes from annotators and is later marked safe
    example_text = str(escape(example_text))
    orig_hl_str = orig_hl_symb * orig_hl_symb_n_repeat
    orig_hl_str_re = re.escape(orig_hl_str)

    # def add_mark(match: re.Match[str]) -> str:
    #     text = match.group(2)
    #     _debug(text, match.group(0))
    #     return f"{opening_token}{text}{closing_token}"


    result = re.sub(
        rf"({orig_hl_str_re})(.+?)({orig_hl_str_re})",
        # add_mark,
        rf"{opening_token}\2{closing_token}",
        example_text,
        re.M
    )

    return result


@bp.route('/item/<int:index>/')
@bp.route('/construction/<int:index>/')
def construction(index: int):
    stmt = select(Construction).options(
        selectinload(Construction.general_info),
        selectinload(Construction.constraints),
        selectinload(Construction.changes).selectinload(Change.previous_changes),
        selectinload(Construction.changes).selectinload(Change.next_changes),
        selectinload(Construction.changes).selectinload(Change.constraints),
    ).where(Construction.id == index)

    with Session(current_app.engine) as session:
        construction: Construction = session.execute(stmt).scalars().first()
        if not is_visible(construction):
            abort(404)

        title = (getattr(construction.general_info, "name", None)
                 or construction.formula)

        for change in construction.changes:
            for kind in ("first_example", "last_example"):
                change_kind = getattr(change, kind)
                markup = Markup(add_examples_highlight(change_kind)) if change_kind else ""
                setattr(change, f"{kind}_html", markup)

        context = dict(
            title=f"Конструкция '{title}'",
            res_id=construction.id,
            construction=construction,
            graphJSON=None,
            networkJSON=None,
        )

        try:
            changes_data = prepare_graph_data(construction.changes)
            if changes_data:
                graph = ConstructionChangesPlot.from_elements(changes_data)
                context.update(graphJSON=str(graph.to_plotly_json()))
        except Exception:
            logger.exception("could not build the changes plot for construction %s", index)

        construction.set_changes_one_based()
        return render_template('construction.html', **context)


# @bp.route('/item/<int:index>/plot.png')
# @bp.route('/construction/<int:index>/plot.png')
# # def plot_only

