import typing as T
from datetime import datetime
from json import dumps as json_dumps

import sqlalchemy.sql.expression
from sqlalchemy import (
    select,
    or_,
    and_
)
from sqlalchemy.orm import (
    aliased,
    joinedload,
    selectinload,
    Load,
    load_only
)
import wtforms
import wtforms.validators
from flask import current_app
from flask import render_template, abort, request, redirect, url_for, jsonify
from flask_wtf import FlaskForm

from app.models import (
    Construction,
    Change,
    GeneralInfo,
    Constraint,
    FormulaElement,
    ConstructionVariant,
    DBModel,
    Model2Field2Val
)
import app.database

from app.main import bp
from app.search.search_form import (
    make_sign_options_for_param,
    make_options_from_values,
    DataList,
    BootstrapBooleanField,
    BoostrapSelectField,
    BootstrapStringField,
    BootstrapIntegerField,
)
from app.search.query_sqlalchemy import (
    default_sqlquery,
    SQLQuery,
    SQLSubForm,
    SQLTokensQuery,
)
from app.search.routes import (
    group_rows_by_construction,
)
from app.search.visibility import only_visible, visible_unique

from app.debug_log import make_debug
_debug = make_debug(__name__)

# STRIPABLE = "()/[],."
STRIPABLE = "()"


class SimpleSearchForm(FlaskForm):
    _constructions_datalist_id = "construction_values"
    # _construction_values = find_unique(Construction, "formula")
    _construction_values = lambda: visible_unique(GeneralInfo.name)
    _constructions_datalist = DataList(
        id=_constructions_datalist_id,
        literal_options=_construction_values
    )

    formula = BootstrapStringField(
        label="Выберите конструкцию",
        render_kw=dict(
            div_extra_contents = [_constructions_datalist],
            list = _constructions_datalist_id,
            autocomplete = "off"
        ),
        # description="формула конструкции",
    )


def get_first_alternative(s: str) -> str:
    return s.split("/")[0]


def clean_formula(formula: str, choose_first_alt: bool=True):
    # fixes search for whole construction as suggested by datalist
    conversion = (lambda x: x) if not choose_first_alt else get_first_alternative
    return " ".join([conversion(elem.strip("()")) for elem in formula.split()])


@bp.route('/', methods=["GET", "POST"])
@bp.route('/index/', methods=["GET", "POST"])
def main():
    simple_form = SimpleSearchForm()

    if simple_form.validate_on_submit():
        queried_name = (simple_form.data.get("formula") or "").strip()
        if queried_name:
            stmt = only_visible(
                select(GeneralInfo.construction_id)
                .join(Construction, Construction.id == GeneralInfo.construction_id)
                .where(GeneralInfo.name == queried_name)
                .order_by(GeneralInfo.construction_id)
            )
            with current_app.engine.connect() as conn:
                ids = conn.execute(stmt).scalars().all()

            if len(ids) == 1:
                return redirect(url_for("search.construction", index=ids[0]))
            # Not an exact name: fall back to the search page
            return redirect(url_for(
                "search.search", **{"construction-formula": queried_name}
            ))

    return render_template(
        'main.html', title='Главная',
        _form=simple_form,
    )


@bp.route("/about")
def about():
    from sqlalchemy import func
    from app.annotation.constants import CHANGE_TAXONOMY, LEVEL_LABELS

    published = Construction.is_published.is_(True)
    with current_app.engine.connect() as conn:
        n_constructions = conn.execute(
            select(func.count(Construction.id)).where(published)
        ).scalar_one()
        n_changes = conn.execute(
            select(func.count(Change.id)).join(Construction).where(published)
        ).scalar_one()

    return render_template(
        "about.html", title='О проекте',
        n_constructions=n_constructions, n_changes=n_changes,
        taxonomy=CHANGE_TAXONOMY, level_labels=LEVEL_LABELS,
    )


@bp.route("/api/constructions")
def constructions_list():
    stmt = only_visible(
        select(GeneralInfo.name.distinct(), GeneralInfo.construction_id)
        .join(Construction, Construction.id == GeneralInfo.construction_id)
        .where(GeneralInfo.name.is_not(None))
        .order_by(GeneralInfo.construction_id)
    )

    with current_app.engine.connect() as conn:
        results = conn.execute(stmt).all()

    return jsonify([{"id": res.construction_id, "name": res.name} for res in results])
