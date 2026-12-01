"""Write an annotation draft into the public tables.

``publish_draft`` is the only place that turns form data into Construction /
GeneralInfo / Change / Constraint / FormulaElement rows. The annotator's
"publish" button calls it directly today; a future admin review queue
(ANNOTATION_REQUIRE_REVIEW) will call the same function from its approve
action.
"""
from __future__ import annotations

import json
import logging
import typing as T
from datetime import datetime

from app.annotation.form_data import (
    CHANGE_FIELDS,
    CONSTRAINT_FIELDS,
    Issue,
    normalize_form_data,
    validate_form_data,
)

logger = logging.getLogger(f'diachronicon.{__name__}')


class PublishError(Exception):
    """Publishing was refused; ``issues`` explains why (shown in the form)."""

    def __init__(self, issues: T.List[Issue]):
        self.issues = issues
        super().__init__('; '.join(i.message for i in issues))


def _none_if_empty(value: T.Any) -> T.Any:
    return None if value == '' else value


def _formula_elements(formula: str):
    """Same tokenisation the xlsx importer uses."""
    from app.formula import parse_formula
    from app.models import FormulaElement

    elements = []
    for el in parse_formula(formula or ''):
        elements.append(FormulaElement(
            value=el.get('value'),
            order=el.get('order', 0),
            depth=el.get('depth', 0),
            is_optional=el.get('is_optional', False),
            has_variants='/' in (el.get('value') or ''),
        ))
    return elements


def _check_not_stale(draft, session) -> None:
    """Refuse to overwrite an edit published after this draft was opened."""
    from app.models import AnnotationDraft

    newer = (
        session.query(AnnotationDraft)
        .filter(
            AnnotationDraft.construction_id == draft.construction_id,
            AnnotationDraft.id != draft.id,
            AnnotationDraft.status == 'published',
            AnnotationDraft.published_at > draft.created_at,
        )
        .order_by(AnnotationDraft.published_at.desc())
        .first()
    )
    if newer is not None:
        who = newer.annotator.username if newer.annotator else '?'
        raise PublishError([Issue(
            f'Пока открыт этот черновик, конструкцию уже изменили и опубликовали '
            f'(черновик #{newer.id}, {who}, '
            f'{newer.published_at:%d.%m.%Y %H:%M}). Откройте конструкцию '
            f'заново и перенесите правки.'
        )])


def publish_draft(draft, session, now: T.Optional[datetime] = None):
    """Validate the draft and write it to the public tables. Does not commit.

    Returns the Construction. Raises PublishError if the data is invalid or
    the edit is stale; the session is left for the caller to roll back.
    """
    from app.models import (
        Change,
        Constraint,
        Construction,
        ConstructionVariant,
        GeneralInfo,
    )

    now = now or datetime.utcnow()
    try:
        raw = json.loads(draft.form_data or '{}')
    except (TypeError, json.JSONDecodeError):
        raw = {}
    data = normalize_form_data(raw)

    errors, _warnings = validate_form_data(data)
    if errors:
        raise PublishError(errors)

    # --- Construction -------------------------------------------------------
    if draft.construction_id:
        construction = session.get(Construction, draft.construction_id)
        if construction is None:
            raise PublishError([Issue(
                f'Конструкция #{draft.construction_id} больше не существует.')])
        _check_not_stale(draft, session)
    else:
        construction = Construction()
        session.add(construction)

    construction.formula = data['formula']
    for field in ('contemporary_meaning', 'variation', 'synt_function_of_anchor',
                  'anchor_schema', 'anchor_ru', 'anchor_eng'):
        setattr(construction, field, _none_if_empty(data[field]))
    construction.in_rus_constructicon = data['in_rus_constructicon']
    construction.rus_constructicon_id = data['rus_constructicon_id']
    construction.is_published = True
    construction.is_draft = False

    construction.formula_elements = _formula_elements(data['formula'])

    # --- GeneralInfo --------------------------------------------------------
    gi = construction.general_info
    if gi is None:
        gi = GeneralInfo(construction=construction)
        session.add(gi)
    gi.name = data['name']
    for field in ('group_number', 'annotated_sample', 'term_paper'):
        setattr(gi, field, _none_if_empty(data[field]))
    gi.status = 'ready'

    session.flush()  # construction.id

    # --- Changes: update matched rows, create new ones, delete removed ones --
    existing = {ch.id: ch for ch in construction.changes}
    by_num: T.Dict[int, Change] = {}
    kept_ids = set()

    for ch_data in data['changes']:
        change = existing.get(ch_data['db_id']) if ch_data['db_id'] else None
        if change is None:
            change = Change(construction=construction)
            session.add(change)
        else:
            kept_ids.add(change.id)
        for field in CHANGE_FIELDS:
            setattr(change, field, _none_if_empty(ch_data[field]))
        change.first_attested_year = Change.parse_year(change.first_attested, 0.5)
        change.last_attested_year = Change.parse_year(change.last_attested, 0.5)
        by_num[ch_data['num']] = change

    removed = [ch for cid, ch in existing.items() if cid not in kept_ids]
    for change in removed:
        for constraint in list(change.constraints):
            session.delete(constraint)
        change.previous_changes = []
        change.next_changes = []
        (session.query(ConstructionVariant)
         .filter(ConstructionVariant.change_id == change.id)
         .update({ConstructionVariant.change_id: None}, synchronize_session=False))
        construction.changes.remove(change)   # delete-orphan → DELETE

    session.flush()  # ids for new changes

    # --- Change graph + constraints -----------------------------------------
    for ch_data in data['changes']:
        change = by_num[ch_data['num']]
        previous = [by_num[p] for p in ch_data['previous']]
        change.previous_changes = previous
        # Same convention as the imported data: DB ids of the previous changes
        change.former_change = ', '.join(str(p.id) for p in previous) or None

        for constraint in list(change.constraints):
            session.delete(constraint)
        for con_data in ch_data['constraints']:
            session.add(Constraint(
                change_id=change.id,
                construction_id=construction.id,
                **{k: _none_if_empty(con_data[k]) for k in CONSTRAINT_FIELDS},
            ))

    # --- Draft bookkeeping --------------------------------------------------
    draft.form_data = json.dumps(data, ensure_ascii=False)
    draft.construction_id = construction.id
    draft.status = 'published'
    draft.published_at = now
    draft.updated_at = now

    session.flush()
    logger.info('Draft %s published as construction %s (%d changes)',
                draft.id, construction.id, len(data['changes']))
    return construction


def refresh_search_index(construction_id: int, session) -> None:
    """Best effort: re-embed the construction for semantic search.

    Failures are logged, not raised; ``flask embeddings rebuild`` catches up.
    """
    try:
        from app.search.semantic import embed_construction
        embed_construction(construction_id, session)
    except Exception:
        session.rollback()
        logger.exception(
            'Could not refresh embeddings for construction %s; '
            'run `flask embeddings rebuild`.', construction_id)
