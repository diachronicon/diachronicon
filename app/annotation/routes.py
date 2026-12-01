"""
Annotation blueprint routes (URL prefix: /annotation).

All routes require an annotator or admin account.

GET  /annotation/                        drafts + list of constructions to edit
GET  /annotation/new                     create a blank draft → form
GET  /annotation/edit/<construction_id>  open (or reuse) a draft for an existing construction
GET  /annotation/<draft_id>              the form
POST /annotation/<draft_id>/save         JSON autosave; returns validation issues
POST /annotation/<draft_id>/submit       publish (or send to review if ANNOTATION_REQUIRE_REVIEW)
POST /annotation/<draft_id>/delete       delete an unpublished draft
POST /annotation/<draft_id>/llm          LLM auto-annotation (404 unless ANNOTATION_LLM_ENABLED)
"""
from __future__ import annotations

import json
import logging
from datetime import datetime

from flask import (
    abort,
    current_app,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    url_for,
)
from flask_login import current_user, login_required
from sqlalchemy import or_, select
from sqlalchemy.orm import selectinload

from app.annotation import bp
from app.annotation.constants import (
    CHANGE_TAXONOMY,
    LEVEL_LABELS,
    SUBTYPE_DESCRIPTIONS,
    SYNT_FUNCTION_OF_ANCHOR_VALUES,
)
from app.annotation.form_data import (
    construction_to_form_data,
    empty_change,
    empty_form_data,
    normalize_form_data,
    validate_form_data,
)
from app.annotation.publish import PublishError, publish_draft, refresh_search_index
from app.auth.utils import annotator_required

logger = logging.getLogger(f'diachronicon.{__name__}')


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _session():
    return current_app.db_session


def _can_access(draft) -> bool:
    return current_user.role == 'admin' or draft.annotator_id == current_user.id


def _get_draft_or_404(draft_id: int):
    from app.models import AnnotationDraft
    draft = _session().get(AnnotationDraft, draft_id)
    if draft is None:
        abort(404)
    if not _can_access(draft):
        abort(403)
    return draft


def _load_form_data(draft) -> dict:
    try:
        raw = json.loads(draft.form_data or '{}')
    except (TypeError, json.JSONDecodeError):
        raw = {}
    return normalize_form_data(raw)


def _issues_json(data: dict) -> dict:
    errors, warnings = validate_form_data(data)
    return {
        'errors': [i.to_dict() for i in errors],
        'warnings': [i.to_dict() for i in warnings],
    }


def _not_editable_response(draft):
    message = {
        'published': 'Черновик уже опубликован и доступен только для чтения.',
        'submitted': 'Черновик отправлен на проверку и доступен только для чтения.',
    }.get(draft.status, 'Черновик нельзя изменить.')
    return jsonify({'status': 'error', 'error': message}), 409


# ---------------------------------------------------------------------------
# Index
# ---------------------------------------------------------------------------

@bp.route('/', methods=['GET'])
@login_required
@annotator_required
def index():
    from app.models import AnnotationDraft, Construction, GeneralInfo

    session = _session()
    drafts_q = session.query(AnnotationDraft).options(
        selectinload(AnnotationDraft.annotator),
        selectinload(AnnotationDraft.construction),
    ).order_by(AnnotationDraft.updated_at.desc())
    if current_user.role != 'admin':
        drafts_q = drafts_q.filter(AnnotationDraft.annotator_id == current_user.id)
    drafts = drafts_q.all()
    open_drafts = [d for d in drafts if d.is_open]
    published_drafts = [d for d in drafts if d.status == 'published']

    # Constructions that can be edited, with search + status filter
    q = (request.args.get('q') or '').strip()
    status = request.args.get('status') or 'all'
    stmt = (
        select(Construction, GeneralInfo.name)
        .join(GeneralInfo, GeneralInfo.construction_id == Construction.id, isouter=True)
        .order_by(Construction.is_published, GeneralInfo.name, Construction.id)
    )
    if q:
        like = f'%{q}%'
        stmt = stmt.where(or_(GeneralInfo.name.ilike(like),
                              Construction.formula.ilike(like)))
    if status == 'draft':
        stmt = stmt.where(Construction.is_published.is_(False))
    elif status == 'published':
        stmt = stmt.where(Construction.is_published.is_(True))
    constructions = session.execute(stmt).all()

    # Who is currently editing what
    editing = {
        d.construction_id: d
        for d in session.query(AnnotationDraft)
        .options(selectinload(AnnotationDraft.annotator))
        .filter(AnnotationDraft.construction_id.isnot(None),
                AnnotationDraft.status.in_(AnnotationDraft.OPEN_STATUSES))
    }

    return render_template(
        'annotation/index.html',
        title='Аннотирование',
        open_drafts=open_drafts,
        published_drafts=published_drafts,
        constructions=constructions,
        editing=editing,
        q=q,
        status=status,
    )


# ---------------------------------------------------------------------------
# Create / open drafts
# ---------------------------------------------------------------------------

@bp.route('/new', methods=['GET'])
@login_required
@annotator_required
def new():
    from app.models import AnnotationDraft

    data = empty_form_data()
    data['changes'] = [empty_change(1)]
    draft = AnnotationDraft(
        construction_id=None,
        annotator_id=current_user.id,
        form_data=json.dumps(data, ensure_ascii=False),
        status='draft',
    )
    session = _session()
    session.add(draft)
    session.commit()
    logger.info('New draft %d created by user %d', draft.id, current_user.id)
    return redirect(url_for('annotation.form', draft_id=draft.id))


@bp.route('/edit/<int:construction_id>', methods=['GET'])
@login_required
@annotator_required
def edit_construction(construction_id: int):
    """Open the construction in the form. One open draft per construction."""
    from app.models import AnnotationDraft, Change, Construction

    session = _session()
    existing = (
        session.query(AnnotationDraft)
        .filter(AnnotationDraft.construction_id == construction_id,
                AnnotationDraft.status.in_(AnnotationDraft.OPEN_STATUSES))
        .order_by(AnnotationDraft.id)
        .first()
    )
    if existing is not None:
        if _can_access(existing):
            return redirect(url_for('annotation.form', draft_id=existing.id))
        flash(f'Эту конструкцию уже редактирует {existing.annotator.username} '
              f'(черновик #{existing.id}).', 'warning')
        return redirect(url_for('annotation.index'))

    construction = session.execute(
        select(Construction)
        .options(
            selectinload(Construction.general_info),
            selectinload(Construction.changes).selectinload(Change.previous_changes),
            selectinload(Construction.changes).selectinload(Change.constraints),
        )
        .where(Construction.id == construction_id)
    ).scalars().first()
    if construction is None:
        abort(404)

    data = construction_to_form_data(construction)
    snapshot = json.dumps(data, ensure_ascii=False)
    draft = AnnotationDraft(
        construction_id=construction.id,
        annotator_id=current_user.id,
        form_data=snapshot,
        base_snapshot=snapshot,
        status='draft',
    )
    session.add(draft)
    session.commit()
    logger.info('Draft %d opened for construction %d by user %d',
                draft.id, construction.id, current_user.id)
    return redirect(url_for('annotation.form', draft_id=draft.id))


@bp.route('/<int:draft_id>', methods=['GET'])
@login_required
@annotator_required
def form(draft_id: int):
    draft = _get_draft_or_404(draft_id)
    data = _load_form_data(draft)
    if draft.is_editable and not data['changes']:
        data['changes'] = [empty_change(1)]

    return render_template(
        'annotation/form.html',
        title=f'Аннотирование — черновик #{draft.id}',
        draft=draft,
        form_data=data,
        issues=_issues_json(data),
        taxonomy=CHANGE_TAXONOMY,
        level_labels=LEVEL_LABELS,
        subtype_descriptions=SUBTYPE_DESCRIPTIONS,
        synt_functions=SYNT_FUNCTION_OF_ANCHOR_VALUES,
        require_review=current_app.config.get('ANNOTATION_REQUIRE_REVIEW', False),
    )


# ---------------------------------------------------------------------------
# Save / submit / delete
# ---------------------------------------------------------------------------

@bp.route('/<int:draft_id>/save', methods=['POST'])
@login_required
@annotator_required
def save(draft_id: int):
    draft = _get_draft_or_404(draft_id)
    if not draft.is_editable:
        return _not_editable_response(draft)

    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        return jsonify({'status': 'error', 'error': 'Пустой или неверный запрос.'}), 400

    data = normalize_form_data(payload)
    draft.form_data = json.dumps(data, ensure_ascii=False)
    draft.updated_at = datetime.utcnow()
    _session().commit()

    return jsonify({
        'status': 'ok',
        'updated_at': draft.updated_at.strftime('%H:%M:%S'),
        **_issues_json(data),
    })


@bp.route('/<int:draft_id>/submit', methods=['POST'])
@login_required
@annotator_required
def submit(draft_id: int):
    draft = _get_draft_or_404(draft_id)
    if not draft.is_editable:
        return _not_editable_response(draft)

    session = _session()
    payload = request.get_json(silent=True)
    if isinstance(payload, dict):
        draft.form_data = json.dumps(normalize_form_data(payload), ensure_ascii=False)
        draft.updated_at = datetime.utcnow()
        session.commit()

    data = _load_form_data(draft)
    issues = _issues_json(data)
    if issues['errors']:
        return jsonify({'status': 'invalid', **issues}), 422

    # Review queue (switched off for now): park the draft for an admin.
    if current_app.config.get('ANNOTATION_REQUIRE_REVIEW', False):
        draft.status = 'submitted'
        draft.updated_at = datetime.utcnow()
        session.commit()
        flash('Черновик отправлен на проверку.', 'success')
        return jsonify({'status': 'ok', 'redirect': url_for('annotation.index')})

    try:
        construction = publish_draft(draft, session)
        session.commit()
    except PublishError as exc:
        session.rollback()
        return jsonify({
            'status': 'invalid',
            'errors': [i.to_dict() for i in exc.issues],
            'warnings': issues['warnings'],
        }), 422
    except Exception:
        session.rollback()
        logger.exception('Failed to publish draft %d', draft_id)
        return jsonify({
            'status': 'error',
            'error': 'Не удалось опубликовать: внутренняя ошибка. '
                     'Черновик сохранён; сообщите администратору.',
        }), 500

    construction_id = construction.id
    if current_app.config.get('EMBED_ON_PUBLISH', True):
        refresh_search_index(construction_id, session)

    flash('Конструкция опубликована.', 'success')
    return jsonify({
        'status': 'ok',
        'construction_id': construction_id,
        'redirect': url_for('search.construction', index=construction_id),
    })


@bp.route('/<int:draft_id>/delete', methods=['POST'])
@login_required
@annotator_required
def delete(draft_id: int):
    draft = _get_draft_or_404(draft_id)
    if draft.status == 'published':
        flash('Опубликованный черновик удалить нельзя: он хранит историю правок.',
              'warning')
        return redirect(url_for('annotation.index'))

    session = _session()
    session.delete(draft)
    session.commit()
    flash(f'Черновик #{draft_id} удалён.', 'success')
    return redirect(url_for('annotation.index'))


# ---------------------------------------------------------------------------
# LLM (kept, switched off by ANNOTATION_LLM_ENABLED)
# ---------------------------------------------------------------------------

@bp.route('/<int:draft_id>/llm', methods=['POST'])
@login_required
@annotator_required
def llm(draft_id: int):
    if not current_app.config.get('ANNOTATION_LLM_ENABLED', False):
        abort(404)

    from app.annotation.llm import LLMError, get_client
    from app.annotation.parser import parse_llm_report

    draft = _get_draft_or_404(draft_id)
    if not draft.is_editable:
        return _not_editable_response(draft)

    payload = request.get_json(silent=True) or {}
    provider = (payload.get('provider') or '').strip()
    api_key = (payload.get('api_key') or '').strip()
    model = (payload.get('model') or '').strip() or None
    current = normalize_form_data(payload.get('form_data') or {})
    construction_text = current['contemporary_meaning'] or current['name']
    notes = (payload.get('notes') or '').strip()

    try:
        client = get_client(provider, api_key, model)
        raw_report = client.annotate(construction_text, current['formula'], notes)
    except LLMError as exc:
        logger.warning('LLM error (%s): %s', exc.provider, exc)
        return jsonify(exc.to_dict()), 400

    parsed = parse_llm_report(raw_report)
    if '_parse_error' in parsed:
        return jsonify({'error': parsed['_parse_error'], 'provider': provider,
                        'raw_report': raw_report}), 422

    draft.llm_provider = provider
    draft.llm_model = model or client.model
    _session().commit()

    # Keep what the annotator already filled in at construction level
    merged = dict(current)
    merged['changes'] = normalize_form_data(parsed)['changes']
    return jsonify({'status': 'ok', 'data': merged, 'raw_report': raw_report})
