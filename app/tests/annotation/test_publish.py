"""publish_draft: new constructions, in-place edits, graph links, guards."""
import json
import os
from datetime import datetime, timedelta

import pytest

from app.annotation.form_data import construction_to_form_data, normalize_form_data
from app.annotation.publish import PublishError, publish_draft
from conftest import ROOT

NEW_DATA_XLSX = os.path.join(ROOT, 'diachronicon_new_data(3).xlsx')


def _draft(app, user_id, data, construction_id=None):
    from app.models import AnnotationDraft
    draft = AnnotationDraft(annotator_id=user_id, construction_id=construction_id,
                            form_data=json.dumps(data, ensure_ascii=False), status='draft')
    app.db_session.add(draft)
    app.db_session.commit()
    return draft


NEW = {
    'name': 'тест', 'formula': '(NP-Dat) хоть пруд пруди',
    'changes': [
        {'num': 1, 'level': 'source', 'type_of_change': 'source', 'stage': 'a',
         'first_attested': '1832', 'last_attested': '1886'},
        {'num': 2, 'level': 'synt', 'type_of_change': 'change in anchor', 'stage': 'b',
         'first_attested': '1829', 'last_attested': '2019', 'previous': [1],
         'constraints': [{'element': 'X', 'syntactic': 's'}]},
        {'num': 3, 'level': 'synt', 'type_of_change': 'change in anchor', 'stage': 'c',
         'first_attested': '1829', 'previous': [1]},
        {'num': 4, 'level': 'sem', 'type_of_change': 'new idiomatic use', 'stage': 'd',
         'first_attested': '1851-1860', 'previous': [2, 3]},
    ],
}


def test_publish_new_construction(app, annotator_id):
    from app.models import Construction
    draft = _draft(app, annotator_id, NEW)
    construction = publish_draft(draft, app.db_session)
    app.db_session.commit()

    c = app.db_session.get(Construction, construction.id)
    assert c.is_published and not c.is_draft
    assert c.general_info.name == 'тест' and c.general_info.status == 'ready'
    assert [(e.value, bool(e.is_optional)) for e in sorted(c.formula_elements, key=lambda e: e.order)] == [
        ('NP-Dat', True), ('хоть', False), ('пруд', False), ('пруди', False)]

    changes = sorted(c.changes, key=lambda ch: ch.id)
    ids = [ch.id for ch in changes]
    assert [sorted(p.id for p in ch.previous_changes) for ch in changes] == [
        [], [ids[0]], [ids[0]], [ids[1], ids[2]]]
    assert changes[3].former_change == f'{ids[1]}, {ids[2]}'
    assert changes[3].first_attested_year == 1855
    assert [(k.element, k.syntactic) for k in changes[1].constraints] == [('X', 's')]
    assert draft.status == 'published' and draft.construction_id == c.id
    assert draft.published_at is not None


def test_republishing_unchanged_construction_is_lossless(app, annotator_id):
    from app.models import Construction, change_to_previous_changes
    from sqlalchemy import select

    def snapshot():
        c = app.db_session.get(Construction, 1)
        changes = [(ch.id, ch.stage, ch.level, ch.type_of_change, ch.subtype_of_change,
                    ch.first_attested, ch.last_attested, ch.first_example,
                    ch.last_example, ch.comment) for ch in sorted(c.changes, key=lambda x: x.id)]
        links = sorted(app.db_session.execute(select(change_to_previous_changes)).all())
        return (c.formula, c.contemporary_meaning, c.general_info.name, changes, links)

    before = snapshot()
    data = construction_to_form_data(app.db_session.get(Construction, 1))
    draft = _draft(app, annotator_id, data, construction_id=1)
    publish_draft(draft, app.db_session)
    app.db_session.commit()
    app.db_session.expire_all()
    assert snapshot() == before


def test_edit_updates_in_place_and_removes_changes(app, annotator_id):
    from app.models import Change, Construction
    data = construction_to_form_data(app.db_session.get(Construction, 1))
    removed = data['changes'].pop()          # drop the last change
    for ch in data['changes']:
        ch['previous'] = [p for p in ch['previous'] if p != removed['num']]
    data['changes'][0]['comment'] = 'новый комментарий'
    data['contemporary_meaning'] = 'very many'
    kept_ids = [c['db_id'] for c in data['changes']]

    draft = _draft(app, annotator_id, data, construction_id=1)
    publish_draft(draft, app.db_session)
    app.db_session.commit()
    app.db_session.expire_all()

    c = app.db_session.get(Construction, 1)
    assert c.contemporary_meaning == 'very many'
    assert sorted(ch.id for ch in c.changes) == sorted(kept_ids)   # ids preserved
    assert app.db_session.get(Change, removed['db_id']) is None
    assert app.db_session.get(Change, kept_ids[0]).comment == 'новый комментарий'


def test_invalid_draft_is_refused(app, annotator_id):
    draft = _draft(app, annotator_id, {'name': 'x'})
    with pytest.raises(PublishError) as exc:
        publish_draft(draft, app.db_session)
    assert any(i.field == 'formula' for i in exc.value.issues)
    app.db_session.rollback()


def test_stale_edit_is_refused(app, annotator_id):
    from app.models import Construction
    data = construction_to_form_data(app.db_session.get(Construction, 1))
    old = _draft(app, annotator_id, data, construction_id=1)
    old.created_at = datetime.utcnow() - timedelta(hours=1)
    newer = _draft(app, annotator_id, data, construction_id=1)
    publish_draft(newer, app.db_session)
    app.db_session.commit()

    with pytest.raises(PublishError) as exc:
        publish_draft(old, app.db_session)
    assert 'уже изменили' in exc.value.issues[0].message
    app.db_session.rollback()


def _xlsx_constructions():
    """Group the rows of the new-data workbook into form_data dicts."""
    import openpyxl
    wb = openpyxl.load_workbook(NEW_DATA_XLSX, read_only=True)
    rows = list(wb.worksheets[0].iter_rows(values_only=True))
    header = [str(h).strip() for h in rows[0]]
    grouped = {}
    for row in rows[1:]:
        if not any(row):
            continue
        r = dict(zip(header, row))
        grouped.setdefault(str(r['construction_id']), []).append(r)

    s = lambda v: '' if v is None else str(v).strip()
    result = []
    for key, items in grouped.items():
        local = {int(r['change_id']): i for i, r in enumerate(items, start=1)}
        changes = []
        for r in items:
            prev = [local[int(p)] for p in s(r['former change']).replace(',', ' ').split()
                    if p.isdigit() and int(p) in local]
            changes.append({
                'num': local[int(r['change_id'])], 'previous': prev,
                'stage': s(r['construction formula']), 'level': s(r['level']),
                'type_of_change': s(r['type of change']),
                'subtype_of_change': s(r['subtype of change']),
                'comment': s(r['comment']),
                'first_attested': s(r['first entry']), 'first_example': s(r['first example']),
                'last_attested': s(r['last entry']), 'last_example': s(r['last example']),
            })
        last_stage = changes[-1]['stage']
        result.append({'name': last_stage, 'formula': last_stage, 'changes': changes})
    return result


@pytest.mark.skipif(not os.path.exists(NEW_DATA_XLSX), reason='new-data workbook not present')
def test_publish_constructions_from_new_data_workbook(app, annotator_id):
    from app.models import Construction
    constructions = _xlsx_constructions()
    assert len(constructions) == 10
    for data in constructions:
        draft = _draft(app, annotator_id, normalize_form_data(data))
        c = publish_draft(draft, app.db_session)
        app.db_session.commit()
        assert len(c.changes) == len(data['changes'])
    assert app.db_session.query(Construction).count() == 167 + 10
