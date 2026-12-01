"""HTTP behaviour of the annotation blueprint."""
import json

import pytest

GOOD = {
    'name': 'тест', 'formula': 'NP пруд пруди',
    'changes': [
        {'num': 1, 'level': 'source', 'type_of_change': 'source', 'stage': 'a',
         'first_attested': '1832'},
        {'num': 2, 'level': 'synt', 'type_of_change': 'change in anchor', 'stage': 'b',
         'first_attested': '1850', 'previous': [1]},
    ],
}


def _new_draft(client):
    r = client.get('/annotation/new')
    assert r.status_code == 302
    return int(r.location.rstrip('/').rsplit('/', 1)[-1])


# ── access ──────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('url', ['/annotation/', '/annotation/new', '/annotation/edit/1'])
def test_anonymous_is_sent_to_login(client, url):
    r = client.get(url)
    assert r.status_code == 302 and '/auth/login' in r.location


def test_index_lists_constructions(annotator):
    html = annotator.get('/annotation/').get_data(as_text=True)
    assert 'пруд пруди' in html
    assert annotator.get('/annotation/?status=draft&q=пруд').status_code == 200


def test_other_annotators_draft_is_forbidden(annotator, other_annotator, admin):
    did = _new_draft(annotator)
    assert other_annotator.get(f'/annotation/{did}').status_code == 403
    assert other_annotator.post(f'/annotation/{did}/save', json=GOOD).status_code == 403
    assert admin.get(f'/annotation/{did}').status_code == 200


def test_deactivated_user_is_logged_out(app, annotator, annotator_id):
    from app.models import User
    app.db_session.get(User, annotator_id).is_active = False
    app.db_session.commit()
    assert annotator.get('/annotation/').status_code == 302


# ── save / submit ───────────────────────────────────────────────────────────

def test_save_returns_issues(app, annotator):
    did = _new_draft(annotator)
    assert annotator.get(f'/annotation/{did}').status_code == 200
    r = annotator.post(f'/annotation/{did}/save', json={'name': ''})
    body = r.get_json()
    assert r.status_code == 200 and body['status'] == 'ok'
    assert {e['field'] for e in body['errors']} >= {'name', 'formula', 'changes'}


def test_submit_invalid_is_422_and_keeps_data(app, annotator):
    from app.models import AnnotationDraft
    did = _new_draft(annotator)
    r = annotator.post(f'/annotation/{did}/submit', json={'name': 'только имя'})
    assert r.status_code == 422 and r.get_json()['errors']
    draft = app.db_session.get(AnnotationDraft, did)
    assert draft.status == 'draft'
    assert json.loads(draft.form_data)['name'] == 'только имя'


def test_submit_publishes(app, client, annotator):
    did = _new_draft(annotator)
    r = annotator.post(f'/annotation/{did}/submit', json=GOOD)
    assert r.status_code == 200, r.get_data(as_text=True)
    cid = r.get_json()['construction_id']
    assert client.get(f'/construction/{cid}/').status_code == 200
    # published drafts are read-only
    assert annotator.post(f'/annotation/{did}/save', json=GOOD).status_code == 409
    assert annotator.post(f'/annotation/{did}/submit', json=GOOD).status_code == 409
    assert annotator.get(f'/annotation/{did}').status_code == 200
    # and cannot be deleted
    annotator.post(f'/annotation/{did}/delete')
    from app.models import AnnotationDraft
    assert app.db_session.get(AnnotationDraft, did) is not None


def test_review_mode_parks_draft(make_app, db_uri):
    from conftest import _add_user, _logged_in_client
    app = make_app(db_uri, ANNOTATION_REQUIRE_REVIEW=True)
    client = _logged_in_client(app, _add_user(app, 'rev', 'annotator'))
    did = _new_draft(client)
    r = client.post(f'/annotation/{did}/submit', json=GOOD)
    assert r.status_code == 200
    from app.models import AnnotationDraft
    draft = app.db_session.get(AnnotationDraft, did)
    assert draft.status == 'submitted' and draft.construction_id is None


# ── edit existing ───────────────────────────────────────────────────────────

def test_edit_existing_reuses_open_draft(annotator, other_annotator):
    r1 = annotator.get('/annotation/edit/1')
    r2 = annotator.get('/annotation/edit/1')
    assert r1.status_code == 302 and r1.location == r2.location
    # someone else is sent back with a message instead of a second draft
    r3 = other_annotator.get('/annotation/edit/1')
    assert r3.status_code == 302 and r3.location.endswith('/annotation/')


def test_edit_unknown_construction_404(annotator):
    assert annotator.get('/annotation/edit/999999').status_code == 404


def test_delete_open_draft(app, annotator):
    from app.models import AnnotationDraft
    did = _new_draft(annotator)
    assert annotator.post(f'/annotation/{did}/delete').status_code == 302
    assert app.db_session.get(AnnotationDraft, did) is None


# ── LLM is off ──────────────────────────────────────────────────────────────

def test_llm_route_disabled(annotator):
    did = _new_draft(annotator)
    assert annotator.post(f'/annotation/{did}/llm', json={}).status_code == 404
    assert 'Автоаннотирование' not in annotator.get(f'/annotation/{did}').get_data(as_text=True)


# ── CSRF ────────────────────────────────────────────────────────────────────

def test_csrf_required_when_enabled(make_app, db_uri):
    from conftest import _add_user, _logged_in_client
    app = make_app(db_uri, WTF_CSRF_ENABLED=True)
    client = _logged_in_client(app, _add_user(app, 'csrf', 'annotator'))
    did = _new_draft(client)
    assert client.post(f'/annotation/{did}/save', json=GOOD).status_code == 400

    html = client.get(f'/annotation/{did}').get_data(as_text=True)
    token = html.split('name="csrf-token" content="', 1)[1].split('"', 1)[0]
    r = client.post(f'/annotation/{did}/save', json=GOOD, headers={'X-CSRFToken': token})
    assert r.status_code == 200
