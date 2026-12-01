"""Public site: pages load, drafts stay hidden from visitors."""
import sqlite3

import pytest

from conftest import SEED_DB


def _ids(published):
    con = sqlite3.connect(f'file:{SEED_DB}?mode=ro', uri=True)
    return [r[0] for r in con.execute(
        'select id from construction where is_published=? order by id', (int(published),))]


PUBLISHED = _ids(True)
UNPUBLISHED = _ids(False)


@pytest.mark.parametrize('url', ['/', '/index/', '/about', '/search/', '/api/constructions',
                                 '/auth/login'])
def test_public_pages_load(client, url):
    assert client.get(url).status_code == 200


def test_unknown_page_is_404(client):
    assert client.get('/no-such-page').status_code == 404


def test_every_published_construction_page_loads(client):
    for cid in PUBLISHED:
        r = client.get(f'/construction/{cid}/')
        assert r.status_code == 200, cid


def test_unpublished_construction_hidden_from_visitors(client):
    assert UNPUBLISHED, 'seed DB should contain draft constructions'
    for cid in UNPUBLISHED:
        assert client.get(f'/construction/{cid}/').status_code == 404


def test_unpublished_construction_visible_to_annotators(annotator):
    r = annotator.get(f'/construction/{UNPUBLISHED[0]}/')
    assert r.status_code == 200
    assert 'черновик' in r.get_data(as_text=True)


def test_api_lists_only_published_names(client, annotator):
    public = client.get('/api/constructions').get_json()
    staff = annotator.get('/api/constructions').get_json()
    assert {row['id'] for row in public} <= set(PUBLISHED)
    assert len(staff) > len(public)


def test_exact_search_hides_unpublished(client, annotator):
    # construction 81 "Adj-Cmp/Adv-Cmp некуда" is a draft that has changes
    # (exact search joins changes, so change-less drafts never match anyway)
    con = sqlite3.connect(f'file:{SEED_DB}?mode=ro', uri=True)
    assert con.execute('select is_published from construction where id=81').fetchone() == (0,)

    query = {'construction-formula': 'некуда'}
    assert '/construction/81/' not in client.get('/search/', query_string=query).get_data(as_text=True)
    assert '/construction/81/' in annotator.get('/search/', query_string=query).get_data(as_text=True)


def test_timeline_plot_rendered_for_source_level_changes(client):
    """Construction 1 starts with a `source` change; the plot used to crash on it."""
    html = client.get('/construction/1/').get_data(as_text=True)
    assert 'var changes_graph_1 = {' in html


def test_about_shows_counts(client):
    html = client.get('/about').get_data(as_text=True)
    assert str(len(PUBLISHED)) in html


def test_main_page_name_lookup_redirects(client, app):
    # CSRF is disabled in TestConfig; the form posts the construction name
    r = client.post('/', data={'formula': 'пруд пруди'})
    assert r.status_code == 302 and r.location.endswith('/construction/1/')
    r = client.post('/', data={'formula': 'нет такой'})
    assert r.status_code == 302 and '/search/' in r.location


def test_plotly_js_matches_python_package(client):
    """The page must load the plotly.js the server-side figure JSON was made for."""
    import plotly.offline
    r = client.get('/vendor/plotly.min.js')
    assert r.status_code == 200
    assert plotly.offline.get_plotlyjs_version().encode() in r.data[:400]
    html = client.get('/construction/1/').get_data(as_text=True)
    assert '/vendor/plotly.min.js' in html and 'plotly-latest' not in html


def test_missing_values_do_not_render_as_none(annotator):
    # construction 7 is a draft stub with mostly empty fields
    html = annotator.get('/construction/7/').get_data(as_text=True)
    assert '>None<' not in html and 'None</span>' not in html
