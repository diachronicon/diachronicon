"""Search: formula blocks, vocabularies, query parsing, the /search/ page."""
import itertools
import re
import sqlite3

import pytest

from app.search import formula_search as fs
from app.search.vocab import atoms, label_matches, label_options
from conftest import SEED_DB

FORMULAS = [f for (f,) in sqlite3.connect(f'file:{SEED_DB}?mode=ro', uri=True)
            .execute('select formula from construction')]
KNOWN = fs.build_vocabulary(FORMULAS)['gram_keys']


def blocks(*params):
    return [fs.parse_block(p, KNOWN) for p in params]


def found(html):
    m = re.search(r'Найдено: (\d+)', html)
    return int(m.group(1)) if m else None


# ── formula blocks ──────────────────────────────────────────────────────────

PRUD = 'N-Gen.Pl Cop (хоть) пруд пруди'


@pytest.mark.parametrize('query, part, whole', [
    (('Cop', '=пруд'), True, False),              # optional (хоть) skipped
    (('Cop', '=хоть', '=пруд'), True, False),     # or used
    (('N-Gen.Pl', 'Cop', '=пруд', '=пруди'), True, True),
    (('N', 'Cop'), True, False),                  # bare category is broader
    (('NP', 'Cop'), False, False),                # …but N ≠ NP
    (('=пруд*',), True, False),                   # wildcard
    (('*', '=пруди'), True, False),               # any element
    (('=пруди', '=пруд'), False, False),          # order matters
])
def test_match_semantics(query, part, whole):
    assert (fs.match(PRUD, blocks(*query)) is not None) == part
    assert (fs.match(PRUD, blocks(*query), whole=True) is not None) == whole


def test_alternatives_and_groups():
    f = '(у NP-Gen | в NP-Loc | не Cop) ни стыда ни совести'
    variants = {' '.join(e.alts[0].display for e in r) for r in fs.realisations(f)}
    assert variants == {'ни стыда ни совести', 'у NP-Gen ни стыда ни совести',
                        'в NP-Loc ни стыда ни совести', 'не Cop ни стыда ни совести'}
    assert fs.match(f, blocks('=ни', '=стыда'), whole=False)
    assert fs.match(f, blocks('NP-Loc', '=ни'))
    assert fs.match('VP/NP/AP сию минуту', blocks('NP', '=сию'))      # in-element alternative


def test_lexeme_normalisation():
    assert fs.match('NP всё равно', blocks('=Все'))                     # case and ё
    assert fs.match('NP-Dat бывать-Prs-3Sg', blocks('=бывать'))        # lexeme of inflected anchor
    assert fs.match('где-то NUM', blocks('=где-то'))


def test_every_formula_finds_itself():
    for f in FORMULAS:
        bl = fs.blocks_for_formula(f)
        assert bl and fs.match(f, bl) is not None and fs.match(f, bl, whole=True) is not None, f


def test_bad_blocks_are_reported():
    for bad in ['Foo', '', '=', '=a b', '=<x>']:
        with pytest.raises(fs.BlockError):
            fs.parse_block(bad, KNOWN)


def test_highlight_escapes():
    html = fs.highlight('<b> NP', [(4, 6)])
    assert str(html) == '&lt;b&gt; <mark>NP</mark>'


# ── label vocabularies ──────────────────────────────────────────────────────

def test_atoms_and_labels():
    assert atoms('Verb Predicate или Matrix Predicate') == ['Verb Predicate', 'Matrix Predicate']
    assert atoms('taxis, attitude') == ['taxis', 'attitude']
    options = dict(label_options(['Minimizer: Absence', 'Minimizer: Low', 'negative assessment',
                                  'Negative Assessment', 'Negative Assessment'], with_classes=True))
    assert options['Minimizer'] == 'Minimizer (все)'
    assert 'Negative Assessment' in options and 'negative assessment' not in options
    assert label_matches('Minimizer', 'Minimizer: Absence')
    assert label_matches('negative assessment', 'Universal, Negative Assessment')
    assert not label_matches('Minimizer', 'Maximizer')


# ── the page ────────────────────────────────────────────────────────────────

def test_examples_find_something(client):
    from app.search.routes import EXAMPLES
    for example in EXAMPLES:
        if 'q' in example['params']:       # semantic: needs the embedding model
            continue
        html = client.get('/search/', query_string=example['params']).get_data(as_text=True)
        assert found(html), example['title']
        assert 'Часть условий' not in html, example['title']


def test_formula_search_highlights(client):
    html = client.get('/search/', query_string={'formula': ['Cop', '=пруд']}).get_data(as_text=True)
    assert found(html) == 1
    assert '<mark>Cop</mark> (хоть) <mark>пруд</mark>' in html


def test_whole_formula_mode(client):
    part = found(client.get('/search/', query_string={'formula': ['=ни', '=*']}).get_data(as_text=True))
    whole = found(client.get('/search/', query_string={'formula': ['=ни', '=*'],
                                                       'formula_whole': '1'}).get_data(as_text=True))
    assert part > whole > 0


def test_legacy_parameters_still_work(client):
    html = client.get('/search/', query_string={
        'construction-formula': 'N-Gen.Pl Cop (хоть) пруд пруди'}).get_data(as_text=True)
    assert found(html) == 1 and '/construction/1/' in html
    html = client.get('/search/', query_string={'changes-0-level': 'sem'}).get_data(as_text=True)
    assert found(html) > 0


def test_change_conditions_are_independent(client):
    one = found(client.get('/search/', query_string={'c1_level': 'sem'}).get_data(as_text=True))
    both = found(client.get('/search/', query_string={'c1_level': 'sem', 'c2_level': 'synt'})
                 .get_data(as_text=True))
    assert 0 < both < one


def test_position_and_years(client):
    html = client.get('/search/', query_string={'c1_pos': 'first', 'c1_level': 'source',
                                                 'c1_first_to': '1700'}).get_data(as_text=True)
    n = found(html)
    assert n and 'этап 1:' in html


@pytest.mark.parametrize('params, message', [
    ({'formula': ['Foo']}, 'не встречается'),
    ({'nch_from': '5', 'nch_to': '2'}, '«от» больше'),
    ({'c1_first_from': 'abc'}, 'целое число'),
    ({'c1_first_from': '99999999999999999999'}, 'целое число'),
    ({'c1_level': 'nonsense'}, 'недопустимое значение'),
    ({'formula': ['*', '*']}, 'ничего не ограничивает'),
])
def test_bad_input_is_explained_not_crashed(client, params, message):
    r = client.get('/search/', query_string=params)
    assert r.status_code == 200
    assert message in r.get_data(as_text=True)


def test_no_server_errors_on_odd_input(client):
    keys = ['name', 'formula', 'meaning', 'synt', 'constructicon', 'nch_from', 'alen_to',
            'anchor_schema', 'c1_stage', 'c1_level', 'c1_type', 'c1_pos', 'c1_first_from',
            'c2_dur_to', 'construction-formula', 'anchor-anchor_length__from']
    values = ['', ' ', '=', '*', '=*', '(', ')', '%', "'", '-1', '0', '1e9', 'NP', '=пруд',
              'Minimizer', 'first', 'sem', '<script>', 'а' * 3000]
    for key, value in itertools.product(keys, values):
        r = client.get('/search/', query_string={key: value})
        assert r.status_code == 200, (key, value)
