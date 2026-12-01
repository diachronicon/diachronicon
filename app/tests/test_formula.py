"""Formula tokenisation (app/formula.py), shared by importer and publisher."""
import sqlite3

import pytest

from app.formula import brackets_balanced, flatten_span, parse_formula, tokenize_formula
from conftest import SEED_DB


def test_simple():
    assert tokenize_formula("Prep N-Dat.Sg не по адресу") == [
        {'val': 'Prep'}, {'val': 'N-Dat.Sg'}, {'val': 'не'}, {'val': 'по'}, {'val': 'адресу'}]


def test_optional():
    assert tokenize_formula("N-Gen.Pl Cop (хоть) пруд пруди") == [
        {'val': 'N-Gen.Pl'}, {'val': 'Cop'},
        {'type': 'maybe_span', 'val': [{'val': 'хоть'}]},
        {'val': 'пруд'}, {'val': 'пруди'}]


def test_nested_spans():
    assert tokenize_formula("((N-Nom x) Cop) xx") == [
        {'type': 'maybe_span', 'val': [
            {'type': 'maybe_span', 'val': [{'val': 'N-Nom'}, {'val': 'x'}]},
            {'val': 'Cop'}]},
        {'val': 'xx'}]


def test_flatten_optional():
    elems = [{'value': 'N-Nom', 'is_optional': True, 'depth': 1},
             {'value': 'Cop', 'is_optional': False, 'depth': 1}]
    assert flatten_span(tokenize_formula("((N-Nom) Cop)")[0]['val']) == elems


def test_flatten_nested():
    elems = [{'value': 'N-Nom', 'is_optional': False, 'depth': 2},
             {'value': '_', 'is_optional': False, 'depth': 2},
             {'value': 'Cop', 'is_optional': False, 'depth': 1}]
    assert flatten_span(tokenize_formula("((N-Nom _) Cop)")[0]['val']) == elems


@pytest.mark.parametrize('formula', ['a (b c) d)', 'a (b (c', ')(', '(x'])
def test_unbalanced_brackets_do_not_crash_or_drop_tokens(formula):
    values = [el['value'] for el in parse_formula(formula)]
    assert values == [t for t in formula.replace('(', ' ').replace(')', ' ').split()]
    assert not brackets_balanced(formula)


def test_matches_stored_formula_elements():
    """The tokenizer reproduces the FormulaElements the importer stored."""
    con = sqlite3.connect(f'file:{SEED_DB}?mode=ro', uri=True)
    rows = con.execute('select id, formula from construction').fetchall()
    for cid, formula in rows:
        stored = con.execute(
            'select value, "order", is_optional from formula_element '
            'where construction_id=? order by "order"', (cid,)).fetchall()
        parsed = [(e['value'], e['order'], int(bool(e.get('is_optional'))))
                  for e in parse_formula(formula)]
        assert parsed == [(v, o, int(bool(opt))) for v, o, opt in stored], formula
