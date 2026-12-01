"""normalize_form_data / validate_form_data / construction_to_form_data."""
from app.annotation.form_data import (
    construction_to_form_data,
    normalize_form_data,
    validate_form_data,
)


def _valid():
    return normalize_form_data({
        'name': 'x', 'formula': 'NP x',
        'changes': [
            {'num': 1, 'level': 'source', 'type_of_change': 'source',
             'subtype_of_change': 'compositional source', 'stage': 'x',
             'first_attested': '1800', 'last_attested': '1900'},
            {'num': 2, 'level': 'sem', 'type_of_change': 'new idiomatic use',
             'subtype_of_change': 'metaphor', 'stage': 'NP x',
             'first_attested': '1850-1860', 'last_attested': '2000', 'previous': [1]},
        ],
    })


def test_normalize_drops_garbage_and_fixes_numbers():
    data = normalize_form_data({
        'name': '  a ', 'formula': None, 'evil': 1, 'rus_constructicon_id': 'x12',
        'in_rus_constructicon': 'true',
        'changes': [
            {'num': 1, 'previous': [1, 2, 99], 'level': 'SYNT'},
            {'num': 1, 'previous': '1'},            # duplicate num → renumbered
            'not a dict',
            {'former_change': 'Следует за 1, 2', 'constraints': [{}, {'element': 'X'}]},
        ],
    })
    assert data['name'] == 'a' and data['formula'] == ''
    assert 'evil' not in data
    assert data['rus_constructicon_id'] is None and data['in_rus_constructicon'] is True
    nums = [c['num'] for c in data['changes']]
    assert nums == [1, 2, 3]
    assert data['changes'][0]['previous'] == [2]          # self and unknown removed
    assert data['changes'][0]['level'] == 'synt'
    assert data['changes'][1]['previous'] == [1]
    assert data['changes'][2]['previous'] == [1, 2]       # legacy former_change text
    assert data['changes'][2]['constraints'] == [{'element': 'X', 'syntactic': '', 'semantic': ''}]


def test_valid_data_has_no_errors():
    errors, warnings = validate_form_data(_valid())
    assert errors == []
    assert warnings == []


def test_required_fields():
    errors, _ = validate_form_data(normalize_form_data({'changes': [{}]}))
    fields = {(e.field, e.change) for e in errors}
    assert ('name', None) in fields and ('formula', None) in fields
    assert ('level', 1) in fields and ('type_of_change', 1) in fields


def test_no_changes_is_an_error():
    errors, _ = validate_form_data(normalize_form_data({'name': 'a', 'formula': 'b'}))
    assert [e.field for e in errors] == ['changes']


def test_years():
    data = _valid()
    data['changes'][0]['first_attested'] = 'XIV в.'
    data['changes'][1]['first_attested'] = '2010'
    errors, _ = validate_form_data(data)
    messages = {(e.change, e.field) for e in errors}
    assert (1, 'first_attested') in messages       # unparseable
    assert (2, 'last_attested') in messages        # first after last


def test_year_ranges_with_dashes_are_accepted():
    data = _valid()
    data['changes'][0]['first_attested'] = '1477–1480'
    data['changes'][0]['last_attested'] = '1980-ые'
    assert validate_form_data(data)[0] == []


def test_cycle_detected():
    data = _valid()
    data['changes'][0]['previous'] = [2]
    errors, _ = validate_form_data(data)
    assert any(e.field == 'previous' and 'цикл' in e.message for e in errors)


def test_values_outside_vocabulary_only_warn():
    data = _valid()
    data['changes'][1]['type_of_change'] = 'change in anchor'
    data['changes'][1]['subtype_of_change'] = 'deidiomatization of the word order'
    data['changes'][1]['level'] = 'sem'
    errors, warnings = validate_form_data(data)
    assert errors == []
    assert any(w.field == 'type_of_change' for w in warnings)


def test_construction_to_form_data_uses_links(app):
    from app.models import Construction
    construction = app.db_session.get(Construction, 1)
    data = construction_to_form_data(construction)
    assert data['name'] == 'пруд пруди'
    assert [c['num'] for c in data['changes']] == list(range(1, len(construction.changes) + 1))
    by_db = {c['db_id']: c for c in data['changes']}
    num_of = {c['db_id']: c['num'] for c in data['changes']}
    for ch in construction.changes:
        assert sorted(by_db[ch.id]['previous']) == sorted(num_of[p.id] for p in ch.previous_changes)
    assert validate_form_data(data)[0] == []
