"""/search/ — construction search.

Filters, dropdown vocabularies and example queries. The query logic lives in
app/search/engine.py, formula blocks in app/search/formula_search.py.
"""
from __future__ import annotations

import collections
import logging
import typing as T

from flask import current_app, render_template, request, url_for
from sqlalchemy import select

from app.models import Change, Construction, GeneralInfo
from app.search import bp
from app.search import engine
from app.search import formula_search as fs
from app.search.visibility import only_visible
from app.search.vocab import label_options, plain_options

logger = logging.getLogger(f"diachronicon.{__name__}")

# Example searches shown on the page. Each one must find something in the
# current data (checked by app/tests/test_search.py).
EXAMPLES: T.List[T.Dict[str, T.Any]] = [
    {
        'title': 'Формула: NP + Cop + слово',
        'hint': 'именная группа (в любом падеже), связка и любое слово подряд',
        'params': {'formula': ['NP', 'Cop', '=*']},
    },
    {
        'title': 'Формула: NP-Gen.Pl … «пруд»',
        'hint': 'блоки в этом порядке, между ними могут быть другие элементы',
        'params': {'formula': ['NP-Gen.Pl', '=пруд']},
    },
    {
        'title': 'Слово «ни» в формуле',
        'hint': 'блок-слово: конструкции с отрицательной частицей',
        'params': {'formula': ['=ни']},
    },
    {
        'title': 'Формула целиком: «ни» + слово',
        'hint': 'вся формула из двух элементов: «ни» и любое слово',
        'params': {'formula': ['=ни', '=*'], 'formula_mode': 'whole'},
    },
    {
        'title': 'Метафора после 1900 года',
        'hint': 'семантическое изменение, подтип metaphor, первое вхождение с 1900',
        'params': {'c1_level': 'sem', 'c1_subtype': 'metaphor', 'c1_first_from': '1900'},
    },
    {
        'title': 'Идиоматический источник → синтаксическое изменение',
        'hint': 'два условия: первый этап — idiomatic source, и есть синтаксическое изменение',
        'params': {'c1_pos': 'first', 'c1_subtype': 'idiomatic source', 'c2_level': 'synt'},
    },
    {
        'title': 'Стали предикатом',
        'hint': 'подтип изменения new syntactic role: predicate',
        'params': {'c1_subtype': 'new syntactic role: predicate'},
    },
    {
        'title': 'Значение: Minimizer (все)',
        'hint': 'класс значений вместе с подклассами (Minimizer: Absence, …)',
        'params': {'meaning': 'Minimizer'},
    },
    {
        'title': 'В конструктиконе, от 5 изменений',
        'hint': 'есть в Русском конструктиконе и не меньше пяти изменений',
        'params': {'constructicon': 'yes', 'nch_from': '5'},
    },
    {
        'title': 'По смыслу: «очень много»',
        'hint': 'свободный текст, ранжирование по близости значения',
        'params': {'q': 'очень много'},
    },
]


def search_url(**params) -> str:
    """URL of a search; list values become repeated parameters."""
    return url_for('search.search', **{k: v for k, v in params.items() if v not in (None, '', [])})


def construction_formula_search_url(formula: str) -> str:
    """'Search like this' for a formula: its shortest variant as blocks."""
    return search_url(formula=engine.blocks_param(fs.blocks_for_formula(formula or '')))


@bp.app_template_global('search_url')
def _search_url_global(**params):
    return search_url(**params)


@bp.app_template_global('formula_search_url')
def _formula_search_url_global(formula):
    return construction_formula_search_url(formula)


@bp.app_template_global('first_atom')
def _first_atom_global(value):
    return engine.first_atom(value)


def _vocabularies(session) -> T.Dict[str, T.Any]:
    constructions = session.execute(only_visible(select(
        Construction.formula, Construction.contemporary_meaning,
        Construction.synt_function_of_anchor, Construction.anchor_schema,
        Construction.id,
    ))).all()
    ids = [c.id for c in constructions]
    changes = session.execute(
        select(Change.stage, Change.level, Change.type_of_change, Change.subtype_of_change,
               Change.construction_id)
        .where(Change.construction_id.in_(ids))
    ).all()
    names = session.execute(
        select(GeneralInfo.name).where(GeneralInfo.construction_id.in_(ids))
    ).scalars().all()

    formula_vocab = fs.build_vocabulary(
        [c.formula for c in constructions] + [ch.stage for ch in changes])

    # level → type → [subtypes], from the data (casing merged)
    tree: T.Dict[str, T.Dict[str, T.List[T.Optional[str]]]] = {}
    for ch in changes:
        level = fs.norm(ch.level)
        if level not in engine.LEVEL_LABELS or not ch.type_of_change:
            continue
        tree.setdefault(level, {}).setdefault(fs.norm(ch.type_of_change), []).append(ch)
    change_types: T.Dict[str, T.Dict[str, T.List[str]]] = {}
    for level, types in tree.items():
        change_types[level] = {}
        for _, chs in sorted(types.items()):
            type_display = plain_options(c.type_of_change for c in chs)[0]
            change_types[level][type_display] = plain_options(c.subtype_of_change for c in chs)

    per_construction = collections.Counter(ch.construction_id for ch in changes)
    max_changes = max(per_construction.values(), default=0)
    max_anchor = max((sum(1 for el in fs.elements(c.formula or '')
                          if any(a.kind == 'lex' for a in el.alts)) for c in constructions),
                     default=0)

    return {
        'formula': {'groups': formula_vocab['groups'], 'lexemes': formula_vocab['lexemes']},
        'gram_keys': formula_vocab['gram_keys'],
        'names': plain_options(names),
        'meanings': label_options((c.contemporary_meaning for c in constructions),
                                  with_classes=True),
        'synt_functions': label_options(c.synt_function_of_anchor for c in constructions),
        'anchor_schemas': plain_options(c.anchor_schema for c in constructions),
        'change_types': change_types,
        'all_subtypes': plain_options(ch.subtype_of_change for ch in changes),
        'all_types': plain_options(ch.type_of_change for ch in changes),
        'max_changes': max_changes,
        'max_anchor': max_anchor,
    }


def _without(args, drop: T.Iterable[str]) -> str:
    drop = set(drop)
    keep = {k: args.getlist(k) for k in args.keys()
            if engine.LEGACY_PARAMS.get(k, k) not in drop}
    return url_for('search.search', **keep)


@bp.route('/search/', methods=['GET'])
def search():
    session = current_app.db_session
    vocab = _vocabularies(session)
    query = engine.parse_query(request.args, vocab['gram_keys'])

    result = None
    if not query.is_empty():
        result = engine.run_search(query, session)

    filters = [(label, _without(request.args, params))
               for label, params in engine.describe_filters(query)]
    examples = [dict(e, url=search_url(**e['params'])) for e in EXAMPLES]

    # the change-condition panels to show (at least one, plus every filled one)
    shown_conditions = max([1] + [c.index for c in query.active_changes])

    return render_template(
        'search.html',
        title='Поиск' if result is None else 'Поиск: результаты',
        query=query,
        result=result,
        vocab=vocab,
        filters=filters,
        examples=examples,
        shown_conditions=shown_conditions,
        positions=engine.POSITIONS,
        level_labels=engine.LEVEL_LABELS,
        max_conditions=engine.MAX_CHANGE_CONDITIONS,
        formula_modes=fs.MODES,
    )
