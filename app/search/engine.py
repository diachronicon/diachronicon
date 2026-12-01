"""Search: parse the query from the URL, validate it, run it.

All filters are combined with AND. Change conditions ("Изменения") are
independent: each one must be satisfied by at least one change of the
construction (not necessarily the same change).

The query lives entirely in GET parameters, so every search is a shareable
link. Bad input never raises: it becomes a message next to the field.
"""
from __future__ import annotations

import logging
import re
import typing as T
from dataclasses import dataclass, field

from markupsafe import Markup
from sqlalchemy import select
from sqlalchemy.orm import selectinload

from app.models import Change, Construction
from app.search import formula_search as fs
from app.search.formula_search import Block, BlockError, norm
from app.search.visibility import only_visible
from app.search.vocab import atoms, label_matches

logger = logging.getLogger(f'diachronicon.{__name__}')

MAX_CHANGE_CONDITIONS = 3
YEAR_MIN, YEAR_MAX = 900, 2100
POSITIONS = {
    'first': ('первый этап', 0),
    'second': ('второй этап', 1),
    'penultimate': ('предпоследний этап', -2),
    'last': ('последний этап', -1),
}
LEVEL_LABELS = {'source': 'источник', 'synt': 'синтаксическое', 'sem': 'семантическое'}

# Old parameter names (bookmarks, links from before the redesign) → new ones
LEGACY_PARAMS = {
    'construction-formula': 'formula_text',
    'construction-semantic_query': 'q',
    'construction-contemporary_meaning': 'meaning',
    'construction-meaning': 'meaning',
    'construction-in_rus_constructicon': 'constructicon',
    'construction-num_changes__from': 'nch_from',
    'construction-num_changes__to': 'nch_to',
    'anchor-synt_function_of_anchor': 'synt',
    'anchor-anchor_schema': 'anchor_schema',
    'anchor-anchor_ru': 'anchor_ru',
    'anchor-anchor_length__from': 'alen_from',
    'anchor-anchor_length__to': 'alen_to',
}
for _old, _new in (('stage', 'stage_text'), ('level', 'level'),
                   ('type_of_change', 'type'), ('subtype_of_change', 'subtype'),
                   ('first_attested__from', 'first_from'), ('first_attested__to', 'first_to'),
                   ('last_attested__from', 'last_from'), ('last_attested__to', 'last_to'),
                   ('duration__from', 'dur_from'), ('duration__to', 'dur_to')):
    LEGACY_PARAMS[f'changes-0-{_old}'] = f'c1_{_new}'


# ---------------------------------------------------------------------------
# Query model
# ---------------------------------------------------------------------------

@dataclass
class Range:
    low: T.Optional[int] = None
    high: T.Optional[int] = None

    def __bool__(self):
        return self.low is not None or self.high is not None

    def contains(self, value: T.Optional[int]) -> bool:
        if value is None:
            return False
        return ((self.low is None or value >= self.low)
                and (self.high is None or value <= self.high))

    def describe(self) -> str:
        if self.low is not None and self.high is not None:
            return f'{self.low}–{self.high}' if self.low != self.high else str(self.low)
        return f'от {self.low}' if self.low is not None else f'до {self.high}'


@dataclass
class ChangeCondition:
    index: int                                  # 1-based, used in parameter names
    stage_blocks: T.List[Block] = field(default_factory=list)
    stage_mode: str = fs.ORDER
    level: str = ''
    type: str = ''
    subtype: str = ''
    position: str = ''
    first: Range = field(default_factory=Range)
    last: Range = field(default_factory=Range)
    duration: Range = field(default_factory=Range)

    @property
    def prefix(self) -> str:
        return f'c{self.index}_'

    def is_empty(self) -> bool:
        return not (self.stage_blocks or self.level or self.type or self.subtype
                    or self.position or self.first or self.last or self.duration)

    def matches(self, change: Change, position_index: int, n_changes: int) -> bool:
        if self.level and norm(change.level) != self.level:
            return False
        if self.type and norm(change.type_of_change) != norm(self.type):
            return False
        if self.subtype and norm(change.subtype_of_change) != norm(self.subtype):
            return False
        if self.position:
            wanted = POSITIONS[self.position][1]
            if (wanted if wanted >= 0 else n_changes + wanted) != position_index:
                return False
        first = Change.parse_year(change.first_attested, left_bias=1.0)
        last = Change.parse_year(change.last_attested, left_bias=0.0)
        if self.first and not self.first.contains(first):
            return False
        if self.last and not self.last.contains(last):
            return False
        if self.duration and not self.duration.contains(
                last - first if first is not None and last is not None else None):
            return False
        if self.stage_blocks and fs.match(change.stage or '', self.stage_blocks,
                                          self.stage_mode) is None:
            return False
        return True


@dataclass
class SearchQuery:
    name: str = ''
    formula_blocks: T.List[Block] = field(default_factory=list)
    formula_mode: str = fs.ORDER
    meaning: str = ''
    synt: str = ''
    constructicon: str = ''                     # '' | 'yes' | 'no'
    n_changes: Range = field(default_factory=Range)
    anchor_schema: str = ''
    anchor_ru: str = ''
    anchor_length: Range = field(default_factory=Range)
    semantic: str = ''
    changes: T.List[ChangeCondition] = field(default_factory=list)
    errors: T.Dict[str, T.List[str]] = field(default_factory=dict)

    def error(self, field_name: str, message: str) -> None:
        self.errors.setdefault(field_name, []).append(message)

    @property
    def active_changes(self) -> T.List[ChangeCondition]:
        return [c for c in self.changes if not c.is_empty()]

    def has_exact_filters(self) -> bool:
        return bool(self.name or self.formula_blocks or self.meaning or self.synt
                    or self.constructicon or self.n_changes or self.anchor_schema
                    or self.anchor_ru or self.anchor_length or self.active_changes)

    def is_empty(self) -> bool:
        return not (self.has_exact_filters() or self.semantic)


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------

def normalize_args(args) -> T.Dict[str, T.List[str]]:
    """MultiDict → {name: [values]} with legacy names translated, values stripped."""
    out: T.Dict[str, T.List[str]] = {}
    for key in args.keys():
        values = [v.strip() for v in args.getlist(key) if v is not None]
        new_key = LEGACY_PARAMS.get(key, key)
        if new_key == 'constructicon':
            values = [{'true': 'yes', 'false': 'no'}.get(v.lower(), v) for v in values]
        out.setdefault(new_key, []).extend(values)
    return out


def _one(args, key: str) -> str:
    for value in args.get(key, []):
        if value:
            return value
    return ''


def _int(args, key: str, query: SearchQuery, field_name: str, lo: int, hi: int,
         label: str) -> T.Optional[int]:
    raw = _one(args, key)
    if not raw:
        return None
    if not re.fullmatch(r'-?\d{1,6}', raw):
        query.error(field_name, f'{label}: введите целое число.')
        return None
    value = int(raw)
    if not lo <= value <= hi:
        query.error(field_name, f'{label}: число от {lo} до {hi}.')
        return None
    return value


def _range(args, key: str, query: SearchQuery, lo: int, hi: int, label: str) -> Range:
    r = Range(_int(args, f'{key}_from', query, key, lo, hi, f'{label} (от)'),
              _int(args, f'{key}_to', query, key, lo, hi, f'{label} (до)'))
    if r.low is not None and r.high is not None and r.low > r.high:
        query.error(key, f'{label}: «от» больше, чем «до».')
        return Range()
    return r


def _choice(args, key: str, allowed: T.Iterable[str], query: SearchQuery, label: str) -> str:
    value = _one(args, key)
    if value and value not in allowed:
        query.error(key, f'{label}: недопустимое значение «{value}».')
        return ''
    return value


def _blocks(args, key: str, text_key: str, query: SearchQuery, known_gram) -> T.List[Block]:
    blocks: T.List[Block] = []
    for value in args.get(key, []):
        if not value:
            continue
        try:
            blocks.append(fs.parse_block(value, known_gram))
        except BlockError as exc:
            query.error(key, str(exc))
    text = _one(args, text_key)
    if text:
        extra, errors = fs.blocks_from_text(text, known_gram)
        blocks.extend(extra)
        for message in errors:
            query.error(key, message)
    if len(blocks) > fs.MAX_BLOCKS:
        query.error(key, f'Не больше {fs.MAX_BLOCKS} блоков в формуле.')
        blocks = blocks[:fs.MAX_BLOCKS]
    if blocks and all(b.kind == 'any' for b in blocks):
        query.error(key, 'Формула только из «любых элементов» ничего не ограничивает: '
                         'добавьте блок или слово.')
        blocks = []
    return blocks


def _mode(args, key: str) -> str:
    """formula match mode; the old checkbox `<key-prefix>_whole=1` means 'whole'."""
    value = _one(args, key + '_mode')
    if value in fs.MODES:
        return value
    if _one(args, key + '_whole') in ('1', 'on', 'true'):
        return fs.WHOLE
    return fs.ORDER


def parse_query(raw_args, known_gram: T.Container[str]) -> SearchQuery:
    args = normalize_args(raw_args)
    q = SearchQuery()
    q.name = _one(args, 'name')[:200]
    q.semantic = _one(args, 'q')[:500]
    q.formula_blocks = _blocks(args, 'formula', 'formula_text', q, known_gram)
    q.formula_mode = _mode(args, 'formula')
    q.meaning = _one(args, 'meaning')[:200]
    q.synt = _one(args, 'synt')[:200]
    q.constructicon = _choice(args, 'constructicon', ('yes', 'no'), q, 'Русский конструктикон')
    q.n_changes = _range(args, 'nch', q, 0, 1000, 'Количество изменений')
    q.anchor_schema = _one(args, 'anchor_schema')[:200]
    q.anchor_ru = _one(args, 'anchor_ru')[:200]
    q.anchor_length = _range(args, 'alen', q, 0, 100, 'Длина якоря')

    for i in range(1, MAX_CHANGE_CONDITIONS + 1):
        p = f'c{i}_'
        cond = ChangeCondition(index=i)
        cond.stage_blocks = _blocks(args, p + 'stage', p + 'stage_text', q, known_gram)
        cond.stage_mode = _mode(args, p + 'stage')
        cond.level = _choice(args, p + 'level', LEVEL_LABELS, q, 'Уровень')
        cond.type = _one(args, p + 'type')[:100]
        cond.subtype = _one(args, p + 'subtype')[:200]
        cond.position = _choice(args, p + 'pos', POSITIONS, q, 'Этап')
        cond.first = _range(args, p + 'first', q, YEAR_MIN, YEAR_MAX, 'Первое вхождение')
        cond.last = _range(args, p + 'last', q, YEAR_MIN, YEAR_MAX, 'Последнее вхождение')
        cond.duration = _range(args, p + 'dur', q, 0, 1500, 'Длительность')
        q.changes.append(cond)
    return q


# ---------------------------------------------------------------------------
# Execution
# ---------------------------------------------------------------------------

@dataclass
class MatchedChange:
    condition: int
    change: Change
    number: int            # 1-based chronological position in the construction


@dataclass
class ResultItem:
    construction: Construction
    name: str
    formula_html: Markup
    score: T.Optional[float] = None
    matched_changes: T.List[MatchedChange] = field(default_factory=list)


@dataclass
class SearchResult:
    items: T.List[ResultItem]
    mode: str                          # 'exact' | 'semantic' | 'hybrid'
    notice: str = ''


def chronological(changes: T.Sequence[Change]) -> T.List[Change]:
    def key(ch):
        year = Change.parse_year(ch.first_attested, left_bias=1.0)
        return (year is None, year or 0, ch.id)
    return sorted(changes, key=key)


def _semantic_scores(text: str, session) -> T.Tuple[T.Optional[T.Dict[int, float]], str]:
    try:
        from app.search.semantic import semantic_search
        ranked = semantic_search(text, session, top_k=50)
        return {cid: score for cid, score in ranked}, ''
    except Exception:
        logger.exception('semantic search failed')
        session.rollback()
        return None, 'Поиск по смыслу сейчас недоступен; показаны результаты остальных фильтров.'


def run_search(query: SearchQuery, session) -> SearchResult:
    stmt = only_visible(select(Construction).options(
        selectinload(Construction.general_info),
        selectinload(Construction.changes),
    ))
    constructions = session.execute(stmt).scalars().all()

    notice = ''
    scores = None
    if query.semantic:
        scores, notice = _semantic_scores(query.semantic, session)
        if scores is None and not query.has_exact_filters():
            return SearchResult([], 'semantic', notice)

    conditions = query.active_changes
    items: T.List[ResultItem] = []
    for c in constructions:
        gi = c.general_info
        name = (gi.name if gi and gi.name else '') or c.formula or ''

        if scores is not None and c.id not in scores:
            continue
        if query.name and norm(query.name) not in norm(name):
            continue
        if query.meaning and not label_matches(query.meaning, c.contemporary_meaning):
            continue
        if query.synt and not label_matches(query.synt, c.synt_function_of_anchor):
            continue
        if query.constructicon and bool(c.in_rus_constructicon) != (query.constructicon == 'yes'):
            continue
        if query.n_changes and not query.n_changes.contains(len(c.changes)):
            continue
        if query.anchor_schema and norm(query.anchor_schema) not in norm(c.anchor_schema):
            continue
        if query.anchor_ru and norm(query.anchor_ru) not in norm(c.anchor_ru):
            continue
        if query.anchor_length:
            n_words = sum(1 for el in fs.elements(c.formula or '')
                          if any(a.kind == 'lex' for a in el.alts))
            if not query.anchor_length.contains(n_words):
                continue

        spans: T.List[T.Tuple[int, int]] = []
        if query.formula_blocks:
            found = fs.match(c.formula or '', query.formula_blocks, query.formula_mode)
            if found is None:
                continue
            spans = found

        matched: T.List[MatchedChange] = []
        if conditions:
            ordered = chronological(c.changes)
            ok = True
            for cond in conditions:
                hits = [MatchedChange(cond.index, ch, i + 1)
                        for i, ch in enumerate(ordered) if cond.matches(ch, i, len(ordered))]
                if not hits:
                    ok = False
                    break
                matched.extend(hits)
            if not ok:
                continue

        items.append(ResultItem(
            construction=c, name=name,
            formula_html=fs.highlight(c.formula or '', spans),
            score=scores.get(c.id) if scores else None,
            matched_changes=matched,
        ))

    if scores:
        items.sort(key=lambda it: -(it.score or 0))
        mode = 'hybrid' if query.has_exact_filters() else 'semantic'
    else:
        items.sort(key=lambda it: norm(it.name))
        mode = 'exact'
    return SearchResult(items, mode, notice)


def describe_filters(query: SearchQuery) -> T.List[T.Tuple[str, T.List[str]]]:
    """[(human-readable filter, [parameter names to drop to remove it])]."""
    out: T.List[T.Tuple[str, T.List[str]]] = []
    if query.semantic:
        out.append((f'по смыслу: «{query.semantic}»', ['q']))
    if query.name:
        out.append((f'название содержит «{query.name}»', ['name']))
    if query.formula_blocks:
        text = ' '.join(b.display if b.kind != 'lex' else f'«{b.display}»'
                        for b in query.formula_blocks)
        how = {fs.WHOLE: 'формула целиком', fs.ADJACENT: 'формула содержит подряд'}.get(
            query.formula_mode, 'формула содержит')
        out.append((f'{how}: {text}', ['formula', 'formula_text', 'formula_mode', 'formula_whole']))
    if query.meaning:
        out.append((f'значение: {query.meaning}', ['meaning']))
    if query.synt:
        out.append((f'синт. функция: {query.synt}', ['synt']))
    if query.constructicon:
        out.append(('есть в конструктиконе' if query.constructicon == 'yes'
                    else 'нет в конструктиконе', ['constructicon']))
    if query.n_changes:
        out.append((f'изменений: {query.n_changes.describe()}', ['nch_from', 'nch_to']))
    if query.anchor_ru:
        out.append((f'якорь содержит «{query.anchor_ru}»', ['anchor_ru']))
    if query.anchor_schema:
        out.append((f'схема якоря содержит «{query.anchor_schema}»', ['anchor_schema']))
    if query.anchor_length:
        out.append((f'слов в якоре: {query.anchor_length.describe()}', ['alen_from', 'alen_to']))
    for cond in query.active_changes:
        parts = []
        if cond.position:
            parts.append(POSITIONS[cond.position][0])
        if cond.level:
            parts.append(LEVEL_LABELS[cond.level])
        for value in (cond.type, cond.subtype):
            if value:
                parts.append(value)
        if cond.stage_blocks:
            how = {fs.WHOLE: 'формула этапа целиком', fs.ADJACENT: 'формула этапа подряд'}.get(
                cond.stage_mode, 'формула этапа')
            parts.append(how + ': ' + ' '.join(
                b.display if b.kind != 'lex' else f'«{b.display}»' for b in cond.stage_blocks))
        for label, r in (('первое вхождение', cond.first), ('последнее', cond.last),
                         ('длительность', cond.duration)):
            if r:
                parts.append(f'{label} {r.describe()}')
        p = cond.prefix
        out.append(('изменение: ' + ', '.join(parts), [
            p + k for k in ('stage', 'stage_text', 'stage_mode', 'stage_whole', 'level', 'type', 'subtype',
                            'pos', 'first_from', 'first_to', 'last_from', 'last_to',
                            'dur_from', 'dur_to')]))
    return out


def blocks_param(blocks: T.Iterable[Block]) -> T.List[str]:
    return [b.param for b in blocks]


def first_atom(value: T.Optional[str]) -> str:
    found = atoms(value)
    return found[0] if found else ''
