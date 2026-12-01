"""The annotation form's data model.

A draft stores its form state as JSON (``AnnotationDraft.form_data``)::

    {
      "name": str, "formula": str, "contemporary_meaning": str, "variation": str,
      "synt_function_of_anchor": str, "anchor_schema": str,
      "anchor_ru": str, "anchor_eng": str,
      "in_rus_constructicon": bool, "rus_constructicon_id": int | None,
      "group_number": str, "annotated_sample": str, "term_paper": str,
      "changes": [
        {
          "num": int,            # stable local number shown in the form (1, 2, …)
          "db_id": int | None,   # Change.id when the draft edits an existing construction
          "previous": [int],     # nums of the preceding changes (former change)
          "stage": str, "level": "source"|"synt"|"sem",
          "type_of_change": str, "subtype_of_change": str,
          "first_attested": str, "last_attested": str,
          "first_example": str, "last_example": str, "comment": str,
          "constraints": [{"element": str, "syntactic": str, "semantic": str}]
        }
      ]
    }

``normalize_form_data`` turns whatever the browser sends into exactly this
shape; ``validate_form_data`` checks it before publishing;
``construction_to_form_data`` loads an existing construction into it.
"""
from __future__ import annotations

import re
import typing as T

from app.annotation.constants import CHANGE_TAXONOMY, LEVELS

# field → max length (mirrors the column sizes in app/models.py)
CONSTRUCTION_FIELDS: T.Dict[str, int] = {
    'name': 200,
    'formula': 200,
    'contemporary_meaning': 400,
    'variation': 400,
    'synt_function_of_anchor': 100,
    'anchor_schema': 200,
    'anchor_ru': 200,
    'anchor_eng': 200,
    'group_number': 20,
    'annotated_sample': 400,
    'term_paper': 400,
}

CHANGE_FIELDS: T.Dict[str, T.Optional[int]] = {
    'stage': 400,
    'level': 10,
    'type_of_change': 100,
    'subtype_of_change': 200,
    'first_attested': 20,
    'last_attested': 20,
    'first_example': None,
    'last_example': None,
    'comment': None,
}

CONSTRAINT_FIELDS: T.Dict[str, int] = {
    'element': 30,
    'syntactic': 500,
    'semantic': 500,
}

FIELD_LABELS = {
    'name': 'Название',
    'formula': 'Формула',
    'contemporary_meaning': 'Значение',
    'variation': 'Варианты',
    'synt_function_of_anchor': 'Синт. функция якоря',
    'anchor_schema': 'Схема якоря',
    'anchor_ru': 'Якорь (рус.)',
    'anchor_eng': 'Якорь (глоссы)',
    'group_number': 'Номер группы',
    'annotated_sample': 'Размеченная выборка',
    'term_paper': 'Курсовая работа',
    'rus_constructicon_id': 'ID в конструктиконе',
    'stage': 'Формула на этом этапе',
    'level': 'Уровень',
    'type_of_change': 'Тип изменения',
    'subtype_of_change': 'Подтип изменения',
    'first_attested': 'Первое вхождение',
    'last_attested': 'Последнее вхождение',
    'previous': 'Предшествующие изменения',
    'element': 'Элемент',
    'syntactic': 'Синтаксическое ограничение',
    'semantic': 'Семантическое ограничение',
}


# ---------------------------------------------------------------------------
# Coercion helpers
# ---------------------------------------------------------------------------

def _str(value: T.Any) -> str:
    return '' if value is None else str(value).strip()


def _bool(value: T.Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in ('true', '1', 'yes', 'on')
    if isinstance(value, (int, float)):
        return bool(value)
    return False


def _int_or_none(value: T.Any) -> T.Optional[int]:
    if value is None or value == '' or isinstance(value, bool):
        return None
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def _int_list(value: T.Any) -> T.List[int]:
    if value is None:
        return []
    if isinstance(value, (int, str)):
        value = re.findall(r'\d+', str(value))
    if not isinstance(value, (list, tuple)):
        return []
    result = []
    for item in value:
        num = _int_or_none(item)
        if num is not None and num not in result:
            result.append(num)
    return result


# ---------------------------------------------------------------------------
# Normalisation
# ---------------------------------------------------------------------------

def empty_change(num: int = 1) -> T.Dict[str, T.Any]:
    change: T.Dict[str, T.Any] = {'num': num, 'db_id': None, 'previous': []}
    change.update({k: '' for k in CHANGE_FIELDS})
    change['constraints'] = []
    return change


def empty_form_data() -> T.Dict[str, T.Any]:
    data: T.Dict[str, T.Any] = {k: '' for k in CONSTRUCTION_FIELDS}
    data['in_rus_constructicon'] = False
    data['rus_constructicon_id'] = None
    data['changes'] = []
    return data


def _normalize_constraint(raw: T.Any) -> T.Dict[str, str]:
    raw = raw if isinstance(raw, dict) else {}
    return {k: _str(raw.get(k)) for k in CONSTRAINT_FIELDS}


def normalize_form_data(raw: T.Any) -> T.Dict[str, T.Any]:
    """Coerce untrusted input (browser JSON, old drafts) to the canonical shape.

    Never raises. Unknown keys are dropped. Change numbers are made unique, and
    ``previous`` references that don't point to another change are removed.
    """
    raw = raw if isinstance(raw, dict) else {}
    data = empty_form_data()
    for key in CONSTRUCTION_FIELDS:
        data[key] = _str(raw.get(key))
    data['in_rus_constructicon'] = _bool(raw.get('in_rus_constructicon'))
    data['rus_constructicon_id'] = _int_or_none(raw.get('rus_constructicon_id'))

    raw_changes = raw.get('changes')
    if not isinstance(raw_changes, list):
        raw_changes = []

    changes: T.List[T.Dict[str, T.Any]] = []
    used_nums: T.Set[int] = set()
    for raw_change in raw_changes:
        if not isinstance(raw_change, dict):
            continue
        change = empty_change()
        for key in CHANGE_FIELDS:
            change[key] = _str(raw_change.get(key))
        change['level'] = change['level'].lower()
        change['db_id'] = _int_or_none(raw_change.get('db_id'))

        num = _int_or_none(raw_change.get('num'))
        if num is None or num < 1 or num in used_nums:
            num = max(used_nums, default=0) + 1
        used_nums.add(num)
        change['num'] = num

        # Older drafts / the LLM parser use a free-text "former_change"
        # ("Следует за 1", "2, 3") instead of a list.
        previous = raw_change.get('previous')
        if previous is None:
            previous = raw_change.get('former_change')
        change['previous'] = _int_list(previous)

        raw_constraints = raw_change.get('constraints')
        if not isinstance(raw_constraints, list):
            raw_constraints = []
        change['constraints'] = [
            c for c in (_normalize_constraint(rc) for rc in raw_constraints)
            if any(c.values())
        ]
        changes.append(change)

    known = {c['num'] for c in changes}
    for change in changes:
        change['previous'] = [
            p for p in change['previous'] if p in known and p != change['num']
        ]

    data['changes'] = changes
    return data


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------

class Issue(T.NamedTuple):
    message: str
    field: T.Optional[str] = None
    change: T.Optional[int] = None      # change num
    constraint: T.Optional[int] = None  # index within the change

    def to_dict(self) -> T.Dict[str, T.Any]:
        return {k: v for k, v in self._asdict().items() if v is not None}


def _find_cycle(changes: T.List[T.Dict[str, T.Any]]) -> T.Optional[T.List[int]]:
    graph = {c['num']: c['previous'] for c in changes}
    WHITE, GREY, BLACK = 0, 1, 2
    color = {n: WHITE for n in graph}
    stack: T.List[int] = []

    def visit(n: int) -> T.Optional[T.List[int]]:
        color[n] = GREY
        stack.append(n)
        for p in graph.get(n, []):
            if color.get(p) == GREY:
                return stack[stack.index(p):] + [p]
            if color.get(p) == WHITE:
                found = visit(p)
                if found:
                    return found
        stack.pop()
        color[n] = BLACK
        return None

    for n in graph:
        if color[n] == WHITE:
            found = visit(n)
            if found:
                return found
    return None


def validate_form_data(
    data: T.Dict[str, T.Any],
) -> T.Tuple[T.List[Issue], T.List[Issue]]:
    """Return ``(errors, warnings)`` for normalised form data.

    Errors block publishing; warnings are shown but don't.
    """
    from app.models import Change

    errors: T.List[Issue] = []
    warnings: T.List[Issue] = []

    def too_long(value: str, limit: T.Optional[int]) -> bool:
        return limit is not None and len(value) > limit

    from app.formula import brackets_balanced
    if data.get('formula') and not brackets_balanced(data['formula']):
        warnings.append(Issue('В формуле не закрыта или лишняя скобка.', 'formula'))

    for field in ('name', 'formula'):
        if not data.get(field):
            errors.append(Issue(f'Заполните поле «{FIELD_LABELS[field]}».', field))
    for field, limit in CONSTRUCTION_FIELDS.items():
        if too_long(data.get(field, ''), limit):
            errors.append(Issue(
                f'«{FIELD_LABELS[field]}»: не длиннее {limit} символов.', field))
    if data.get('in_rus_constructicon') and data.get('rus_constructicon_id') is None:
        warnings.append(Issue(
            'Отмечено, что конструкция есть в конструктиконе, но не указан её ID.',
            'rus_constructicon_id'))

    changes = data.get('changes') or []
    if not changes:
        errors.append(Issue('Добавьте хотя бы одно изменение.', 'changes'))

    for change in changes:
        num = change['num']
        level = change.get('level', '')

        if not level:
            errors.append(Issue('Выберите уровень изменения.', 'level', num))
        elif level not in LEVELS:
            errors.append(Issue(f'Неизвестный уровень «{level}».', 'level', num))
        if not change.get('type_of_change'):
            errors.append(Issue('Укажите тип изменения.', 'type_of_change', num))
        if not change.get('stage'):
            warnings.append(Issue('Не указана формула на этом этапе.', 'stage', num))

        for field, limit in CHANGE_FIELDS.items():
            if too_long(change.get(field, ''), limit):
                errors.append(Issue(
                    f'«{FIELD_LABELS[field]}»: не длиннее {limit} символов.',
                    field, num))

        years = {}
        # ranges: compare the earliest first year with the latest last year
        bias = {'first_attested': 1.0, 'last_attested': 0.0}
        for field in ('first_attested', 'last_attested'):
            raw = change.get(field, '')
            if not raw:
                continue
            year = Change.parse_year(raw, left_bias=bias[field])
            if year is None:
                errors.append(Issue(
                    f'«{FIELD_LABELS[field]}»: год в формате 1850, 1851-1860 '
                    f'или 1980-ые.', field, num))
            else:
                years[field] = year
        if not change.get('first_attested'):
            warnings.append(Issue('Не указан год первого вхождения.',
                                  'first_attested', num))
        if len(years) == 2 and years['first_attested'] > years['last_attested']:
            errors.append(Issue('Первое вхождение позже последнего.',
                                'last_attested', num))

        known_types = CHANGE_TAXONOMY.get(level, {})
        type_ = change.get('type_of_change', '')
        subtype = change.get('subtype_of_change', '')
        if level in LEVELS and type_ and type_ not in known_types:
            warnings.append(Issue(
                f'Тип «{type_}» не входит в список для уровня {level}.',
                'type_of_change', num))
        elif type_ in known_types and subtype and subtype not in known_types[type_]:
            warnings.append(Issue(
                f'Подтип «{subtype}» не входит в список для типа «{type_}».',
                'subtype_of_change', num))

        for i, constraint in enumerate(change.get('constraints') or []):
            for field, limit in CONSTRAINT_FIELDS.items():
                if too_long(constraint.get(field, ''), limit):
                    errors.append(Issue(
                        f'«{FIELD_LABELS[field]}»: не длиннее {limit} символов.',
                        field, num, i))

    cycle = _find_cycle(changes)
    if cycle:
        errors.append(Issue(
            'Предшествующие изменения образуют цикл: '
            + ' → '.join(str(n) for n in reversed(cycle)) + '.',
            'previous', cycle[0]))

    return errors, warnings


# ---------------------------------------------------------------------------
# Existing construction → form data
# ---------------------------------------------------------------------------

def construction_to_form_data(construction) -> T.Dict[str, T.Any]:
    """Load a Construction (with its changes) into the form's shape.

    Changes are numbered 1..n in id order; ``previous`` is derived from the
    ``change_to_previous_changes`` links, which are the source of truth for the
    change graph.
    """
    data = empty_form_data()
    gi = construction.general_info
    data.update(
        name=_str(gi.name if gi else '') or _str(construction.formula),
        formula=_str(construction.formula),
        contemporary_meaning=_str(construction.contemporary_meaning),
        variation=_str(construction.variation),
        synt_function_of_anchor=_str(construction.synt_function_of_anchor),
        anchor_schema=_str(construction.anchor_schema),
        anchor_ru=_str(construction.anchor_ru),
        anchor_eng=_str(construction.anchor_eng),
        in_rus_constructicon=bool(construction.in_rus_constructicon),
        rus_constructicon_id=construction.rus_constructicon_id,
        group_number=_str(gi.group_number if gi else ''),
        annotated_sample=_str(gi.annotated_sample if gi else ''),
        term_paper=_str(gi.term_paper if gi else ''),
    )
    # "-" is the source data's way of writing "nothing"
    if data['variation'] == '-':
        data['variation'] = ''

    changes = sorted(construction.changes, key=lambda c: c.id)
    num_of = {ch.id: i for i, ch in enumerate(changes, start=1)}
    for ch in changes:
        change = empty_change(num_of[ch.id])
        change['db_id'] = ch.id
        change['previous'] = sorted(
            num_of[p.id] for p in ch.previous_changes if p.id in num_of
        )
        for key in CHANGE_FIELDS:
            change[key] = _str(getattr(ch, key))
        change['constraints'] = [
            {k: _str(getattr(con, k)) for k in CONSTRAINT_FIELDS}
            for con in ch.constraints
        ]
        data['changes'].append(change)
    return data
