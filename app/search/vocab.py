"""Dropdown vocabularies for the search form, built from the current data.

The source data is not uniform: one cell can hold several values ("taxis,
attitude", "Verb Predicate или Matrix Predicate"), casing varies ("Negative
Assessment" / "negative assessment"), meanings have classes ("Minimizer:
Absence"). Here every cell is split into atomic labels, labels are merged
case-insensitively (the most frequent spelling is shown), and a class
("Minimizer") is offered next to its members.
"""
from __future__ import annotations

import collections
import re
import typing as T

from app.search.formula_search import norm

_SPLIT_RE = re.compile(r'\s*(?:,|;|/|\n|\bили\b)\s*')


def atoms(value: T.Optional[str]) -> T.List[str]:
    """'Verb Predicate или Matrix Predicate' → ['Verb Predicate', 'Matrix Predicate']"""
    if not value or value.strip() in ('', '-'):
        return []
    return [a.strip() for a in _SPLIT_RE.split(value) if a and a.strip() not in ('', '-')]


def _best(counter: collections.Counter) -> str:
    return max(counter.items(), key=lambda kv: (kv[1], kv[0][:1].isupper(), kv[0]))[0]


def label_options(values: T.Iterable[T.Optional[str]], with_classes: bool = False
                  ) -> T.List[T.Tuple[str, str]]:
    """[(value, label)] for a <select>, sorted; classes ("Minimizer") get a "(все)" label."""
    spellings: T.Dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    classes: T.Dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    for value in values:
        for atom in atoms(value):
            spellings[norm(atom)][atom] += 1
            if with_classes and ':' in atom:
                cls = atom.split(':', 1)[0].strip()
                classes[norm(cls)][cls] += 1

    options = {key: _best(c) for key, c in spellings.items()}
    for key, c in classes.items():
        if key not in options:
            options[key] = _best(c)
    result = []
    for key, display in options.items():
        is_class = key in classes
        result.append((display, f'{display} (все)' if is_class else display))
    result.sort(key=lambda o: norm(o[0]))
    return result


def label_matches(selected: str, value: T.Optional[str]) -> bool:
    """Does a cell match the selected label (or its class)?"""
    key = norm(selected)
    for atom in atoms(value):
        a = norm(atom)
        if a == key or a.startswith(key + ':'):
            return True
    return False


def plain_options(values: T.Iterable[T.Optional[str]]) -> T.List[str]:
    """Distinct non-empty values, merged case-insensitively, most frequent spelling."""
    spellings: T.Dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    for value in values:
        if value and value.strip() not in ('', '-'):
            spellings[norm(value)][value.strip()] += 1
    return sorted((_best(c) for c in spellings.values()), key=norm)
