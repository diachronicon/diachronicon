"""Formula search by blocks.

A query is a sequence of *blocks*:

* grammatical block, e.g. ``NP-Dat`` or ``Cop``: chosen from the blocks that
  occur in the database. A block without features is more general: ``NP``
  also finds ``NP-Dat`` and ``NP-Gen``; ``NP-Dat`` finds ``NP-Dat.Sg`` too.
  A head and its phrase count as one category (the data uses both for the
  same slot): ``N``/``NP``, ``V``/``VP``, ``Adj``/``AdjP``, ``Adv``/``AdvP``,
  ``Pron``/``PronP``. So ``NP-Gen.Pl`` finds ``N-Gen.Pl``.
* lexeme block, written ``=пруд``: a word of the user's choice. ``*`` is a
  wildcard (``=доход*``); case and ё/е don't matter. Inflected anchors such as
  ``бывать-Prs-3Sg`` are matched by their lexeme ``бывать``.
* any-element block, ``*``: exactly one element of any kind; ``=*`` is any
  single word (lexical element).

A construction formula is read as a set of *realisations*: brackets are
optional groups (each one present or absent), ``/`` and ``|`` between
elements separate alternative variants, and ``a/b`` inside one element means
either ``a`` or ``b``. A query matches some realisation in one of three modes:

* ``order`` (default): the blocks occur in this order, other elements may
  stand between them ("NP-Gen.Pl … пруд");
* ``adjacent``: the blocks occur one right after another;
* ``whole``: the blocks make up the entire realisation.
"""
from __future__ import annotations

import collections
import functools
import itertools
import re
import typing as T
from dataclasses import dataclass

from markupsafe import Markup, escape

CYRILLIC = re.compile('[А-Яа-яЁё]')
# lower-case Latin tokens made only of Cyrillic look-alikes are typos ("c" for "с")
_LOOKALIKES = str.maketrans('aceopxy', 'асеорху')
_TRAILING_PUNCT = ',!?;:.'
MAX_REALISATIONS = 512
MAX_BLOCKS = 12

ANY = '*'
LEX_PREFIX = '='

ORDER, ADJACENT, WHOLE = 'order', 'adjacent', 'whole'
MODES = {
    ORDER: 'в этом порядке, между ними могут быть другие элементы',
    ADJACENT: 'подряд, без промежутков',
    WHOLE: 'вся формула целиком',
}

# head ↔ phrase: one category for searching
_PHRASE_OF = {'n': 'np', 'v': 'vp', 'adj': 'adjp', 'adv': 'advp', 'pron': 'pronp'}


def canonical_gram(key: str) -> str:
    """'n-gen.pl' → 'np-gen.pl' (keys are already normalised)."""
    category, sep, rest = key.partition('-')
    return _PHRASE_OF.get(category, category) + sep + rest


def norm(text: str) -> str:
    return (text or '').casefold().replace('ё', 'е').strip()


# ---------------------------------------------------------------------------
# Formula elements
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Alt:
    """One alternative of a formula element."""
    kind: str      # 'gram' | 'lex'
    key: str       # normalised value used for matching ('np-dat.sg', 'пруд')
    display: str   # as written in the formula ('NP-Dat.Sg', 'пруд')

    @property
    def category(self) -> str:
        return self.key.split('-', 1)[0] if self.kind == 'gram' else ''


def parse_alt(raw: str) -> T.Optional[Alt]:
    raw = raw.strip().rstrip(_TRAILING_PUNCT)
    if not raw or not re.search(r'\w', raw):
        return None
    if not CYRILLIC.search(raw) and re.fullmatch('[aceopxy]+', raw):
        raw = raw.translate(_LOOKALIKES)
    if CYRILLIC.search(raw):
        # "бывать-Prs-3Sg" → lexeme "бывать"; "где-то" stays whole
        m = re.match(r'^(.*?[А-Яа-яЁё])-(?=[A-Z0-9])', raw)
        lexeme = m.group(1) if m else raw
        return Alt('lex', norm(lexeme), lexeme)
    return Alt('gram', norm(raw), raw)


@dataclass(frozen=True)
class Element:
    alts: T.Tuple[Alt, ...]
    start: int
    end: int


# --- tiny parser: alternation := seq (SEP seq)* ; seq := item* ; item := ELEM | '(' alternation ')'

_TOKEN_RE = re.compile(r'\(|\)|[^\s()]+')


def _tokens(formula: str):
    for m in _TOKEN_RE.finditer(formula or ''):
        text = m.group(0)
        if text in ('(', ')'):
            yield text, None
        elif text in ('/', '|'):
            yield 'SEP', None
        else:
            alts = tuple(a for a in (parse_alt(p) for p in re.split(r'[/|]', text)) if a)
            if alts:
                yield 'ELEM', Element(alts, m.start(), m.end())
            # pure punctuation ("–", ",") is not an element


def _parse(tokens: T.List[tuple], pos: int, depth: int):
    """Return (list of sequences, new pos). Each sequence is a list of items;
    an item is an Element or ('opt', list of sequences)."""
    sequences, current = [], []
    while pos < len(tokens):
        kind, value = tokens[pos]
        if kind == 'ELEM':
            current.append(value)
            pos += 1
        elif kind == 'SEP':
            sequences.append(current)
            current = []
            pos += 1
        elif kind == '(':
            inner, pos = _parse(tokens, pos + 1, depth + 1)
            current.append(('opt', inner))
        else:  # ')'
            pos += 1
            if depth > 0:
                break
            # unbalanced ")" at top level: ignore
    sequences.append(current)
    return sequences, pos


def _realise_sequences(sequences) -> T.List[T.Tuple[Element, ...]]:
    out: T.List[T.Tuple[Element, ...]] = []
    for seq in sequences:
        out.extend(_realise_seq(seq))
        if len(out) >= MAX_REALISATIONS:
            break
    # de-duplicate, keep order
    return list(dict.fromkeys(out))[:MAX_REALISATIONS]


def _realise_seq(seq) -> T.List[T.Tuple[Element, ...]]:
    options = []
    for item in seq:
        if isinstance(item, Element):
            options.append([(item,)])
        else:
            options.append([()] + _realise_sequences(item[1]))
    result = []
    for combo in itertools.product(*options):
        result.append(tuple(itertools.chain.from_iterable(combo)))
        if len(result) >= MAX_REALISATIONS:
            break
    return result


@functools.lru_cache(maxsize=4096)
def realisations(formula: str) -> T.Tuple[T.Tuple[Element, ...], ...]:
    sequences, _ = _parse(list(_tokens(formula)), 0, 0)
    return tuple(r for r in _realise_sequences(sequences) if r)


@functools.lru_cache(maxsize=4096)
def elements(formula: str) -> T.Tuple[Element, ...]:
    """All elements of the formula in written order (each once)."""
    return tuple(v for k, v in _tokens(formula) if k == 'ELEM')


# ---------------------------------------------------------------------------
# Query blocks
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Block:
    kind: str       # 'gram' | 'lex' | 'any'
    key: str        # normalised value
    display: str

    @property
    def param(self) -> str:
        """Value of the URL parameter that encodes this block."""
        if self.kind == 'any':
            return ANY
        if self.kind == 'lex':
            return LEX_PREFIX + self.display
        return self.display

    @functools.cached_property
    def _lex_re(self):
        parts = [re.escape(p) for p in self.key.split('*')]
        return re.compile('.*'.join(parts))

    def matches(self, element: Element) -> bool:
        if self.kind == 'any':
            return True
        for alt in element.alts:
            if alt.kind != self.kind:
                continue
            if self.kind == 'gram':
                mine, theirs = canonical_gram(self.key), canonical_gram(alt.key)
                if (theirs == mine or theirs.startswith(mine + '-')
                        or theirs.startswith(mine + '.')):
                    return True
            elif self._lex_re.fullmatch(alt.key):
                return True
        return False


class BlockError(ValueError):
    pass


def parse_block(param: str, known_gram: T.Container[str]) -> Block:
    """Decode one URL parameter value into a Block (raises BlockError)."""
    value = (param or '').strip()
    if value == ANY:
        return Block('any', ANY, 'любой элемент')
    if value.startswith(LEX_PREFIX):
        word = value[len(LEX_PREFIX):].strip()
        if not word or not re.fullmatch(r"[\wЁё*\-']+", word):
            raise BlockError(f'«{word or "пусто"}»: слово может содержать только буквы, '
                             f'дефис и * (любые символы).')
        return Block('lex', norm(word), word)
    if not value:
        raise BlockError('Пустой блок формулы.')
    key = norm(value)
    if key not in known_gram and canonical_gram(key) not in {canonical_gram(k) for k in known_gram}:
        raise BlockError(f'Блок «{value}» не встречается в формулах базы. '
                         f'Выберите блок из списка или добавьте его как слово.')
    return Block('gram', key, value)


def blocks_from_text(text: str, known_gram: T.Container[str]) -> T.Tuple[T.List[Block], T.List[str]]:
    """Turn a typed formula ("NP-Dat Cop хоть") into blocks: Cyrillic words become
    lexeme blocks, the rest must be known grammatical blocks. Brackets and
    separators are ignored. Returns (blocks, errors)."""
    blocks, errors = [], []
    for kind, element in _tokens(text):
        if kind != 'ELEM':
            continue
        alt = element.alts[0]
        param = LEX_PREFIX + alt.display if alt.kind == 'lex' else alt.display
        try:
            blocks.append(parse_block(param, known_gram))
        except BlockError as exc:
            errors.append(str(exc))
    return blocks, errors


def blocks_for_formula(formula: str) -> T.List[Block]:
    """Blocks that find this formula: its shortest variant (optional parts left
    out), each element by its first alternative. Used for "search like this"."""
    reals = realisations(formula)
    if not reals:
        return []
    shortest = min(reals, key=len)
    blocks = []
    for el in shortest:
        alt = el.alts[0]
        blocks.append(Block(alt.kind, alt.key, alt.display))
    return blocks


# ---------------------------------------------------------------------------
# Matching
# ---------------------------------------------------------------------------

def match(formula: str, blocks: T.Sequence[Block], mode: str = ORDER,
          whole: T.Optional[bool] = None) -> T.Optional[T.List[T.Tuple[int, int]]]:
    """Character spans of the matched elements, or None if no match.

    ``whole=True`` is accepted for backwards compatibility (= ``mode='whole'``).
    """
    if whole:
        mode = WHOLE
    n = len(blocks)
    if not n:
        return []
    for real in realisations(formula):
        if mode == WHOLE:
            if len(real) == n and all(b.matches(e) for b, e in zip(blocks, real)):
                return [(e.start, e.end) for e in real]
        elif mode == ADJACENT:
            for i in range(len(real) - n + 1):
                window = real[i:i + n]
                if all(b.matches(e) for b, e in zip(blocks, window)):
                    return [(e.start, e.end) for e in window]
        else:
            # in order, gaps allowed: greedy left-to-right subsequence match
            spans, j = [], 0
            for e in real:
                if blocks[j].matches(e):
                    spans.append((e.start, e.end))
                    j += 1
                    if j == n:
                        return spans
    return None


def highlight(formula: str, spans: T.Iterable[T.Tuple[int, int]]) -> Markup:
    spans = sorted(set(spans or []))
    out, pos = [], 0
    for start, end in spans:
        if start < pos:
            continue
        out.append(escape(formula[pos:start]))
        out.append(Markup('<mark>') + escape(formula[start:end]) + Markup('</mark>'))
        pos = end
    out.append(escape(formula[pos:]))
    return Markup('').join(out)


# ---------------------------------------------------------------------------
# Vocabulary (for the block picker)
# ---------------------------------------------------------------------------

def build_vocabulary(formulas: T.Iterable[str]) -> T.Dict[str, T.Any]:
    """Blocks and lexemes occurring in *formulas*.

    Returns ``{'groups': [{'category': 'NP', 'blocks': ['NP', 'NP-Dat', …]}, …],
    'gram_keys': set of normalised gram blocks (incl. bare categories),
    'lexemes': ['пруд', …]}``. Recomputed from the database on every request,
    so new blocks appear as soon as a construction using them is published.
    """
    gram_display: T.Dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    lex_display: T.Dict[str, collections.Counter] = collections.defaultdict(collections.Counter)

    for formula in formulas:
        for el in elements(formula or ''):
            for alt in el.alts:
                if alt.kind == 'gram':
                    gram_display[alt.key][alt.display] += 1
                    cat = alt.display.split('-', 1)[0]
                    gram_display[norm(cat)][cat] += 0   # bare category is always offered
                else:
                    lex_display[alt.key][alt.display.lower()] += 1

    def best(counter):
        return max(counter.items(), key=lambda kv: (kv[1], kv[0] != kv[0].lower()))[0]

    by_category: T.Dict[str, T.List[T.Tuple[str, int]]] = collections.defaultdict(list)
    for key, counter in gram_display.items():
        by_category[key.split('-', 1)[0]].append((best(counter), sum(counter.values())))

    groups = []
    for cat, items in by_category.items():
        total = sum(n for _, n in items)
        items.sort(key=lambda x: (norm(x[0]) != cat, norm(x[0])))
        groups.append({'category': items[0][0].split('-', 1)[0],
                       'blocks': [d for d, _ in items], 'total': total})
    groups.sort(key=lambda g: (-g['total'], g['category'].casefold()))

    return {
        'groups': [{'category': g['category'], 'blocks': g['blocks']} for g in groups],
        'gram_keys': set(gram_display),
        'lexemes': sorted((best(c) for c in lex_display.values()), key=norm),
    }
