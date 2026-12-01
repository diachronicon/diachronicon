"""Construction formula tokenisation → FormulaElement rows.

Shared by the xlsx importer (app/update_db/update.py) and the annotation
publisher. "(…)" marks optional elements; nested brackets increase depth.
"""
import typing as T

VARIANTS_SEPS: T.Tuple[str, ...] = ('/', '|')


class _EOF:
    pass


EOF = _EOF()


def _read_until(it: T.Iterator, stop: T.Callable) -> T.Tuple[str, T.Any]:
    buf: T.List[str] = []
    while True:
        nxt = next(it, EOF)
        if stop(nxt):
            return ''.join(buf), nxt
        buf.append(nxt)


def tokenize_formula(formula: str) -> T.List[T.Dict]:
    SPECIAL = {' ', '(', ')'}
    parts: T.List[T.Dict] = []
    cur_part: T.List[T.Dict] = parts
    queue: T.List[T.List] = [parts]
    it = iter(formula)
    symbol: T.Any = ''

    while True:
        symbol = next(it, EOF)
        if symbol is EOF:
            break
        if symbol not in SPECIAL:
            rest, special = _read_until(it, lambda s: s in SPECIAL or s is EOF)
            cur_part.append({'val': symbol + rest})
            symbol = special
            if symbol is EOF:
                break
        if symbol == '(':
            cur_part = []
            queue.append(cur_part)
        elif symbol == ')':
            if len(queue) == 1:      # unbalanced ")" — ignore it
                continue
            result = {'type': 'maybe_span', 'val': queue.pop()}
            cur_part = queue[-1]
            cur_part.append(result)

    # unbalanced "(" — close the open groups instead of dropping their tokens
    while len(queue) > 1:
        result = {'type': 'maybe_span', 'val': queue.pop()}
        queue[-1].append(result)

    return parts


def flatten_span(tokens: T.List[T.Dict], depth: int = 1) -> T.List[T.Dict]:
    flat: T.List[T.Dict] = []
    if not tokens:
        return flat
    if len(tokens) == 1 and tokens[0].get('type') != 'maybe_span':
        return [{'value': tokens[0]['val'], 'is_optional': True, 'depth': depth - 1}]
    for tok in tokens:
        if tok.get('type') == 'maybe_span':
            flat.extend(flatten_span(tok['val'], depth=depth + 1))
        else:
            flat.append({'value': tok['val'], 'depth': depth, 'is_optional': False})
    return flat


def parse_formula(formula: str) -> T.List[T.Dict]:
    elements: T.List[T.Dict] = []
    order = 0
    for tok in tokenize_formula(formula or ''):
        if tok.get('type') == 'maybe_span':
            span_els = flatten_span(tok['val'])
            for i, el in enumerate(span_els):
                el['order'] = order + i
            order += len(span_els)
            elements.extend(span_els)
        else:
            elements.append({'value': tok['val'], 'order': order})
            order += 1
    return elements


def brackets_balanced(formula: str) -> bool:
    depth = 0
    for ch in formula or '':
        if ch == '(':
            depth += 1
        elif ch == ')':
            depth -= 1
            if depth < 0:
                return False
    return depth == 0
