"""Controlled vocabulary for the annotation form.

CHANGE_TAXONOMY and SUBTYPE_DESCRIPTIONS are generated from the ``chinstr``
sheet of ``Diachronicon_очищенный_final.xlsx``. Casing follows the database
(lower-case first letter, e.g. "change in anchor"), so values chosen in the
form match the imported data in search.

The form offers these values but also accepts free text: the existing data has
variants outside this list (e.g. "loss of anchor component").
"""

LEVEL_LABELS = {
    'source': 'Источник (source)',
    'synt': 'Синтаксическое изменение (synt)',
    'sem': 'Семантическое изменение (sem)',
}
LEVELS = tuple(LEVEL_LABELS)

CHANGE_TAXONOMY = {'source': {'source': ['compositional source', 'idiomatic source']},
 'synt': {'change in anchor': ['deidiomatization',
                               'loss of a component',
                               'replacement of a component',
                               'adding a component',
                               'standardization'],
          'change in inner syntax': ['adding a new dependent',
                                     'change in government: clause',
                                     'change in government: new case',
                                     'change in government: new clause',
                                     'change in government: new part of speech',
                                     'change in government: new preposition',
                                     'change in government: new verb form',
                                     'loss of component'],
          'change in outer syntax': ['change in polarity',
                                     'new syntactic role: adjunct of AdjP',
                                     'new syntactic role: adjunct of NP',
                                     'new syntactic role: adjunct of PredP',
                                     'new syntactic role: adjunct of VP',
                                     'new syntactic role: predicate']},
 'sem': {'new idiomatic use': ['metaphor',
                               'metonymy',
                               'widening',
                               'narrowing',
                               'rebranding'],
         'change in semantic compatibility': ['extension: new type of NP dependent',
                                              'extension: new type of N head',
                                              'extension: new type of V head',
                                              'extension: loss of scalarity',
                                              'compatibility constraint',
                                              'loss of compatibility constraint'],
         'change in pragmatics': ['pragmaticalization of a routine',
                                  'depragmaticalization of a routine',
                                  'new illocutive goal']}}

SUBTYPE_DESCRIPTIONS = {'deidiomatization': 'Якорь конструкции, который являлся идиомой, перестает быть неизменяемым',
 'loss of a component': 'Из конструкции пропадает какой-то элемент',
 'replacement of a component': 'Один компонент якоря меняется на другой',
 'adding a component': 'В констукции появляется новый компонент',
 'standardization': 'Более сильная идиоматизация: укоренение одного варианта выражения.',
 'adding a new dependent': 'У конструкции появляется новая валентность',
 'change in government: clause': 'Уже существующая в конструкции валентность получает возможность '
                                 'заполняться клаузой',
 'change in government: new case': 'Существительное, которым управляет конструкция, начинает '
                                   'употребляться в новом падеже',
 'change in government: new clause': 'Конструкция, которая до этого уже могла управлять каким-то '
                                     'типом клауз, получает возможность управлять клаузами нового '
                                     'типа',
 'change in government: new part of speech': 'Конструкция получает возможность употребляться с '
                                             'другими частями речи.',
 'change in government: new preposition': 'Меняется предлог, группой которого управляет якорь '
                                          'конструкции',
 'change in government: new verb form': 'Меняются какие-либо грамматические категории глагола, '
                                        'который может заполнять валентност конструкции (вид, '
                                        'время, лицо...)',
 'loss of component': 'Исчезновение позиции изменяемого зависимого.',
 'change in polarity': 'Конструкция приобретает или теряет отрицательную или положительную '
                       'поляризованность',
 'new syntactic role: adjunct of AdjP': 'Конструкция приобретает возможность быть адъюнктом группы '
                                        'прилагательного',
 'new syntactic role: adjunct of NP': 'Конструкция приобретает возможность быть адъюнктом именной '
                                      'группы',
 'new syntactic role: adjunct of PredP': 'Конструкция приобретает возможность быть адъюнктом '
                                         'неглагольного предиката',
 'new syntactic role: adjunct of VP': 'Конструкция приобретает возможность быть адъюнктом '
                                      'глагольной группы',
 'new syntactic role: predicate': 'Конструкция приобретает возможность быть предикатом',
 'metaphor': 'Семантический переход, основанный на сходстве',
 'metonymy': 'Семантический переход, основанный на смежности',
 'widening': 'Расширение значения.',
 'narrowing': 'Значение, состоявшее из нескольких компонентов, теряет один из них.',
 'rebranding': 'Переход, не являющийся ни метафорой, ни метонимией, представляющий собой '
               'становление одного из компонентов или коннотаций значения оригинального слова '
               'ассерцией производного; может влечь за собой изменение синтаксиса.',
 'extension: new type of NP dependent': 'Расширение множества имён-зависимых, с которыми может '
                                        'сочетаться выражение.',
 'extension: new type of N head': 'Расширение множества имён-вершин, с которыми может сочетаться '
                                  'выражение.',
 'extension: new type of V head': 'Расширение множества глаголов-вершин, с которыми может '
                                  'сочетаться выражение.',
 'extension: loss of scalarity': 'Конструкция, которая раньше оценивала альтернативу, названную '
                                 'входящей в неё группой, как находящуюся высоко или низко на '
                                 'шкале, теперь получает возможность не иметь это свойство',
 'compatibility constraint': 'У изменяемой части выражения имеются ограничения.',
 'loss of compatibility constraint': 'У изменяемой части выражения теряются ограничения.',
 'pragmaticalization of a routine': 'Конструкция становится дискурсивной формулой.',
 'depragmaticalization of a routine': 'Конструкция отходит от своей функции дискурсивной формулы и '
                                      'начинает употребляться в нарративе.',
 'new illocutive goal': 'Иллокутивная функция конструкции меняется, говорящий рассчитывает на '
                        'другую интерпретацию своей коммуникативной цели.',
 'compositional source': 'Первое вхождение в композициональном значении',
 'idiomatic source': 'Первое вхождение в некомпозициональном значении'}

# Kept for the (disabled) LLM prompt in llm.py
SYNT_FUNCTION_OF_ANCHOR_VALUES = [
    'Argument',
    'Coordinator',
    'Discourse Particle',
    'Government',
    'Matrix Predicate',
    'Modifier',
    'Nominal Quantifier',
    'Object',
    'Parenthetical',
    'Praedicative Expression',
    'Subject',
    'Subordinator',
    'Verb Predicate',
    'Word-Formation',
]

ALL_TYPES_OF_CHANGE = [
    t for level_types in CHANGE_TAXONOMY.values() for t in level_types
]

ALL_SUBTYPES_OF_CHANGE = [
    s
    for level_types in CHANGE_TAXONOMY.values()
    for subtypes in level_types.values()
    for s in subtypes
]

# Backwards-compatible alias (plain dicts are already JSON-safe)
CHANGE_TAXONOMY_JSON_SAFE = CHANGE_TAXONOMY
