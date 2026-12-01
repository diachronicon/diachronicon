/* Search page: formula block builder, dependent change selects,
   extra change conditions, clean GET URLs. Data comes from
   window.SEARCH_VOCAB (rendered by app/templates/search.html). */
(function () {
'use strict';

const VOCAB = window.SEARCH_VOCAB || {formula: {groups: [], lexemes: []}, change_types: {}};
const ANY = '*', LEX = '=';

function el(tag, attrs, ...children) {
    const node = document.createElement(tag);
    Object.entries(attrs || {}).forEach(([k, v]) => {
        if (k === 'class') node.className = v;
        else if (k === 'text') node.textContent = v;
        else if (k.startsWith('on')) node.addEventListener(k.slice(2), v);
        else node.setAttribute(k, v);
    });
    children.forEach(c => c && node.appendChild(typeof c === 'string' ? document.createTextNode(c) : c));
    return node;
}

// ── Formula builder ────────────────────────────────────────────────────────
// <div class="formula-builder" data-name="formula" data-mode-name="formula_mode"
//      data-blocks='["NP-Dat","=пруд","*"]' data-mode="order|adjacent|whole">
class FormulaBuilder {
    constructor(root) {
        this.root = root;
        this.name = root.dataset.name;
        this.blocks = JSON.parse(root.dataset.blocks || '[]');
        this.render(root.dataset.mode || 'order');
    }

    label(block) {
        if (block === ANY) return '… любой элемент';
        if (block.startsWith(LEX)) return '«' + block.slice(1) + '»';
        return block;
    }

    render(mode) {
        const r = this.root;
        r.innerHTML = '';
        this.chips = el('div', {class: 'fb-chips'});
        this.hidden = el('div', {class: 'd-none'});

        // grammatical blocks, grouped by category
        const select = el('select', {class: 'form-select form-select-sm fb-gram', 'aria-label': 'Грамматический блок'},
            el('option', {value: '', text: '+ грамматический блок…'}));
        VOCAB.formula.groups.forEach(g => {
            const og = el('optgroup', {label: g.category});
            g.blocks.forEach(b => og.appendChild(el('option', {value: b, text: b})));
            select.appendChild(og);
        });
        select.addEventListener('change', () => {
            if (select.value) this.add(select.value);
            select.value = '';
        });

        // lexeme block with suggestions
        const listId = 'lexemes-list';   // shared <datalist> rendered by the template
        this.lexInput = el('input', {type: 'text', class: 'form-control form-control-sm fb-lex',
            list: listId, placeholder: 'слово, напр. пруд или доход*', 'aria-label': 'Слово'});
        this.lexInput.addEventListener('keydown', e => {
            if (e.key === 'Enter' && this.lexInput.value.trim()) { e.preventDefault(); this.flush(); }
        });
        const addLex = el('button', {type: 'button', class: 'btn btn-sm btn-outline-primary text-nowrap',
            text: '+ слово', onclick: () => this.flush()});
        const addAny = el('button', {type: 'button', class: 'btn btn-sm btn-outline-secondary text-nowrap w-100',
            text: '+ любой элемент', onclick: () => this.add(ANY),
            title: 'ровно один элемент формулы любого вида'});

        const modeId = 'fb-mode-' + this.name.replace(/\W/g, '_');
        this.modeSelect = el('select', {class: 'form-select form-select-sm', id: modeId,
            name: r.dataset.modeName, 'aria-label': 'Как искать блоки'});
        (VOCAB.modes || []).forEach(([value, label]) =>
            this.modeSelect.appendChild(el('option', {value: value, text: label})));
        this.modeSelect.value = mode;

        r.append(
            this.chips, this.hidden,
            el('div', {class: 'row g-2 mt-1'},
                el('div', {class: 'col-md-4'}, select),
                el('div', {class: 'col-md-5'},
                    el('div', {class: 'input-group input-group-sm'}, this.lexInput, addLex)),
                el('div', {class: 'col-md-3'}, addAny)),
            el('div', {class: 'row g-2 mt-1 align-items-center'},
                el('div', {class: 'col-auto'}, el('label', {class: 'small text-muted', for: modeId,
                    text: 'Блоки идут:'})),
                el('div', {class: 'col-md-6'}, this.modeSelect)),
        );
        this.update();
    }

    add(block) { this.blocks.push(block); this.update(); }

    flush() {
        const word = this.lexInput.value.trim();
        if (word) { this.add(LEX + word.replace(/^=/, '')); this.lexInput.value = ''; }
    }

    move(i, delta) {
        const j = i + delta;
        if (j < 0 || j >= this.blocks.length) return;
        [this.blocks[i], this.blocks[j]] = [this.blocks[j], this.blocks[i]];
        this.update();
    }

    update() {
        this.chips.innerHTML = '';
        this.hidden.innerHTML = '';
        if (!this.blocks.length) {
            this.chips.appendChild(el('span', {class: 'text-muted small',
                text: 'Блоков пока нет: выберите грамматический блок или добавьте слово.'}));
        }
        this.blocks.forEach((b, i) => {
            const kind = b === ANY ? 'any' : (b.startsWith(LEX) ? 'lex' : 'gram');
            const chip = el('span', {class: 'fb-chip fb-' + kind},
                i > 0 ? el('button', {type: 'button', class: 'fb-move', title: 'сдвинуть влево',
                    'aria-label': 'сдвинуть влево', text: '‹', onclick: () => this.move(i, -1)}) : null,
                el('span', {class: 'fb-text', text: this.label(b)}),
                i < this.blocks.length - 1 ? el('button', {type: 'button', class: 'fb-move',
                    title: 'сдвинуть вправо', 'aria-label': 'сдвинуть вправо', text: '›',
                    onclick: () => this.move(i, 1)}) : null,
                el('button', {type: 'button', class: 'fb-remove', title: 'убрать',
                    'aria-label': 'убрать блок ' + this.label(b), text: '×',
                    onclick: () => { this.blocks.splice(i, 1); this.update(); }}));
            this.chips.appendChild(chip);
            this.hidden.appendChild(el('input', {type: 'hidden', name: this.name, value: b}));
        });
        if (this.blocks.length > 1) {
            this.chips.appendChild(el('button', {type: 'button', class: 'btn btn-link btn-sm p-0 ms-2',
                text: 'очистить', onclick: () => { this.blocks = []; this.update(); }}));
        }
    }
}

const builders = Array.from(document.querySelectorAll('.formula-builder')).map(r => new FormulaBuilder(r));

// ── Dependent selects: level → type → subtype ─────────────────────────────
function fillSelect(select, values, placeholder) {
    const current = select.dataset.value !== undefined ? select.dataset.value : select.value;
    delete select.dataset.value;
    select.innerHTML = '';
    select.appendChild(el('option', {value: '', text: placeholder}));
    const seen = new Set();
    values.forEach(v => { if (!seen.has(v)) { seen.add(v); select.appendChild(el('option', {value: v, text: v})); } });
    if (current && !seen.has(current)) select.appendChild(el('option', {value: current, text: current}));
    select.value = current || '';
}

function typesFor(level) {
    const levels = level ? [level] : Object.keys(VOCAB.change_types);
    return [].concat(...levels.map(l => Object.keys(VOCAB.change_types[l] || {}))).sort();
}

function subtypesFor(level, type) {
    const out = [];
    const levels = level ? [level] : Object.keys(VOCAB.change_types);
    levels.forEach(l => Object.entries(VOCAB.change_types[l] || {}).forEach(([t, subs]) => {
        if (!type || t.toLowerCase().trim() === type.toLowerCase().trim()) out.push(...subs);
    }));
    return out.sort();
}

document.querySelectorAll('.change-condition').forEach(panel => {
    const level = panel.querySelector('.cc-level');
    const type = panel.querySelector('.cc-type');
    const subtype = panel.querySelector('.cc-subtype');
    const refresh = () => {
        fillSelect(type, typesFor(level.value), 'любой тип');
        fillSelect(subtype, subtypesFor(level.value, type.value), 'любой подтип');
    };
    level.addEventListener('change', refresh);
    type.addEventListener('change', () => fillSelect(subtype, subtypesFor(level.value, type.value), 'любой подтип'));
    refresh();
});

// ── Extra change conditions ───────────────────────────────────────────────
const addCondition = document.getElementById('add-condition');
function updateAddButton() {
    if (!addCondition) return;
    addCondition.classList.toggle('d-none', !document.querySelector('.change-condition.d-none'));
}
if (addCondition) {
    addCondition.addEventListener('click', () => {
        const next = document.querySelector('.change-condition.d-none');
        if (next) next.classList.remove('d-none');
        updateAddButton();
    });
}
document.querySelectorAll('.remove-condition').forEach(btn => btn.addEventListener('click', () => {
    const panel = btn.closest('.change-condition');
    panel.querySelectorAll('input, select').forEach(i => {
        if (i.type === 'checkbox') i.checked = false; else i.value = '';
    });
    const b = builders.find(x => panel.contains(x.root));
    if (b) { b.blocks = []; b.modeSelect.value = 'order'; b.update(); }
    panel.classList.add('d-none');
    updateAddButton();
}));
updateAddButton();

// ── Submit: add a typed-but-not-added word, drop empty parameters ─────────
const form = document.getElementById('construction-search');
form.addEventListener('submit', () => {
    builders.forEach(b => {
        b.flush();
        // the default mode, or a mode without blocks, needs no URL parameter
        if (!b.blocks.length || b.modeSelect.value === 'order') b.modeSelect.disabled = true;
    });
    form.querySelectorAll('input, select').forEach(i => {
        if (!i.name) return;
        if ((i.type === 'checkbox' && !i.checked) || (i.type !== 'checkbox' && !i.value.trim())) {
            i.disabled = true;
        }
    });
    // re-enable after the browser has read the form (back button keeps a usable form)
    setTimeout(() => form.querySelectorAll('[disabled]').forEach(i => { i.disabled = false; }), 0);
});
})();
