import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const frontendDir = path.resolve(__dirname, '..');
const appJsSource = fs.readFileSync(path.join(frontendDir, 'static', 'app.js'), 'utf8');
const indexTemplate = fs.readFileSync(path.join(frontendDir, 'templates', 'index.html'), 'utf8');
const partialsTemplate = fs.readFileSync(path.join(frontendDir, 'templates', 'partials.html'), 'utf8');

function escapeHTML(str) {
  return String(str ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

// Parse every {{define "name"}}...{{end}} block from frontend/templates/partials.html
// respecting nested {{if}}/{{range}} ... {{end}} blocks so tests render real templates.
function parseTemplateBlocks(src) {
  const blocks = new Map();
  const tagRe = /\{\{-?\s*(define\s+"([^"]+)"|if\b|range\b|with\b|end\b)/g;
  let m;
  while ((m = tagRe.exec(src)) !== null) {
    if (!m[2]) continue;
    const name = m[2];
    const bodyStart = src.indexOf('}}', m.index) + 2;
    let depth = 1;
    tagRe.lastIndex = bodyStart;
    let endIdx = -1;
    let inner;
    while ((inner = tagRe.exec(src)) !== null) {
      const kw = inner[1].split(/\s+/)[0];
      if (kw === 'if' || kw === 'range' || kw === 'with' || kw === 'define') depth++;
      else if (kw === 'end') {
        depth--;
        if (depth === 0) {
          endIdx = inner.index;
          break;
        }
      }
    }
    if (endIdx === -1) throw new Error(`template ${name} missing end`);
    blocks.set(name, src.slice(bodyStart, endIdx));
  }
  return blocks;
}

const templateBlocks = parseTemplateBlocks(partialsTemplate);

function resolvePath(expr, cur, root) {
  const trimmed = expr.trim();
  if (trimmed === '.') return cur;
  if (trimmed === '$') return root;
  if ((trimmed.startsWith('"') && trimmed.endsWith('"')) || (trimmed.startsWith("'") && trimmed.endsWith("'"))) {
    return trimmed.slice(1, -1);
  }
  if (/^-?\d+$/.test(trimmed)) return Number(trimmed);
  let base = cur;
  let pathStr = trimmed;
  if (pathStr.startsWith('$.')) {
    base = root;
    pathStr = pathStr.slice(2);
  } else if (pathStr.startsWith('.')) {
    pathStr = pathStr.slice(1);
  } else {
    return undefined;
  }
  let val = base;
  for (const part of pathStr.split('.')) {
    if (val == null) return undefined;
    val = val[part];
  }
  return val;
}

function evalGoExpr(expr, cur, root) {
  const s = expr.trim();
  if (s.startsWith('not ')) return !evalGoExpr(s.slice(4), cur, root);
  if (s.startsWith('len ')) {
    const v = evalGoExpr(s.slice(4), cur, root);
    return Array.isArray(v) || typeof v === 'string' ? v.length : 0;
  }
  const callArgs = (rest) => {
    const args = [];
    let i = 0;
    while (i < rest.length) {
      while (i < rest.length && /\s/.test(rest[i])) i++;
      if (i >= rest.length) break;
      if (rest[i] === '(') {
        let d = 1, j = i + 1;
        while (j < rest.length && d > 0) {
          if (rest[j] === '(') d++;
          else if (rest[j] === ')') d--;
          j++;
        }
        args.push(evalGoExpr(rest.slice(i + 1, j - 1), cur, root));
        i = j;
      } else if (rest[i] === '"') {
        let j = i + 1;
        while (j < rest.length && rest[j] !== '"') j++;
        args.push(rest.slice(i + 1, j));
        i = j + 1;
      } else {
        let j = i;
        while (j < rest.length && !/\s/.test(rest[j])) j++;
        args.push(resolvePath(rest.slice(i, j), cur, root));
        i = j;
      }
    }
    return args;
  };
  if (s.startsWith('eq ')) {
    const [a, b] = callArgs(s.slice(3));
    return a === b;
  }
  if (s.startsWith('gt ')) {
    const [a, b] = callArgs(s.slice(3));
    return Number(a) > Number(b);
  }
  if (s.startsWith('join ')) {
    const [arr, sep] = callArgs(s.slice(5));
    return Array.isArray(arr) ? arr.join(sep ?? '') : '';
  }
  if (s.startsWith('formatInterval ')) {
    const [sec] = callArgs(s.slice(15));
    const n = Number(sec) || 0;
    if (n <= 0) return 'Manual';
    return n % 60 === 0 ? `Every ${n / 60}m` : `Every ${n}s`;
  }
  if (s.startsWith('formatTime ')) return '';
  if (s.endsWith('.IsZero')) return !resolvePath(s.slice(0, -7), cur, root);
  return resolvePath(s, cur, root);
}

function renderGoTemplate(tpl, cur, root = cur) {
  let out = '';
  let i = 0;
  const findMatchingBranch = (start) => {
    let depth = 1;
    let elsePos = -1;
    let pos = start;
    while (pos < tpl.length) {
      const open = tpl.indexOf('{{', pos);
      if (open === -1) break;
      const close = tpl.indexOf('}}', open + 2);
      if (close === -1) break;
      const tag = tpl.slice(open + 2, close).replace(/^-|-$/g, '').trim();
      if (/^(if|range|with)\b/.test(tag)) depth++;
      else if (tag === 'else' && depth === 1) elsePos = open;
      else if (tag === 'end') {
        depth--;
        if (depth === 0) return { elsePos, endPos: open, afterEnd: close + 2 };
      }
      pos = close + 2;
    }
    throw new Error('unterminated template block');
  };

  while (i < tpl.length) {
    const open = tpl.indexOf('{{', i);
    if (open === -1) {
      out += tpl.slice(i);
      break;
    }
    out += tpl.slice(i, open);
    const close = tpl.indexOf('}}', open + 2);
    if (close === -1) break;
    const tag = tpl.slice(open + 2, close).replace(/^-|-$/g, '').trim();
    if (tag.startsWith('if ')) {
      const { elsePos, endPos, afterEnd } = findMatchingBranch(close + 2);
      const cond = Boolean(evalGoExpr(tag.slice(3), cur, root));
      if (elsePos !== -1) {
        const elseClose = tpl.indexOf('}}', elsePos + 2) + 2;
        const branch = cond ? tpl.slice(close + 2, elsePos) : tpl.slice(elseClose, endPos);
        out += renderGoTemplate(branch, cur, root);
      } else if (cond) {
        out += renderGoTemplate(tpl.slice(close + 2, endPos), cur, root);
      }
      i = afterEnd;
    } else if (tag.startsWith('range ')) {
      const { endPos, afterEnd } = findMatchingBranch(close + 2);
      const list = evalGoExpr(tag.slice(6), cur, root) || [];
      const body = tpl.slice(close + 2, endPos);
      for (const item of list) {
        out += renderGoTemplate(body, item, root);
      }
      i = afterEnd;
    } else if (tag.startsWith('template ')) {
      const tm = /^template\s+"([^"]+)"\s*(.*)$/.exec(tag);
      const subData = tm[2] ? evalGoExpr(tm[2], cur, root) : cur;
      out += renderPartial(tm[1], subData);
      i = close + 2;
    } else {
      const val = evalGoExpr(tag, cur, root);
      out += escapeHTML(val ?? '');
      i = close + 2;
    }
  }
  return out;
}

function renderPartial(name, data = {}) {
  const tpl = templateBlocks.get(name);
  if (tpl === undefined) throw new Error(`template ${name} not found`);
  return renderGoTemplate(tpl, data, data);
}

const renderedIndexHTML = indexTemplate.replace(
  '{{template "inspector_empty" .}}',
  renderPartial('inspector_empty'),
);

// --- Lightweight, realistic DOM & browser environment for node:test ---

const VOID_TAGS = new Set([
  'area', 'base', 'br', 'col', 'embed', 'hr', 'img', 'input', 'link',
  'meta', 'param', 'source', 'track', 'wbr', 'path', 'circle', 'rect',
]);

function decodeEntities(str) {
  return str
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&amp;/g, '&');
}

function camelToKebab(s) {
  return s.replace(/[A-Z]/g, (ch) => `-${ch.toLowerCase()}`);
}

function cssEscape(value) {
  return String(value).replace(/([^\w-])/g, '\\$1');
}

function unescapeCss(value) {
  return String(value).replace(/\\(.)/g, '$1');
}

class DOMEvent {
  constructor(type, init = {}) {
    this.type = type;
    this.bubbles = Boolean(init.bubbles);
    this.cancelable = Boolean(init.cancelable);
    this.defaultPrevented = false;
    this.target = null;
    this.currentTarget = null;
    this.key = init.key ?? '';
    this.shiftKey = Boolean(init.shiftKey);
    this._stopped = false;
  }

  preventDefault() {
    if (this.cancelable) this.defaultPrevented = true;
  }

  stopPropagation() {
    this._stopped = true;
  }
}

class DOMCustomEvent extends DOMEvent {
  constructor(type, init = {}) {
    super(type, init);
    this.detail = init.detail ?? null;
  }
}

class TextNode {
  constructor(text, ownerDocument) {
    this.nodeType = 3;
    this._data = String(text);
    this.parentNode = null;
    this.ownerDocument = ownerDocument;
  }

  get textContent() {
    return this._data;
  }

  set textContent(v) {
    this._data = String(v ?? '');
  }
}

class ClassList {
  constructor(el) {
    this._el = el;
  }

  _list() {
    const raw = this._el.getAttribute('class') || '';
    return raw.trim() ? raw.trim().split(/\s+/) : [];
  }

  _save(list) {
    if (list.length) this._el.setAttribute('class', list.join(' '));
    else this._el.removeAttribute('class');
  }

  contains(cls) {
    return this._list().includes(cls);
  }

  add(...classes) {
    const list = this._list();
    for (const c of classes) {
      if (c && !list.includes(c)) list.push(c);
    }
    this._save(list);
  }

  remove(...classes) {
    const set = new Set(classes);
    this._save(this._list().filter((c) => !set.has(c)));
  }

  toggle(cls, force) {
    const has = this.contains(cls);
    const shouldHave = force === undefined ? !has : Boolean(force);
    if (shouldHave && !has) this.add(cls);
    else if (!shouldHave && has) this.remove(cls);
    return shouldHave;
  }
}

function parseSimpleSelector(part) {
  const tokens = { tag: null, id: null, classes: [], attrs: [] };
  let i = 0;
  while (i < part.length) {
    const ch = part[i];
    if (ch === '#') {
      const m = part.slice(i + 1).match(/^[^\s.#\[]+/);
      if (!m) break;
      tokens.id = unescapeCss(m[0]);
      i += 1 + m[0].length;
    } else if (ch === '.') {
      const m = part.slice(i + 1).match(/^[^\s.#\[]+/);
      if (!m) break;
      tokens.classes.push(unescapeCss(m[0]));
      i += 1 + m[0].length;
    } else if (ch === '[') {
      const end = part.indexOf(']', i + 1);
      if (end === -1) break;
      const body = part.slice(i + 1, end).trim();
      const eq = body.indexOf('=');
      if (eq === -1) {
        tokens.attrs.push({ name: body, value: null });
      } else {
        const name = body.slice(0, eq).trim();
        let val = body.slice(eq + 1).trim();
        if ((val.startsWith('"') && val.endsWith('"')) || (val.startsWith("'") && val.endsWith("'"))) {
          val = val.slice(1, -1);
        }
        tokens.attrs.push({ name, value: unescapeCss(val) });
      }
      i = end + 1;
    } else {
      const m = part.slice(i).match(/^[^\s.#\[]+/);
      if (!m) break;
      tokens.tag = m[0].toUpperCase();
      i += m[0].length;
    }
  }
  return tokens;
}

function matchesSimple(el, part) {
  if (!el || el.nodeType !== 1) return false;
  const t = parseSimpleSelector(part);
  if (t.tag && t.tag !== '*' && el.tagName !== t.tag) return false;
  if (t.id && el.id !== t.id) return false;
  for (const cls of t.classes) {
    if (!el.classList.contains(cls)) return false;
  }
  for (const attr of t.attrs) {
    if (!el.hasAttribute(attr.name)) return false;
    if (attr.value !== null && el.getAttribute(attr.name) !== attr.value) return false;
  }
  return true;
}

function matchesSelector(el, selector) {
  for (const group of selector.split(',')) {
    const chain = group.trim().split(/\s+/).filter(Boolean);
    if (!chain.length) continue;
    if (!matchesSimple(el, chain[chain.length - 1])) continue;
    let cur = el.parentNode;
    let idx = chain.length - 2;
    while (idx >= 0 && cur) {
      if (cur.nodeType === 1 && matchesSimple(cur, chain[idx])) idx--;
      cur = cur.parentNode;
    }
    if (idx < 0) return true;
  }
  return false;
}

function parseHTMLFragment(html, ownerDocument) {
  const root = new DOMElement('#fragment', ownerDocument);
  const stack = [root];
  const tokenRe = /<!--[\s\S]*?-->|<\/([a-zA-Z][\w-]*)\s*>|<([a-zA-Z][\w-]*)([^>]*?)(\/?)>|([^<]+)/g;
  let match;
  while ((match = tokenRe.exec(html)) !== null) {
    const [, closeTag, openTag, attrStr, selfClose, text] = match;
    if (match[0].startsWith('<!--')) continue;
    const parent = stack[stack.length - 1];
    if (text !== undefined) {
      parent.appendChild(new TextNode(decodeEntities(text), ownerDocument));
      continue;
    }
    if (closeTag) {
      const upper = closeTag.toUpperCase();
      for (let k = stack.length - 1; k >= 1; k--) {
        if (stack[k].tagName === upper) {
          stack.length = k;
          break;
        }
      }
      continue;
    }
    if (openTag) {
      const el = new DOMElement(openTag, ownerDocument);
      const attrRe = /([^\s=/>]+)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'=<>`]+)))?/g;
      let am;
      while ((am = attrRe.exec(attrStr || '')) !== null) {
        const [, rawName, dq, sq, uq] = am;
        const val = dq ?? sq ?? uq ?? '';
        el.setAttribute(rawName, decodeEntities(val));
      }
      parent.appendChild(el);
      if (!selfClose && !VOID_TAGS.has(openTag.toLowerCase())) {
        stack.push(el);
      }
    }
  }
  return root.childNodes.slice();
}

class DOMElement {
  constructor(tagName, ownerDocument) {
    this.nodeType = 1;
    this.tagName = tagName.toUpperCase();
    this.ownerDocument = ownerDocument;
    this.parentNode = null;
    this.childNodes = [];
    this._attrs = new Map();
    this._listeners = new Map();
    this._value = undefined;
    this._open = false;
    this.style = {};
    this.scrollTop = 0;
    this.scrollHeight = 40;
    this.classList = new ClassList(this);
    this.dataset = new Proxy({}, {
      get: (_, prop) => {
        if (typeof prop !== 'string') return undefined;
        return this.getAttribute(`data-${camelToKebab(prop)}`) ?? undefined;
      },
      set: (_, prop, value) => {
        this.setAttribute(`data-${camelToKebab(String(prop))}`, String(value));
        return true;
      },
    });
  }

  get children() {
    return this.childNodes.filter((n) => n.nodeType === 1);
  }

  get id() {
    return this.getAttribute('id') || '';
  }

  set id(v) {
    this.setAttribute('id', v);
  }

  get className() {
    return this.getAttribute('class') || '';
  }

  set className(v) {
    this.setAttribute('class', v);
  }

  get type() {
    return this.getAttribute('type') || '';
  }

  set type(v) {
    this.setAttribute('type', v);
  }

  get name() {
    return this.getAttribute('name') || '';
  }

  set name(v) {
    this.setAttribute('name', v);
  }

  get title() {
    return this.getAttribute('title') || '';
  }

  set title(v) {
    this.setAttribute('title', v);
  }

  get placeholder() {
    return this.getAttribute('placeholder') || '';
  }

  set placeholder(v) {
    this.setAttribute('placeholder', v);
  }

  get open() {
    return this._open;
  }

  set open(v) {
    const next = Boolean(v);
    const changed = this._open !== next;
    this._open = next;
    if (next) this._attrs.set('open', '');
    else this._attrs.delete('open');
    if (changed && this.tagName === 'DETAILS') {
      this.dispatchEvent(new DOMEvent('toggle', { bubbles: false }));
    }
  }

  get value() {
    if (this._value !== undefined) return this._value;
    if (this.tagName === 'SELECT') {
      const opts = this.querySelectorAll('option');
      const selected = opts.find((o) => o.hasAttribute('selected')) || opts[0];
      return selected ? selected.value : '';
    }
    if (this.tagName === 'TEXTAREA') return this.textContent;
    if (this.tagName === 'OPTION') {
      return this.hasAttribute('value') ? this.getAttribute('value') : this.textContent;
    }
    return this.getAttribute('value') || '';
  }

  set value(v) {
    this._value = String(v ?? '');
  }

  getAttribute(name) {
    const key = name.toLowerCase();
    return this._attrs.has(key) ? this._attrs.get(key) : null;
  }

  setAttribute(name, value) {
    const key = name.toLowerCase();
    this._attrs.set(key, String(value));
    if (key === 'open') this._open = true;
  }

  removeAttribute(name) {
    const key = name.toLowerCase();
    this._attrs.delete(key);
    if (key === 'open') this._open = false;
  }

  hasAttribute(name) {
    return this._attrs.has(name.toLowerCase());
  }

  appendChild(node) {
    if (node.parentNode) node.parentNode.removeChild(node);
    node.parentNode = this;
    this.childNodes.push(node);
    return node;
  }

  removeChild(node) {
    const idx = this.childNodes.indexOf(node);
    if (idx !== -1) {
      this.childNodes.splice(idx, 1);
      node.parentNode = null;
    }
    return node;
  }

  replaceChild(newNode, oldNode) {
    const idx = this.childNodes.indexOf(oldNode);
    if (idx === -1) return oldNode;
    if (newNode.parentNode) newNode.parentNode.removeChild(newNode);
    oldNode.parentNode = null;
    newNode.parentNode = this;
    this.childNodes[idx] = newNode;
    return oldNode;
  }

  contains(target) {
    let cur = target;
    while (cur) {
      if (cur === this) return true;
      cur = cur.parentNode;
    }
    return false;
  }

  get textContent() {
    return this.childNodes.map((n) => n.textContent).join('');
  }

  set textContent(v) {
    for (const c of this.childNodes) c.parentNode = null;
    this.childNodes = [];
    const str = String(v ?? '');
    if (str) this.appendChild(new TextNode(str, this.ownerDocument));
  }

  get innerHTML() {
    return this.childNodes.map((n) => {
      if (n.nodeType === 3) return n.textContent;
      return n.outerHTML;
    }).join('');
  }

  set innerHTML(html) {
    for (const c of this.childNodes) c.parentNode = null;
    this.childNodes = [];
    if (!html) return;
    for (const node of parseHTMLFragment(String(html), this.ownerDocument)) {
      this.appendChild(node);
    }
    if (this.tagName === 'SELECT') this._value = undefined;
  }

  get outerHTML() {
    const tag = this.tagName.toLowerCase();
    let attrs = '';
    for (const [k, v] of this._attrs.entries()) {
      attrs += ` ${k}="${v.replace(/"/g, '&quot;')}"`;
    }
    if (VOID_TAGS.has(tag)) return `<${tag}${attrs}>`;
    return `<${tag}${attrs}>${this.innerHTML}</${tag}>`;
  }

  set outerHTML(html) {
    if (!this.parentNode) return;
    const parent = this.parentNode;
    const idx = parent.childNodes.indexOf(this);
    if (idx === -1) return;
    const nodes = parseHTMLFragment(String(html), this.ownerDocument);
    this.parentNode = null;
    for (const n of nodes) n.parentNode = parent;
    parent.childNodes.splice(idx, 1, ...nodes);
  }

  matches(selector) {
    return matchesSelector(this, selector);
  }

  closest(selector) {
    let cur = this;
    while (cur && cur.nodeType === 1) {
      if (matchesSelector(cur, selector)) return cur;
      cur = cur.parentNode;
    }
    return null;
  }

  querySelectorAll(selector) {
    const out = [];
    const walk = (node) => {
      for (const child of node.childNodes) {
        if (child.nodeType !== 1) continue;
        if (matchesSelector(child, selector)) out.push(child);
        walk(child);
      }
    };
    walk(this);
    return out;
  }

  querySelector(selector) {
    return this.querySelectorAll(selector)[0] || null;
  }

  addEventListener(type, listener) {
    if (!this._listeners.has(type)) this._listeners.set(type, []);
    this._listeners.get(type).push(listener);
  }

  removeEventListener(type, listener) {
    const list = this._listeners.get(type);
    if (!list) return;
    const idx = list.indexOf(listener);
    if (idx !== -1) list.splice(idx, 1);
  }

  dispatchEvent(event) {
    event.target = this;
    let cur = this;
    while (cur) {
      event.currentTarget = cur;
      const list = cur._listeners && cur._listeners.get(event.type);
      if (list) {
        for (const fn of list.slice()) {
          fn.call(cur, event);
        }
      }
      if (!event.bubbles || event._stopped) break;
      cur = cur.parentNode || (cur === this.ownerDocument.body ? this.ownerDocument : null);
    }
    return !event.defaultPrevented;
  }

  click() {
    this.dispatchEvent(new DOMEvent('click', { bubbles: true, cancelable: true }));
  }

  focus() {
    this.ownerDocument.activeElement = this;
  }

  showModal() {
    this._open = true;
    this._attrs.set('open', '');
  }

  close() {
    this._open = false;
    this._attrs.delete('open');
  }

  reset() {
    for (const el of this.querySelectorAll('input, textarea, select')) {
      el._value = undefined;
    }
  }

  requestSubmit() {
    this.dispatchEvent(new DOMEvent('submit', { bubbles: true, cancelable: true }));
  }
}

class DOMDocument {
  constructor(html) {
    this.nodeType = 9;
    this._listeners = new Map();
    this.activeElement = null;
    const bodyMatch = html.match(/<body[^>]*>([\s\S]*?)<\/body>/i);
    this.body = new DOMElement('body', this);
    this.body.innerHTML = bodyMatch ? bodyMatch[1] : html;
  }

  createElement(tag) {
    return new DOMElement(tag, this);
  }

  getElementById(id) {
    return this.body.querySelector(`#${cssEscape(id)}`);
  }

  querySelector(sel) {
    return this.body.querySelector(sel);
  }

  querySelectorAll(sel) {
    return this.body.querySelectorAll(sel);
  }

  addEventListener(type, listener) {
    if (!this._listeners.has(type)) this._listeners.set(type, []);
    this._listeners.get(type).push(listener);
  }

  dispatchEvent(event) {
    event.target = event.target || this;
    event.currentTarget = this;
    const list = this._listeners.get(event.type) || [];
    for (const fn of list.slice()) fn.call(this, event);
    return !event.defaultPrevented;
  }
}

class DOMFormData {
  constructor(form) {
    this._entries = [];
    for (const el of form.querySelectorAll('input, textarea, select')) {
      if (!el.name) continue;
      this._entries.push([el.name, el.value]);
    }
  }

  entries() {
    return this._entries[Symbol.iterator]();
  }
}

// --- Test Harness & SSE Stream Controller ---

function createSSEStream(signal) {
  const encoder = new TextEncoder();
  const queue = [];
  const waiters = [];
  let closed = false;
  let streamError = null;

  const abortErr = () => {
    const err = new Error('The operation was aborted');
    err.name = 'AbortError';
    return err;
  };

  if (signal) {
    signal.addEventListener('abort', () => {
      streamError = abortErr();
      closed = true;
      while (waiters.length) waiters.shift().reject(streamError);
    });
  }

  const reader = {
    read() {
      if (streamError) return Promise.reject(streamError);
      if (queue.length) return Promise.resolve({ done: false, value: queue.shift() });
      if (closed) return Promise.resolve({ done: true, value: undefined });
      return new Promise((resolve, reject) => waiters.push({ resolve, reject }));
    },
  };

  return {
    body: { getReader: () => reader },
    pushText(str) {
      this.pushBytes(encoder.encode(str));
    },
    pushBytes(bytes) {
      if (closed) return;
      const chunk = bytes instanceof Uint8Array ? bytes : Uint8Array.from(bytes);
      if (waiters.length) waiters.shift().resolve({ done: false, value: chunk });
      else queue.push(chunk);
    },
    close() {
      closed = true;
      while (waiters.length) waiters.shift().resolve({ done: true, value: undefined });
    },
    fail(err) {
      streamError = err;
      closed = true;
      while (waiters.length) waiters.shift().reject(err);
    },
  };
}

function makeJSONResponse(data, status = 200) {
  return {
    ok: status >= 200 && status < 300,
    status,
    json: async () => data,
    text: async () => JSON.stringify(data),
  };
}

function makeTextResponse(text, status = 200) {
  return {
    ok: status >= 200 && status < 300,
    status,
    text: async () => text,
    json: async () => JSON.parse(text),
  };
}

async function flush(rounds = 3) {
  for (let i = 0; i < rounds; i++) {
    await new Promise((resolve) => setImmediate(resolve));
  }
}

function escapeAttr(str) {
  return String(str)
    .replace(/&/g, '&amp;')
    .replace(/"/g, '&quot;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

function createAppEnv({ fetchImpl, confirmImpl, promptImpl, initialAuthToken } = {}) {
  const document = new DOMDocument(renderedIndexHTML);
  const storageMap = new Map();
  if (initialAuthToken) storageMap.set('anyagent.authToken', initialAuthToken);
  const localStorage = {
    getItem: (k) => (storageMap.has(k) ? storageMap.get(k) : null),
    setItem: (k, v) => storageMap.set(k, String(v)),
    removeItem: (k) => storageMap.delete(k),
    clear: () => storageMap.clear(),
  };
  const fetchCalls = [];
  const htmxCalls = { ajax: [], trigger: [], process: [] };

  const fetchMock = async (url, opts = {}) => {
    fetchCalls.push({ url, opts });
    if (fetchImpl) return fetchImpl(url, opts);
    if (url.endsWith('/messages')) {
      return makeJSONResponse({ createdAt: new Date().toISOString(), running: false, messages: [] });
    }
    return makeJSONResponse({});
  };

  // Minimal htmx shim: records calls and wires hx-post buttons inside processed fragments.
  const htmx = {
    ajax(method, url, opts) {
      const headers = {};
      document.body.dispatchEvent(new DOMCustomEvent('htmx:configRequest', {
        bubbles: true,
        detail: { headers, path: url, verb: method },
      }));
      htmxCalls.ajax.push({ method, url, opts, headers });
      if (method === 'POST' && opts && opts.values) {
        headers['Content-Type'] = 'application/x-www-form-urlencoded';
        return Promise.resolve(fetchMock(url, {
          method,
          headers,
          body: new URLSearchParams(opts.values),
        })).then(async (resp) => {
          const text = resp ? await resp.text() : '';
          const target = typeof opts.target === 'string' ? document.querySelector(opts.target) : opts.target;
          if (!resp || !resp.ok) {
            document.body.dispatchEvent(new DOMCustomEvent('htmx:responseError', {
              bubbles: true,
              detail: { elt: opts.source || null, target, xhr: { status: resp ? resp.status : 0, responseText: text } },
            }));
            return;
          }
          if (target) {
            if (opts.swap === 'outerHTML') target.outerHTML = text;
            else target.innerHTML = text;
          }
          document.body.dispatchEvent(new DOMCustomEvent('htmx:afterSwap', {
            bubbles: true,
            detail: { elt: opts.source || null, target },
          }));
        });
      }
    },
    trigger(target, eventName, detail) {
      htmxCalls.trigger.push({ target, eventName, detail });
    },
    process(root) {
      htmxCalls.process.push(root);
      for (const btn of root.querySelectorAll('[hx-post]')) {
        if (btn._hxBound) continue;
        btn._hxBound = true;
        btn.addEventListener('click', async () => {
          const url = btn.getAttribute('hx-post');
          const vals = JSON.parse(btn.getAttribute('hx-vals') || '{}');
          const headers = { 'Content-Type': 'application/x-www-form-urlencoded' };
          document.body.dispatchEvent(new DOMCustomEvent('htmx:configRequest', {
            bubbles: true,
            detail: { headers, path: url, verb: 'POST' },
          }));
          const resp = await fetchMock(url, {
            method: 'POST',
            headers,
            body: new URLSearchParams(vals),
          });
          if (resp && resp.ok && btn.getAttribute('hx-swap') === 'outerHTML') {
            const targetSel = btn.getAttribute('hx-target') || '';
            const target = targetSel.startsWith('closest ')
              ? btn.closest(targetSel.slice(8))
              : document.querySelector(targetSel);
            if (target) target.outerHTML = await resp.text();
          }
        });
      }
    },
  };

  const windowObj = {
    document,
    htmx,
    localStorage,
    confirm: confirmImpl || (() => true),
    prompt: promptImpl || (() => null),
  };

  const sandbox = {
    window: windowObj,
    document,
    fetch: fetchMock,
    AbortController,
    TextDecoder,
    TextEncoder,
    URLSearchParams,
    FormData: DOMFormData,
    Event: DOMEvent,
    CustomEvent: DOMCustomEvent,
    CSS: { escape: cssEscape },
    Date,
    Number,
    String,
    Boolean,
    Array,
    Object,
    Map,
    Set,
    Math,
    JSON,
    encodeURIComponent,
    console,
  };

  vm.runInNewContext(appJsSource, sandbox, { filename: 'frontend/static/app.js' });

  function mountAgents(agents, activeId = '') {
    const agentList = document.getElementById('agent-list');
    agentList.innerHTML = renderPartial('agent_list', {
      ActiveID: activeId,
      Query: '',
      Agents: agents.map((a) => {
        const [adapter, model] = (a.meta || 'openai · gpt-4o-mini').split(' · ');
        return {
          ID: a.id,
          DisplayName: a.name || a.id,
          Adapter: adapter || 'openai',
          Model: model || 'gpt-4o-mini',
          TenantID: a.tenant || 'default',
          ApprovalMode: a.mode || 'yolo',
          Workspace: a.workspace || '',
          AvatarVariant: a.variant ?? 0,
          Running: Boolean(a.running),
          Preview: a.preview || (a.meta || 'openai · gpt-4o-mini'),
          TimeLabel: a.timeLabel || 'default',
        };
      }),
    });
    document.body.dispatchEvent(new DOMCustomEvent('htmx:afterSwap', {
      bubbles: true,
      detail: { target: agentList },
    }));
  }

  function mountInspectorStatusPill(initialText = 'Idle', agentId = 'agent-1') {
    const body = document.getElementById('inspector-body');
    body.innerHTML = renderPartial('inspector_detail', {
      Detail: {
        ID: agentId,
        TenantID: 'default',
        Adapter: 'openai',
        Model: 'gpt-4o-mini',
        ApprovalMode: 'yolo',
        MaxTurns: 8,
        Running: initialText === 'Running',
        EventCount: 0,
        PendingApprovals: [],
      },
      DisplayName: 'Bot',
      BudgetSummary: '0 tok (unlimited)',
      RememberedTools: [],
      Routines: { AgentID: agentId, Routines: [] },
      ShowSettings: false,
    });
    const pill = document.getElementById('screen-status-pill');
    if (pill && initialText !== 'Idle' && initialText !== 'Running') {
      pill.textContent = initialText;
    }
  }

  function submitPrompt(text) {
    const input = document.getElementById('composer-input');
    input.value = text;
    input.dispatchEvent(new DOMEvent('keydown', { key: 'Enter', shiftKey: false, bubbles: true, cancelable: true }));
  }

  return {
    document,
    window: windowObj,
    fetchCalls,
    htmxCalls,
    mountAgents,
    mountInspectorStatusPill,
    submitPrompt,
  };
}

// --- Behavioral Tests ---

describe('frontend/static/app.js', () => {
  it('buffers SSE chunks across byte/UTF-8/CRLF boundaries, multi-line data:, keepalives, malformed JSON, and trailing EOF block', async () => {
    let stream;
    let holdReload = false;
    let releaseReload;
    const env = createAppEnv({
      fetchImpl: async (url, opts) => {
        if (url.endsWith('/runs')) {
          stream = createSSEStream(opts.signal);
          return { ok: true, status: 200, body: stream.body };
        }
        if (holdReload) {
          return new Promise((resolve) => {
            releaseReload = () => resolve(makeJSONResponse({
              createdAt: new Date().toISOString(),
              running: false,
              messages: [{ role: 'assistant', text: 'persisted' }],
            }));
          });
        }
        return makeJSONResponse({ createdAt: new Date().toISOString(), running: false, messages: [] });
      },
    });

    env.mountAgents([{ id: 'agent-1', name: 'Alpha' }]);
    await flush();

    env.submitPrompt('stream test');
    await flush();

    // Split a multi-byte UTF-8 emoji/CJK JSON event mid-codepoint and mid-CRLF delimiter.
    const utf8Bytes = new TextEncoder().encode('data: {"type":"text","delta":"你好🚀"}\r\n\r\n');
    stream.pushBytes(utf8Bytes.slice(0, 32));
    stream.pushBytes(utf8Bytes.slice(32, utf8Bytes.length - 1));
    stream.pushBytes(utf8Bytes.slice(utf8Bytes.length - 1));

    // Comment keepalives, blank blocks, empty data:, and malformed JSON must be skipped safely.
    stream.pushText(': keepalive\n\n\n\ndata:\n\ndata: {broken json\n\n');

    // Standard SSE multi-line data: belonging to a single JSON event.
    stream.pushText('data: {"type":"text",\ndata: "delta":" world"}\n\n');
    await flush();

    assert.equal(env.document.querySelector('.msg-row-assistant .msg-bubble').textContent, '你好🚀 world');

    // Final event delivered without trailing blank line before EOF must still flush.
    holdReload = true;
    stream.pushText('data: {"type":"text","delta":"!"}');
    stream.close();
    await flush();

    assert.equal(env.document.querySelector('.msg-row-assistant .msg-bubble').textContent, '你好🚀 world!');
    assert.ok(releaseReload, 'clean stream end should trigger history reload');
    releaseReload();
    await flush();
    assert.equal(env.document.querySelector('.msg-row-assistant .msg-bubble').textContent, 'persisted');
  });

  it('executes full streaming lifecycle: turn -> reasoning -> text -> tool_call -> tool_result -> turn 2 -> done', async () => {
    let stream;
    let persisted = [];
    const env = createAppEnv({
      fetchImpl: async (url, opts) => {
        if (url === '/api/agents/bot-1/runs') {
          stream = createSSEStream(opts.signal);
          return { ok: true, status: 200, body: stream.body };
        }
        if (url === '/api/agents/bot-1/messages') {
          return makeJSONResponse({ createdAt: new Date().toISOString(), running: false, messages: persisted });
        }
        return makeJSONResponse({});
      },
    });

    env.mountInspectorStatusPill('Idle');
    env.mountAgents([{ id: 'bot-1', name: 'Coder' }]);
    await flush();

    const sendIcon = env.document.getElementById('icon-send');
    const stopIcon = env.document.getElementById('icon-stop');
    const pill = env.document.getElementById('screen-status-pill');

    env.submitPrompt('inspect repo');
    await flush();

    assert.equal(env.document.getElementById('composer-input').value, '');
    assert.equal(sendIcon.classList.contains('hidden'), true);
    assert.equal(stopIcon.classList.contains('hidden'), false);
    assert.equal(pill.textContent, 'Starting…');
    assert.equal(pill.classList.contains('is-running'), true);

    // Turn 1: reasoning + interim text + tool_call + tool_result
    stream.pushText('data: {"type":"turn","turn":1}\n\n');
    stream.pushText('data: {"type":"reasoning","delta":"First thought."}\n\n');
    stream.pushText('data: {"type":"text","delta":"Checking file..."}\n\n');
    stream.pushText('data: {"type":"tool_call","callID":"c1","name":"read_file","arguments":"{\\"path\\":\\"a.go\\"}"}\n\n');
    await flush();

    assert.equal(pill.textContent, 'Running read_file');
    assert.equal(env.document.querySelector('.thought-body').textContent, 'First thought.');
    assert.equal(env.document.querySelector('.tool-block summary').textContent, 'Tool · read_file …');

    stream.pushText('data: {"type":"tool_result","callID":"c1","output":"package main"}\n\n');
    await flush();

    assert.equal(env.document.querySelector('.tool-block summary').textContent, 'Tool · read_file ✓');
    const toolPres = env.document.querySelectorAll('.tool-block pre.tool-code');
    assert.equal(toolPres.length, 2);
    assert.equal(toolPres[0].textContent, '{"path":"a.go"}');
    assert.equal(toolPres[1].textContent, 'package main');

    // Turn 2: resets pre-tool interim text, adds newline separator to reasoning, streams final answer.
    stream.pushText('data: {"type":"turn","turn":2}\n\n');
    stream.pushText('data: {"type":"reasoning","delta":"Second thought."}\n\n');
    stream.pushText('data: {"type":"text","delta":"Done: "}\n\n');
    stream.pushText('data: {"type":"text","delta":"all green."}\n\n');
    await flush();

    assert.equal(pill.textContent, 'Turn 2');
    assert.equal(env.document.querySelector('.thought-body').textContent, 'First thought.\nSecond thought.');
    assert.equal(env.document.querySelector('.msg-row-assistant .msg-bubble').textContent, 'Done: all green.');

    persisted = [
      { role: 'user', text: 'inspect repo' },
      {
        role: 'assistant',
        reasoning: 'First thought.\nSecond thought.',
        text: 'Done: all green.',
        tools: [{ callID: 'c1', name: 'read_file', arguments: '{"path":"a.go"}', hasOutput: true, output: 'package main' }],
      },
    ];
    stream.pushText('data: {"type":"done"}\n\n');
    stream.close();
    await flush();

    assert.equal(sendIcon.classList.contains('hidden'), false);
    assert.equal(stopIcon.classList.contains('hidden'), true);
    assert.equal(pill.textContent, 'Idle');
    assert.equal(pill.classList.contains('is-running'), false);
    assert.equal(env.document.querySelector('.msg-row-assistant .msg-bubble').textContent, 'Done: all green.');
    assert.ok(env.htmxCalls.trigger.some((t) => t.eventName === 'agents-changed'));
  });

  it('handles tool approval flow: renders card, posts Approve/Always/Deny verdicts, and settles on approval_resolved', async () => {
    let stream;
    const approvalPosts = [];
    const env = createAppEnv({
      fetchImpl: async (url, opts) => {
        if (url.endsWith('/runs')) {
          stream = createSSEStream(opts.signal);
          return { ok: true, status: 200, body: stream.body };
        }
        if (url.includes('/approvals/')) {
          approvalPosts.push({ url, method: opts.method, body: opts.body.toString() });
          return makeTextResponse('<div class="approval-card is-settled is-approved"><div class="approval-head"><strong>bash</strong><span class="verdict-badge">Approved</span></div></div>');
        }
        return makeJSONResponse({ createdAt: new Date().toISOString(), running: false, messages: [] });
      },
    });

    env.mountInspectorStatusPill('Idle');
    env.mountAgents([{ id: 'agent-ap', name: 'Ops' }]);
    await flush();

    env.submitPrompt('run commands');
    await flush();

    // Emit three approval_required events to test Approve, Always, and Deny paths.
    stream.pushText(
      'data: {"type":"approval_required","callID":"call-1","name":"bash","arguments":"ls -la","permission":"exec"}\n\n' +
      'data: {"type":"approval_required","callID":"call-2","name":"write_file","arguments":"a.txt","permission":"write"}\n\n' +
      'data: {"type":"approval_required","callID":"call-3","name":"rm","arguments":"-rf /tmp/x","permission":"exec"}\n\n',
    );
    await flush();

    assert.equal(env.document.getElementById('screen-status-pill').textContent, 'Awaiting approval');

    const card1 = env.document.querySelector('[data-approval-call="call-1"]');
    const card2 = env.document.querySelector('[data-approval-call="call-2"]');
    const card3 = env.document.querySelector('[data-approval-call="call-3"]');
    assert.ok(card1 && card2 && card3);
    assert.match(card1.querySelector('.approval-head strong').textContent, /bash/);
    assert.equal(card1.querySelector('.perm-badge').textContent, 'exec');
    assert.equal(card1.querySelector('.approval-args').textContent, 'ls -la');

    // Click Approve on call-1, Always on call-2, Deny on call-3.
    card1.querySelector('.btn-approve').click();
    card2.querySelector('.btn-approve-always').click();
    card3.querySelector('.btn-deny').click();
    await flush();

    assert.deepEqual(approvalPosts, [
      { url: '/ui/agents/agent-ap/approvals/call-1', method: 'POST', body: 'approved=true' },
      { url: '/ui/agents/agent-ap/approvals/call-2', method: 'POST', body: 'approved=true&remember=true' },
      { url: '/ui/agents/agent-ap/approvals/call-3', method: 'POST', body: 'approved=false&reason=denied+in+web+ui' },
    ]);

    // Server emits approval_resolved SSE events; thread cards re-render in settled state.
    stream.pushText(
      'data: {"type":"approval_resolved","callID":"call-1","approved":true,"remember":false}\n\n' +
      'data: {"type":"approval_resolved","callID":"call-2","approved":true,"remember":true}\n\n' +
      'data: {"type":"approval_resolved","callID":"call-3","approved":false,"remember":false}\n\n',
    );
    await flush();

    assert.equal(env.document.getElementById('screen-status-pill').textContent, 'Running');

    const settled1 = env.document.querySelector('[data-approval-call="call-1"]');
    const settled2 = env.document.querySelector('[data-approval-call="call-2"]');
    const settled3 = env.document.querySelector('[data-approval-call="call-3"]');
    assert.equal(settled1.classList.contains('is-approved'), true);
    assert.equal(settled1.querySelector('.verdict-badge').textContent, 'Approved');
    assert.equal(settled2.classList.contains('is-approved'), true);
    assert.equal(settled2.querySelector('.verdict-badge').textContent, 'Approved (remembered)');
    assert.equal(settled3.classList.contains('is-denied'), true);
    assert.equal(settled3.querySelector('.verdict-badge').textContent, 'Denied');

    stream.pushText('data: {"type":"done","output":"all resolved"}\n\n');
    stream.close();
    await flush();
  });

  it('isolates in-flight streams across session switches, allows concurrent runs, and restores live stream on switch-back', async () => {
    const streams = new Map();
    let resolveSlowBHistory;
    const env = createAppEnv({
      fetchImpl: async (url, opts) => {
        if (url === '/api/agents/agent-a/runs') {
          const s = createSSEStream(opts.signal);
          streams.set('agent-a', s);
          return { ok: true, status: 200, body: s.body };
        }
        if (url === '/api/agents/agent-b/runs') {
          const s = createSSEStream(opts.signal);
          streams.set('agent-b', s);
          return { ok: true, status: 200, body: s.body };
        }
        if (url === '/api/agents/agent-b/messages') {
          return new Promise((resolve) => {
            resolveSlowBHistory = () => resolve(makeJSONResponse({
              createdAt: new Date().toISOString(),
              running: false,
              messages: [{ role: 'assistant', text: 'stale history from B' }],
            }));
          });
        }
        return makeJSONResponse({ createdAt: new Date().toISOString(), running: false, messages: [] });
      },
    });

    env.mountInspectorStatusPill('Idle');
    env.mountAgents([
      { id: 'agent-a', name: 'Alpha' },
      { id: 'agent-b', name: 'Beta' },
    ]);
    await flush();

    // Start streaming on Agent A.
    env.submitPrompt('hello A');
    await flush();
    streams.get('agent-a').pushText('data: {"type":"turn","turn":1}\n\ndata: {"type":"text","delta":"A part 1"}\n\n');
    await flush();
    assert.equal(env.document.querySelector('.msg-row-assistant .msg-bubble').textContent, 'A part 1');

    // Switch to Agent B while Agent A is still streaming.
    env.document.querySelector('[data-agent-id="agent-b"]').click();
    await flush();

    assert.equal(env.document.getElementById('chat-header-name').textContent, 'Beta');
    assert.equal(env.document.getElementById('icon-send').classList.contains('hidden'), false);
    assert.equal(env.document.getElementById('screen-status-pill').textContent, 'Idle');

    // Stale chunks arriving for Agent A MUST NOT corrupt Agent B's DOM or status pill.
    streams.get('agent-a').pushText(
      'data: {"type":"tool_call","callID":"ta1","name":"search","arguments":"q"}\n\n' +
      'data: {"type":"text","delta":" + A part 2"}\n\n',
    );
    await flush();

    assert.equal(env.document.querySelectorAll('.msg-row-assistant').length, 0, 'Agent A chunks must not render in Agent B');
    assert.equal(env.document.getElementById('screen-status-pill').textContent, 'Idle');

    // User immediately submits a prompt to Agent B BEFORE Agent B's slow history fetch finishes.
    env.submitPrompt('hello B');
    await flush();
    assert.ok(streams.has('agent-b'), 'prompt on Agent B must not be dropped while Agent A streams');

    // Late history response for Agent B resolves now — MUST NOT clobber Agent B's live stream!
    resolveSlowBHistory();
    await flush();

    streams.get('agent-b').pushText('data: {"type":"text","delta":"B live reply"}\n\n');
    await flush();
    assert.equal(env.document.querySelector('.msg-row-assistant .msg-bubble').textContent, 'B live reply');

    // Switch back to Agent A while Agent A is still streaming — live thread & status pill restored!
    env.document.querySelector('[data-agent-id="agent-a"]').click();
    await flush();

    assert.equal(env.document.getElementById('chat-header-name').textContent, 'Alpha');
    assert.equal(env.document.getElementById('icon-stop').classList.contains('hidden'), false);
    assert.equal(env.document.getElementById('screen-status-pill').textContent, 'Running search');
    assert.equal(env.document.querySelector('.msg-row-assistant .msg-bubble').textContent, 'A part 1 + A part 2');

    // Finish Agent B in the background — must NOT unlock or overwrite Agent A's active stream.
    streams.get('agent-b').pushText('data: {"type":"done"}\n\n');
    streams.get('agent-b').close();
    await flush();

    assert.equal(env.document.getElementById('icon-stop').classList.contains('hidden'), false);
    assert.equal(env.document.getElementById('screen-status-pill').textContent, 'Running search');

    // Finish Agent A cleanly.
    streams.get('agent-a').pushText('data: {"type":"done"}\n\n');
    streams.get('agent-a').close();
    await flush();
    assert.equal(env.document.getElementById('icon-send').classList.contains('hidden'), false);
  });

  it('surfaces SSE error, HTTP 409, network failure, and user Stop abort while unlocking composer', async () => {
    let mode = 'sse-error';
    let stream;
    const env = createAppEnv({
      fetchImpl: async (url, opts) => {
        if (!url.endsWith('/runs')) {
          return makeJSONResponse({ createdAt: new Date().toISOString(), running: false, messages: [] });
        }
        if (mode === 'sse-error') {
          stream = createSSEStream(opts.signal);
          return { ok: true, status: 200, body: stream.body };
        }
        if (mode === 'http-409') {
          return makeJSONResponse({ error: 'agent already running' }, 409);
        }
        if (mode === 'network-fail') {
          throw new TypeError('Failed to fetch');
        }
        if (mode === 'abort') {
          stream = createSSEStream(opts.signal);
          return { ok: true, status: 200, body: stream.body };
        }
        return makeJSONResponse({});
      },
    });

    env.mountInspectorStatusPill('Idle');
    env.mountAgents([{ id: 'agent-err', name: 'ErrBot' }]);
    await flush();

    const sendIcon = env.document.getElementById('icon-send');
    const stopIcon = env.document.getElementById('icon-stop');

    // 1. SSE error event
    env.submitPrompt('trigger sse error');
    await flush();
    stream.pushText('data: {"type":"error","output":"provider timeout"}\n\n');
    stream.close();
    await flush();

    let errBubbles = env.document.querySelectorAll('.msg-bubble.is-error');
    assert.equal(errBubbles.length, 1);
    assert.equal(errBubbles[0].textContent, 'provider timeout');
    assert.equal(sendIcon.classList.contains('hidden'), false, 'composer must unlock after SSE error');

    // 2. HTTP 409 conflict
    mode = 'http-409';
    env.submitPrompt('trigger 409');
    await flush();

    errBubbles = env.document.querySelectorAll('.msg-bubble.is-error');
    assert.equal(errBubbles.length, 2);
    assert.equal(errBubbles[1].textContent, 'agent already running');
    assert.equal(sendIcon.classList.contains('hidden'), false, 'composer must unlock after HTTP 409');

    // 3. Network failure
    mode = 'network-fail';
    env.submitPrompt('trigger network fail');
    await flush();

    errBubbles = env.document.querySelectorAll('.msg-bubble.is-error');
    assert.equal(errBubbles.length, 3);
    assert.equal(errBubbles[2].textContent, 'Failed to fetch');
    assert.equal(sendIcon.classList.contains('hidden'), false, 'composer must unlock after network failure');

    // 4. User Stop button aborts in-flight stream and renders (Stopped)
    mode = 'abort';
    env.submitPrompt('long run');
    await flush();
    assert.equal(stopIcon.classList.contains('hidden'), false);

    // Submitting form while running triggers abort() instead of sending a new prompt.
    env.document.getElementById('composer-form').requestSubmit();
    await flush();

    assert.equal(sendIcon.classList.contains('hidden'), false);
    assert.equal(stopIcon.classList.contains('hidden'), true);
    const bubbles = env.document.querySelectorAll('.msg-row-assistant .msg-bubble');
    assert.equal(bubbles[bubbles.length - 1].textContent, '(Stopped)');
  });

  it('escapes untrusted HTML payloads across messages, reasoning, tools, approvals, errors, and headers', async () => {
    let stream;
    const xss = '<img src=x onerror=alert(1)><script>pwn()</script>';
    const env = createAppEnv({
      fetchImpl: async (url, opts) => {
        if (url.endsWith('/runs')) {
          stream = createSSEStream(opts.signal);
          return { ok: true, status: 200, body: stream.body };
        }
        return makeJSONResponse({ createdAt: new Date().toISOString(), running: false, messages: [] });
      },
    });

    env.mountAgents([{ id: 'xss-bot', name: xss, meta: xss, workspace: xss }]);
    await flush();

    assert.equal(env.document.getElementById('chat-header-name').textContent, xss);
    assert.equal(env.document.querySelectorAll('script').length, 0);
    assert.equal(env.document.querySelectorAll('img').length, 0);

    env.submitPrompt(xss);
    await flush();

    stream.pushText(
      `data: ${JSON.stringify({ type: 'reasoning', delta: xss })}\n\n` +
      `data: ${JSON.stringify({ type: 'tool_call', callID: 'c1', name: xss, arguments: xss })}\n\n` +
      `data: ${JSON.stringify({ type: 'tool_result', callID: 'c1', output: xss })}\n\n` +
      `data: ${JSON.stringify({ type: 'approval_required', callID: 'a1', name: xss, arguments: xss, permission: xss })}\n\n` +
      `data: ${JSON.stringify({ type: 'text', delta: xss })}\n\n`,
    );
    await flush();

    const thread = env.document.getElementById('chat-thread');
    assert.equal(thread.querySelectorAll('script').length, 0, 'no <script> elements may be injected');
    assert.equal(thread.querySelectorAll('img').length, 0, 'no <img> elements may be injected');
    assert.equal(thread.querySelector('.msg-row-user .msg-bubble').textContent, xss);
    assert.equal(thread.querySelector('.thought-body').textContent, xss);
    assert.equal(thread.querySelector('.msg-row-assistant .msg-bubble').textContent, xss);
    assert.equal(thread.querySelector('.approval-args').textContent, xss);

    stream.pushText(`data: ${JSON.stringify({ type: 'error', output: xss })}\n\n`);
    stream.close();
    await flush();

    assert.equal(thread.querySelectorAll('script').length, 0);
    assert.equal(thread.querySelector('.msg-bubble.is-error').textContent, xss);
  });

  it('wires inspector controls, settings toggle, tenant/plugins dialogs, adapter catalog, routines, and delete lifecycle', async () => {
    let confirmResult = false;
    let promptResult = 'team-acme';
    let routinePostOk = false;
    let activeStream;
    let aborted = false;

    const env = createAppEnv({
      confirmImpl: () => confirmResult,
      promptImpl: () => promptResult,
      fetchImpl: async (url, opts) => {
        if (url.startsWith('/api/capabilities')) {
          return makeJSONResponse({
            adapters: [
              { id: 'deepseek', baseURL: 'https://api.deepseek.com', models: ['deepseek-chat', 'deepseek-reasoner'] },
              { id: 'openai', baseURL: 'https://api.openai.com/v1', models: ['gpt-4o', 'gpt-4o-mini'] },
            ],
          });
        }
        if (url === '/ui/agents/bot-x/routines' && opts.method === 'POST') {
          if (!routinePostOk) return makeTextResponse('invalid schedule', 400);
          return makeTextResponse(
            '<div id="routines-container" class="routines-list">' +
            '<button type="button" data-run-routine="r-1" data-routine-prompt="Check health">▶</button>' +
            '</div>',
            200,
          );
        }
        if (url === '/api/agents/bot-x/routines/r-1/run') {
          opts.signal.addEventListener('abort', () => { aborted = true; });
          activeStream = createSSEStream(opts.signal);
          return { ok: true, status: 200, body: activeStream.body };
        }
        return makeJSONResponse({ createdAt: new Date().toISOString(), running: false, messages: [] });
      },
    });

    // Tenant switch & plugins dialog
    env.document.getElementById('btn-tenant').click();
    assert.equal(env.document.getElementById('tenant-label').textContent, 'team-acme');
    assert.equal(env.document.getElementById('form-tenant').value, 'team-acme');

    env.document.getElementById('btn-plugins').click();
    assert.equal(env.document.getElementById('plugins-dialog').open, true);
    assert.ok(env.htmxCalls.ajax.some((c) => c.url === '/ui/capabilities?tenantID=team-acme'));

    // Create dialog loads adapter catalog and updates model hints on adapter change.
    env.document.getElementById('btn-new-agent').click();
    await flush();
    assert.equal(env.document.getElementById('create-agent-dialog').open, true);
    const formAdapter = env.document.getElementById('form-adapter');
    const formModel = env.document.getElementById('form-model');
    assert.equal(formAdapter.querySelectorAll('option').length, 2);

    formAdapter.value = 'openai';
    formAdapter.dispatchEvent(new DOMEvent('change', { bubbles: true }));
    assert.equal(formModel.value, 'gpt-4o');
    assert.equal(env.document.getElementById('form-baseurl').placeholder, 'https://api.openai.com/v1');

    // htmx:responseError on create form surfaces error banner.
    env.document.body.dispatchEvent(new DOMCustomEvent('htmx:responseError', {
      bubbles: true,
      detail: { elt: env.document.getElementById('create-agent-form'), xhr: { status: 400, responseText: 'bad workspace' } },
    }));
    assert.equal(env.document.getElementById('create-agent-error').classList.contains('hidden'), false);
    assert.equal(env.document.getElementById('create-agent-error').textContent, 'bad workspace');

    // agent-created closes dialog, selects agent, and preserves focus when draft prompt exists.
    env.document.getElementById('composer-input').value = 'draft message';
    env.document.body.dispatchEvent(new DOMCustomEvent('agent-created', {
      bubbles: true,
      detail: { id: 'bot-x', name: 'Worker X', meta: 'openai · gpt-4o', workspace: '/ws/x', variant: 2 },
    }));
    await flush();
    assert.equal(env.document.getElementById('create-agent-dialog').open, false);
    assert.equal(env.document.getElementById('chat-header-name').textContent, 'Worker X');
    assert.equal(env.document.activeElement, env.document.getElementById('composer-input'));

    // Inspector collapse / expand and settings panel toggle
    env.mountInspectorStatusPill('Idle');
    env.document.getElementById('btn-collapse-inspector').click();
    assert.equal(env.document.getElementById('app-shell').classList.contains('inspector-collapsed'), true);
    assert.equal(env.document.getElementById('btn-expand-inspector').classList.contains('hidden'), false);

    env.document.getElementById('btn-expand-inspector').click();
    assert.equal(env.document.getElementById('app-shell').classList.contains('inspector-collapsed'), false);
    assert.equal(env.document.getElementById('btn-expand-inspector').classList.contains('hidden'), true);

    env.document.getElementById('btn-toggle-settings').click();
    assert.equal(env.document.getElementById('inspector-settings').classList.contains('hidden'), false);

    // Routine modal: failed POST shows #routine-error; successful POST swaps #routines-container and closes modal.
    env.document.querySelector('[data-open-routine]').click();
    assert.equal(env.document.getElementById('routine-dialog').open, true);
    const routineForm = env.document.getElementById('routine-form');
    routineForm.querySelector('[name="title"]').value = 'Health';
    routineForm.querySelector('[name="prompt"]').value = 'Check health';
    routineForm.requestSubmit();
    await flush();
    assert.equal(env.document.getElementById('routine-error').textContent, 'invalid schedule');
    assert.equal(env.document.getElementById('routine-dialog').open, true);

    routinePostOk = true;
    routineForm.requestSubmit();
    await flush();
    assert.equal(env.document.getElementById('routine-dialog').open, false);
    const runBtn = env.document.querySelector('[data-run-routine="r-1"]');
    assert.ok(runBtn);

    // Running routine streams from routine endpoint; deleting agent aborts active stream and resets UI.
    runBtn.click();
    await flush();
    assert.ok(activeStream);

    // Cancel delete confirmation -> no DELETE call.
    confirmResult = false;
    env.document.getElementById('btn-delete-agent').click();
    assert.equal(env.htmxCalls.ajax.filter((c) => c.method === 'DELETE').length, 0);

    // Confirm delete -> sends DELETE; agent-deleted aborts stream and clears active selection.
    confirmResult = true;
    env.document.getElementById('btn-delete-agent').click();
    assert.ok(env.htmxCalls.ajax.some((c) => c.method === 'DELETE' && c.url === '/ui/agents/bot-x'));

    env.document.body.dispatchEvent(new DOMCustomEvent('agent-deleted', {
      bubbles: true,
      detail: { id: 'bot-x' },
    }));
    await flush();
    assert.equal(aborted, true, 'deleting a streaming agent must abort its in-flight stream');
    assert.equal(env.document.getElementById('chat-header-name').textContent, 'New Bot');
    assert.equal(env.document.getElementById('btn-delete-agent').classList.contains('hidden'), true);
  });

  it('handles done.output fallback, notification history rendering, Shift+Enter newline, and empty-agent fallback', async () => {
    let stream;
    let holdReload = false;
    let releaseReload;
    const env = createAppEnv({
      fetchImpl: async (url, opts) => {
        if (url.endsWith('/runs')) {
          stream = createSSEStream(opts.signal);
          return { ok: true, status: 200, body: stream.body };
        }
        if (holdReload) {
          return new Promise((resolve) => {
            releaseReload = () => resolve(makeJSONResponse({
              createdAt: new Date().toISOString(),
              running: false,
              messages: [
                { role: 'notification', text: 'async job finished' },
                { role: 'assistant', text: 'final persisted' },
              ],
            }));
          });
        }
        return makeJSONResponse({ createdAt: new Date().toISOString(), running: false, messages: [] });
      },
    });

    // Submitting with no active agent opens the Create Bot dialog instead of posting.
    env.submitPrompt('hello without bot');
    await flush();
    assert.equal(env.document.getElementById('create-agent-dialog').open, true);
    assert.equal(env.fetchCalls.filter((c) => c.url.endsWith('/runs')).length, 0);
    env.document.getElementById('create-agent-dialog').close();

    env.mountAgents([{ id: 'bot-n', name: 'Notifier' }]);
    await flush();

    // Shift+Enter does NOT submit the composer.
    const input = env.document.getElementById('composer-input');
    input.value = 'line1';
    input.dispatchEvent(new DOMEvent('keydown', { key: 'Enter', shiftKey: true, bubbles: true, cancelable: true }));
    await flush();
    assert.equal(env.fetchCalls.filter((c) => c.url.endsWith('/runs')).length, 0);
    assert.equal(input.value, 'line1');

    // Plain Enter submits and done.output populates bubble when no text deltas arrived.
    holdReload = true;
    env.submitPrompt('run silently');
    await flush();
    stream.pushText('data: {"type":"done","output":"from done fallback"}\n\n');
    stream.close();
    await flush();

    assert.equal(env.document.querySelector('.msg-row-assistant .msg-bubble').textContent, 'from done fallback');
    releaseReload();
    await flush();

    // Persisted notification role renders as a collapsible Notification block.
    assert.equal(env.document.querySelector('.tool-block summary').textContent, 'Notification');
    assert.equal(env.document.querySelector('.tool-block pre.tool-code').textContent, 'async job finished');

    // When htmx:afterSwap removes the active agent from #agent-list, UI resets to empty state.
    env.mountAgents([]);
    await flush();
    assert.equal(env.document.getElementById('chat-header-name').textContent, 'New Bot');
    assert.equal(env.document.getElementById('chat-empty-state').classList.contains('hidden'), false);
  });

  it('attaches Bearer auth token to fetch and htmx requests, handles 401 guidance, and preserves unauthenticated dev mode', async () => {
    let promptValue = null;
    let runStatus = 401;
    const env = createAppEnv({
      promptImpl: () => promptValue,
      fetchImpl: async (url, opts) => {
        if (url.endsWith('/runs')) {
          if (runStatus === 401) return makeJSONResponse({ error: 'unauthorized' }, 401);
          const s = createSSEStream(opts.signal);
          s.pushText('data: {"type":"text","delta":"authed reply"}\n\ndata: {"type":"done"}\n\n');
          s.close();
          return { ok: true, status: 200, body: s.body };
        }
        if (url.startsWith('/api/capabilities')) {
          return makeJSONResponse({ adapters: [{ id: 'openai', models: ['gpt-4o'] }] });
        }
        if (url.endsWith('/routines')) {
          return makeTextResponse(renderPartial('routines_panel', { AgentID: 'bot-auth', Routines: [] }), 200);
        }
        return makeJSONResponse({
          createdAt: new Date().toISOString(),
          running: false,
          messages: runStatus === 200 ? [{ role: 'assistant', text: 'authed reply' }] : [],
        });
      },
    });

    // Unauthenticated local dev: no Authorization header sent when token is unset.
    assert.equal(env.document.getElementById('auth-token-label').textContent, 'Auth token');
    env.mountAgents([{ id: 'bot-auth', name: 'Auth Bot' }]);
    await flush();
    const unauthMsgCall = env.fetchCalls.find((c) => c.url === '/api/agents/bot-auth/messages');
    assert.ok(unauthMsgCall);
    assert.equal(unauthMsgCall.opts.headers?.Authorization, undefined);

    // 401 on htmx agent-list load surfaces clear guidance without breaking DOM.
    env.document.body.dispatchEvent(new DOMCustomEvent('htmx:responseError', {
      bubbles: true,
      detail: { target: env.document.getElementById('agent-list'), xhr: { status: 401, responseText: 'unauthorized' } },
    }));
    assert.match(env.document.getElementById('agent-list').textContent, /Auth token/i);

    // 401 on POST /runs surfaces clear unauthorized guidance in chat bubble.
    env.submitPrompt('hello unauthed');
    await flush();
    assert.match(env.document.querySelector('.msg-bubble.is-error').textContent, /Auth token/i);

    // Set Bearer token via #btn-auth-token -> persisted, label updated, triggers agents-changed.
    promptValue = '  secret-tok-123  ';
    env.document.getElementById('btn-auth-token').click();
    assert.equal(env.window.localStorage.getItem('anyagent.authToken'), 'secret-tok-123');
    assert.equal(env.document.getElementById('auth-token-label').textContent, 'Auth token ✓');
    assert.ok(env.htmxCalls.trigger.some((t) => t.eventName === 'agents-changed'));

    // Both htmx:configRequest and fetch calls now carry Authorization: Bearer secret-tok-123.
    env.fetchCalls.length = 0;
    env.htmxCalls.ajax.length = 0;
    runStatus = 200;
    env.document.getElementById('btn-plugins').click();
    assert.equal(env.htmxCalls.ajax[0].headers.Authorization, 'Bearer secret-tok-123');

    env.document.getElementById('btn-new-agent').click();
    await flush();
    const capsCall = env.fetchCalls.find((c) => c.url.startsWith('/api/capabilities'));
    assert.equal(capsCall.opts.headers.Authorization, 'Bearer secret-tok-123');

    env.submitPrompt('hello authed');
    await flush();
    const runCall = env.fetchCalls.find((c) => c.url === '/api/agents/bot-auth/runs');
    const msgCall = env.fetchCalls.find((c) => c.url === '/api/agents/bot-auth/messages');
    assert.equal(runCall.opts.headers.Authorization, 'Bearer secret-tok-123');
    assert.equal(msgCall.opts.headers.Authorization, 'Bearer secret-tok-123');
    assert.equal(env.document.querySelector('.msg-row-assistant .msg-bubble').textContent, 'authed reply');

    // Clearing token removes it from storage and stops sending Authorization headers.
    promptValue = '   ';
    env.document.getElementById('btn-auth-token').click();
    assert.equal(env.window.localStorage.getItem('anyagent.authToken'), null);
    assert.equal(env.document.getElementById('auth-token-label').textContent, 'Auth token');
    env.htmxCalls.ajax.length = 0;
    env.document.getElementById('btn-plugins').click();
    assert.equal(env.htmxCalls.ajax[0].headers.Authorization, undefined);
  });
});
