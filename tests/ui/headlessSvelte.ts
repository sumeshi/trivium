/** Real Svelte actions, reactivity, and destruction without mounting browser DOM. */
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { threadId, Worker } from 'node:worker_threads';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import fs from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, extname, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const root = fileURLToPath(new URL('../../', import.meta.url));
// Compiler/runtime internals have no public TS contract; keep that boundary local.
const runtimeModule = (name: string) => import(name);

function splitSelectorList(value: string, split: (character: string, index: number) => boolean) {
  const parts: string[] = [];
  let start = 0, square = 0, round = 0, quote = '';
  for (let index = 0; index < value.length; index++) {
    const character = value[index];
    if (quote) {
      if (character === '\\') index++;
      else if (character === quote) quote = '';
      continue;
    }
    if (character === '"' || character === "'") quote = character;
    else if (character === '[') square++;
    else if (character === ']') square--;
    else if (character === '(') round++;
    else if (character === ')') round--;
    else if (!square && !round && split(character, index)) {
      parts.push(value.slice(start, index).trim());
      start = index + 1;
    }
  }
  parts.push(value.slice(start).trim());
  return parts.filter(Boolean);
}

function unescapeSelector(value: string) {
  return value.replace(/\\(.)/g, '$1');
}

function matchesSelectorCompound(element: any, selector: string): boolean {
  let rest = selector.trim();
  if (!rest) return true;
  const tag = /^([a-zA-Z][\w-]*|\*)/.exec(rest);
  if (tag) {
    if (tag[1] !== '*' && String(element.tagName ?? '').toLowerCase() !== tag[1].toLowerCase()) return false;
    rest = rest.slice(tag[0].length);
  }
  while (rest) {
    if (rest[0] === '.') {
      const match = /^\.((?:\\.|[\w-])+)/.exec(rest);
      if (!match || !element.classList?.contains(unescapeSelector(match[1]))) return false;
      rest = rest.slice(match[0].length);
    } else if (rest[0] === '#') {
      const match = /^#((?:\\.|[\w-])+)/.exec(rest);
      if (!match || element.id !== unescapeSelector(match[1])) return false;
      rest = rest.slice(match[0].length);
    } else if (rest[0] === '[') {
      let end = 1, quote = '';
      for (; end < rest.length; end++) {
        const character = rest[end];
        if (quote) { if (character === quote) quote = ''; }
        else if (character === '"' || character === "'") quote = character;
        else if (character === ']') break;
      }
      if (end >= rest.length) return false;
      const content = rest.slice(1, end).trim();
      const attribute = /^([^=\s]+)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s]+)))?$/.exec(content);
      if (!attribute) return false;
      const value = element.getAttribute?.(attribute[1]);
      if (value === null || value === undefined) return false;
      const expected = attribute[2] ?? attribute[3] ?? attribute[4];
      if (expected !== undefined && String(value) !== expected) return false;
      rest = rest.slice(end + 1);
    } else if (rest.startsWith(':not(')) {
      let depth = 1, end = ':not('.length;
      for (; end < rest.length && depth; end++) {
        if (rest[end] === '(') depth++;
        else if (rest[end] === ')') depth--;
      }
      if (depth) return false;
      if (matchesHeadlessSelector(element, rest.slice(':not('.length, end - 1))) return false;
      rest = rest.slice(end);
    } else if (rest.startsWith(':disabled')) {
      if (!element.disabled) return false;
      rest = rest.slice(':disabled'.length);
    } else if (rest.startsWith(':enabled')) {
      if (element.disabled) return false;
      rest = rest.slice(':enabled'.length);
    } else if (rest.startsWith(':focus')) {
      if ((element.ownerDocument ?? globalThis.document)?.activeElement !== element) return false;
      rest = rest.slice(':focus'.length);
    } else {
      return false;
    }
  }
  return true;
}

function matchesHeadlessSelector(element: any, selector: string): boolean {
  return splitSelectorList(selector, character => character === ',').some(part => {
    const chain = splitSelectorList(part, character => /\s/.test(character));
    if (!chain.length || !matchesSelectorCompound(element, chain.at(-1)!)) return false;
    let ancestor = element.parentNode;
    for (let index = chain.length - 2; index >= 0; index--) {
      while (ancestor && !matchesSelectorCompound(ancestor, chain[index])) ancestor = ancestor.parentNode;
      if (!ancestor) return false;
      ancestor = ancestor.parentNode;
    }
    return true;
  });
}

function setHeadlessConnection(node: any, connected: boolean) {
  node.isConnected = connected;
  for (const child of node.childNodes ?? []) setHeadlessConnection(child, connected);
}

function headlessStyle() {
  const values = new Map<string, string>();
  const methods = {
    setProperty(name: string, value: unknown) { values.set(String(name), String(value)); },
    getPropertyValue(name: string) { return values.get(String(name)) ?? ''; },
    removeProperty(name: string) {
      const previous = values.get(String(name)) ?? '';
      values.delete(String(name));
      return previous;
    },
  };
  return new Proxy(methods, {
    get(target, property) {
      return property in target ? Reflect.get(target, property) : values.get(String(property)) ?? '';
    },
    set(target, property, value) {
      if (property in target) return Reflect.set(target, property, value);
      values.set(String(property), String(value));
      return true;
    },
    deleteProperty(target, property) {
      if (property in target) return Reflect.deleteProperty(target, property);
      values.delete(String(property));
      return true;
    },
  });
}

function camelToKebab(value: string) {
  return value.replace(/[A-Z]/g, character => `-${character.toLowerCase()}`);
}

function ensureEventTarget(target: any) {
  if (typeof target.addEventListener === 'function') return;
  const listeners = new Map<string, Set<(...args: any[]) => void>>();
  target.addEventListener = (name: string, callback: (...args: any[]) => void, options?: any) => {
    if (options?.signal?.aborted) return;
    let callbacks = listeners.get(name);
    if (!callbacks) listeners.set(name, callbacks = new Set());
    callbacks.add(callback);
    options?.signal?.addEventListener?.('abort', () => target.removeEventListener?.(name, callback), { once: true });
  };
  target.removeEventListener = (name: string, callback: (...args: any[]) => void) => {
    listeners.get(name)?.delete(callback);
  };
  if (typeof target.dispatchEvent !== 'function') {
    target.dispatchEvent = (event: { type?: string } & object) => {
      for (const callback of listeners.get(event?.type ?? '') ?? []) callback(event);
      return true;
    };
  }
}

class HeadlessNode {
  ownerDocument: any;
  parentNode: any = null;
  childNodes: any[] = [];
  isConnected = false;
  listeners = new Map<string, Set<(...args: any[]) => void>>();

  constructor(ownerDocument?: any) {
    this.ownerDocument = ownerDocument ?? null;
  }
  get parentElement() { return this.parentNode; }
  get firstChild() { return this.childNodes[0] ?? null; }
  get lastChild() { return this.childNodes[this.childNodes.length - 1] ?? null; }
  get textContent(): string {
    return this.childNodes.map(child => child.textContent ?? '').join('');
  }
  set textContent(value: string) {
    for (const child of this.childNodes) child.parentNode = null;
    this.childNodes = [];
    if (value) this.appendChild(new HeadlessText(this.ownerDocument, String(value)));
  }
  addEventListener(name: string, callback: (...args: any[]) => void, options?: any) {
    if (options?.signal?.aborted) return;
    let callbacks = this.listeners.get(name);
    if (!callbacks) this.listeners.set(name, callbacks = new Set());
    callbacks.add(callback);
    options?.signal?.addEventListener?.('abort', () => this.removeEventListener(name, callback), { once: true });
  }
  removeEventListener(name: string, callback: (...args: any[]) => void) {
    this.listeners.get(name)?.delete(callback);
  }
  dispatchEvent(event: any) {
    for (const callback of this.listeners.get(event?.type ?? '') ?? []) callback(event);
    return true;
  }
  appendChild(child: any) {
    if (!child) return child;
    if (child.parentNode) child.parentNode.removeChild(child);
    child.parentNode = this;
    child.ownerDocument ??= this.ownerDocument ?? (globalThis as any).document;
    this.childNodes.push(child);
    setHeadlessConnection(child, this.isConnected);
    return child;
  }
  append(...children: any[]) {
    for (const child of children) {
      if (typeof child === 'string') this.appendChild(new HeadlessText(this.ownerDocument, child));
      else if (child) this.appendChild(child);
    }
  }
  insertBefore(child: any, reference: any) {
    if (!reference) return this.appendChild(child);
    if (child.parentNode) child.parentNode.removeChild(child);
    const index = this.childNodes.indexOf(reference);
    if (index < 0) return this.appendChild(child);
    child.parentNode = this;
    child.ownerDocument ??= this.ownerDocument ?? (globalThis as any).document;
    this.childNodes.splice(index, 0, child);
    setHeadlessConnection(child, this.isConnected);
    return child;
  }
  removeChild(child: any) {
    const index = this.childNodes.indexOf(child);
    if (index >= 0) {
      this.childNodes.splice(index, 1);
      child.parentNode = null;
      setHeadlessConnection(child, false);
    }
    return child;
  }
  remove() {
    if (this.parentNode) this.parentNode.removeChild(this);
    else setHeadlessConnection(this, false);
  }
  contains(node: any) {
    for (let current = node; current; current = current.parentNode) {
      if (current === this) return true;
    }
    return false;
  }
}

class HeadlessText extends HeadlessNode {
  nodeType = 3;
  data: string;
  constructor(ownerDocument: any, data: string) {
    super(ownerDocument);
    this.data = data;
  }
  get textContent() { return this.data; }
  set textContent(value: string) { this.data = String(value); }
}

class HeadlessElement extends HeadlessNode {
  nodeType = 1;
  tagName: string;
  attributes = new Map<string, string>();
  style = headlessStyle();
  disabled = false;
  open = false;
  value = '';
  checked = false;
  readOnly = false;
  scrollTop = 0;
  scrollLeft = 0;
  scrollHeight = 0;
  clientHeight = 0;
  clientWidth = 0;
  scrollWidth = 0;
  offsetHeight = 0;
  offsetWidth = 0;
  private datasetProxy: any;
  private classListProxy: any;

  constructor(ownerDocument: any, tagName: string) {
    super(ownerDocument);
    this.tagName = String(tagName).toUpperCase();
  }
  get id() { return this.getAttribute('id') ?? ''; }
  set id(value: string) { this.setAttribute('id', value); }
  get className() { return this.getAttribute('class') ?? ''; }
  set className(value: string) { this.setAttribute('class', value); }
  get classList() {
    if (this.classListProxy) return this.classListProxy;
    const current = () => new Set(this.className.split(/\s+/).filter(Boolean));
    const update = (classes: Set<string>) => { this.className = [...classes].join(' '); };
    return this.classListProxy = {
      add(...names: string[]) { const classes = current(); names.forEach(name => classes.add(name)); update(classes); },
      remove(...names: string[]) { const classes = current(); names.forEach(name => classes.delete(name)); update(classes); },
      contains(name: string) { return current().has(name); },
      toggle(name: string, force?: boolean) {
        const classes = current();
        const present = force ?? !classes.has(name);
        if (present) classes.add(name); else classes.delete(name);
        update(classes);
        return present;
      },
    };
  }
  get dataset() {
    if (this.datasetProxy) return this.datasetProxy;
    const attribute = (property: string | symbol) => `data-${camelToKebab(String(property))}`;
    return this.datasetProxy = new Proxy({}, {
      get: (_target, property) => this.getAttribute(attribute(property)) ?? undefined,
      set: (_target, property, value) => { this.setAttribute(attribute(property), String(value)); return true; },
      deleteProperty: (_target, property) => { this.removeAttribute(attribute(property)); return true; },
    });
  }
  get children() { return this.childNodes.filter(child => child.nodeType === 1); }
  setAttribute(name: string, value: unknown) { this.attributes.set(String(name), String(value)); }
  getAttribute(name: string) { return this.attributes.get(String(name)) ?? null; }
  hasAttribute(name: string) { return this.attributes.has(String(name)); }
  removeAttribute(name: string) { this.attributes.delete(String(name)); }
  matches(selector: string) { return matchesHeadlessSelector(this, selector); }
  closest(selector: string) {
    for (let current: any = this; current; current = current.parentNode) {
      if (current.nodeType === 1 && matchesHeadlessSelector(current, selector)) return current;
    }
    return null;
  }
  querySelector(selector: string) { return this.querySelectorAll(selector)[0] ?? null; }
  querySelectorAll(selector: string) {
    const matches: any[] = [];
    const visit = (node: any) => {
      for (const child of node.childNodes) {
        if (child.nodeType === 1) {
          if (matchesHeadlessSelector(child, selector)) matches.push(child);
          visit(child);
        }
      }
    };
    visit(this);
    return matches;
  }
  getBoundingClientRect() {
    return { x: 0, y: 0, top: 0, left: 0, right: 0, bottom: 0, width: 0, height: 0 };
  }
  focus() {
    const doc = this.ownerDocument ?? (globalThis as any).document;
    if (this.isConnected && doc) doc.activeElement = this;
  }
  blur() {
    const doc = this.ownerDocument ?? (globalThis as any).document;
    if (doc?.activeElement === this) doc.activeElement = doc.body ?? null;
  }
  select() {}
  setSelectionRange() {}
  scrollIntoView() {}
  showModal() { this.open = true; }
  show() { this.open = true; }
  close() { this.open = false; }
}

class HeadlessHTMLElement extends HeadlessElement {}

function ensureStyle(target: any) {
  target.style ??= {};
  if (typeof target.style.setProperty !== 'function') {
    const values = new Map<string, string>();
    target.style.setProperty = (name: string, value: unknown) => { values.set(String(name), String(value)); };
    target.style.removeProperty = (name: string) => { const previous = values.get(String(name)) ?? ''; values.delete(String(name)); return previous; };
    target.style.getPropertyValue = (name: string) => values.get(String(name)) ?? '';
  }
  target.style.removeProperty ??= () => '';
  target.style.getPropertyValue ??= () => '';
  return target.style;
}

function ensureDocumentElementShape(element: any, doc: any, tagName: string) {
  ensureEventTarget(element);
  if (!('isConnected' in element)) element.isConnected = true;
  ensureStyle(element);
  element.setAttribute ??= () => {};
  element.getAttribute ??= () => null;
  element.querySelector ??= () => null;
  element.querySelectorAll ??= () => [];
  if (!element.tagName) element.tagName = tagName.toUpperCase();
  element.ownerDocument ??= doc;
  return element;
}

function ensureViewportAlias(globals: any, name: string, fallback: number) {
  if (name in globals) return;
  Object.defineProperty(globals, name, {
    configurable: true,
    enumerable: true,
    get() {
      const value = globals.window?.[name];
      return typeof value === 'number' ? value : fallback;
    },
    set(value) {
      if (!globals.window) globals.window = {};
      globals.window[name] = value;
    },
  });
}

/** Small browser surface for mount-time DOM/event setup; no layout or rendering. */
export function ensureMinimalDom() {
  const globals = globalThis as any;
  const doc = globals.document ?? (globals.document = {});
  ensureEventTarget(doc);
  if (!globals.Node) globals.Node = HeadlessNode;
  if (!globals.Element) globals.Element = HeadlessElement;
  if (!globals.HTMLElement) globals.HTMLElement = HeadlessHTMLElement;
  if (!('activeElement' in doc)) doc.activeElement = null;
  if (!doc.createElement) doc.createElement = (tagName: string) => new HeadlessHTMLElement(doc, tagName);
  if (!doc.createElementNS) doc.createElementNS = (_namespace: string, tagName: string) => new HeadlessHTMLElement(doc, tagName);
  if (!doc.createTextNode) doc.createTextNode = (text: string) => new HeadlessText(doc, String(text));
  if (!doc.querySelector) {
    doc.querySelector = (selector: string) => {
      for (const root of [doc.body, doc.documentElement]) {
        const found = root?.querySelector?.(selector);
        if (found) return found;
      }
      return null;
    };
  }
  if (!doc.querySelectorAll) {
    doc.querySelectorAll = (selector: string) => {
      const matches: any[] = [];
      for (const root of [doc.body, doc.documentElement]) {
        for (const match of root?.querySelectorAll?.(selector) ?? []) {
          if (!matches.includes(match)) matches.push(match);
        }
      }
      return matches;
    };
  }
  if (!doc.getElementById) {
    doc.getElementById = (id: string) => doc.querySelector?.(`[id="${String(id).replace(/"/g, '\\"')}"]`) ?? null;
  }
  if (!doc.elementFromPoint) doc.elementFromPoint = () => null;
  if (!doc.execCommand) doc.execCommand = () => false;
  if (!doc.getSelection) doc.getSelection = () => null;
  if (!doc.documentElement) {
    const html = new HeadlessHTMLElement(doc, 'html');
    html.isConnected = true;
    doc.documentElement = html;
  } else {
    ensureDocumentElementShape(doc.documentElement, doc, 'html');
  }
  if (!doc.body) {
    const body = new HeadlessHTMLElement(doc, 'body');
    doc.body = body;
    if (doc.documentElement instanceof HeadlessNode) doc.documentElement.appendChild(body);
    else body.isConnected = true;
  } else if (doc.body instanceof HeadlessNode) {
    if (doc.documentElement instanceof HeadlessNode && !doc.documentElement.contains(doc.body)) {
      doc.documentElement.appendChild(doc.body);
    }
  } else {
    ensureEventTarget(doc.body);
    if (!('isConnected' in doc.body)) doc.body.isConnected = true;
    doc.body.append ??= (node: any) => { if (node) node.isConnected = true; };
    doc.body.appendChild ??= (node: any) => { if (node) { node.isConnected = true; node.parentNode ??= doc.body; } return node; };
  }
  const win = globals.window ?? (globals.window = {});
  ensureEventTarget(win);
  if (win.innerWidth === undefined) win.innerWidth = 1024;
  if (win.innerHeight === undefined) win.innerHeight = 768;
  win.document = doc;
  if (!win.getSelection) win.getSelection = () => null;
  if (!win.crypto && globals.crypto) win.crypto = globals.crypto;
  if (!globals.getComputedStyle) {
    globals.getComputedStyle = (element: any) => ({
      getPropertyValue(name: string) {
        return element?.style?.getPropertyValue?.(name) ?? element?.style?.[name] ?? '';
      },
    });
  }
  ensureViewportAlias(globals, 'innerWidth', 1024);
  ensureViewportAlias(globals, 'innerHeight', 768);
  if (!globals.ResizeObserver) {
    globals.ResizeObserver = class ResizeObserver {
      observe() {}
      unobserve() {}
      disconnect() {}
    };
  }
  if (!globals.requestAnimationFrame) {
    globals.requestAnimationFrame = () => 0;
    globals.cancelAnimationFrame = () => {};
  }
  if (!Array.isArray(globals.__headlessMountErrors)) globals.__headlessMountErrors = [];
  globals.__headlessRecordMountError ??= (component: string, error: unknown) => {
    globals.__headlessMountErrors.push({ component, error });
  };
}

// The test runner owns one disposable cache. Standalone test files work the same way.
export function globalSetup() {
  if (process.env.TRIVIUM_SVELTE_CACHE) return;
  const path = mkdtempSync(resolve(tmpdir(), 'trivium-svelte-'));
  process.env.TRIVIUM_SVELTE_CACHE = path;
  process.env.NODE_COMPILE_CACHE = path;
  process.once('exit', () => rmSync(path, { recursive: true, force: true }));
}

export async function compileHeadless(name: string) {
  const file = resolve(process.env.TRIVIUM_SVELTE_CACHE!, encodeURIComponent(name) + '.mjs');
  if (!existsSync(file)) {
    const temp = [file, process.pid, threadId].join('.');
    await fs.writeFile(temp, await compileComponent(name));
    await fs.rename(temp, file);
  }
  return (await import(pathToFileURL(file).href)).default;
}

async function compileComponent(name: string) {
  const { compile, parse } = await runtimeModule('svelte/compiler');
  const filename = resolve(root, 'src/lib/components', `${name}.svelte`);
  let source = await fs.readFile(filename, 'utf8');
  source = source.replace(/import \{ useWorkspace \} from [^;]+;/, 'const useWorkspace=()=>globalThis.__workspace;')
    .replace(/import \{ annotationVersions \} from [^;]+;/, 'const annotationVersions=globalThis.__annotations;')
    .replace(/import (\w+) from ['"][^'"]+\.svelte['"];?/g, 'const $1=class {};');
  const ast = parse(source);
  const names = new Set<string>();
  const mutable = new Set<string>();
  const bindings = (node: any, target: Set<string>) => {
    if (!node) return;
    if (node.type === 'Identifier') target.add(node.name);
    else if (node.type === 'RestElement') bindings(node.argument, target);
    else if (node.type === 'AssignmentPattern') bindings(node.left, target);
    else if (node.type === 'ArrayPattern') node.elements.forEach((item: any) => bindings(item, target));
    else if (node.type === 'ObjectPattern') node.properties.forEach((item: any) => bindings(item.value ?? item.argument, target));
  };
  for (const statement of ast.instance.content.body) {
    const node = statement.type === 'ExportNamedDeclaration' ? statement.declaration : statement;
    if (node?.type === 'VariableDeclaration') {
      for (const declaration of node.declarations) {
        bindings(declaration.id, names);
        if (node.kind !== 'const') bindings(declaration.id, mutable);
      }
    } else if (node?.type === 'FunctionDeclaration' || node?.type === 'ClassDeclaration') names.add(node.id.name);
    else if (node?.type === 'ImportDeclaration' && node.importKind !== 'type') {
      for (const item of node.specifiers) if (item.importKind !== 'type') names.add(item.local.name);
    }
    else if (node?.type === 'LabeledStatement' && node.label.name === '$'
      && node.body.type === 'ExpressionStatement' && node.body.expression.type === 'AssignmentExpression') {
      bindings(node.body.expression.left, names);
      bindings(node.body.expression.left, mutable);
    }
  }
  const stores = (node: any) => {
    if (!node || typeof node !== 'object') return;
    if (node.type === 'Identifier' && /^\$[^$]/.test(node.name)) names.add(node.name);
    for (const value of Object.values(node)) {
      if (Array.isArray(value)) value.forEach(stores);
      else if (value && typeof value === 'object') stores(value);
    }
  };
  stores(ast.instance.content);
  // Expose the component's own reactive state while omitting the browser template.
  let script = source.slice(ast.instance.content.start, ast.instance.content.end);
  for (const statement of [...ast.instance.content.body].reverse()) {
    if (statement.type !== 'ImportDeclaration') continue;
    const start = statement.start - ast.instance.content.start;
    const end = statement.end - ast.instance.content.start;
    // Bare stylesheet imports belong to the omitted browser rendering path.
    if (!statement.specifiers.length && statement.source.value.endsWith('.css')) {
      script = script.slice(0, start) + script.slice(end);
      continue;
    }
    if (statement.source.value !== 'svelte') continue;
    const onMount = statement.specifiers.find((item: any) => item.imported?.name === 'onMount');
    if (!onMount) continue;
    const retained = statement.specifiers.filter((item: any) => item !== onMount)
      .map((item: any) => item.imported.name === item.local.name ? item.local.name : `${item.imported.name} as ${item.local.name}`);
    // Execute mount work by default; an individual test may explicitly defer it.
    const replacement = `import { ${[...retained, 'onMount as __headlessOnMount'].join(', ')} } from 'svelte';
      const ${onMount.local.name} = (callback) => {
        if (globalThis.__headlessSkipOnMount) return;
        __headlessOnMount(() => {
          const recordError = (error) => globalThis.__headlessRecordMountError?.(${JSON.stringify(name)}, error);
          try {
            const result = callback();
            if (result && typeof result.then === 'function') {
              result.then(undefined, recordError);
              return undefined;
            }
            return result;
          } catch (error) {
            recordError(error);
            throw error;
          }
        });
      };`;
    script = script.slice(0, start) + replacement + script.slice(end);
  }
  const allNames = [...names];
  const mutableNames = [...mutable];
  const injected = `${ast.module ? source.slice(ast.module.start, ast.module.end) : ''}<script lang="ts">
    ${script}
    const __headlessNames = new Set(${JSON.stringify(allNames)});
    const __headlessMutable = new Set(${JSON.stringify(mutableNames)});
    export function __capture() { return { ${allNames.join(', ')} }; }
    export function __inject(values) {
      for (const field of Object.keys(values)) {
        if (!__headlessNames.has(field)) throw new Error('Cannot inject unknown state field "' + field + '" into ${name}.');
        if (!__headlessMutable.has(field)) throw new Error('Cannot inject immutable state field "' + field + '" into ${name}.');
      }
      ${mutableNames.map(name => `if (Object.hasOwn(values, ${JSON.stringify(name)})) ${name} = values[${JSON.stringify(name)}];`).join('\n')}
    }
  </script>`;
  let code: string = compile(injected, { filename, generate: 'client', dev: true, accessors: true, css: 'external' }).js.code;
  // This entry point initializes browser node operations, unused without a template.
  code = code.replace(/^import ['"]svelte\/internal\/init-operations['"];\s*/m, '');
  // Rewrite import specifiers only; source text and regex literals stay intact.
  code = code.replace(/((?:^|\n)import(?:\s+[^;]+?\s+from)?\s*)(['"])([^'"]+)\2/g, (_all, prefix, _quote, specifier: string) => {
    const url = specifier.startsWith('.')
      ? pathToFileURL(resolve(dirname(filename), specifier + (extname(specifier) ? '' : '.ts'))).href
      : import.meta.resolve(specifier);
    return prefix + JSON.stringify(url);
  });
  return code;
}

export async function mountHeadless(
  Component: any,
  props: Record<string, unknown> = {},
  options: { onMount?: boolean; inject?: Record<string, unknown> } = {},
) {
  ensureMinimalDom();
  const [{ effect_root }, { flushSync }] = await Promise.all([
    runtimeModule('svelte/internal/client'), runtimeModule('svelte'),
  ]);
  const events: Record<string, Array<(event: unknown) => void>> = {};
  let instance: any;
  const globals = globalThis as any;
  const previousSkip = globals.__headlessSkipOnMount;
  let destroy: () => void;
  try {
    globals.__headlessSkipOnMount = options.onMount === false;
    destroy = effect_root(() => {
      instance = Component(null, { ...props, $$events: events });
      if (options.inject) instance.__inject(options.inject);
    });
  } finally {
    globals.__headlessSkipOnMount = previousSkip;
  }
  flushSync();
  return Object.assign(instance, {
    $capture_state: instance.__capture,
    $inject_state: instance.__inject,
    $set: instance.__inject,
    $destroy: destroy,
    $on(name: string, callback: (event: unknown) => void) {
      (events[name] ??= []).push(callback);
      return () => { events[name] = events[name].filter(listener => listener !== callback); };
    },
  });
}

export async function runSvelteTest(scenario: string) {
  const script = `
    import assert from 'node:assert/strict';
    import { writable } from 'svelte/store';
    import { tick } from 'svelte';
    import { compileHeadless, ensureMinimalDom, mountHeadless } from ${JSON.stringify(import.meta.url)};
    ensureMinimalDom();
    ${scenario}
    await Promise.resolve();
    await new Promise(resolve => setImmediate(resolve));
    const mountError = globalThis.__headlessMountErrors?.[0];
    if (mountError) {
      const detail = mountError.error instanceof Error ? mountError.error : new Error(String(mountError.error));
      throw new Error('onMount(' + mountError.component + ') failed: ' + detail.message, { cause: mountError.error });
    }
    (await import('./src/lib/utils/toast.ts')).clearToasts();
    (await import('node:worker_threads')).parentPort.postMessage('done');
  `;
  globalSetup();
  const worker = new Worker(script, {
    eval: true, execArgv: ['--conditions=browser', '--experimental-strip-types', '--input-type=module'],
    stderr: true,
  });
  let diagnostic = '';
  worker.stderr.setEncoding('utf8').on('data', chunk => { diagnostic += chunk; });
  let finished = false;
  worker.on('message', message => { finished = message === 'done'; });
  const timeout = setTimeout(() => void worker.terminate(), 60_000);
  try {
    const [code] = await once(worker, 'exit');
    assert.equal(code, 0, diagnostic || undefined);
    assert.ok(finished, 'Every lifecycle assertion must finish');
  } finally {
    clearTimeout(timeout);
  }
}
