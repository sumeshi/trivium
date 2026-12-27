/** Real Svelte actions, reactivity, and destruction without mounting browser DOM. */
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { threadId, Worker } from 'node:worker_threads';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import fs from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, extname, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const root = fileURLToPath(new URL('../../', import.meta.url));
// Runtime internals have no public TS contract. Keep that boundary local.
const runtimeModule = (name: string) => import(name);

function ensureEventTarget(target: any) {
  if (typeof target.addEventListener === 'function') return;
  const listeners = new Map<string, Set<(...args: any[]) => void>>();
  target.addEventListener = (name: string, callback: (...args: any[]) => void) => {
    let callbacks = listeners.get(name);
    if (!callbacks) listeners.set(name, callbacks = new Set());
    callbacks.add(callback);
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

/** Small browser surface for mount-time DOM/event setup; no layout or rendering. */
export function ensureMinimalDom() {
  const globals = globalThis as any;
  if (!globals.document) globals.document = {};
  const doc = globals.document;
  ensureEventTarget(doc);
  if (!('activeElement' in doc)) doc.activeElement = null;
  if (!doc.body) doc.body = {};
  if (!('isConnected' in doc.body)) doc.body.isConnected = true;
  ensureEventTarget(doc.body);
  if (!doc.documentElement) doc.documentElement = { isConnected: true, style: {} };
  doc.documentElement.style ??= {};
  doc.documentElement.style.setProperty ??= () => {};
  doc.documentElement.style.removeProperty ??= () => {};
  doc.documentElement.setAttribute ??= () => {};
  doc.documentElement.getAttribute ??= () => null;
  doc.querySelector ??= () => null;
  doc.querySelectorAll ??= () => [];
  if (!globals.window) globals.window = {};
  ensureEventTarget(globals.window);
  globals.window.document = doc;
  for (const name of ['innerWidth', 'innerHeight']) {
    if (!(name in globals)) Object.defineProperty(globals, name, {
      configurable: true,
      get: () => globals.window[name],
      set: value => { globals.window[name] = value; },
    });
  }
  globals.window.innerWidth ??= 1024;
  globals.window.innerHeight ??= 768;
  if (!globals.window.crypto && globals.crypto) globals.window.crypto = globals.crypto;
  if (!globals.HTMLElement) globals.HTMLElement = class HTMLElement {};
  if (!globals.Element) globals.Element = class Element {};
  if (!globals.Node) globals.Node = class Node {};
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

async function componentSource(name: string) {
  const filename = resolve(root, 'src/lib/components', `${name}.svelte`);
  const source = await fs.readFile(filename, 'utf8');
  // The require export loads the compiler as a single bundle on a cache miss.
  const compiler: typeof import('svelte/compiler') = createRequire(import.meta.url)('svelte/compiler');
  return { filename, source, compiler };
}

async function compileComponent(name: string) {
  const { filename, source: original, compiler } = await componentSource(name);
  const source = original.replace(/import \{ useWorkspace \} from [^;]+;/, 'const useWorkspace=()=>globalThis.__workspace;')
    .replace(/import \{ annotationVersions \} from [^;]+;/, 'const annotationVersions=globalThis.__annotations;')
    .replace(/import (\w+) from ['"][^'"]+\.svelte['"];?/g, 'const $1=class {};');
  const ast = compiler.parse(source);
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
      const ${onMount.local.name} = (callback) => { if (!globalThis.__headlessSkipOnMount) __headlessOnMount(callback); };`;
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
  let code = compiler.compile(injected, { filename, generate: 'client', dev: true, accessors: true, css: 'external' }).js.code;
  // This entry point initializes browser node operations, unused without a template.
  code = code.replace(/^import ['"]svelte\/internal\/init-operations['"];\s*/m, '');
  return resolveImports(code, filename, 'client');
}

export async function renderTemplate(name: string, prepare = (source: string) => source) {
  const { filename, source, compiler } = await componentSource(name);
  const { render } = await import('svelte/server');
  const { js } = compiler.compile(prepare(source), { filename, generate: 'server', css: 'external' });
  const code = resolveImports(js.code, filename, 'server');
  const { default: Component } = await import('data:text/javascript;base64,' + Buffer.from(code).toString('base64'));
  return (props: Record<string, unknown>) => render(Component, { props }).body;
}

function resolveImports(code: string, filename: string, target: 'client' | 'server') {
  // Rewrite import specifiers only; source text and regex literals stay intact.
  return code.replace(/((?:^|\n)import(?:\s+[^;]+?\s+from)?\s*)(['"])([^'"]+)\2/g, (_all, prefix, _quote, specifier: string) => {
    if (target === 'server' && specifier === 'svelte') {
      return prefix + JSON.stringify(new URL('./src/index-server.js', import.meta.resolve('svelte/package.json')).href);
    }
    const url = specifier.startsWith('.')
      ? pathToFileURL(resolve(dirname(filename), specifier + (extname(specifier) ? '' : '.ts'))).href
      : import.meta.resolve(specifier);
    return prefix + JSON.stringify(url);
  });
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
    import { compileHeadless, ensureMinimalDom, mountHeadless, renderTemplate } from ${JSON.stringify(import.meta.url)};
    ensureMinimalDom();
    ${scenario}
    // Let rejected mount callbacks reach the worker before reporting success.
    await new Promise(resolve => setImmediate(resolve));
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
