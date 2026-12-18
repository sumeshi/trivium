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
    // Defer browser setup while real onDestroy hooks and reactive work still execute.
    const replacement = `${retained.length ? `import { ${retained.join(',')} } from 'svelte';` : ''}
      const ${onMount.local.name} = () => {};`;
    script = script.slice(0, start) + replacement + script.slice(end);
  }
  const instrumented = `${ast.module ? source.slice(ast.module.start, ast.module.end) : ''}<script lang="ts">
    ${script}
    export function __capture() { return { ${[...names].join(',')} }; }
    export function __inject(values) { ${[...mutable].map(name => `if (Object.hasOwn(values, ${JSON.stringify(name)})) ${name} = values[${JSON.stringify(name)}];`).join('\n')} }
  </script>`;
  let code: string = compile(instrumented, { filename, generate: 'client', dev: true, accessors: true, css: 'external' }).js.code;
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

export async function mountHeadless(Component: any, props: Record<string, unknown> = {}) {
  const [{ effect_root }, { flushSync }] = await Promise.all([
    runtimeModule('svelte/internal/client'), runtimeModule('svelte'),
  ]);
  const events: Record<string, Array<(event: unknown) => void>> = {};
  let instance: any;
  const destroy = effect_root(() => { instance = Component(null, { ...props, $$events: events }); });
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
    import { compileHeadless, mountHeadless } from ${JSON.stringify(import.meta.url)};
    globalThis.document={dispatchEvent:()=>true};
    ${scenario}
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
