import { test } from 'node:test';
import { runSvelteTest } from '../../tests/ui/headlessSvelte.ts';

test('headless state injection rejects unknown and immutable fields by name', () => runSvelteTest(String.raw`
const Icon = await compileHeadless('Icon');
const icon = await mountHeadless(Icon, { name: 'close' });
assert.throws(() => icon.$inject_state({ missing: 1 }), /Cannot inject unknown state field "missing" into Icon\./);
assert.throws(() => icon.$inject_state({ widths: {} }), /Cannot inject immutable state field "widths" into Icon\./);
assert.throws(() => icon.$set({ missing: 1 }), /Cannot inject unknown state field "missing" into Icon\./);
assert.equal(icon.$capture_state().size, 15, 'a rejected injection must not partially apply');
icon.$inject_state({ size: 20 });
icon.$set({ name: 'edit' });
assert.equal(icon.$capture_state().size, 20);
assert.equal(icon.$capture_state().name, 'edit');
icon.$destroy();
`));
