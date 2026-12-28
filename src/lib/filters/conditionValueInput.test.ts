import assert from "node:assert/strict";
import test from "node:test";
import { conditionValues } from "../stores/condition.ts";
import { conditionValueHelp, createConditionValueChecker } from "./conditionValueInput.ts";
import type { ConditionValueCheckResult, ConditionValueCheckState } from "./conditionValueInput.ts";
import type { EditorCondition } from "../stores/condition.ts";
import { runSvelteTest } from "../../../tests/ui/headlessSvelte.ts";

const row = (patch: Partial<EditorCondition>): EditorCondition => ({
  type: "condition", id: "row", column: "ts", op: "ge", value: "", negated: false, ...patch,
});
const response = (valid: boolean): ConditionValueCheckResult => ({ valid, hint: null, values: [] });
const flush = async () => { for (let i = 0; i < 4; i++) await Promise.resolve(); };
test("validation consumes the exact query values without rounding or splitting exact source cells", () => {
  const source = "2026-11-12T09:30:00.123456789+09:00";
  assert.deepEqual(conditionValues(row({ value: source })), [source]);
  assert.deepEqual(conditionValues(row({ value: "18446744073709551615" })), ["18446744073709551615"]);
  assert.deepEqual(conditionValues(row({ op: "in", value: "a,b", exact: true })), ["a,b"]);
  assert.deepEqual(conditionValues(row({ op: "in", value: "a,b", sourceValues: ["a,b"] })), ["a,b"]);
  assert.deepEqual(conditionValues(row({ op: "in", value: " a, b , ,c" })), ["a", "b", "c"]);
});

test("value hints distinguish exact text from ordered datetime and numeric comparisons", () => {
  assert.match(conditionValueHelp("datetime", "eq").hint, /Exact text comparison/);
  assert.match(conditionValueHelp("datetime", "ge").hint, /9 fractional digits/);
  assert.match(conditionValueHelp("datetime", "ge").hint, /date-only/);
  assert.match(conditionValueHelp("string", "in", true).hint, /commas are part of it/);
  assert.match(conditionValueHelp("float", "ge").hint, /decimals and exponents/);
  assert.match(conditionValueHelp("int", "lt").hint, /keep their precision/);
});

test("changing column/operator/value cannot publish an old parser response", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const old = Promise.withResolvers<ConditionValueCheckResult>();
  const current = Promise.withResolvers<ConditionValueCheckResult>();
  const published: ConditionValueCheckState[] = [];
  const seen: string[][] = [];
  const checker = createConditionValueChecker({ delay: 0, publish: (state) => published.push(state),
    validate: (input) => { seen.push(input.values); return input.kind === "datetime" ? old.promise : current.promise; } });
  const values = ["2026-11-12T09:30:00.123456789Z"];
  checker.schedule({ kind: "datetime", op: "ge", values });
  values[0] = "caller mutated";
  t.mock.timers.tick(1);
  await flush();
  checker.schedule({ kind: "int", op: "gt", values: ["18446744073709551615"] });
  t.mock.timers.tick(1);
  await flush();
  current.resolve(response(true)); await flush();
  old.resolve(response(false)); await flush();
  assert.deepEqual(seen[0], ["2026-11-12T09:30:00.123456789Z"]);
  assert.deepEqual(published.filter((state) => state.status === "checked"), [{ status: "checked", result: response(true) }]);
  checker.dispose();
});

test("closing the editor prevents late failures and cancels pending debounce work", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const held = Promise.withResolvers<ConditionValueCheckResult>();
  const published: ConditionValueCheckState[] = [];
  let calls = 0;
  const checker = createConditionValueChecker({ delay: 0, publish: (state) => published.push(state), validate: () => { calls += 1; return held.promise; } });
  checker.schedule({ kind: "datetime", op: "ge", values: ["bad"] });
  t.mock.timers.tick(1); await flush();
  assert.equal(calls, 1);
  checker.dispose(); held.reject(new Error("late parser failure")); await flush();
  assert.deepEqual(published, [{ status: "checking" }]);
  checker.schedule({ kind: "int", op: "gt", values: ["1"] });
  t.mock.timers.tick(1); await flush();
  assert.equal(calls, 1);
});


test("rapid typing checks only the latest value and disposal cancels pending debounce", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const seen: string[][] = [];
  const checker = createConditionValueChecker({ delay: 10, publish: () => {}, validate: async (input) => { seen.push(input.values); return response(true); } });
  checker.schedule({ kind: "string", op: "regex", values: ["cancelled"] });
  checker.schedule({ kind: "string", op: "eq", values: [""] });
  t.mock.timers.tick(10); await flush();
  assert.deepEqual(seen, []);
  checker.schedule({ kind: "datetime", op: "ge", values: ["2026-"] });
  checker.schedule({ kind: "datetime", op: "ge", values: ["2026-11-12T00:00:00.123456789Z"] });
  t.mock.timers.tick(9); await flush();
  assert.deepEqual(seen, []);
  t.mock.timers.tick(1); await flush();
  assert.deepEqual(seen, [["2026-11-12T00:00:00.123456789Z"]]);
  checker.schedule({ kind: "datetime", op: "ge", values: ["not sent after close"] });
  checker.dispose();
  t.mock.timers.tick(100); await flush();
  assert.equal(seen.length, 1);
});

test("the value control keeps successful checks quiet, help on hover and actual errors visible", () => runSvelteTest(String.raw`
const projectDetail=writable({project:{meta:{id:'case'}},column_kinds:{timestamp:'datetime',number:'float',text:'string'}});
const calls=[];
const backend=writable({validateConditionValues:request=>new Promise((resolve,reject)=>calls.push({request,resolve,reject}))});
const timers=new Map();let nextTimer=0;
globalThis.setTimeout=(callback,delay=0)=>{const id=++nextTimer;timers.set(id,{callback,delay});return id;};
globalThis.clearTimeout=id=>timers.delete(id);
const runTimers=()=>{const scheduled=[...timers.values()];timers.clear();for(const timer of scheduled)timer.callback();};
globalThis.__workspace={backend,projectDetail,patchCondition(){}};
const Control=await compileHeadless('filters/ConditionValueInput');
const node=(column,op,value)=>({type:'condition',id:'rule',column,op,value,negated:false});
const control=await mountHeadless(Control,{node:node('timestamp','ge','2026-11-20T00:00:00.123456789Z')});
const flush=async()=>{await Promise.resolve();await tick();};
const check=async()=>{runTimers();await flush();};
for(const [column,op,value,hint] of [
 ['timestamp','ge','2026-11-20T00:00:00.123456789Z','9 fractional digits'],
 ['number','ge','1.5','decimals and exponents'],
 ['text','regex','(?i)error','Regular expression (Rust syntax)'],
 ['text','kind','string','source type'],
]){
 control.$set({node:node(column,op,value)});await flush();
 assert.equal(control.$capture_state().checkMessage,'','pending checks must not add a text row');
 assert.match(control.$capture_state().inputHint,/Checking format/);
 await check();
 calls.at(-1).resolve({valid:true,hint:'Parser detail on hover.',values:[{valid:true,error:null,parsedNanos:null}]});
 await flush();
 const state=control.$capture_state();
 assert.equal(state.checkMessage,'','successful datetime, number and regex checks need no visible acknowledgement');
 assert.equal(state.invalid,false);
 assert.ok(state.inputHint.includes(hint));
 assert.match(state.inputHint,/Parser detail on hover/);
 assert.doesNotMatch(state.inputHint,/accepted\./);
}
control.$set({node:node('text','in',', ')});await flush();await check();
assert.deepEqual(calls.at(-1).request.values,[]);
calls.at(-1).resolve({valid:false,hint:'Enter at least one condition value.',values:[]});
await flush();assert.match(control.$capture_state().checkMessage,/at least one/);
const checked=calls.length;
const single={...node('text','in','alice,bob'),sourceValues:['alice,bob']};
control.$set({node:single});await flush();await check();
assert.equal(control.$capture_state().checkMessage,'');
assert.match(control.$capture_state().inputHint,/commas are part of it/);
control.$set({node:node('text','in','alice,bob')});await flush();await check();
assert.match(control.$capture_state().inputHint,/Comma-separated/);
const sourceValues=Array.from({length:100},(_,i)=>'saved-'+i);
control.$set({node:{...node('text','in',sourceValues.join(',')),sourceValues}});await flush();await check();
const saved=control.$capture_state();
assert.match(saved.inputHint,/100 values.*Editing replaces this list/);
assert.ok(!saved.inputHint.includes('saved-99'));
assert.equal(saved.checkedKey,'');
assert.deepEqual(saved.node.sourceValues,sourceValues);
for(const op of ['eq','ne','contains','startsWith','endsWith']){
 control.$set({node:node('text',op,'value')});await flush();await check();
 assert.doesNotMatch(control.$capture_state().inputHint,/Checking format/);
}
assert.equal(calls.length,checked,'literal comparisons need no parser call');
control.$set({node:node('timestamp','ge','bad-date')});await flush();await check();
calls.at(-1).resolve({valid:false,hint:'Use an ISO timestamp.',values:[{valid:false,error:'Invalid timestamp.',parsedNanos:null}]});
await flush();
assert.equal(control.$capture_state().checkMessage,'Invalid timestamp.');
assert.equal(control.$capture_state().invalid,true);
projectDetail.update(detail=>({...detail,project:{meta:{id:'case',datetime_formats:{timestamp:'unix_ms'}}}}));
control.$set({node:node('timestamp','ge','1767225598012')});await flush();await check();
assert.equal(calls.at(-1).request.kind,'string');
assert.match(control.$capture_state().inputHint,/exact numbers or timestamps/);
control.$set({node:node('text','contains','')});await flush();
calls.at(-1).resolve({valid:false,hint:'Late result',values:[]});await flush();
assert.equal(control.$capture_state().checkMessage,'');
assert.match(control.$capture_state().inputHint,/Enter text to apply this rule/);
control.$destroy();
`));
