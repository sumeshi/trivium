import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('date/time preview uses the latest draft and a failed Apply retains it', () => runSvelteTest(String.raw`
const timers=new Map();
globalThis.setTimeout=callback=>{
 const id=Symbol();timers.set(id,callback);return id;
};
globalThis.clearTimeout=id=>timers.delete(id);
const runPreview=()=>{
 assert.equal(timers.size,1,'only the most recent draft remains queued');
 const [[id,callback]]=timers;timers.delete(id);callback();
};
const previews=[],saves=[];
const hold=(calls,args)=>new Promise((resolve,reject)=>calls.push({args,resolve,reject}));
const projectId='project',columnId='c1';
globalThis.__workspace={backend:writable({previewDateTimeFormat:(...args)=>hold(previews,args)})};
const Dialog=await compileHeadless('table/DateTimeFormatDialog');
const props={projectId,columnId,label:'Timestamp',saveDateTimeFormat:(...args)=>hold(saves,args)};
const dialog=await mountHeadless(Dialog,{...props,initialPattern:null});
let closed=0;
dialog.$on('close',()=>closed++);
assert.equal(dialog.$capture_state().mode,'auto');
assert.equal(dialog.$capture_state().active,true,'mount activates preview work');
await tick();runPreview();
assert.deepEqual(previews[0].args,[projectId,columnId,null]);

dialog.$inject_state({mode:'custom',pattern:'dd/'});await tick();
const pattern='dd/MM/yyyy HH:mm:ss';
dialog.$inject_state({pattern});await tick();runPreview();
assert.equal(previews.length,2);
assert.deepEqual(previews[1].args,[projectId,columnId,pattern]);
const samples=[{text:'04/12/2026 10:03:28',iso:'2026-12-04T10:03:28Z'},{text:'unknown',iso:null}];
previews[1].resolve({samples});await tick();
previews[0].resolve({samples:[{text:'old Auto result',iso:null}]});await tick();
assert.deepEqual(dialog.$capture_state().samples,samples);

let applying=dialog.$capture_state().submit();
assert.deepEqual(saves[0].args,[{projectId,columnId,pattern,expected:null}]);
dialog.$capture_state().cancel();
assert.equal(closed,0,'the accepted save retains dialog ownership');
saves[0].reject(new Error('Could not write settings.'));await applying;
assert.equal(closed,0);
assert.equal(dialog.$capture_state().saveError,'Could not write settings.');
assert.equal(dialog.$capture_state().pattern,pattern);
assert.equal(dialog.$capture_state().saving,false);
dialog.$destroy();

const saved=await mountHeadless(Dialog,{...props,initialPattern:pattern});
saved.$on('close',()=>closed++);
assert.equal(saved.$capture_state().mode,'custom');
assert.equal(saved.$capture_state().pattern,pattern);
saved.$inject_state({mode:'auto'});await tick();runPreview();
assert.deepEqual(previews[2].args,[projectId,columnId,null]);
applying=saved.$capture_state().submit();
assert.deepEqual(saves[1].args,[{projectId,columnId,pattern:null,expected:pattern}]);
saves[1].resolve();await applying;
assert.equal(closed,1);
previews[2].reject(new Error('Late preview'));await tick();
assert.equal(saved.$capture_state().previewError,'');
saved.$destroy();
`));
