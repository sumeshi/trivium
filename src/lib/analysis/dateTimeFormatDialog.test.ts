import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const setup = String.raw`
const timers=new Map();
globalThis.setTimeout=callback=>{
 const id=Symbol();timers.set(id,callback);return id;
};
globalThis.clearTimeout=id=>timers.delete(id);
const settlePreview=()=>new Promise(resolve=>setImmediate(resolve));
const runPreview=()=>{
 assert.equal(timers.size,1,'only the most recent draft remains queued');
 const [[id,callback]]=timers;timers.delete(id);callback();
};
const previews=[],saves=[],cancelled=[];
const hold=(calls,args)=>new Promise((resolve,reject)=>calls.push({args,resolve,reject}));
const projectId='project',columnId='c1';
const {createOwnedRequests}=await import('./src/lib/workspace/requests.ts');
globalThis.__workspace={createReadScope:createOwnedRequests,backend:writable({previewDateTimeFormat:(...args)=>hold(previews,args),
 cancelRequest:async id=>{cancelled.push(id);return 1;}})};
const Dialog=await compileHeadless('table/DateTimeFormatDialog');
const props={projectId,columnId,label:'Timestamp',saveDateTimeFormat:(...args)=>hold(saves,args)};
`;

test('date/time preview uses the latest draft and a failed Apply retains it', () => runSvelteTest(setup + String.raw`
const dialog=await mountHeadless(Dialog,{...props,initialPattern:null});
let closed=0;
dialog.$on('close',()=>closed++);
assert.equal(dialog.$capture_state().mode,'auto');
assert.equal(dialog.$capture_state().active,true,'mount activates preview work');
await tick();
assert.deepEqual(previews[0].args.slice(0,3),[projectId,columnId,null]);
assert.equal(typeof previews[0].args[3],'string');

dialog.$inject_state({mode:'custom',pattern:'dd/'});await tick();
assert.deepEqual(cancelled,[],'editing does not restart a pending source read');
const pattern='dd/MM/yyyy HH:mm:ss';
const samples=[{text:'04/12/2026 10:03:28',iso:'2026-12-04T10:03:28Z'},{text:'unknown',iso:null}];
const raw=samples.map(s=>({...s,iso:null}));
previews[0].resolve({samples:raw});await settlePreview();runPreview();
assert.deepEqual(dialog.$capture_state().samples,raw);
dialog.$inject_state({pattern});await tick();runPreview();
assert.deepEqual(previews[2].args,[projectId,columnId,pattern,undefined,raw.map(s=>s.text)]);
await dialog.$capture_state().submit();
assert.equal(saves.length,0,'Apply stays disabled while the preview is pending');
previews[2].resolve({samples});await settlePreview();
previews[1].resolve({samples:raw,error:'Incomplete format'});await settlePreview();
assert.deepEqual(dialog.$capture_state().samples,samples);
assert.equal(dialog.$capture_state().canApply,true);
dialog.$inject_state({pattern:'dd/MM/yyy'});await tick();
assert.equal(dialog.$capture_state().canApply,false,'an edit immediately hides stale results');
runPreview();
previews[3].resolve({samples:raw,error:'Unknown format token: yyy.'});await settlePreview();
assert.equal(dialog.$capture_state().canApply,false);
assert.deepEqual(dialog.$capture_state().samples,raw);
dialog.$inject_state({pattern:''});await tick();
assert.deepEqual(dialog.$capture_state().samples,raw);
assert.equal(dialog.$capture_state().canApply,false);
dialog.$inject_state({pattern});await tick();runPreview();
previews.at(-1).resolve({samples});await settlePreview();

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
saved.$inject_state({mode:'auto'});await tick();
assert.deepEqual(previews.at(-1).args.slice(0,3),[projectId,columnId,null]);
await saved.$capture_state().submit();
assert.equal(saves.length,1,'Apply stays disabled while Auto preview is pending');
previews.at(-1).resolve({samples:[]});await settlePreview();
applying=saved.$capture_state().submit();
assert.deepEqual(saves[1].args,[{projectId,columnId,pattern:null,expected:pattern}]);
saves[1].resolve();await applying;
assert.equal(closed,1);
saved.$destroy();

const bad=await mountHeadless(Dialog,{...props,initialPattern:'bad'});
bad.$on('close',()=>closed++);
previews.at(-1).resolve({samples:raw});await settlePreview();runPreview();
const badPreview=previews[previews.length-1];
assert.deepEqual(badPreview.args.slice(0,3),[projectId,columnId,'bad']);
await bad.$capture_state().submit();
assert.equal(saves.length,2,'pending invalid pattern cannot apply');
badPreview.reject(new Error('Enter a valid date/time format.'));await settlePreview();
assert.equal(bad.$capture_state().previewing,false);
assert.equal(bad.$capture_state().previewError,'Enter a valid date/time format.');
await bad.$capture_state().submit();
assert.equal(saves.length,2,'preview error blocks Apply');
bad.$inject_state({mode:'custom',pattern:''});await tick();
await bad.$capture_state().submit();
assert.equal(saves.length,2,'empty pattern blocks Apply');
bad.$inject_state({pattern:'yyMMdd'});await tick();runPreview();
const validPreview=previews[previews.length-1];
assert.deepEqual(validPreview.args.slice(0,3),[projectId,columnId,'yyMMdd']);
validPreview.resolve({samples:[]});await settlePreview();
const allowed=bad.$capture_state().submit();
assert.equal(saves.length,3,'a completed valid preview enables Apply');
assert.deepEqual(saves[2].args,[{projectId,columnId,pattern:'yyMMdd',expected:'bad'}]);
saves[2].resolve();await allowed;
assert.equal(closed,2);
bad.$destroy();

const pending=await mountHeadless(Dialog,{...props,initialPattern:null});
await tick();
const last=previews.at(-1);
globalThis.__workspace.backend.set(null);
pending.$destroy();
assert.deepEqual(cancelled,[last.args[3]],'dispose cancels the outstanding preview on its original backend');
last.reject(Error('Cancelled.'));
`));

test('Unix and yearless syslog modes restore and apply only the reviewed interpretation', () => runSvelteTest(setup + String.raw`
for (const unit of ['unix','unix_ms','unix_us','unix_ns']) {
 const saved=await mountHeadless(Dialog,{...props,initialPattern:unit});
 assert.equal(saved.$capture_state().mode,unit);
 assert.equal(saved.hasUnsavedChanges(),false);
 previews.at(-1).resolve({samples:[]});await settlePreview();runPreview();
 assert.equal(previews.at(-1).args[2],unit);
 previews.at(-1).resolve({samples:[]});await settlePreview();
 saved.$destroy();
}

const dialog=await mountHeadless(Dialog,{...props,initialPattern:'unix'});
const raw=[{text:'Jan  1 00:00:05',iso:null}];
previews.at(-1).resolve({samples:raw});await settlePreview();
dialog.$inject_state({mode:'syslog'});await tick();
assert.equal(dialog.$capture_state().startMonth,'');
assert.equal(timers.size,0);
await dialog.$capture_state().submit();
assert.equal(saves.length,0,'yearless logs require an explicit start month');
dialog.$inject_state({startMonth:'2025-12'});await tick();runPreview();
const pattern='syslog:2025-12';
assert.deepEqual(previews.at(-1).args,[projectId,columnId,pattern,undefined,[raw[0].text]]);
previews.at(-1).resolve({samples:[{...raw[0],iso:'2026-01-01T00:00:05Z'}]});await settlePreview();
const applying=dialog.$capture_state().submit();
assert.deepEqual(saves[0].args,[{projectId,columnId,pattern,expected:'unix'}]);
saves[0].resolve();await applying;
dialog.$destroy();

const restored=await mountHeadless(Dialog,{...props,initialPattern:pattern});
assert.equal(restored.$capture_state().mode,'syslog');
assert.equal(restored.$capture_state().startMonth,'2025-12');
assert.equal(restored.hasUnsavedChanges(),false);
restored.$destroy();
`));
