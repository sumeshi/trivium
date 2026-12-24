import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('date/time preview uses the latest draft and a failed Apply retains it', () => runSvelteTest(String.raw`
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
const dialog=await mountHeadless(Dialog,{...props,initialPattern:null});
let closed=0;
dialog.$on('close',()=>closed++);
assert.equal(dialog.$capture_state().mode,'auto');
assert.equal(dialog.$capture_state().active,true,'mount activates preview work');
await tick();runPreview();
assert.deepEqual(previews[0].args.slice(0,3),[projectId,columnId,null]);
assert.equal(typeof previews[0].args[3],'string');
const firstPreviewId=previews[0].args[3];

dialog.$inject_state({mode:'custom',pattern:'dd/'});await tick();
assert.deepEqual(cancelled,[firstPreviewId],'changing the draft cancels the queued native preview');
const pattern='dd/MM/yyyy HH:mm:ss';
dialog.$inject_state({pattern});await tick();runPreview();
assert.equal(previews.length,2);
assert.deepEqual(previews[1].args.slice(0,3),[projectId,columnId,pattern]);
assert.notEqual(previews[1].args[3],firstPreviewId);
await dialog.$capture_state().submit();
assert.equal(saves.length,0,'Apply stays disabled while the preview is pending');
const samples=[{text:'04/12/2026 10:03:28',iso:'2026-12-04T10:03:28Z'},{text:'unknown',iso:null}];
previews[1].resolve({samples});await settlePreview();
previews[0].resolve({samples:[{text:'old Auto result',iso:null}]});await settlePreview();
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
assert.deepEqual(previews[2].args.slice(0,3),[projectId,columnId,null]);
await saved.$capture_state().submit();
assert.equal(saves.length,1,'Apply stays disabled while Auto preview is pending');
previews[2].resolve({samples:[]});await settlePreview();
applying=saved.$capture_state().submit();
assert.deepEqual(saves[1].args,[{projectId,columnId,pattern:null,expected:pattern}]);
saves[1].resolve();await applying;
assert.equal(closed,1);
saved.$destroy();

const bad=await mountHeadless(Dialog,{...props,initialPattern:'bad'});
bad.$on('close',()=>closed++);
bad.$inject_state({active:true});await tick();runPreview();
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
bad.$inject_state({pattern:'yyyy'});await tick();runPreview();
const validPreview=previews[previews.length-1];
assert.deepEqual(validPreview.args.slice(0,3),[projectId,columnId,'yyyy']);
validPreview.resolve({samples:[]});await settlePreview();
const allowed=bad.$capture_state().submit();
assert.equal(saves.length,3,'a completed valid preview enables Apply');
assert.deepEqual(saves[2].args,[{projectId,columnId,pattern:'yyyy',expected:'bad'}]);
saves[2].resolve();await allowed;
assert.equal(closed,2);
bad.$destroy();

const pending=await mountHeadless(Dialog,{...props,initialPattern:null});
await tick();runPreview();
const last=previews.at(-1);
globalThis.__workspace.backend.set(null);
pending.$destroy();
assert.deepEqual(cancelled,[firstPreviewId,last.args[3]],'dispose cancels the outstanding preview on its original backend');
last.reject(Error('Cancelled.'));
`));
