import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

const fixture = String.raw`
const {get}=await import('svelte/store');
globalThis.document={dispatchEvent:()=>true,activeElement:null};
globalThis.HTMLElement=class {};
const {createWorkspaceState}=await import('./src/lib/workspace/state.ts');
const {normalizeRow}=await import('./src/lib/table/state.ts');
const Dialog=await compileHeadless('table/ExpandedCellDialog');
const projectId='bookmark-case';
const baseline={row_index:0,cells:{c1:{text:'row',kind:'string',truncated:false,length:3}},flag:'',memo:'',tags:[],bookmarked:false};
const normalizeResponse=()=>({c1:{text:'row',kind:'string',truncated:false,length:3}});
function setup(updateFlag){
 const errors=[];
 const workspace=createWorkspaceState(message=>errors.push(message));
 workspace.projectDetail.set({project:{meta:{id:projectId,source_file_name:'bookmarks.csv'}},columns:['c1']});
 workspace.currentProjectId.set(projectId);
 workspace.backend.set({
  updateFlag,
  getRowCells:async()=>normalizeResponse(),
  locateProjectRow:async()=>({position:0,annotation_revision:0,total_rows:1,total_filtered_rows:1}),
  queryProjectRows:async()=>({offset:0,rows:[],total_rows:1,total_filtered_rows:1,annotated_total:0,annotated_filtered:0,annotation_revision:0}),
 });
 workspace.observeAnnotations({ revision: 0 });
 workspace.registerLoadedPage(0,0,[normalizeRow({...baseline})]);
 globalThis.__workspace={...workspace,
  createReadScope:()=>({run:(_key,_api,work)=>work('detail-owner'),cancelAll(){},dispose(){}}),
 };
 workspace.openCell(projectId,'c1',get(workspace.rowsCache).get(0));
 return {workspace,errors};
}
`;

test('a bookmark save failure after closing row details notifies and rolls back for retry', () => runSvelteTest(fixture + String.raw`
const calls=[];
const {workspace,errors}=setup(()=>new Promise((resolve,reject)=>calls.push({resolve,reject})));
const dialog=await mountHeadless(Dialog);
await tick();
const notices=[];
dialog.$on('notify',event=>notices.push(event.detail));
try {
 const saving=dialog.$capture_state().toggleBookmark();
 assert.equal(get(workspace.rowsCache).get(0)?.bookmarked,true);
 dialog.$capture_state().closeCell();
 await tick();
 calls[0].reject(new Error('Disk full.'));
 await saving;
 assert.deepEqual(errors,['Could not save bookmark for bookmarks.csv. Disk full.']);
 assert.deepEqual(notices,[],'the workspace reports detached failures without a duplicate component event');
 assert.equal(get(workspace.rowsCache).get(0)?.bookmarked,false);

 workspace.openCell(projectId,'c1',get(workspace.rowsCache).get(0));
 await tick();
 const retry=dialog.$capture_state().toggleBookmark();
 assert.equal(get(workspace.expandedCell)?.row.bookmarked,true);
 calls[1].resolve({entry:{flag:'',memo:'',tags:[],bookmarked:true},revision:1,changed:true,flaggedRecords:0});
 await retry;
 assert.equal(get(workspace.rowsCache).get(0)?.bookmarked,true);
 assert.equal(get(workspace.expandedCell)?.row.bookmarked,true);
 assert.deepEqual(errors,['Could not save bookmark for bookmarks.csv. Disk full.']);
} finally {
 dialog.$destroy();
 workspace.dispose();
}
`));

test('a bookmark save failure after closing the tab notifies and can be retried in a reopened tab', () => runSvelteTest(fixture + String.raw`
let rejectSave;
const {workspace,errors}=setup(()=>new Promise((resolve,reject)=>{rejectSave=reject;}));
const dialog=await mountHeadless(Dialog);
await tick();
const saving=dialog.$capture_state().toggleBookmark();
dialog.$destroy();
workspace.dispose();
rejectSave(new Error('Disk full.'));
await saving;
assert.deepEqual(errors,['Could not save bookmark for bookmarks.csv. Disk full.']);

const {workspace:reopenedWorkspace,errors:reopenedErrors}=setup(async()=>
 ({entry:{flag:'',memo:'',tags:[],bookmarked:true},revision:1,changed:true,flaggedRecords:0}));
const reopened=await mountHeadless(Dialog);
await tick();
try {
 await reopened.$capture_state().toggleBookmark();
 assert.equal(get(reopenedWorkspace.rowsCache).get(0)?.bookmarked,true);
 assert.equal(get(reopenedWorkspace.expandedCell)?.row.bookmarked,true);
 assert.deepEqual(reopenedErrors,[]);
} finally {
 reopened.$destroy();
 reopenedWorkspace.dispose();
}
`));
