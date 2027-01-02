"""The native observers read each IPC body once and hold the decoded value."""
import json
import shutil
import subprocess
import unittest

from fixture_cleanup import PROJECT_WRITES
from row_navigation import WebView
from workspace_ui import WorkspaceView


def instrument_source(owner):
    class Capture:
        def script(self, source):
            self.source = source
            return True
    capture = Capture()
    owner.instrument(capture)
    return capture.source


@unittest.skipUnless(shutil.which("node"), "Observer semantics require the repository's Node runtime")
class IpcObservationTests(unittest.TestCase):
    def check(self, owner, body):
        source = instrument_source(owner)
        driver = r"""
const assert=require('node:assert/strict'),input=JSON.parse(require('node:fs').readFileSync(0,'utf8'));
global.window=global;global.addEventListener=()=>{};
let reads=0,calls=0,status='ok',failure=null;
let value={rows:[{row_index:7,cells:{time:'2024-01-01T00:00:00.123456789Z'}}],total_rows:9,total_filtered_rows:9,position:7};
global.fetch=async()=>{
 calls++;if(failure)throw failure;
 if(status==='http')return new Response('private error',{status:500});
 const response=new Response(JSON.stringify(value),{headers:{'Tauri-Response':status}}),json=response.json.bind(response);
 response.clone=()=>{throw Error('An IPC response must not be cloned');};
 response.json=(...args)=>{reads++;return json(...args);};return response;
};
new Function(input.source)();
const call=(name,payload={projectId:'p1'})=>fetch(`ipc://localhost/${name}`,{body:JSON.stringify({payload})});
const tick=()=>new Promise(resolve=>setImmediate(resolve));
(async()=>{__BODY__})().then(()=>console.log('OBSERVATION_COMPLETE'),error=>{console.error(error);process.exitCode=1;});
""".replace("__BODY__", body)
        completed = subprocess.run([shutil.which("node"), "-e", driver],
                                   input=json.dumps({"source": source}), text=True,
                                   capture_output=True, timeout=15)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertEqual(completed.stdout.strip(), "OBSERVATION_COMPLETE", "Every asynchronous assertion must finish")

    def workspace_cursor_api(self):
        class Capture:
            def script(self, source, *args):
                return source
            read_only_script = script
        checkpoint = WorkspaceView.checkpoint(Capture())
        trace = WorkspaceView.trace(Capture(), after=0)
        diagnostics = WorkspaceView.diagnostics(Capture())
        pending = WorkspaceView.has_pending_writes(Capture(), "")
        applied = WorkspaceView.latest_applied_query(Capture())
        return (f"const checkpoint=new Function({json.dumps(checkpoint)});"
                f"const trace=after=>new Function({json.dumps(trace)})(after);"
                f"const writing=new Function({json.dumps(pending)});"
                f"const applied=new Function({json.dumps(applied)});"
                f"const diagnostics=new Function({json.dumps(diagnostics)});\n")

    def test_picker_replies_are_single_use_and_match_the_native_result_shape(self):
        replies = []

        class Capture:
            def script(self, source, *args):
                replies.append([source, args])
                return True
        web = Capture()
        WorkspaceView.picker_reply(web, "theme", "one.json")
        WorkspaceView.picker_reply(web, "data", "a.csv", "b.csv")
        WorkspaceView.picker_reply(web, "data")
        WorkspaceView.picker_reply(web, "project", "out.csv", save=True)
        self.check(WorkspaceView, f"const replies={json.dumps(replies)};" + r"""
const stage=i=>new Function(replies[i][0])(...replies[i][1]);
const pick=(kind,command='choose_import_files')=>fetch('ipc://localhost/'+command,{body:JSON.stringify({kind})});
assert.equal(stage(0),true);
assert.equal(stage(1),false);
assert.throws(()=>pick('data'),/Unexpected file picker/);
assert.deepEqual(await(await pick('theme')).json(),['one.json']);
stage(1);assert.deepEqual(await(await pick('data')).json(),['a.csv','b.csv']);
stage(2);assert.equal(await(await pick('data')).json(),null);
stage(3);assert.equal(await(await pick('project','choose_save_destination')).json(),'out.csv');
assert.equal(calls,0);
await(await pick('data')).json();
assert.equal(calls,1);
""")

    def test_workspace_query_waits_for_the_latest_request_even_if_an_older_one_succeeded(self):
        self.check(WorkspaceView, self.workspace_cursor_api() + r"""
const request={projectId:'p1',searchColumns:[],flagFilter:[]};
await(await call('query_project_rows',request)).json();
const next={...request,search:'keep'};
const pending=await call('query_project_rows',next);
assert.equal(applied(),null);
await pending.json();
await(await call('query_project_rows',{projectId:'p1'})).json();
assert.deepEqual(applied(),next);
status='error';await(await call('query_project_rows',request)).json();
assert.equal(applied(),null);
""")

    def test_workspace_trace_exposes_top_level_project_writes_for_fixture_cleanup(self):
        self.check(WorkspaceView, self.workspace_cursor_api() + r"""
value={};
const send=(name,args)=>fetch(`ipc://localhost/${name}`,{body:JSON.stringify(args)});
await(await send('save_project_description',{projectId:'p1',expected:null,description:'note'})).json();
assert.equal(window.__workspaceIpc.at(-1).name,'save_project_description');
assert.equal(window.__workspaceIpc.at(-1).request.projectId,'p1');
await(await send('save_datetime_format',{request:{projectId:'p1',columnId:'c1',pattern:null},expected:null})).json();
assert.equal(window.__workspaceIpc.at(-1).request.projectId,'p1');
await(await send('write_preference',{key:'theme.json',text:'{}'})).json();
assert.deepEqual(window.__workspaceIpc.at(-1).request,{});
assert.equal(window.__workspaceIpc.length,3);
""")

    def test_only_outstanding_writes_for_the_requested_project_block_cleanup(self):
        self.check(WorkspaceView, self.workspace_cursor_api() + r"""
const read=await call('query_project_rows');
assert(!writing('p1'));
for(const name of PROJECT_WRITES){
  const response=await call(name);
  assert(writing('p1'));assert(!writing('p2'));
  await response.json();assert(!writing('p1'));
}
window.__workspaceHold={name:'update_flag',projectId:'p1'};
const follower=(await call('update_flag')).json().then(()=>call('save_view_state'));await tick();
assert(window.__workspaceHold.ready);assert(writing('p1'));
window.__workspaceHold.release();
const response=await follower;assert(writing('p1'));
await response.json();assert(!writing('p1'));
status='error';value='storage failed';
await(await call('save_view_state')).json();
assert(!writing('p1'));assert.equal(diagnostics().ipc.at(-1).error,'storage failed');
status='http';
const failed=await call('save_view_state');
assert(!writing('p1'));assert.equal(diagnostics().ipc.at(-1).error,'IPC HTTP 500');
assert.equal(await failed.text(),'private error');
await read.json();
""".replace("PROJECT_WRITES", json.dumps(sorted(PROJECT_WRITES))))

    def test_workspace_diagnostics_retain_evicted_and_late_errors_without_duplicate_entries(self):
        self.check(WorkspaceView, self.workspace_cursor_api() + r"""
value='Cancelled.';status='error';await(await call('query_project_rows')).json();
assert.equal(diagnostics().ipc.length,1,'The error ledger must not duplicate retained entries');
window.__workspaceBeforeCommit={name:'update_flag',projectId:'p1',ready:false};
const pending=call('update_flag');await tick();
value={};status='ok';for(let i=0;i<2000;i++)await(await call('list_projects')).json();
assert.equal(window.__workspaceIpc.length,2000);assert.equal(window.__workspaceIpc[0].sequence,3);
assert(writing('p1'),'Cleanup still sees an outstanding write after trace eviction');
failure=Error('late native transport failure');window.__workspaceBeforeCommit.release();
await assert.rejects(pending,/late native transport failure/);assert(!writing('p1'));
const result=diagnostics(),errors=result.ipc.filter(entry=>'error' in entry);
assert.equal(result.ipc.length,2002);assert.equal(result.ipc_errors_lost,0);
assert.deepEqual(errors.map(entry=>[entry.sequence,entry.name]),[[1,'query_project_rows'],[2,'update_flag']]);
assert.equal(errors[0].error,'Cancelled.');assert.match(errors[1].error,/late native transport failure/);
""")

    def test_only_matching_read_cancellations_are_expected(self):
        self.check(WorkspaceView, self.workspace_cursor_api() + r"""
const send=(name,requestId)=>fetch(`ipc://localhost/${name}`,{body:JSON.stringify({requestId})});
status='error';value='Cancelled.';
const tags=await send('list_project_tags','a'),other=await send('query_project_rows','b');
status='ok';value=1;
await(await send('cancel_request_jobs','a')).json();
await(await send('cancel_operation_request','b')).json();
await tags.json();await other.json();
const errors=diagnostics().ipc.filter(entry=>'error' in entry);
assert.deepEqual(errors.map(e=>[e.requestId,e.cancelledRead]),[['a',true],['b',false]]);
""")

    def test_workspace_error_ledger_is_bounded_and_reports_overflow(self):
        self.check(WorkspaceView, self.workspace_cursor_api() + r"""
status='error';value='Cancelled.';
for(let i=0;i<2001;i++)await(await call('query_project_rows')).json();
assert.equal(window.__workspaceIpcErrors.size,2000);assert.equal(window.__workspaceIpc.length,2000);
const result=diagnostics();assert.equal(result.ipc.length,2001);assert.equal(result.ipc_errors_lost,1);
""")

    def test_workspace_checkpoints_survive_trace_eviction_and_keep_the_memory_bound(self):
        self.check(WorkspaceView, self.workspace_cursor_api() + r"""
assert.equal(checkpoint(),0);assert.deepEqual(trace(0),[]);value={};
for(let i=0;i<1999;i++)await(await call('list_projects')).json();
const beforeFull=checkpoint();assert.equal(beforeFull,1999);
await(await call('load_project')).json();const atFull=checkpoint();
assert.equal(atFull,2000);assert.equal(window.__workspaceIpc.length,2000);
await(await call('update_flag')).json();await(await call('load_project')).json();
assert.equal(checkpoint(),2002);assert.equal(window.__workspaceIpc.length,2000);
assert.equal(window.__workspaceIpc[0].sequence,3);
assert.deepEqual(trace(beforeFull).map(entry=>entry.name),['load_project','update_flag','load_project']);
assert.deepEqual(trace(atFull).map(entry=>entry.name),['update_flag','load_project']);
assert.equal(trace(null).length,2000);assert.deepEqual(trace(checkpoint()),[]);
assert.equal(trace(2).length,2000,'The last evicted request is a valid boundary');
assert.throws(()=>trace(1),/checkpoint exceeded retained history/,'Missing history must not produce a false absence');
assert.throws(()=>trace(checkpoint()+1),/checkpoint is ahead of this session/);
assert.equal(reads,2002,'Cursor reads do not decode an IPC response again');
""")

    def test_workspace_checkpoints_track_issue_order_when_an_older_write_finishes_late(self):
        self.check(WorkspaceView, self.workspace_cursor_api() + r"""
window.__workspaceBeforeCommit={name:'update_flag',projectId:'p1',ready:false};
const pending=call('update_flag');await tick();
const beforeLoad=checkpoint();assert.equal(beforeLoad,1);
assert.deepEqual(trace(beforeLoad),[],'An existing pending write is before the boundary');
window.__workspaceBeforeCommit.release();await(await pending).json();
assert.deepEqual(trace(beforeLoad),[],'Completing an older write does not issue a new request');
await(await call('load_project')).json();
const loaded=trace(beforeLoad);assert.equal(loaded.length,1);
assert.equal(loaded[0].name,'load_project');assert.equal(loaded[0].sequence,2);
assert.ok(loaded[0].decode_done>=loaded[0].started);
""")

    def test_both_observers_forward_before_the_only_decode_and_keep_error_stages(self):
        for owner, trace in [(WebView, '__navigationIpc'), (WorkspaceView, '__workspaceIpc')]:
            with self.subTest(observer=owner.__name__):
                self.check(owner, r"""
const response=await call('query_project_rows');assert.equal(reads,0);
assert.equal(window.TRACE[0].decode_started,undefined);
assert.deepEqual(await response.json(),value);assert.equal(reads,1);
const entry=window.TRACE[0];assert.equal(entry.result.rows,1);
assert.ok(entry.started<=entry.fetch_received&&entry.fetch_received<=entry.decode_started&&entry.decode_started<=entry.decode_done);
status='error';value='Cancelled.';
assert.equal(await(await call('query_project_rows')).json(),'Cancelled.');
assert.equal(window.TRACE.at(-1).error,'Cancelled.');assert.equal(reads,2);
failure=Error('transport unavailable');await assert.rejects(call('query_project_rows'),/transport unavailable/);
assert.ok(window.TRACE.at(-1).fetch_failed>=0);assert.equal(reads,2);
""".replace('TRACE', trace))

    def test_workspace_dispatch_and_decoded_response_holds_remain_distinct(self):
        self.check(WorkspaceView, self.workspace_cursor_api() + r"""
window.__workspaceBeforeCommit={name:'update_flag',projectId:'p1',rowIndex:7,ready:false};
const pending=call('update_flag',{projectId:'p1',row_index:7});await tick();
assert.equal(calls,0);assert.equal(window.__workspaceBeforeCommit.ready,true);
assert.equal(window.__workspaceIpc[0].dispatched,false);
window.__workspaceBeforeCommit.release();window.__workspaceBeforeCommit.release();
const response=await pending;assert.equal(calls,1);assert.equal(reads,0);
assert.deepEqual(await response.json(),value);delete window.__workspaceBeforeCommit;
window.__workspaceHold={name:'query_project_rows',projectId:'p1',search:'keep',offset:250,total:9,ready:false};
const held=await call('query_project_rows',{projectId:'p1',search:'keep',offset:250,searchColumns:[],flagFilter:'all'});
let settled=false;const decoded=held.json().then(result=>{settled=true;return result;});await tick();
assert.equal(window.__workspaceHold.ready,true);assert.equal(settled,false);
assert.equal(window.__workspaceHold.result.rows,1);
assert.equal(window.__workspaceIpc.at(-1).decode_done!==undefined,true);
assert.equal(applied(),null,'A decoded but withheld query is not yet applied');
window.__workspaceHold.release();assert.deepEqual(await decoded,value);assert.equal(reads,2);
assert.equal(applied().search,'keep');
delete window.__workspaceHold;
const histogram=await(await call('histogram')).json();histogram.rows.length=0;
assert.equal(window.__workspaceIpc.at(-1).result.rows.length,1,'The histogram trace retains the native snapshot');
""")

    def test_navigation_lookup_holds_the_real_decoded_position(self):
        self.check(WebView, r"""
window.__navigationHold={ready:false};
const response=await call('locate_project_row');assert.equal(reads,0);
let settled=false;const result=response.json().then(value=>{settled=true;return value;});await tick();
assert.equal(window.__navigationHold.ready,true);assert.equal(settled,false);
assert.equal(window.__navigationHold.result.position,7);
assert.equal(window.__navigationIpc.at(-1).result,undefined);
window.__navigationHold.release();assert.deepEqual(await result,value);assert.equal(reads,1);
assert.equal(window.__navigationIpc.at(-1).result.position,7);
""")


if __name__ == '__main__':
    unittest.main()
