import { runSvelteTest } from './headlessSvelte.ts';

export const appFixture = String.raw`
globalThis.window={};
globalThis.HTMLElement=class {};
globalThis.HTMLOptionElement=class extends HTMLElement {};
document.querySelector=()=>null;
const {setImmediate:nextTurn}=await import('node:timers/promises');
const {get}=await import('svelte/store');
const {mockIPC,clearMocks}=await import('@tauri-apps/api/mocks');
const {reopenSaveAdmission}=await import('./src/lib/workspace/saveDrain.ts');
const temporaryIds=state=>state.projects.filter(p=>p.temporary).map(p=>p.meta.id).sort();
const summary=id=>({meta:{id,name:id,source_file_name:id+'.csv',created_at:'2026-11-19',
  total_records:1,flagged_records:0}});
const detail=id=>({project:summary(id),columns:['c1'],column_max_chars:{},
  column_kinds:{},iocs:[],});
const failReads=new Set(),heldReads=new Map();
const holdRead=id=>{
  const started=Promise.withResolvers(),read=Promise.withResolvers();
  heldReads.set(id,()=>{started.resolve();return read.promise;});
  return {...read,started:started.promise};
};
const loaded=[],deleted=[],extractionJobs=[],groupJobs=[],nearbyJobs=[],logJobs=[],deleteJobs=[],cancelledRequests=[];
let failDelete=false,holdDeletes=false,finished=0;
let listedProjects=['a','b'];
mockIPC((command,args)=>{
  if(command==='list_projects') return {projects:listedProjects.map(summary),warnings:[]};
  if(command==='load_project') {
    const id=args.request.projectId;
    loaded.push(id);
    if(failReads.delete(id)) throw new Error('Project data file missing.');
    if(heldReads.has(id)) return heldReads.get(id)();
    return detail(id);
  }
  if(command==='delete_project') {
    deleted.push(args.request.projectId);
    if(failDelete) throw {deleteError:'Delete failed.'};
    if(holdDeletes) return new Promise(resolve=>deleteJobs.push({id:args.request.projectId,resolve}));
    return;
  }
  if(command==='finish_app_close') { finished++;return; }
  if(command==='cancel_app_close') return;
  if(command==='cancel_request_jobs') { cancelledRequests.push(args.requestId);return 0; }
  if(command==='extract_values') return new Promise(resolve=>extractionJobs.push({request:args.payload,resolve}));
  if(command==='open_group_csv') return new Promise(resolve=>groupJobs.push({request:args.payload,requestId:args.requestId,resolve}));
  if(command==='open_nearby_csv') return new Promise(resolve=>nearbyJobs.push({request:args.payload,requestId:args.requestId,resolve}));
  if(command==='open_logs_csv') return new Promise(resolve=>logJobs.push(resolve));
  throw new Error('Unexpected IPC '+command);
});
const App=await compileHeadless('../../App');
const app=await mountHeadless(App, {}, {onMount:false});
app.$inject_state({closeReady:true});
reopenSaveAdmission();
await tick();
const state=app.$capture_state();
await state.projectController.loadProjects();
const extract=()=>state.startExtraction({sourceName:'a.csv',request:{projectId:'a',columns:['c1'],scope:'filtered',
  search:'host:ws01',format:{id:'ipv4',name:'IPv4',pattern:'[0-9.]+'}}});
const groups=()=>state.startGroupResults({projectId:'a',groupColumns:['c1'],timeColumn:'time',groupSortBy:'count',groupSortDirection:'desc'});
const tabSession=(id,view,writable=true)=>({projectId:id,view,rowSelection:{ids:new Set()},selectionSignature:'scope',
 history:{entries:[],index:0},scrollLeft:0,writable});
`;

export function runAppTest(scenario: string) {
  return runSvelteTest(appFixture + scenario + '\napp.$destroy();clearMocks();');
}
