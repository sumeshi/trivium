import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('cell observations use the exact source value and retire stale time columns', () => runSvelteTest(String.raw`
const pending=[];
const condition={kind:'or',children:[{column:'user',op:'eq',values:['alice'],negated:false}]};
const filters={search:'keep',searchColumns:['message'],flagFilter:'all',bookmarkedOnly:true,condition,
 sortKey:'user',sortDirection:'desc',expectedResultToken:'current'};
const api={groupTree:args=>new Promise(resolve=>pending.push({args,resolve}))};
globalThis.__workspace={backend:writable(api),
 projectDetail:writable({columns:['ip','ts','received'],column_kinds:{ts:'datetime'}}),analysisQuery:writable(filters),columnFormats:writable({}),
 createReadScope:()=>({run:(_key,api,work)=>work('read'),cancelAll(){},dispose(){}})};
const Panel=await compileHeadless('table/CellObservations');
const panel=await mountHeadless(Panel,{projectId:'p',resultKey:'first',column:'ip',value:' 10.1.2.3 '});
const flush=async()=>{for(let i=0;i<5;i++)await tick();};
try{
 assert.equal(pending.length,1,'the first datetime column is selected automatically');
 assert.deepEqual(pending[0].args,{...filters,projectId:'p',requestId:'read',groupColumns:['ip'],timeColumn:'ts',
   exactMatch:{column:'ip',op:'eq',values:[' 10.1.2.3 '],negated:false}});
 panel.$set({timeColumn:'received'});await flush();
 pending[1].resolve({nodes:[{count:2}]});await flush();
 pending[0].resolve({nodes:[{count:9}]});await flush();
 assert.equal(panel.$capture_state().result.count,2);
 const link=panel.$capture_state().links.to(42);
 panel.$set({value:'1',kind:'string'});await flush();
 assert.equal(link.signal.aborted,true);
 assert.deepEqual(pending[2].args.exactMatch,{kind:'and',children:[
  {column:'ip',op:'eq',values:['1'],negated:false},{column:'ip',op:'kind',values:['string'],negated:false}]});
 panel.$set({kind:'int'});await flush();
 assert.deepEqual(pending[3].args.exactMatch.children[1].values,['int']);
 pending[3].resolve({nodes:[{count:1}]});pending[2].resolve({nodes:[{count:8}]});await flush();
 assert.equal(panel.$capture_state().result.count,1);
 panel.$set({resultKey:'changed'});await flush();
 assert.equal(pending[4].args.timeColumn,'received','refresh without resetting the selected time');
 panel.$set({timeColumn:''});await flush();
 assert.equal(panel.$capture_state().result,undefined);
}finally{panel.$destroy();}
`));
