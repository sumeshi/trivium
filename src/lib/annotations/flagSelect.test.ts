import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('the flag select names its current value and keeps the menu inside the viewport', () => runSvelteTest(String.raw`
globalThis.window=Object.assign(new EventTarget(),{innerWidth:320,innerHeight:220});
globalThis.document=new EventTarget();
const FlagSelect=await compileHeadless('annotations/FlagSelect');
const select=await mountHeadless(FlagSelect,{value:'critical'});
assert.equal(select.$capture_state().triggerLabel,'Select flag severity: Critical');
select.$set({value:'safe'});await tick();
assert.equal(select.$capture_state().triggerLabel,'Select flag severity: Safe');
select.$set({value:'invalid'});await tick();
assert.equal(select.$capture_state().triggerLabel,'Invalid flag: invalid. Choose a severity.');
select.$set({value:'suspicious'});await tick();
assert.equal(select.$capture_state().triggerLabel,'Select flag severity: Suspicious');
const trigger={
 getBoundingClientRect:()=>({left:260,top:170,right:300,bottom:190,width:40,height:20}),
 focus(){document.activeElement=this;},
};
const choices=[false,true,false].map(selected=>({
 getAttribute:()=>String(selected),focus(){document.activeElement=this;},
}));
const menu={style:{},getBoundingClientRect:()=>({width:180,height:120}),querySelectorAll:()=>choices};
select.$inject_state({triggerEl:trigger});
select.$capture_state().openMenu();
const listener=select.$capture_state().showMenu(menu);
assert.deepEqual(menu.style,{top:'44px',left:'132px'});
assert.equal(document.activeElement,choices[1]);
window.innerWidth=640;window.innerHeight=480;
window.dispatchEvent(new Event('resize'));
assert.deepEqual(menu.style,{top:'196px',left:'260px'});
const press=key=>select.$capture_state().handleListKey({key,currentTarget:menu,preventDefault(){},stopPropagation(){}});
press('ArrowDown');
assert.equal(document.activeElement,choices[2]);
press('Escape');
assert.equal(document.activeElement,trigger);
assert.equal(select.$capture_state().expanded,false);
listener.destroy();
window.innerWidth=320;
window.dispatchEvent(new Event('resize'));
assert.equal(menu.style.left,'260px','closing the menu removes viewport listeners');
select.$destroy();
`));
