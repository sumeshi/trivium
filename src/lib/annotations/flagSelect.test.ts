import { test } from 'node:test';
import { runSvelteTest } from '../../../tests/ui/headlessSvelte.ts';

test('the flag select names its current value and keeps the menu inside the viewport', () => runSvelteTest(String.raw`
globalThis.window={innerWidth:320,innerHeight:220,addEventListener(){},removeEventListener(){}};
globalThis.document={dispatchEvent(){},removeEventListener(){}};
const FlagSelect=await compileHeadless('annotations/FlagSelect');
const select=await mountHeadless(FlagSelect,{value:'critical'});
assert.equal(select.$capture_state().triggerLabel,'Select flag severity: Critical');
select.$set({value:'safe'});await tick();
assert.equal(select.$capture_state().triggerLabel,'Select flag severity: Safe');
select.$set({value:'invalid'});await tick();
assert.equal(select.$capture_state().triggerLabel,'Invalid flag: invalid. Choose a severity.');
select.$set({value:'suspicious'});await tick();
assert.equal(select.$capture_state().triggerLabel,'Select flag severity: Suspicious');
select.$inject_state({
 triggerEl:{getBoundingClientRect:()=>({left:260,top:170,right:300,bottom:190,width:40,height:20})},
 menuEl:{getBoundingClientRect:()=>({width:180,height:120})},
});
select.$capture_state().updateMenuPosition();
assert.deepEqual(select.$capture_state().menuPosition,{
 top:44,left:132,width:180,maxHeight:204,placement:'top',
});
const style={width:'100px',maxHeight:'60px',minWidth:'132px'};
const clampedMenu={
 style,
 scrollWidth:180,
 scrollHeight:120,
 getBoundingClientRect(){return {
  width:style.width ? parseFloat(style.width) : 180,
  height:style.maxHeight ? Math.min(120,parseFloat(style.maxHeight)) : 120,
 };}
};
select.$inject_state({menuEl:clampedMenu});
select.$capture_state().updateMenuPosition();
assert.equal(select.$capture_state().menuPosition.width,180,'natural menu width is measured without its previous clamp');
assert.equal(select.$capture_state().menuPosition.left,132);
assert.equal(style.width,'100px','measurement restores the rendered inline style');
select.$destroy();
`));
