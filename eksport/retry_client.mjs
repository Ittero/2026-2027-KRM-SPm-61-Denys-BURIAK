// Run the actual client script against a local test service.
// Each fresh JS context has its own globals; the tab's store persists.
import fs from 'node:fs';
import vm from 'node:vm';
import {randomUUID} from 'node:crypto';
import assert from 'node:assert/strict';
const [base,variant,scenario]=process.argv.slice(2);
const source=fs.readFileSync(variant==='original'?'index_original.html':'index.html','utf8').split('<script>')[1].split('</script>')[0];
const issued=[], values=new Map();
const sessionStorage={getItem:n=>values.get(n)??null,setItem:(n,v)=>values.set(n,v),removeItem:n=>values.delete(n)};
let tabCookie;
async function request(path,opts={}) {
    const headers={...opts.headers};
    if(tabCookie) headers.Cookie=tabCookie;
    const r=await fetch(base+path,{...opts,headers});
    if(path==='/session') {
        assert.equal(r.status,200);
        tabCookie=r.headers.get('set-cookie').split(';')[0];
    }
    if(path==='/exports') {
        assert.equal(r.status,202);
        const j=await r.clone().json();
        issued.push({key:headers['Idempotency-Key'],job:j.job_id});
        if(issued.length===1) throw new TypeError('Test: first reply not returned to the page');
    }
    return r;
}
async function loadTab(first) {
    const elements={};
    const getElementById=id=>elements[id]??={disabled:true,textContent:'',value:id==='lo'?'2':'7'};
    const context={document:{getElementById},location:{hash:first?'#'+process.env.DEMO_OWNER:'',pathname:'/'},
        history:{replaceState(){}},sessionStorage,crypto:{randomUUID},setTimeout,fetch:request};
    await vm.runInNewContext(source,context);
    assert.equal(elements.submit.disabled,false);
    return getElementById;
}
let el=await loadTab(true);
const submit=()=>el('selection').onsubmit({preventDefault(){}});
await submit();
assert.equal(issued.length,1);
assert.ok(el('msg').textContent);
if(scenario!=='retry') el=await loadTab(false);
if(scenario==='changed') el('hi').value='8';
await submit();
assert.equal(issued.length,2);
assert.ok(!el('download').hidden && el('download').href);
const resp=await request(el('download').href);
assert.equal(resp.status,200);
if(variant==='revised') assert.equal(values.size,0);
process.stdout.write(JSON.stringify({
    same_key:issued[0].key===issued[1].key,
    same_job:issued[0].job===issued[1].job,
    bytes:Buffer.from(await resp.arrayBuffer()).toString('base64')
}));
