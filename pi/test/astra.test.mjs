import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp,writeFile,rm,readFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import install from '../siwc-astra/index.ts';
import {defaults, transform, Replay, Capture, MODEL, PROVIDER, API, catalogSummary, CLIENT_CLOCK, clientRequest, hasDeadline} from '../siwc-astra/protocol.mjs';
import {parseMedia, attachment, saveImage} from '../siwc-astra/media.mjs';

const model={provider:PROVIDER,api:API,id:MODEL,baseUrl:'http://127.0.0.1:1/v1',contextWindow:872000};
const user={role:'user',content:[{type:'input_text',text:'hello'}]};
const message={type:'message',role:'assistant',id:'msg_1',phase:'commentary'};
const reason={type:'reasoning',id:'rs_1',encrypted_content:'test'};
const call={type:'function_call',name:'read',id:'fc_1',call_id:'c1'};
const deadline={type:'reasoning_deadline',deadline:1800000000};
const time={type:'current_time_reminder',id:'time_1'};
const clock={type:'clock_call',call_id:'c'};
const clockOutput={type:'clock_call_output',call_id:'c'};
const tool={type:'function',name:'read',parameters:{type:'object',properties:{name:{type:'string'}}}};
const base={input:[user],model:MODEL,tools:[tool],include:['foo'],reasoning:{summary:'auto',effort:'max'},store:false};
function harness() {
    const events={},commands={},ui=[],sent=[],active=['read','subagent'];
    const ctx={model:{...model},isIdle:()=>true,hasUI:true,hasPendingMessages:()=>false,abort(){ctx.aborted=true;},
        ui:{setStatus:()=>{},notify:message=>ui.push(message)}};
    ctx.sessionManager={getSessionFile:()=>undefined,getBranch:()=>[],getSessionId:()=>'fixture'};
    const tools=new Map();
    const api={getSettings:()=>({}),appendEntry:()=>{},on:(ev,cb)=>{events[ev]=cb;},registerCommand:(k,v)=>{commands[k]=v.handler;},
        sendUserMessage:m=>sent.push(m),getActiveTools:()=>active,getAllTools:()=>[...tools.values()],
        registerTool:t=>tools.set(t.name,t),setActiveTools:names=>active.splice(0,active.length,...names)};
    install(api);
    const emit=(ev,e={})=>events[ev](e,ctx);
    const cmd=(name,arg='')=>commands[name](arg,ctx);
    const begin=async(prompt='goal')=>{const e={messageType:'user',prompt,systemPromptOptions:{sections:{}}};const result=await emit('before_agent_start',e);assert.deepEqual(e.systemPromptOptions.sections,{});return result?.message??{};};
    const reply=(text,outcome='completed',tokens=5)=>emit('turn_end',{outcome,message:{role:'assistant',usage:{output:tokens},stopReason:'stop',content:[{type:'text',text}],responseId:'test'}});
    const settle=(opts={})=>emit('agent_before_settle',{outcome:'completed',entries:[],continue:false,context:{llmMessages:[{role:'assistant'}],pendingMessages:[],canContinue:false},...opts});
    const request=(payload=base)=>emit('before_provider_request',{payload});
    return {emit,cmd,begin,reply,settle,request,ctx,ui,active,sent,tools};
}

test('dormant by default and scoped to an exact provider, API and model',async()=>{
    const h=harness();assert.deepEqual(await h.begin(),{});assert.equal(h.request(),undefined);
    await h.cmd('fast','on');assert.equal(h.request().service_tier,'priority');
    assert.equal(h.request({...base,model:'other'}),undefined);
    for(const mismatch of [{provider:'other'},{id:'other'},{api:'openai-completions'}]) {
        h.ctx.model={...model,...mismatch};assert.equal(h.request(),undefined);
        const headers={};h.emit('before_provider_headers',{headers});assert.deepEqual(headers,{});
    }
    h.ctx.model=model;h.emit('session_tree');await h.begin();assert.equal(h.request(),undefined);
});

test('native mode cannot be armed silently via an old gateway or a missing credential',async()=>{
    const h=harness();h.ctx.modelRegistry={getApiKeyAndHeaders:async()=>({ok:false})};
    await h.cmd('astra-route','siwc');await h.cmd('persistent','native');await h.begin();
    assert.equal(h.request(),undefined);assert.equal(h.ui.length,2);
    assert.throws(()=>catalogSummary({object:'siwc.capabilities',version:1,model:MODEL,features:{route_selection:false}}));
});

test('API beta omits incompatible efforts, keeps tools/summary, does not mutate or duplicate fields',()=>{
    const s=defaults(),replay=new Replay();
    const p=structuredClone({...base,reasoning_effort:'low',reasoning:{...base.reasoning,experimental:{existing:true}}});
    const once=transform(p,s,replay,true),twice=transform(once,s,replay,true);
    assert.deepEqual(once,twice);assert.equal(p.reasoning.effort,'max');assert.equal(p.tools.length,1);
    assert.deepEqual(once.reasoning,{summary:'auto',experimental:{existing:true,persistent:{deadline:'24h'}}});
    assert(!('reasoning_effort' in once));assert.deepEqual(once.tools,[tool,{type:'clock'}]);
    assert.deepEqual(once.include,['foo','reasoning.encrypted_content']);
    assert.equal(transform({...p,previous_response_id:'already-stored'},s,replay,true),undefined);
});

test('replay splices ordered raw events around original Pi items; edits and duplicate IDs fail closed',()=>{
    const r=new Replay();const s=defaults();const output=[deadline,time,reason,clock,clockOutput,message,call];
    const record={id:'resp_1',output};r.record(record,s,true);r.record(record,s,true);
    const input=[user,reason,message,call,{type:'function_call_output',call_id:'c1',output:'ok'}];
    assert.deepEqual(r.apply(input),[user,...output,input.at(-1)]);assert.equal(input.length,5);
    for(const changed of [[user,message,call],[user,reason,message,call,call],[reason,user,message,call]]) assert.deepEqual(r.apply(changed),changed);
    assert.deepEqual(r.apply(r.apply(input)),r.apply(input));
    r.clear();assert.deepEqual(r.apply(input),input);
});

test('invalid, unsolicited, repeated, error and truncated streams cannot introduce messages',()=>{
    const c=new Capture();
    const item=(n,v)=>c.receive({type:'response.output_item.done',output_index:n,item:v});
    item(0,time);item(1,message);c.receive({type:'response.failed'});assert.equal(c.complete,null);
    c.receive({type:'response.created'});item(1,message);item(0,time);
    c.receive({type:'response.completed',response:{status:'completed',id:'resp_1'}});
    assert.deepEqual(c.complete.output,[time,message]);
    const r=new Replay();r.record(c.complete,defaults(),false);assert.deepEqual(r.apply([message]),[message]);
    r.record({id:'bad',output:[{type:'custom_message',content:'unsafe'},message]},defaults(),true);
    assert.deepEqual(r.apply([message]),[message]);
    c.receive({type:'response.incomplete'});assert.equal(c.complete,null);
    assert.equal(r.record({id:'only',output:[deadline]},defaults(),true),'no replay anchor');
});

test('compact + hosted tools survive in-order with encrypted item and fresh config only when enabled',()=>{
    const r=new Replay();const s={...defaults(),compaction:{mode:'fixed',threshold:250000},tools:[{type:'web_search'}]};
    const output=[{type:'web_search_call',id:'ws_1'},message,{type:'compaction',id:'abc',encrypted_content:'opaque'},
        {type:'configuration_update',reasoning:{effort:'high'}}];
    r.record({id:'r',output},s,false);const p=transform({...base,input:[user,message]},s,r,false);
    assert.deepEqual(p.input,[user,...output]);assert.deepEqual(p.context_management,[{type:'compaction',compact_threshold:250000}]);
    assert.equal(p.tools.at(-1).type,'web_search');
});

test('original applies to attachments and tool results by default, auto opts out until reset',async()=>{
    const h=harness();await h.begin();
    const picture={type:'input_image',image_url:'data:image/png;base64,AA==',detail:'auto'};
    const p={...base,input:[{role:'user',content:[picture]},{type:'function_call_output',call_id:'c1',output:[picture]}]};
    const first=h.request(p);
    assert.equal(first.input[0].content[0].detail,'original');
    assert.equal(first.input[1].output[0].detail,'original');assert.equal(picture.detail,'auto');
    await h.cmd('vision','auto');assert.equal(h.request(p),undefined);
    await h.cmd('astra-reset');await h.begin();assert.equal(h.request(p).input[0].content[0].detail,'original');
});

test('vision, developer, schema, verbosity, and service tier switches preserve unrelated fields',()=>{
    const s={...defaults(),fast:true,route:'siwc',verbosity:'low',vision:'original',developer:true,strict:true};
    const photo={type:'input_image',detail:'auto',image_url:'test'};
    const closed={...tool,name:'closed',parameters:{...tool.parameters,required:['name'],additionalProperties:false}};
    const packet={...base,tools:[tool,closed],text:{format:{type:'json_object'}},input:[{role:'system',content:'rules'},
        {role:'user',content:[photo]},{type:'function_call_output',output:[photo]}]};
    const result=transform(packet,s,new Replay(),false);
    assert.equal(result.input[0].role,'developer');assert.equal(result.input[1].content[0].detail,'original');
    assert.equal(result.input[2].output[0].detail,'original');assert.equal(photo.detail,'auto');assert.equal(result.service_tier,'priority');
    assert.equal(result.tools[0].strict,undefined);assert.equal(result.tools[1].strict,true);
    assert.deepEqual(result.text,{format:{type:'json_object'},verbosity:'low'});
});

const marker='\n[[ASTRA:CONTINUE]]';
test('opt-in continuation requires an actionable marker and stops on duplicate or budget exhaustion',async()=>{
    const h=harness();await h.cmd('persistent','agent 2');assert.match((await h.begin()).content,/CONTINUE/);
    h.reply('all done');assert.equal(h.settle(),undefined);
    h.reply('check 1'+marker);const first=h.settle();assert(first.continue);assert.equal(first.entries.length,1);
    assert.equal(first.entries[0].type,'custom_message');assert.equal(first.entries[0].display,false);
    h.reply('check 1'+marker);assert.equal(h.settle(),undefined);
    h.reply('check 2'+marker);assert(h.settle().continue);
    h.reply('check 3'+marker);assert.equal(h.settle(),undefined);
    h.emit('agent_settled');assert.deepEqual(await h.begin(),{});
});

test('never self-resume after failure, cancellation, pending input, stop, or a large output',async()=>{
    for (const kind of ['error','aborted','stop','pending','tokens','empty','switch','other']) {
        const h=harness();await h.cmd('goal','check');assert.deepEqual(h.sent,['check']);await h.begin('check');
        h.reply((kind==='empty'?'':'review')+marker,kind==='error'?'error':'completed',kind==='tokens'?80000:8);
        if (kind==='stop') {await h.cmd('persistent','stop');assert(h.ctx.aborted);}
        if (kind==='pending') h.ctx.hasPendingMessages=()=>true;
        if (kind==='switch') h.emit('model_select');
        if (kind==='aborted') h.ctx.signal=AbortSignal.abort();
        assert.equal(h.settle({continue:kind==='other'}),undefined,kind);
    }
});

test('intercepted goal cannot arm a different task; queued user messages retire one-shot state',async()=>{
    const h=harness();await h.cmd('goal','one');h.emit('input',{source:'interactive',text:'one'});
    assert.deepEqual(await h.begin('one'),{});h.reply('Next'+marker);assert.equal(h.settle(),undefined);
    await h.cmd('goal','two');assert.deepEqual(await h.begin('unrelated'),{});
    await h.cmd('persistent','agent 1');await h.begin();const userStart={message:{role:'user'}};
    h.emit('message_start',userStart);h.emit('message_start',userStart);
    h.reply('another task'+marker);assert.equal(h.settle(),undefined);
});

test('same IDs with edited assistant content do not revive old clock state',()=>{
    const replay=new Replay();
    const original={...message,content:[{type:'output_text',text:'before'}]};
    replay.record({id:'resp',output:[deadline,original]},defaults(),true);
    const edited=[{...original,content:[{type:'output_text',text:'after'}]}];
    let missed=0;assert.deepEqual(replay.apply(edited,()=>missed++),edited);assert.equal(missed,1);
    assert.deepEqual(replay.apply([original]),[deadline,original]);
    assert.deepEqual(replay.apply([deadline,original]),[deadline,original]);
    const withClock=[deadline,clock,clockOutput,original];
    replay.clear();replay.record({id:'multi',output:withClock},defaults(),true);
    assert.deepEqual(replay.apply(withClock),withClock);
});

test('native tool loop aborts without an observed deadline or if its anchor vanished',async()=>{
    const originalFetch=globalThis.fetch;
    try {
        const route={listed:true,metadata:{}};
        globalThis.fetch=async(_url,opts)=>{
            assert.equal(opts.redirect,'error');
            return Response.json({object:'siwc.capabilities',version:1,model:MODEL,features:{route_selection:true},routes:{codex:route,siwc:route}});
        };
        for(const output of [[call],[deadline,call]]) {
            const h=harness();h.ctx.modelRegistry={getApiKeyAndHeaders:async()=>({ok:true,apiKey:'fake'})};
            await h.cmd('astra-route','siwc');await h.cmd('persistent','native');await h.begin();
            assert.equal(h.request().reasoning.experimental.persistent.deadline,'24h');
            h.emit('provider_stream_event',{provider:PROVIDER,api:API,model:MODEL,data:{type:'response.completed',response:{status:'completed',id:'resp',output}}});
            h.emit('turn_end',{outcome:'completed',message:{role:'assistant',content:[],stopReason:'toolUse',responseId:'resp'}});
            if(output.length===2) {assert(!h.ctx.aborted);assert.equal(h.request(base),undefined);}
            assert(h.ctx.aborted);assert(h.ui.some(t=>t.includes('已中止')));
        }
    } finally {globalThis.fetch=originalFetch;}
});

test('only a real deadline item counts as hosted evidence, never a local duration or effort echo',()=>{
    for(const value of ['24h','unknown','2026-12-15T12:00:00',null,0]) assert(!hasDeadline({...deadline,deadline:value}));
    assert(hasDeadline({...deadline,deadline:'2030-01-01T00:00:00Z'}));
    assert(!hasDeadline({type:'function_call',name:'curr_time',deadline:1800000000}));
});

const clientPayload={...base,tools:[tool,{type:'function',name:CLIENT_CLOCK}]};
test('client budget is stable across retries and tool rounds, independent of hosted Persistent',async t=>{
    const start=Date.parse('2026-12-14T12:00:00Z');
    t.mock.timers.enable({apis:['Date','setTimeout'],now:start});
    const h=harness();await h.cmd('fast','on');await h.cmd('persistent','client 2');
    assert(!h.active.includes(CLIENT_CLOCK));await h.begin();assert(h.active.includes(CLIENT_CLOCK));
    const req=h.request(clientPayload);
    assert.equal(req.reasoning.effort,'disabled');assert.equal(req.service_tier,undefined);
    assert(!req.reasoning.experimental);assert.equal(req.input[0].role,'developer');
    assert.match(req.input[0].content,/12:02:00.000Z/);assert.deepEqual(base.input,[user]);
    assert.equal(req.tools.filter(t=>t.type==='clock').length,0);
    h.emit('turn_start');h.emit('session_compact');t.mock.timers.tick(30000);
    const clock=h.tools.get(CLIENT_CLOCK);
    assert.match((await clock.execute()).content[0].text,/90 seconds remaining/);
    const again=h.request({...clientPayload,input:[user,call,{type:'function_call_output',call_id:'c1',output:'ok'}]});
    assert.deepEqual(again.input.slice(0,req.input.length),req.input);
    h.reply('finished'+marker);assert.equal(h.settle(),undefined);
    t.mock.timers.tick(89999);assert(!h.ctx.aborted);t.mock.timers.tick(1);assert(h.ctx.aborted);
    h.emit('agent_settled',{aborted:true});assert(!h.active.includes(CLIENT_CLOCK));await assert.rejects(clock.execute());
    await h.begin();assert.equal(h.request().reasoning.effort,'max');assert.equal(h.request().service_tier,'priority');
});

test('client clock is removed on cancellation, next user input, reset or settle without disturbing other tools',async t=>{
    t.mock.timers.enable({apis:['Date','setTimeout']});
    for(const end of ['off','stop','agent_settled','session_tree','model_select','session_shutdown','queued']) {
        const h=harness();await h.cmd('persistent','client');await h.begin();h.active.push('other');
        if (end==='off' || end==='stop') await h.cmd('persistent',end);
        else if (end==='queued') for(let i=0;i<2;i++)h.emit('message_start',{message:{role:'user'}});
        else h.emit(end);
        assert.deepEqual(h.active,['read','subagent','other']);t.mock.timers.tick(31*60000);
        assert.equal(!!h.ctx.aborted,end==='stop',end);assert.equal(h.request(),undefined);
    }
});

test('client clock rejects conflicts, missing tools and invalid budgets without changing ordinary requests',async()=>{
    for (const arg of ['client 0','client -1','client 1441','client 1.5']) {
        const h=harness();await h.cmd('persistent',arg);await h.begin();assert.equal(h.request(),undefined);
    }
    const h=harness();h.tools.set(CLIENT_CLOCK,{name:CLIENT_CLOCK});await h.cmd('persistent','client');
    await h.begin();assert(!h.active.includes(CLIENT_CLOCK));assert.equal(h.request(),undefined);
    for(const request of [base,{...clientPayload,tools:[...clientPayload.tools,{type:'clock'}]},
        {...clientPayload,reasoning:{experimental:{persistent:{deadline:'24h'}}}},
        {...clientPayload,input:[user,{type:'configuration_update',reasoning:{effort:'max'}}]}]) {
        assert.equal(clientRequest(request,1,60001),undefined);
    }
});

test('local Ultra requires the existing active tool; it never changes wire effort',async()=>{
    const h=harness();h.active.pop();await h.cmd('ultra','on');assert.deepEqual(await h.begin(),{});
    h.active.push('subagent');await h.cmd('ultra','on');assert.match((await h.begin()).content,/subagent/);
    assert.equal(h.request(),undefined);h.emit('session_shutdown');assert.deepEqual(await h.begin(),{});
});

test('media is explicit, signature checked, original image bytes bypass Pi resizing, PNG save is exclusive',async()=>{
    const dir=await mkdtemp(join(tmpdir(),'astra-unit-'));
    try {
        const data=Buffer.from('89504e470d0a1a0a1234','hex');await writeFile(join(dir,'a b.png'),data);
        const q=parseMedia('image "a b.png" -- inspect');const media=await attachment(q,dir);
        const input=[user,{role:'user',content:[{type:'input_text',text:media.tag+'\ninspect'}]}];
        const r=transform({...base,input},defaults(),new Replay(),false,media);
        assert.equal(r.input[0].content.length,1);assert.equal(r.input[1].content[1].detail,'original');
        const encoded=r.input[1].content[1].image_url.split(',')[1];assert.equal(encoded,data.toString('base64'));
        await saveImage(encoded,dir,'new.png');assert.deepEqual(await readFile(join(dir,'new.png')),data);
        await assert.rejects(saveImage(encoded,dir,'new.png'));await assert.rejects(attachment(parseMedia('audio a b.png -- test'),dir));
        assert.throws(()=>parseMedia('video C:/movie.mp4 -- test'));assert.throws(()=>parseMedia('image //unc/path.png -- test'));
        const video=await attachment(parseMedia('video file-123 -- inspect'),dir);
        assert.equal(video.tool.type,'video_read');assert.equal(video.part.execution,'server');
    } finally {await rm(dir,{recursive:true,force:true});}
});
