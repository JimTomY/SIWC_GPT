import test from 'node:test';
import assert from 'node:assert/strict';
import {Replay,Capture,defaults,inputPrefix,transform,MODEL,PROVIDER,API} from '../siwc-astra/protocol.mjs';
import {plan} from '../siwc-astra/transport.mjs';
import install from '../siwc-astra/index.ts';

const rules={role:'developer',content:'preserve constraints'};
const prompt={role:'user',content:[{type:'input_text',text:'a synthetic project code'}]};
const source=[rules,prompt];
const compact={type:'compaction',id:'cmp_1',encrypted_content:'opaque'};
const config={type:'configuration_update',text:{format:{type:'text'}}};
const answer={type:'message',role:'assistant',id:'msg_1',content:[{type:'output_text',text:'OK'}]};
const query={role:'user',content:'continue'};
const settings={...defaults(),compaction:{mode:'fixed',threshold:2048}};
const call={type:'function_call',id:'fc_one',call_id:'one',name:'read',arguments:'{}'};
const result={type:'function_call_output',call_id:'one',output:'done'};
const response={id:'r1',output:[compact,config,answer]};
function remember(r,resp=response,input=source) {
    assert.equal(r.record(resp,settings,false,false,undefined,inputPrefix(input)),undefined);
}

test('verified stateless cut preserves constraints, fresh configuration and complete suffix; no mutation',()=>{
    const r=new Replay();remember(r);
    const original=[...source,answer,query];
    const p=transform({model:MODEL,input:original},settings,r,false);
    assert.deepEqual(r.compact(p.input),[rules,compact,config,answer,query]);
    assert.equal(p.store,false);assert.ok(p.include.includes('reasoning.encrypted_content'));
    assert.deepEqual(original,[...source,answer,query]);
    const prev=plan({input:source,model:MODEL}).mark;
    const next=plan({input:r.compact(p.input),model:MODEL},{...prev,id:response.id,output:response.output});
    assert.equal(next.frame.previous_response_id,undefined);
    assert.deepEqual(next.frame.input,[rules,compact,config,answer,query]);
    r.clear();assert.deepEqual(r.compact(r.apply(original)),original);
});

test('a changed or shortened source, a new instruction or a changed anchor never revives a summary',()=>{
    const r=new Replay();remember(r);
    for (const input of [[rules,{...prompt,content:'changed'},answer],[prompt,answer],[...source,query,answer],
        [...source,{...answer,content:[]}],[...source,answer,answer],[{...rules,content:'changed'},prompt,answer]]) {
        let mismatch=false;
        const actual=r.compact(r.apply(input,()=>{mismatch=true;}));
        assert.ok(mismatch);assert.deepEqual(actual,input);
    }
});

test('do not cut between a tool and its result or prune private native timing history',()=>{
    const r=new Replay();remember(r,{id:'r',output:[call,compact]});
    const input=[...source,call,result];
    assert.deepEqual(r.compact(r.apply(input)),[...source,call,compact,result]);
    r.clear();remember(r,{id:'r',output:[compact,call]});
    assert.deepEqual(r.compact(r.apply(input)),[rules,compact,call,result]);
    r.clear();r.record({id:'r',output:[compact,call]},settings,true,false,undefined,inputPrefix(source));
    assert.deepEqual(r.compact(r.apply(input)),[...source,compact,call,result]);
});

test('a newer window supersedes earlier summaries, including across multiple tool turns',()=>{
    const r=new Replay();remember(r);
    const second={...compact,id:'cmp_2',encrypted_content:'second'};
    const before=[...source,answer,query];
    remember(r,{id:'r2',output:[second,call]},before);
    assert.equal(r.batches.length,1);
    assert.deepEqual(r.compact(r.apply([...before,call,result])),[rules,second,call,result]);
});

test('reject invalid or unanchored compaction, ignore partial or failed streams',()=>{
    const r=new Replay();
    for (const encrypted_content of [null,undefined,1,'','  ']) {
        assert.match(r.record({id:'r',output:[{...compact,encrypted_content},answer]},settings,false,false),/invalid/);
    }
    assert.match(r.record({id:'r',output:[compact]},settings,false,false),/anchor/);
    assert.equal(r.batches.length,0);
    const c=new Capture();c.receive({type:'response.output_item.done',output_index:0,item:compact});
    c.receive({type:'response.incomplete',response:{...response,status:'incomplete'}});
    assert.equal(c.complete,null);
});

function harness(contextWindow=872000) {
    const events={},commands={},notices=[],sent=[];
    const ctx={model:{id:MODEL,provider:PROVIDER,api:API,contextWindow},hasUI:true,isIdle:()=>true,
        ui:{notify:m=>notices.push(m),setStatus:()=>{}},hasPendingMessages:()=>false,abort(){ctx.aborted=true;},
        sessionManager:{buildSessionProjection:()=>({messages:[prompt]})}};
    const pi={on:(ev,f)=>{events[ev]=f;},registerCommand:(key,c)=>{commands[key]=c.handler;},
        getSettings:()=>({}),sendMessage:(message,options)=>sent.push({message,options})};
    install(pi);
    const cmd=x=>commands['astra-compact'](x,ctx);
    const request=async input=>{
        await events.before_agent_start({messageType:'user',prompt:'fixture'},ctx);
        events.turn_start({},ctx);
        return events.before_provider_request({payload:{model:MODEL,input}},ctx);
    };
    const complete=async(overrides={})=>{
        const reply={...response,status:'completed',...overrides};
        events.provider_stream_event({provider:PROVIDER,model:MODEL,api:API,data:{type:'response.completed',response:reply}},ctx);
        await events.turn_end({outcome:'completed',message:{role:'assistant',content:[],responseId:reply.id,stopReason:'stop'}},ctx);
        events.agent_settled({aborted:false},ctx);
    };
    const now=async(input,check)=>{
        const index=sent.length;
        ctx.waitForIdle=async()=>{
            const {message,options}=sent[index];
            assert.equal(options.triggerTurn,true);assert.equal(message.display,false);
            await events.before_agent_start({messageType:'custom',message},ctx);
            events.turn_start({},ctx);
            const payload={model:MODEL,input,tools:[{type:'function',name:'read'}],tool_choice:'required'};
            await check(events.before_provider_request({payload},ctx));
            assert.equal(payload.tools.length,1);
        };
        await cmd('now');assert.equal(sent.length,index+1);
    };
    return {events,ctx,notices,cmd,request,complete,now,commands,pi,sent};
}

test('now overrides one turn without resetting the mode, consuming a preset or running a local summary',async()=>{
    for (const [mode,threshold] of [['codex',784800],['200000',200000],['1024',1024]]) {
        const {cmd,now,complete,request,ctx,commands,events,notices}=harness();
        await cmd(mode);await commands.persistent('agent 1',ctx);
        await now(source,async body=>{
            assert.equal(body.context_management[0].compact_threshold,Math.min(2048,threshold));
            assert.deepEqual(body.tools,[]);assert.equal(body.tool_choice,undefined);
            assert.equal(body.store,false);assert.ok(body.include.includes('reasoning.encrypted_content'));
            assert.deepEqual(events.session_before_compact({reason:'overflow'},ctx),{cancel:true});
            assert.equal(events.session_before_compact({reason:'manual'},ctx),undefined);
            await complete({usage:{input_tokens:860000}});
        });
        assert.match(notices.at(-1),/已确认本次原生加密压缩/);
        assert.deepEqual(events.session_before_compact({reason:'threshold'},ctx),{cancel:true});
        const hint=await events.before_agent_start({messageType:'user',prompt:'next'},ctx);
        assert.match(hint.message.content,/CONTINUE/);
        const next=events.before_provider_request({payload:{model:MODEL,input:[...source,answer,query]}},ctx);
        assert.equal(next.context_management[0].compact_threshold,threshold);
        assert.deepEqual(next.input,[rules,compact,config,answer,query]);
        assert.equal(events.session_before_compact({reason:'threshold'},ctx),undefined);
    }
});

test('a failed, duplicate, interrupted or unanchored now cannot replace a verified window',async()=>{
    for(const outcome of ['unanchored','invalid','duplicate','partial','aborted','tool','dispatch']) {
        const {cmd,request,complete,now,events,notices,ctx}=harness();
        await cmd('codex');await request(source);await complete();
        const history=[...source,answer,query];
        await now(history,async body=>{
            assert.deepEqual(body.input,[rules,compact,config,answer,query]);
            const second={...compact,id:'cmp_2',encrypted_content:'second'};
            if (outcome==='dispatch') return; // A run that never settles must still release the override.
            if (outcome==='aborted') return events.agent_settled({aborted:true},ctx);
            if (outcome==='tool') {
                const result=events.message_end({message:{role:'assistant',stopReason:'toolUse',content:[{type:'toolCall'}]}},ctx);
                assert.equal(result.message.stopReason,'error');assert.deepEqual(result.message.content,[]);
                await events.turn_end({outcome:'error',message:result.message},ctx);
                assert(ctx.aborted);return events.agent_settled({aborted:true},ctx);
            }
            const output=outcome==='unanchored'?[second]:outcome==='invalid'?[second,{...second,encrypted_content:''},answer]:[second,answer];
            await complete({id:outcome==='duplicate'?'r1':'r2',output,status:outcome==='partial'?'incomplete':'completed'});
        });
        assert.match(notices.at(-1),/本次未确认原生压缩/,outcome);
        await cmd('status');assert.match(notices.at(-1),/codex.*已确认加密压缩 1 次/);
        const next=await request(history);
        assert.equal(next.context_management[0].compact_threshold,784800);
        assert.deepEqual(next.input,[rules,compact,config,answer,query]);
    }
});

test('now never starts on a busy, queued, wrong-model, retrying-provider or hosted-tool session',async()=>{
    const {ctx,cmd,commands,pi,sent}=harness();
    ctx.isIdle=()=>false;await cmd('now');ctx.isIdle=()=>true;
    ctx.hasPendingMessages=()=>true;await cmd('now');ctx.hasPendingMessages=()=>false;
    ctx.model.id='other';await cmd('now');ctx.model.id=MODEL;
    pi.getSettings=()=>({retry:{provider:{maxRetries:1}}});await cmd('now');pi.getSettings=()=>({});
    await commands['native-tools']('web',ctx);await cmd('now');
    assert.deepEqual(sent,[]);
});

test('auto omits compact_threshold, preserves encrypted replay and counts only confirmed usage',async()=>{
    const {cmd,request,complete,notices}=harness();
    assert.equal(await request(source),undefined);
    await cmd('auto');
    const body=await request(source);
    assert.deepEqual(body.context_management,[{type:'compaction'}]);
    assert.equal(body.store,false);assert.ok(body.include.includes('reasoning.encrypted_content'));
    assert.deepEqual(plan(body).frame.context_management,[{type:'compaction'}]);
    await complete({usage:{input_tokens:257123,input_tokens_details:{cached_tokens:205000}}});
    await cmd('auto');await cmd('status');
    assert.match(notices.at(-1),/auto.*上游.*已确认加密压缩 1 次.*输入：257123 tokens/);
    const next=await request([...source,answer,query]);
    assert.deepEqual(next.input,[rules,compact,config,answer,query]);
    assert.deepEqual(next.context_management,[{type:'compaction'}]);
    await complete({id:'r2',output:[{...answer,id:'msg_2'}],usage:{input_tokens:522}});
    await cmd('');assert.match(notices.at(-1),/1 次.*257123 tokens.*省去 1 个历史项/);
    await cmd('codex');await cmd('status');
    assert.match(notices.at(-1),/codex.*90%.*784800.*已确认加密压缩 0 次/);
    assert.doesNotMatch(notices.at(-1),/257123/);
    assert.deepEqual((await request([...source,answer,query])).input,[...source,answer,query]);
});

test('codex floors 90% of the configured window, fixed limits and invalid input remain distinct',async()=>{
    for (const [window,threshold] of [[872000,784800],[272000,244800],[8193,7373],[1200000,1080000]]) {
        const {cmd,request,complete,notices,events,ctx}=harness(window);
        await cmd('codex');
        const body=await request(source);
        assert.deepEqual(body.context_management,[{type:'compaction',compact_threshold:threshold}]);
        await complete();await cmd('status');assert.match(notices.at(-1),/codex.*已确认加密压缩 1 次.*未报告/);
        for (const arg of ['1023','-4000','1.5','1e4','bogus',String(window)]) {
            await cmd(arg);assert.match(notices.at(-1),/至少 1024/);
        }
        await cmd('status');assert.match(notices.at(-1),/codex.*已确认加密压缩 1 次/);
        await cmd(String(threshold));await cmd('status');assert.match(notices.at(-1),/固定阈值.*已确认加密压缩 0 次/);
        assert.deepEqual((await request(source)).context_management,body.context_management);
        events.model_select({},ctx);assert.equal(await request(source),undefined);
    }
});

test('capture uses terminal usage with streamed output and ignores invalid token counts',()=>{
    const c=new Capture();
    for (const input_tokens of [0,12345,-1,1.2,'500',null]) {
        c.receive({type:'response.created'});
        c.receive({type:'response.output_item.done',output_index:0,item:compact});
        c.receive({type:'response.completed',response:{status:'completed',id:'r',usage:{input_tokens}}});
        assert.deepEqual(c.complete.output,[compact]);
        assert.equal(c.complete.inputTokens,[0,12345].includes(input_tokens)?input_tokens:undefined);
    }
});

test('prefix edits, local compaction and off reset wire state without deleting history',async()=>{
    const {events,ctx,cmd,request,complete,notices}=harness();
    await cmd('auto');await request(source);await complete();
    const history=[...source,answer,query];
    assert.deepEqual((await request(history)).input,[rules,compact,config,answer,query]);
    const edit=[rules,{role:'user',content:'changed'},answer,query];
    assert.deepEqual((await request(edit)).input,edit);
    assert.ok(notices.some(m=>m.includes('丢弃旧压缩项')));
    await request(source);await complete();events.session_compact({},ctx);
    assert.deepEqual((await request(history)).input,history);
    await cmd('1024');assert.equal((await request(source)).context_management[0].compact_threshold,1024);
    await complete();await cmd('off');assert.equal(await request(history),undefined);
    assert.deepEqual(history,[...source,answer,query]);
});
