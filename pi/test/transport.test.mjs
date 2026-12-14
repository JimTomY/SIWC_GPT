import test from 'node:test';
import assert from 'node:assert/strict';
import {Transport,plan} from '../siwc-astra/transport.mjs';
import {MODEL} from '../siwc-astra/protocol.mjs';

const url='http://127.0.0.1:1/v1/responses';
const msg={role:'user',content:'hello'};
const base={model:MODEL,input:[msg],prompt_cache_key:'session',stream:true,store:false,reasoning:{effort:'max'},tools:[]};
const output={type:'message',role:'assistant',id:'msg_1',phase:'final_answer',status:'completed',content:[{type:'output_text',text:'ok',annotations:[]}]};
const done={type:'response.completed',response:{id:'resp_1',status:'completed',output:[output],usage:{input_tokens:2000,input_tokens_details:{cached_tokens:1920}}}};
const follow={...base,input:[msg,output,{role:'user',content:'next'}]};

function fixture() {
    const calls=[], fallback=[], labels=[], connections=[];
    class Mock {
        constructor(endpoint,options) {
            this.readyState=0;this.options=options;connections.push(this);
            queueMicrotask(()=>{if(this.readyState===0){this.readyState=1;this.onopen?.();}});
        }
        send(text){calls.push(JSON.parse(text));}
        emit(data){this.onmessage?.({data:JSON.stringify(data)});}
        close(){this.readyState=3;this.onclose?.();}
    }
    const tr=new Transport(x=>labels.push(x),Mock);
    const request=(body,extra={},signal)=>tr.send(url,{method:'POST',body:JSON.stringify(body),headers:{authorization:'Bearer test','session-id':'session',...extra}},
        async(u,init)=>{fallback.push(JSON.parse(init.body));return new Response('http');},url,signal);
    return {tr,request,calls,connections,fallback,labels};
}

test('only exact input lineage, matching settings, complete reply and new items get a delta',()=>{
    const first=plan(base),last={...first.mark,id:'resp_1',output:[output]};
    const next=plan(follow,last);
    assert.deepEqual(next.frame.input,follow.input.slice(-1));assert.equal(next.frame.previous_response_id,'resp_1');
    assert(!('stream' in next.frame));assert.equal(next.frame.store,false);
    for (const patch of [{input:follow.input.slice(0,-1)}, {reasoning:{effort:'low'}}, {tools:[{type:'web_search'}]},
        {input:[{...msg,content:'edited'},output,msg]}, {input:[msg,{...output,phase:'commentary'},msg]},
        {input:[msg,{...output,id:'foreign'},msg]}, {input:[msg,{...output,content:[]},msg]}, {input:[msg,msg]}]) {
        assert.equal(plan({...follow,...patch},last).frame.previous_response_id,undefined);
    }
});

test('SIWC raw history and Pi-normalized output both qualify without accepting edited text',()=>{
    const raw={...output,content:[{...output.content[0],logprobs:[]}]};
    const last={...plan(base).mark,id:'resp_1',output:[raw]};
    for (const item of [raw,output]) {
        const result=plan({...follow,input:[msg,item,msg]},last);
        assert.equal(result.frame.previous_response_id,'resp_1');
        assert.deepEqual(result.frame.input,[msg]);
    }
    const changed={...raw,content:[{...raw.content[0],text:'edited'}]};
    assert.equal(plan({...follow,input:[msg,changed,msg]},last).frame.previous_response_id,undefined);
});

test('key, route, or authorization changes discard the connection, and cache stats reflect wire usage',async()=>{
    const f=fixture();
    for(const [n,extra] of [{},{},{'session-id':'another'},{authorization:'Bearer changed'},{'x-siwc-upstream':'siwc'}].entries()) {
        const p=f.request(n?follow:base,extra);await Promise.resolve();
        f.connections.at(-1).emit(done);const res=await p;assert.equal(res.status,200);assert.match(await res.text(),/response.completed/);
    }
    assert.equal(f.connections.length,4);assert.equal(f.tr.stats.delta,1);assert.equal(f.tr.stats.full,4);
    assert.equal(f.tr.stats.input,10000);assert.equal(f.tr.stats.read,9600);assert.deepEqual(f.fallback,[]);f.tr.dispose();
});

test('explicit lost reference replays only original full request over HTTP once before any output',async()=>{
    const f=fixture();let p=f.request(base);await Promise.resolve();const ws=f.connections[0];ws.emit(done);await (await p).text();
    p=f.request(follow);ws.emit({type:'error',code:'previous_response_not_found'});
    assert.equal(await (await p).text(),'http');assert.deepEqual(f.fallback,[follow]);assert.equal(f.tr.stats.fallback,1);
    assert.equal(ws.readyState,3);assert(f.tr.disabled);
});

test('only Pi retries first-frame throttles, with a fresh full request then deltas again',async()=>{
    const f=fixture();let p=f.request(base);await Promise.resolve();const ws=f.connections[0];
    ws.emit(done);await (await p).text();
    p=f.request(follow);ws.emit({type:'error',code:'siwc_ws_busy',status_code:429,retryable:true});
    const rejected=await p;
    assert.equal(rejected.status,429);assert.equal(ws.readyState,3);
    assert.equal(f.calls.length,2);assert.equal(f.calls[1].previous_response_id,'resp_1');
    assert.deepEqual(f.fallback,[]);assert(!f.tr.disabled);
    p=f.request(follow);await Promise.resolve();const next=f.connections[1];
    assert.deepEqual(f.calls[2].input,follow.input);assert(!f.calls[2].previous_response_id);
    next.emit({...done,response:{...done.response,id:'resp_2'}});await (await p).text();
    p=f.request({...follow,input:[...follow.input,output,msg]});
    assert.equal(f.calls[3].previous_response_id,'resp_2');next.emit(done);await (await p).text();
    f.tr.dispose();
});

test('an invalidated warm socket reconnects once before submission, not a permanent SSE downgrade',async()=>{
    const f=fixture();let p=f.request(base);await Promise.resolve();const ws=f.connections[0];
    ws.emit(done);await (await p).text();p=f.request(follow);
    ws.emit({type:'siwc.ws.unavailable'});await Promise.resolve();
    assert.equal(f.connections.length,2);assert.deepEqual(f.calls[2].input,follow.input);
    assert.equal(f.calls[2].previous_response_id,undefined);assert.deepEqual(f.fallback,[]);
    f.connections[1].emit({type:'siwc.ws.unavailable'});assert.equal(await (await p).text(),'http');
    assert.equal(f.connections.length,2);assert.deepEqual(f.fallback,[follow]);f.tr.dispose();
});

test('no retryable status on partial streams, exhausted routes or unconfirmed errors',async()=>{
    for (const stage of ['created','output','exhausted','unknown','legacy']) {
        const f=fixture(),p=f.request(base);await Promise.resolve();const ws=f.connections[0];
        if (stage==='created') ws.emit({type:'response.created',response:{id:'r'}});
        if (stage==='output') ws.emit({type:'response.output_text.delta',delta:'partial'});
        ws.emit({type:'error',code:'siwc_ws_busy',status_code:429,message:'429 rate limit',
            retryable:stage==='legacy'?undefined:stage==='unknown'?'yes':stage!=='exhausted'});
        const res=await p;assert.equal(res.status,200);assert.doesNotMatch(await res.text(),/429|rate limit/);
        assert.equal(f.calls.length,1);assert.deepEqual(f.fallback,[]);f.tr.dispose();
    }
});

test('account-scoped resources do not get automatic WS failover',async()=>{
    for (const extra of [{tools:[{type:'file_search',vector_store_ids:['vs_test']}]},
                         {input:[{role:'user',content:[{type:'input_video_reference',file_id:'file-test'}]}]}]) {
        const f=fixture(),p=f.request({...base,...extra});await Promise.resolve();
        f.connections[0].emit({type:'error',code:'siwc_ws_busy',status_code:429,retryable:true});
        const res=await p;assert.equal(res.status,400);assert.match(await res.text(),/siwc_ws_bound/);
        assert.deepEqual(f.fallback,[]);assert.equal(f.calls.length,1);f.tr.dispose();
    }
});

test('no retry on disconnect after submission, partial generation, or unclassified rejection',async()=>{
    for(const stage of ['sent','partial','rejected']) {
        const f=fixture();const p=f.request(base);await Promise.resolve();const ws=f.connections[0];
        if (stage==='partial') ws.emit({type:'response.created',response:{id:'r'}});
        if (stage==='rejected') ws.emit({type:'error',code:'siwc_ws_busy',message:'wait'});
        else ws.close();
        const res=await p;
        if(stage==='partial') await assert.rejects(res.text());
        if(stage==='sent') assert.equal(res.status,400);
        if(stage==='rejected') assert.match(await res.text(),/siwc_ws_busy/);
        assert.equal(f.calls.length,1);assert.deepEqual(f.fallback,[]);f.tr.dispose();
    }
});

test('cancel closes only the current socket; unreachable upgrade falls back before sending',async()=>{
    const f=fixture();const ac=new AbortController();const p=f.request(base,{},ac.signal);await Promise.resolve();ac.abort();
    await assert.rejects(p,{name:'AbortError'});assert.equal(f.connections[0].readyState,3);assert.deepEqual(f.fallback,[]);
    const next=f.request(base);f.connections.at(-1).close();assert.equal(await (await next).text(),'http');
    assert.equal(f.calls.length,1);assert.deepEqual(f.fallback,[base]);
});
