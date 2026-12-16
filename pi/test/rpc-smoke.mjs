// PI_TEST_CLI=/absolute/path/to/pi-coding-agent/dist/cli.js node pi/test/rpc-smoke.mjs
// Real Pi subprocess, throwaway config, loopback-only fake gateway. Never uses existing Pi credentials.
import {spawn} from 'node:child_process';
import {createServer} from 'node:http';
import {mkdtemp,mkdir,copyFile,readFile,writeFile,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join,resolve,dirname} from 'node:path';
import {fileURLToPath} from 'node:url';
import {createInterface} from 'node:readline';
import assert from 'node:assert/strict';
import {once} from 'node:events';
import {MODEL,PROVIDER,API} from '../siwc-astra/protocol.mjs';
const cli=process.env.PI_TEST_CLI;
assert(cli,'Set PI_TEST_CLI to the Pi CLI JS entry point.');
const tmp=await mkdtemp(join(tmpdir(),'siwc-pi-'));
const replies=[], requests=[], ui=[], errors=[];
let whileStreaming, handshakes=0;
const route={listed:true,source:'upstream',metadata:{input_modalities:['audio']}};
const server=createServer(async(req,res)=>{
    if(req.headers.authorization!=='Bearer fixture') {res.writeHead(401).end();return;}
    if(req.url.startsWith('/v1/capabilities?')) {
        handshakes++;
        res.writeHead(200,{'Content-Type':'application/json'}).end(JSON.stringify({object:'siwc.capabilities',version:1,
            model:MODEL,features:{route_selection:true,compact:true},routes:{siwc:route,codex:route}}));return;
    }
    if(req.url!=='/v1/responses' || !replies.length) {errors.push('unexpected endpoint/request');res.writeHead(400).end();return;}
    let body='';for await (const b of req) body+=b;
    requests.push({body:JSON.parse(body),route:req.headers['x-siwc-upstream']});
    const id='resp_'+requests.length;
    const next=replies.shift();
    if (whileStreaming) {
        const hook=whileStreaming;whileStreaming=undefined;
        try {await hook();} catch (e) {errors.push(e.message);}
    }
    const output=typeof next==='string'?[{type:'message',role:'assistant',phase:'final_answer',status:'completed',id:'msg_'+id,
        content:[{type:'output_text',text:next,annotations:[]}]}]:next;
    res.writeHead(200,{'Content-Type':'text/event-stream'});
    const emit=e=>res.write('data: '+JSON.stringify(e)+'\n\n');
    emit({type:'response.created',response:{id,model:MODEL,status:'in_progress',output:[]}});
    output.forEach((item,output_index)=>{
        for(const type of ['response.output_item.added','response.output_item.done'])emit({type,item,output_index});
    });
    emit({type:'response.completed',response:{id,model:MODEL,status:'completed',reasoning:requests.at(-1).body.reasoning,
        service_tier:'default',output,usage:{input_tokens:50,output_tokens:5,total_tokens:55}}});
    res.end('data: [DONE]\n\n');
});
let child;
try {
    server.listen(0,'127.0.0.1'); await once(server,'listening');
    const wsPort=Number(process.env.SIWC_WS_TEST_PORT);
    const wsOnly=wsPort && process.env.SIWC_WS_TEST_ONLY==='1';
    const wsRetry=wsPort && process.env.SIWC_WS_TEST_RETRY==='1';
    const wsClock=wsPort && process.env.SIWC_WS_TEST_CLIENT==='1';
    const attempts=[],outcomes=[],rejections=[],executions=[],startedFailures=[];
    const baseUrl=`http://127.0.0.1:${wsPort || server.address().port}/v1`;
    const model={id:MODEL,reasoning:true,contextWindow:872000,maxTokens:128000,input:['text','image'],
        thinkingLevelMap:{off:null,max:'max'},compat:{supportsDeveloperRole:false,supportsStrictMode:false}};
    await writeFile(join(tmp,'models.json'),JSON.stringify({providers:{[PROVIDER]:{api:API,apiKey:wsPort?'test':'fixture',baseUrl,models:[model]}}}));
    const retry=wsRetry || wsClock ? {enabled:true,baseDelayMs:10} : {enabled:false};
    await writeFile(join(tmp,'settings.json'),JSON.stringify({retry,defaultThinkingLevel:'max'}));
    await writeFile(join(tmp,'siwc-astra.json'),JSON.stringify({ws:wsOnly?'only':true,fast:true,compact:wsPort?'off':'codex'}));
    await writeFile(join(tmp,'note.txt'),'offline');
    const extension=process.env.PI_TEST_EXTENSION || fileURLToPath(new URL('../siwc-astra/index.ts',import.meta.url));
    // Mirror a global installation inside the isolated agent directory. Do not discover user packages.
    const extensionDir=join(tmp,'extensions','siwc-astra');
    await mkdir(extensionDir,{recursive:true});
    for (const name of ['index.ts','protocol.mjs','media.mjs','transport.mjs','native.mjs']) {
        await copyFile(join(dirname(resolve(extension)),name),join(extensionDir,name));
    }
    const env={HOME:tmp,USERPROFILE:tmp,TEMP:tmp,TMP:tmp,PI_CODING_AGENT_DIR:tmp,PI_OFFLINE:'1'};
    for(const name of ['SystemRoot','SYSTEMROOT','PATH','PATHEXT','ComSpec','LANG','WINDIR']) if(process.env[name]) env[name]=process.env[name];
    child=spawn(process.execPath,[resolve(cli),'--offline','--agent-dir',tmp,'--mode','rpc','--no-session',
        '--no-prompt-templates','--no-context-files','--no-skills','--no-themes',
        '--provider',PROVIDER,'--model',MODEL,'--tools',wsPort && !wsClock?'read':'+read,-write,-edit,-bash'],{cwd:tmp,env,stdio:'pipe'});
    const lines=createInterface({input:child.stdout});
    child.stderr.on('data',b=>process.stderr.write(b));
    let seq=0;
    const pending=new Map();
    lines.on('line',line=>{
        const e=JSON.parse(line);
        if (e.type==='extension_error') errors.push(e.error);
        if (e.type==='message_end' && e.message?.stopReason==='error') {
            if ((wsRetry || wsClock) && /429/.test(e.message.errorMessage)) rejections.push(e.message.errorMessage);
            else if (wsRetry && /siwc_ws_busy/.test(e.message.errorMessage)) startedFailures.push(e.message.errorMessage);
            else errors.push(e.message.errorMessage);
        }
        if (e.type==='auto_retry_start') attempts.push([e.attempt,e.maxAttempts]);
        if (e.type==='auto_retry_end') outcomes.push(e.success);
        if (e.type==='tool_execution_start') executions.push(e.toolName);
        if(e.type==='extension_ui_request' && e.method==='notify') ui.push(e.message);
        if(e.type==='extension_ui_request' && e.method==='confirm') child.stdin.write(JSON.stringify({type:'extension_ui_response',id:e.id,confirmed:true})+'\n');
        if(e.type==='response') pending.get(e.id)?.(e);
        if(e.type==='agent_settled') pending.get('settle')?.(e);
    });
    function wait(id){return new Promise((resolve,reject)=>{
        const timer=setTimeout(()=>reject(Error('RPC timeout '+id+' '+JSON.stringify({ui,errors,requests:requests.length}))),12000);
        pending.set(id,e=>{clearTimeout(timer);pending.delete(id);resolve(e);});
    });}
    async function rpc(type,message,settle=false,streamingBehavior){
        const id=String(++seq),result=wait(id),done=settle?wait('settle'):undefined;
        child.stdin.write(JSON.stringify({id,type,message,streamingBehavior})+'\n');
        const [r]=await Promise.all([result,done]);
        assert(r.success,r.error);assert.deepEqual(errors,[]);return r.data;
    }
    const cmd=msg=>rpc('prompt',msg),ask=msg=>rpc('prompt',msg,true);
    const {commands}=await rpc('get_commands');
    for (const name of ['persistent','goal','fast','ultra','vision','verbosity','astra-route','astra-reset',
        'astra-media','astra-save-image','capabilities','astra-compact','astra-schema','native-tools','astra-ws']) {
        assert.equal(commands.filter(c=>c.name===name).length,1,'missing or duplicate /'+name);
    }
    await cmd('/capabilities local');
    assert(ui.at(-1).includes('WS? · Fast?'),JSON.stringify(ui));
    await cmd('/astra-ws status');
    assert(ui.at(-1).includes('首次请求前'),JSON.stringify(ui));
    assert.equal(handshakes,0,'no network during startup or local status checks');
    await cmd('/astra-compact now');assert.match(ui.at(-1),/没有可压缩/);
    assert.equal(handshakes,0,'empty history should not start a request');
    if (wsOnly) {
        await cmd('/astra-ws status');assert.match(ui.at(-1),/WS Only/);
        await ask('recover tool response');await ask('recover lost reference');await ask('new delta');
        await cmd('/astra-ws status');
        assert.match(ui.at(-1),/WS Only .*全量 3 · 增量 2 · 回退 0 · 重连 2 · 恢复 1/);
        assert.deepEqual(executions,['read']);assert.deepEqual(attempts,[]);
        await cmd('/astra-ws on');assert(!ui.at(-1).includes('WS Only'));
        await cmd('/astra-ws only');assert.match(ui.at(-1),/WS Only/);
        console.log('PASS: WS Only resumes a partial stream, executes one tool, restores full WS then delta');
    } else if (wsClock) {
        await cmd('/persistent client 2');await ask('check the clock');await ask('back to normal');
        assert.deepEqual(executions,['curr_time']);assert.deepEqual(attempts,[[1,3]]);
        assert.deepEqual(outcomes,[true]);assert.equal(rejections.length,1);
        assert(!ui.some(t=>t.includes('未确认 effort') || t.includes('没有观察到 reasoning_deadline')),JSON.stringify(ui));
        console.log('PASS: WS client clock executes once; Pi retries rejected delta, then normal task');
    } else if (wsRetry) {
        const budget=[[1,3],[2,3],[3,3]];
        await ask('synthetic tool then failover');
        assert.deepEqual(attempts,budget);assert.deepEqual(outcomes,[true]);
        assert.equal(rejections.length,3);assert.deepEqual(executions,['read']);
        await ask('warm follow-up');await cmd('/astra-ws status');
        assert(ui.some(msg=>msg.includes('增量 2') && msg.includes('全量 4') && msg.includes('回退 0')),JSON.stringify(ui));
        await ask('exhaust the retry budget');
        assert.deepEqual(attempts,[...budget,...budget]);assert.deepEqual(outcomes,[true,false]);
        assert.deepEqual(executions,['read']);assert.equal(rejections.length,7);
        await ask('reject after response.created');
        assert.equal(startedFailures.length,1);assert.equal(rejections.length,7);
        assert.deepEqual(attempts,[...budget,...budget]);
        assert(!ui.some(msg=>/429|未重放|限流/.test(msg)),JSON.stringify(ui));
        console.log('PASS: real Pi native 3 retries, single tool execution, WS delta recovery and bounded failure');
    } else if (wsPort) {
        await cmd('/persistent client 5'); // This CLI uses --tools read only.
        assert(ui.at(-1).includes('未开启'),JSON.stringify(ui));
        await ask('synthetic prefix '+'abcd '.repeat(16000));
        await ask('second turn');
        await cmd('/verbosity high');await ask('changed parameters');
        await cmd('/astra-route siwc');await ask('route change');
        await cmd('/astra-ws status');
        assert(ui.some(msg=>msg.includes('增量 2') && msg.includes('全量 3') && msg.includes('回退 0')),JSON.stringify(ui));
        assert(ui.some(msg=>msg.includes('缓存读取 5120/6000')),JSON.stringify(ui));
        await ask('/astra-compact now');assert.match(ui.at(-1),/已确认本次原生加密压缩/);
        await ask('first request using the compressed window');
        await cmd('/astra-ws off');await cmd('/astra-ws status');
        assert(ui.at(-1).includes('WebSocket 关闭'));
        await cmd('/astra-ws on');assert.match(ui.at(-1),/WS[?] · siwc · Fast[?]/);
        await cmd('/astra-ws off');assert.deepEqual(errors,[]);
        console.log('PASS: real Pi RPC -> automatic WS + Fast -> mock WS, tool call + user delta, settings/route resets and manual compaction');
    } else {
    const preferences=join(tmp,'siwc-astra.json');
    const prefs=async()=>JSON.parse(await readFile(preferences,'utf8'));
    // Simulate a separate update after session start. Never save the temporary WS off.
    const shared={ws:true,fast:true,compact:'codex',extra:{local:true}};
    await writeFile(preferences,'\uFEFF'+JSON.stringify(shared));
    await cmd('/astra-ws off');await cmd('/fast off');
    assert.match(ui.at(-1),/已保存/);
    assert.deepEqual(await prefs(),{...shared,fast:false});
    await cmd('/fast status');assert.match(ui.at(-1),/请求：关.*默认：关/);
    await cmd('/astra-compact status');assert.match(ui.at(-1),/codex.*90%.*784800/);
    replies.push('ordinary');await ask('hi');
    assert.deepEqual(requests[0].body.context_management,[{type:'compaction',compact_threshold:784800}]);
    assert.equal(handshakes,0,'manual off must cancel pending automatic WS');
    assert.equal(requests[0].body.reasoning.effort,'max');assert.equal(requests[0].body.service_tier,undefined);
    await cmd('/astra-reset');assert(!ui.at(-1).includes('Fast?'));
    await rpc('new_session');
    await cmd('/fast status');assert.match(ui.at(-1),/请求：关.*默认：关/);
    await cmd('/fast on');assert.deepEqual(await prefs(),shared);
    await cmd('/astra-reset');assert(ui.at(-1).includes('WS? · Fast?'));
    await cmd('/astra-route siwc');await cmd('/verbosity high');await cmd('/persistent native');
    replies.push([{type:'reasoning_deadline',id:'dl_abc',deadline:new Date(Date.now()+86400000).toISOString()},
        {type:'current_time_reminder',id:'t_abc',current_time:'2026-12-14T12:00:00Z'},
        {type:'function_call',name:'read',id:'fc_1',call_id:'call_1',status:'completed',arguments:'{"path":"note.txt"}'}], 'finished');
    await ask('use the read tool');
    assert.equal(requests.length,3,JSON.stringify(ui));
    for (const r of requests.slice(1)) {
        assert.equal(r.route,'siwc',JSON.stringify(ui));assert.equal(r.body.service_tier,'priority');
        assert.equal(r.body.text.verbosity,'high');assert.equal(r.body.reasoning.effort,undefined);
        assert.equal(r.body.reasoning.experimental.persistent.deadline,'24h');assert(r.body.tools.some(t=>t.type==='clock'));
    }
    assert.equal(ui.filter(msg=>msg.includes('上游返回 default')).length,1);
    assert.equal(ui.filter(msg=>msg.includes('保持 SSE')).length,1);
    assert.equal(handshakes,2,'one route probe and one WS probe');
    assert.deepEqual(requests[2].body.input.slice(-4).map(x=>x.type),['reasoning_deadline','current_time_reminder','function_call','function_call_output']);
    await cmd('/astra-reset');replies.push('run the next check\n[[ASTRA:CONTINUE]]','done');
    await ask('/goal verify locally');assert.equal(requests.length,5,JSON.stringify(ui));
    assert.deepEqual(requests[3].body.input[0],requests[0].body.input[0]);
    assert.equal(requests[4].route,undefined);assert(!requests[4].body.input.some(t=>t.type==='reasoning_deadline'));
    assert.equal(requests[4].body.reasoning.effort,'max');assert.equal(requests[4].body.tools.some(t=>t.type==='clock'),false);
    const wave=Buffer.from('524946460400000057415645','hex');await writeFile(join(tmp,'fixture.wav'),wave);
    replies.push('audio','no audio');await ask('/astra-media audio fixture.wav -- listen');await ask('another request');
    const audio=r=>r.body.input.some(t=>Array.isArray(t.content)&&t.content.some(c=>c.type==='input_audio'));
    assert(audio(requests[5]));assert(!audio(requests[6]));
    // Pi delivers the follow-up without another before_agent_start. Media must expire first.
    whileStreaming=()=>rpc('prompt','unrelated follow-up',false,'followUp');
    replies.push('first task','queued task');await ask('/astra-media audio fixture.wav -- one task only');
    assert(audio(requests[7]));assert(!audio(requests[8]));
    await cmd('/astra-route codex');await cmd('/persistent native');
    whileStreaming=()=>rpc('prompt','unrelated second task',false,'followUp');
    replies.push([{type:'reasoning_deadline',id:'dl_2',deadline:1800000000},
        {type:'message',role:'assistant',phase:'final_answer',id:'msg_2nd',status:'completed',content:[{type:'output_text',text:'first',annotations:[]}]}], 'next');
    await ask('native until queued');
    assert.equal(requests[9].body.reasoning.experimental.persistent.deadline,'24h');
    assert.equal(requests[10].body.reasoning.effort,'max');
    assert(!requests[10].body.input.some(i=>i.type==='reasoning_deadline'));
    assert.equal(handshakes,4,'no repeated WS probes after fallback until reset');
    await cmd('/astra-route auto');
    await cmd('/persistent client 2');
    assert(ui.at(-1).includes('Pi 时限 2min'),JSON.stringify(ui));
    replies.push([{type:'function_call',name:'curr_time',id:'fc_time',call_id:'call_time',status:'completed',arguments:'{}'}], 'done', 'ordinary');
    await ask('check clock');await ask('new task');
    assert.equal(requests.length,14);assert.deepEqual(executions,['read','curr_time']);
    const [first,second,normal]=requests.slice(-3).map(r=>r.body);
    for(const body of [first,second]) {
        assert.equal(body.reasoning.effort,'disabled');assert.equal(body.reasoning.experimental,undefined);
        assert.equal(body.service_tier,undefined);assert(!body.tools.some(t=>t.type==='clock'));
        assert.equal(body.tools.filter(t=>t.name==='curr_time').length,1);
    }
    assert.deepEqual(second.input.slice(0,first.input.length),first.input);
    const result=second.input.at(-1);
    assert.equal(result.type,'function_call_output');assert.equal(result.call_id,'call_time');
    assert.match(JSON.stringify(result.output),/UTC .*deadline .*seconds remaining/);
    assert.equal(normal.reasoning.effort,'max');assert.equal(normal.service_tier,'priority');
    assert(!normal.tools.some(t=>t.name==='curr_time'));assert(!JSON.stringify(normal.input).includes('For this task only: started'));
    await cmd('/persistent client 1');
    whileStreaming=()=>rpc('prompt','queued ordinary request',false,'followUp');
    replies.push('clock task','queued response');await ask('client task before queued input');
    assert.equal(requests[14].body.reasoning.effort,'disabled');assert.equal(requests[15].body.reasoning.effort,'max');
    assert(!requests[15].body.tools.some(t=>t.name==='curr_time'));
    assert(!JSON.stringify(requests[15].body.input).includes('For this task only: started'));
    await cmd('/astra-compact auto');
    const compact={type:'compaction',id:'cmp_rpc',encrypted_content:'fixture'};
    replies.push([compact,{type:'message',role:'assistant',phase:'final_answer',status:'completed',id:'msg_compacted',
        content:[{type:'output_text',text:'compacted',annotations:[]}]}], 'follow-up');
    await ask('compact this history');await ask('continue after compaction');
    for (const {body} of requests.slice(-2)) assert.deepEqual(body.context_management,[{type:'compaction'}]);
    assert(requests.at(-1).body.input.some(x=>x.id===compact.id));
    await cmd('/astra-compact status');assert.match(ui.at(-1),/auto.*已确认加密压缩 1 次.*输入：50 tokens/);
    // Use the previous window for the immediate turn, then keep the new one even if
    // a subsequent manual attempt returns just an acknowledgement.
    const now={...compact,id:'cmp_now',encrypted_content:'manual'};
    const ack={type:'message',role:'assistant',phase:'final_answer',status:'completed',id:'msg_now',
        content:[{type:'output_text',text:'OK',annotations:[]}]};
    const beforeNow=requests.length;
    replies.push([now,ack]);await ask('/astra-compact now');
    assert.equal(requests.length,beforeNow+1);
    const manual=requests.at(-1).body;
    assert.deepEqual(manual.context_management,[{type:'compaction',compact_threshold:2048}]);
    assert(manual.input.some(x=>x.id===compact.id));
    assert.deepEqual(manual.tools,[]);assert.equal(manual.max_output_tokens,256);
    assert.match(ui.at(-1),/已确认本次原生加密压缩/);
    await cmd('/astra-compact status');assert.match(ui.at(-1),/auto.*已确认加密压缩 2 次/);
    replies.push('OK');await ask('/astra-compact now'); // An assistant acknowledgement is NOT confirmation.
    assert.match(ui.at(-1),/本次未确认原生压缩/);
    replies.push('next');await ask('continue after manual compaction');
    const after=requests.at(-1).body;
    assert.deepEqual(after.context_management,[{type:'compaction'}]);
    assert(after.tools.some(t=>t.name==='read'));
    assert(after.input.some(x=>x.id===now.id));assert(!after.input.some(x=>x.id===compact.id));
    assert(!JSON.stringify(after.input).includes('compact this history'));
    await cmd('/astra-compact off');replies.push('ordinary');await ask('full history');
    assert.equal(requests.at(-1).body.context_management,undefined);
    assert(!requests.at(-1).body.input.some(x=>x.type==='compaction'));
    assert(JSON.stringify(requests.at(-1).body.input).includes('compact this history'));
    await cmd('/astra-route codex');
    whileStreaming=()=>rpc('prompt','queued after manual',false,'followUp');
    replies.push([{...now,id:'cmp_off'},{...ack,id:'msg_off'}],'normal');await ask('/astra-compact now');
    assert.equal(requests.at(-2).route,'codex');
    assert.equal(requests.at(-1).body.context_management,undefined);
    assert(requests.at(-1).body.input.some(x=>x.id==='cmp_off'));
    assert(requests.at(-1).body.tools.some(t=>t.name==='read'));
    await cmd('/astra-compact off');replies.push('reset');await ask('after explicit off');
    assert(!requests.at(-1).body.input.some(x=>x.type==='compaction'));
    await cmd('/astra-reset');await cmd('/astra-compact status');assert.match(ui.at(-1),/codex.*784800/);
    for (const invalid of ['{','[]','null']) {
        await writeFile(preferences,invalid);
        await cmd('/fast off');assert.match(ui.at(-1),/未保存/);
        assert.equal(await readFile(preferences,'utf8'),invalid);
        await cmd('/fast status');assert.match(ui.at(-1),/请求：关.*默认：开/);
    }
    await rm(preferences);
    await cmd('/fast off');assert.deepEqual(await prefs(),{fast:false});
    await rpc('new_session');await cmd('/fast');assert.match(ui.at(-1),/请求：关.*默认：关/);
    const sent=requests.length;
    await cmd('/astra-ws only');assert.match(ui.at(-1),/WS Only 已阻止/);
    await ask('must not use HTTP');
    await cmd('/astra-ws status');assert.match(ui.at(-1),/WS Only/);
    assert.equal(requests.length,sent);
    assert.equal(replies.length,0);assert.deepEqual(errors,[]);
    console.log('PASS: isolated Pi RPC / default Max / route + Fast / native tool replay / bounded goal / media isolation / client clock / inline compaction;',requests.length,'loopback requests');
    }
} finally {
    if(child && child.exitCode===null) {const exit=once(child,'exit');child.kill();await exit;}
    server.closeAllConnections();server.close();await rm(tmp,{recursive:true,force:true,maxRetries:3});
}
