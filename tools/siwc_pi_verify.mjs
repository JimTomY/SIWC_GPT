// Explicit synthetic Pi SDK check. Only the fixture or read-only clock is allowed.
// No project context, regular Pi tools, user prompts or saved sessions.
// PI_SDK_PATH=... node tools/siwc_pi_verify.mjs --live codex ws native
import {randomBytes} from 'node:crypto';
import {mkdtemp,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath,pathToFileURL} from 'node:url';
import {MODEL,PROVIDER,API,hasDeadline} from '../pi/siwc-astra/protocol.mjs';

const [flag,route,transport,feature,...extra]=process.argv.slice(2);
if (flag!=='--live' || extra.length || !['siwc','codex'].includes(route) || !['sse','ws'].includes(transport) ||
    !['native','client','compact','combined'].includes(feature) || !process.env.PI_SDK_PATH) {
    console.error('PI_SDK_PATH=<Pi package> node tools/siwc_pi_verify.mjs --live siwc|codex ws|sse native|client|compact|combined (uses real quota)');
    process.exit(2);
}
const report={route,transport,feature,requests:[],responses:[],errors:[],tools:[],verified:false};
const marker='PRJ'+randomBytes(6).toString('hex');
const timed=feature==='client'||feature==='combined', compact=feature==='compact'||feature==='combined';
const extension=fileURLToPath(new URL('../pi/siwc-astra/index.ts',import.meta.url));
function errorClass(message) {
    if (/unsupported tool type.*clock|clock.*(?:unsupported|not supported)/i.test(message)) return 'unsupported_clock';
    if (/siwc_ws_rejected/.test(message)) return 'ws_rejected';
    if (/429|quota|limit_reached|siwc_ws_busy|限额/.test(message)) return 'limited';
    if (/siwc_ws_unavailable|503/.test(message)) return 'unavailable';
    if (/400/.test(message)) return 'bad_request';
    return 'not_completed';
}
async function run() {
    const {ModelRuntime,DefaultResourceLoader,createAgentSession,SessionManager,SettingsManager}=await import(pathToFileURL(join(process.env.PI_SDK_PATH,'dist/index.js')).href);
    const modelRuntime=await ModelRuntime.create();
    const model=modelRuntime.getModel(PROVIDER,MODEL);
    if (!model || model.api!==API) throw Error();
    const cwd=await mkdtemp(join(tmpdir(),'pi-astra-verify-'));
    process.env.PI_CODING_AGENT_DIR=cwd;
    let session,timer,routeConfirmed=false,wsReady=false,connected=false,cutoff=0;
    try {
        const settingsManager=SettingsManager.inMemory({retry:{enabled:false,provider:{maxRetries:0}},cacheWarming:'off',compaction:{enabled:false}});
        const monitor=pi=>{
            pi.on('before_provider_headers',(e,ctx)=>{
                if (e.headers['X-SIWC-Upstream']!==route) {report.errors.push('route_mismatch');ctx.abort();}
            });
            pi.on('before_provider_request',(e,ctx)=>{
                const p=e.payload;
                const hosted=p.reasoning?.experimental?.persistent?.deadline==='24h' && !p.reasoning?.effort && p.tools?.some(t=>t.type==='clock');
                const expected=feature==='native' ? hosted : (!timed || (p.reasoning?.effort==='disabled' && p.tools?.some(t=>t.name==='curr_time'))) && (!compact || !!p.context_management);
                if (!expected || report.errors.length || report.requests.length>=2 || p.store!==false || p.model!==MODEL) {
                    report.errors.push('unexpected_payload');ctx.abort();return;
                }
                report.requests.push({hosted:!!hosted,hasCompaction:p.input.some(x=>x.type==='compaction'&&!!x.encrypted_content),
                    markerVisible:JSON.stringify(p.input).includes(marker),bytes:Buffer.byteLength(JSON.stringify(p.input))});
                return {...p,max_output_tokens:256};
            });
            pi.on('after_provider_response',e=>{
                const req=report.requests.at(-1);
                if (req) {req.status=e.status;req.ws=['ws-full','ws-delta'].includes(e.headers['x-siwc-transport']);}
            });
            pi.on('provider_stream_event',e=>{
                if (e.data?.type!=='response.completed') return;
                const r=e.data.response,items=r.output??[];
                const time=items.find(hasDeadline);
                const deadline=typeof time?.deadline==='number' ? time.deadline*(time.deadline<1e11?1000:1) : Date.parse(time?.deadline);
                const valid=deadline>Date.now() && deadline<Date.now()+25*3600_000;
                if (valid && !cutoff) cutoff=deadline;
                const count=n=>Number.isSafeInteger(n)&&n>=0?n:undefined;
                report.responses.push({completed:r.status==='completed',deadline:valid,sameDeadline:!time || deadline===cutoff,
                    clientEffort:r.reasoning?.effort==='disabled',compaction:items.some(t=>t.type==='compaction' && !!t.encrypted_content),
                    input:count(r.usage?.input_tokens),output:count(r.usage?.output_tokens),reasoning:count(r.usage?.output_tokens_details?.reasoning_tokens)});
            });
            pi.on('tool_call',(e,ctx)=>{
                if (report.tools.length || !['curr_time','fixture_marker'].includes(e.toolName)) {
                    report.errors.push('unexpected_tool');ctx.abort();return {block:true,reason:'Fixture complete',terminate:true};
                }
                report.tools.push(e.toolName);
            });
            pi.on('message_end',e=>{if (e.message.role==='assistant' && e.message.stopReason==='error') report.errors.push(errorClass(e.message.errorMessage));});
        };
        const loader=new DefaultResourceLoader({cwd,agentDir:cwd,settingsManager,noExtensions:true,noSkills:true,noContextFiles:true,
            noPromptTemplates:true,noThemes:true,systemPrompt:'Do exactly the synthetic verification task. Finish immediately after answering.',
            additionalExtensionPaths:[extension],extensionFactories:[monitor]});
        await loader.reload();if (loader.getExtensions().errors.length) throw Error();
        const fixture={name:'fixture_marker',label:'Fixture',description:'Return a synthetic verification marker.',parameters:{type:'object',properties:{},additionalProperties:false},
            execute:async()=>({content:[{type:'text',text:marker}],details:{}})};
        const sessionManager=SessionManager.inMemory(cwd);
        if (compact) {
            // Old user requests can be kept verbatim inside a compacted window. Use
            // an old *assistant* response to measure reduction, not just wire bytes.
            sessionManager.appendMessage({role:'user',content:'Give me the project code and retain it for the final verification.',timestamp:Date.now()});
            sessionManager.appendMessage({role:'assistant',api:API,provider:PROVIDER,model:MODEL,stopReason:'stop',timestamp:Date.now(),
                usage:{input:0,output:0,cacheRead:0,cacheWrite:0,totalTokens:0,cost:{input:0,output:0,cacheRead:0,cacheWrite:0,total:0}},
                content:[{type:'text',text:`The only project code is ${marker}. Retain it exactly. Unimportant padding: ${'padding '.repeat(2300)}`}]});
        }
        ({session}=await createAgentSession({model,modelRuntime,cwd,agentDir:cwd,resourceLoader:loader,settingsManager,
            thinkingLevel:'low',sessionManager,tools:feature==='native'?['fixture_marker']:timed?['curr_time']:[],
            customTools:feature==='native'?[fixture]:[]}));
        await session.bindExtensions({mode:'tui',uiContext:{notify:()=>{},setStatus:(name,value)=>{
            if (name!=='siwc-astra') return;
            routeConfirmed=String(value).split(' · ').includes(route);
            wsReady=String(value).includes('WS?');
            if (/WS full|WS Δ/.test(String(value))) connected=true;
        }},onError:()=>report.errors.push('extension_error')});
        timer=setTimeout(()=>{report.errors.push('timeout');void session.abort();},60000);
        await session.prompt('/astra-route '+route);
        if (!routeConfirmed) throw Error();
        await session.prompt('/astra-ws '+(transport==='ws'?'on':'off'));
        if (transport==='ws'&&!wsReady) throw Error();
        if (compact) await session.prompt('/astra-compact 2048');
        if (feature==='compact') {
            await session.prompt('Remember the previous project code for the next question. Reply only OK.');
            if (report.responses[0]?.compaction && !report.errors.length)
                await session.prompt('What was the project code? Reply with only the exact code.');
        } else {
            await session.prompt(feature==='native'?'/persistent native':'/persistent client 1');
            await session.prompt(feature==='native'?'Call fixture_marker once and reply only with its returned marker. Do not wait.':
                feature==='combined'?'Call curr_time exactly once. Reply only with the original project code, a space, then the UTC timestamp returned by the tool, including milliseconds. Do not wait.':
                'Call curr_time exactly once. Reply with only the UTC timestamp it returns, including milliseconds. Do not wait.');
        }
        await session.waitForIdle();
        const text=session.getLastAssistantText()?.trim();
        const toolText=session.messages.find(x=>x.role==='toolResult' && x.toolName==='curr_time')?.content?.[0]?.text;
        const [first,second]=report.responses;
        const stamp=toolText?.match(/^UTC (\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z);/)?.[1];
        report.correct=timed ? !!stamp && text===(compact?marker+' ':'')+stamp : text===marker;
        report.transportMatched=report.requests.length>0 && (transport==='ws'?connected && report.requests.every(r=>r.ws):report.requests.every(r=>!r.ws));
        report.verified=!!(report.transportMatched && report.requests.length===2 && report.responses.length===2 &&
            !report.errors.length && first?.completed && second?.completed && report.correct &&
            (!compact || (first.compaction && report.requests[0].markerVisible && report.requests[1]?.hasCompaction && !report.requests[1].markerVisible)) &&
            (!timed || (first.clientEffort && second.clientEffort && report.tools[0]==='curr_time')) &&
            (feature!=='native'||(first.deadline && second.sameDeadline && report.tools[0]==='fixture_marker')));
    } finally {
        clearTimeout(timer);
        if (session?.isIdle) await session.prompt('/astra-ws off').catch(()=>{});
        session?.dispose();await rm(cwd,{recursive:true,force:true});
    }
}
try {await run();} catch {report.verified=false;report.errors.push('setup_or_transport_failure');}
console.log(JSON.stringify(report));
if (!report.verified || report.errors.length) process.exitCode=1;
