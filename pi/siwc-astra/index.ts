import {readFile} from 'node:fs/promises';
import {join} from 'node:path';
import type {ExtensionAPI, ExtensionContext} from '@earendil-works/pi-coding-agent';
import {API, MODEL, PROVIDER, Capture, Replay, catalogSummary, defaults, hasDeadline, target, transform} from './protocol.mjs';
import {attachment, mediaUsage, parseMedia, saveImage} from './media.mjs';
import {Transport} from './transport.mjs';

const MARK = '[[ASTRA:CONTINUE]]';
const MAX_REVIEW_MS = 20 * 60 * 1000;
const MAX_OUTPUT = 80000;
const STATUS = 'siwc-astra';
const normal = 'off';
type Mode = 'agent' | 'native' | 'off';
type Run = {mode: Mode, remaining:number, started:number, tokens:number,
    last:string, seen:Set<string>, confirmed:boolean, failed:boolean, userSeen:boolean, retryableLimit?:boolean};
type Settings = Omit<ReturnType<typeof defaults>, 'tools'> & {tools:Record<string,unknown>[]};
type Media = Awaited<ReturnType<typeof attachment>>;

async function discover(ctx: ExtensionContext) {
    const model = ctx.model!;
    const auth = await ctx.modelRegistry.getApiKeyAndHeaders(model);
    if (!auth.ok || !auth.apiKey) throw Error('no gateway key');
    const base = new URL(model.baseUrl);
    if ((auth.baseUrl && new URL(auth.baseUrl).href !== base.href) || base.username || base.password ||
        base.search || base.hash || !['http:', 'https:'].includes(base.protocol)) throw Error('invalid gateway');
    base.pathname = base.pathname.replace(/\/$/, '') + '/capabilities';
    base.searchParams.set('model', MODEL);
    const res = await fetch(base, {headers: {Authorization:'Bearer '+auth.apiKey},
        redirect:'error', signal:AbortSignal.timeout(5000)});
    if (!res.ok) { await res.body?.cancel(); throw Error('no gateway handshake'); }
    const data = await res.json();
    const summary = catalogSummary(data);
    return {summary, data};
}

// Opt in explicitly. This is local orchestration, not an undocumented effort value.
function instructions(ultra: boolean, mode: Mode) {
    const lines = [];
    if (ultra) lines.push('For independent subtasks where it helps, proactively use the existing subagent tool, up to two non-recursive workers. Prefer read-only review. Give each worker a narrow scope and verify results yourself. Do not delegate secrets, permissions or actions requiring user approval.');
    if (mode !== 'off') lines.push('Finish the user’s requested objective, verify outcomes with relevant checks, and stop when done, blocked, or approval is needed. No scope expansion or new permissions. Do not invent follow-up work.');
    if (mode === 'agent') lines.push(`If there is actionable unfinished work but you need another turn, state the concrete next step and end with ${MARK} on a line of its own. Never request a continuation when waiting for user input, after completion, or without progress.`);
    return lines.join('\n');
}

export default function astra(pi: ExtensionAPI) {
    let preferences = {ws:false, fast:false};
    let s: Settings = defaults();
    let armed:Mode = normal, limit = 3, run:Run|undefined;
    let capture:Capture|undefined, media:Media|undefined;
    let pending:{prompt:string,mode:Mode,item?:Media}|undefined;
    let expiry:ReturnType<typeof setTimeout>|undefined;
    let image:string|undefined, epoch=0, routeBase='', returnedTier='';
    const replay = new Replay();
    let transport:Transport|undefined, wire='', wsGeneration=0, wsPending=false;
    function stopSocket() {
        wsGeneration++; wsPending=false;
        if (!transport) return;
        transport.dispose();transport=undefined;wire='';
        pi.unregisterProvider(PROVIDER);
    }
    function note(ctx:ExtensionContext, text:string, type:'warning'|'info'|'error'='info') {
        if (ctx.hasUI) ctx.ui.notify(text,type);
    }
    function summary() {
        const mode = run?.mode ?? armed;
        return [wsPending ? 'WS?' : wire,s.route !== 'auto' && s.route, s.fast && (returnedTier ? 'Fast→'+returnedTier : 'Fast?'), s.ultra && 'Ultra·Pi',
            mode==='agent' && `续跑≤${run?.remaining ?? limit}`, mode==='native' && (run?.confirmed?'∞ API':'∞ API?'),
            s.verbosity!=='auto' && `回答:${s.verbosity}`, s.vision!=='auto' && `图:${s.vision}`,
            s.developer && 'developer', s.strict && 'strict', s.threshold && `compact:${s.threshold}`,
            ...s.tools.map(t=>t.type)].filter(Boolean).join(' · ');
    }
    function paint(ctx:ExtensionContext) { if (ctx.hasUI) ctx.ui.setStatus(STATUS, summary() || undefined); }
    function discardPending() {
        clearTimeout(expiry); expiry=undefined; pending=undefined;
    }
    function submit(prompt:string, mode:Mode, item?:Media) {
        // sendUserMessage returns void. Bind even a delayed dispatch to its exact prompt;
        // interception, a failed dispatch or a different input must not arm unrelated work.
        discardPending(); armed='off'; pending={prompt,mode,item};
        expiry=setTimeout(discardPending,30000); expiry.unref();
        try {pi.sendUserMessage(prompt);} catch (e) {discardPending();throw e;}
    }
    function reset(ctx:ExtensionContext, shutdown=false) {
        stopSocket();
        epoch++; s = defaults(); run=undefined; armed=normal; limit=3; routeBase=''; returnedTier='';
        if (!shutdown && target(ctx.model)) {
            s.fast=preferences.fast;
            wsPending=preferences.ws;
        }
        capture=undefined; discardPending(); media=undefined; image=undefined; replay.clear(); paint(ctx);
    }
    const resetContext = (_e:unknown,ctx:ExtensionContext) => reset(ctx);
    pi.on('session_start',async (_e,ctx)=>{
        // Only the user's agent directory can opt in, never a project's settings.
        preferences={ws:false,fast:false};
        try {
            const {getAgentDir}=await import('@earendil-works/pi-coding-agent');
            const config=JSON.parse(await readFile(join(getAgentDir(),'siwc-astra.json'),'utf8'));
            preferences={ws:config?.ws===true, fast:config?.fast===true};
        } catch (err) {
            if ((err as NodeJS.ErrnoException).code!=='ENOENT')
                note(ctx,'无法读取 siwc-astra.json，默认关闭 WebSocket 和 Fast。','warning');
        }
        reset(ctx);
    });
    pi.on('session_shutdown',(_e,ctx)=>reset(ctx,true));
    pi.on('session_tree',resetContext);
    pi.on('model_select',resetContext);
    pi.on('session_compact', (_e,ctx)=>{
        transport?.release();replay.clear(); media=undefined; capture=undefined;
        if (run?.mode==='native') {run.mode='off'; note(ctx,'Pi 已压缩历史，原生计时状态已清除。','warning');paint(ctx);}
    });

    function command(name:string, description:string,
        handler:(arg:string,ctx:ExtensionContext)=>void|Promise<void>, choices:string[]=[]) {
        pi.registerCommand(name, {description,
            getArgumentCompletions:prefix=>choices.filter(x=>x.startsWith(prefix)).map(value=>({value,label:value})),
            async handler(raw,ctx) {
                if (!target(ctx.model)) return note(ctx,`仅对 ${PROVIDER}/${MODEL} 生效。`,'warning');
                const arg=raw.trim();
                const stopping = name==='persistent' && ['stop','off','status',''].includes(arg);
                if (!ctx.isIdle() && !stopping) return note(ctx,'请先等待当前任务结束，或使用 Esc 中止。','warning');
                await handler(arg,ctx);
            }});
    }
    function state(ctx:ExtensionContext) { paint(ctx);note(ctx,`Astra: ${summary() || '默认设置'}（? 表示尚未验证）`); }
    command('capabilities','Astra 选项及网关缓存的能力（不发模型请求）',async(arg,ctx)=>{
        if (!['','local'].includes(arg)) return note(ctx,'/capabilities [local]','warning');
        const info=`${PROVIDER}/${MODEL} · ${ctx.thinkingLevel} · ${summary() || '默认设置'}\n/persistent /goal /ultra /fast /vision /verbosity /astra-ws /astra-route /native-tools /astra-media /astra-compact /astra-schema /astra-reset`;
        if (arg==='local') return note(ctx,info);
        const n=epoch;
        try {
            const result=await discover(ctx);
            if (n===epoch) note(ctx,info+'\n网关 WebSocket: '+(result.data.features?.websocket_delta?'可选':'未启用')+'\n上游目录声明，非推理验证：\n'+result.summary);
        } catch { if (n===epoch) note(ctx,info+'\n未取得 v1 能力清单，请确认网关已升级和连接正常。','warning'); }
    },['local']);
    command('astra-route','显式限定上游类型；需要支持该协议的网关',async(arg,ctx)=>{
        if (!['auto','codex','siwc'].includes(arg)) return note(ctx,'/astra-route auto|codex|siwc','warning');
        const n=epoch;
        if (arg!=='auto') {
            try { await discover(ctx); }
            catch { if (n===epoch) note(ctx,'网关未确认通道路由，设置未改变。','warning');return; }
        }
        if (n!==epoch || !ctx.isIdle()) return;
        transport?.release();replay.clear(); armed='off'; s.route=arg; routeBase=ctx.model!.baseUrl; returnedTier=''; state(ctx);
    },['auto','codex','siwc']);
    command('astra-ws','可选 WebSocket 增量传输（仅本会话）；不更改模型和思考强度',async(arg,ctx)=>{
        if (!arg || arg==='status') {
            if (wsPending) return note(ctx,'WS? · 已启用，首次请求前检查网关能力。');
            const a=transport?.stats;
            return note(ctx,a ? [wire,'全量 '+a.full,'增量 '+a.delta,'回退 '+a.fallback,
                'WS 请求体 '+a.bytes+' B / 对应全量 '+a.fullBytes+' B',
                a.input ? '缓存读取 '+a.read+'/'+a.input+' ('+(100*a.read/a.input).toFixed(1)+'%)' : '暂无缓存统计'].join(' · ') : 'WebSocket 关闭 · 原始 HTTP SSE');
        }
        if (arg==='off') {stopSocket();state(ctx);return;}
        if (arg!=='on') return note(ctx,'/astra-ws on|off|status','warning');
        if (transport && !transport.disabled) return state(ctx);
        await enableSocket(ctx,false);
    },['status','on','off']);
    async function enableSocket(ctx:ExtensionContext, automatic:boolean) {
        stopSocket();
        const generation=wsGeneration;
        const base=ctx.model!.baseUrl;
        // Pi is already busy during before_agent_start. Only a manual command must stay idle.
        const current=()=>generation===wsGeneration && (automatic || ctx.isIdle()) &&
            target(ctx.model) && ctx.model?.baseUrl===base;
        try {
            if (typeof globalThis.WebSocket!=='function') return note(ctx,'Node 缺少 WebSocket，保留 SSE。','warning');
            const {data}=await discover(ctx);
            if (!current()) return;
            if (data.features?.websocket_delta!==true) return note(ctx,'网关未启用 WebSocket，保持 SSE。','warning');
            const {openAIResponsesApi}=await import('@earendil-works/pi-ai/compat');
            if (!current()) return;
            if (ctx.modelRegistry.getRegisteredProviderConfig(PROVIDER) || ctx.modelRegistry.getRegisteredNativeProvider(PROVIDER))
                return note(ctx,'已有其他扩展接管此提供商，保持原样。','warning');
            const adapter=openAIResponsesApi();
            const sessionId=ctx.sessionManager.getSessionId();
            const endpoint=base.replace(/\/$/,'')+'/responses';
            const socket=new Transport((value:string)=>{
                if (generation!==wsGeneration) return;
                if (run && value==='WS 429') run.retryableLimit=true;
                wire=value;paint(ctx);
                if (value==='SSE') note(ctx,'WebSocket 不可续接，已切回全量 SSE。','warning');
            });
            pi.registerProvider(PROVIDER, {api:API,streamSimple(model,context,options={}) {
                const use=target(model) && model.baseUrl===base && options.sessionId===sessionId &&
                    generation===wsGeneration && !!run && !socket.disabled;
                const fetcher=options.fetch ?? globalThis.fetch;
                const opts=use ? {...options,maxRetries:0,fetch:((url,init)=>socket.send(url,init,fetcher,
                    endpoint,options.signal,options.timeoutMs)) as typeof fetch} : options;
                return adapter.streamSimple(model as Parameters<typeof adapter.streamSimple>[0],context,opts);
            }});
            transport=socket;wire='WS?';
            if (!automatic) state(ctx);
        } catch {
            if (current()) note(ctx,'无法启用 WebSocket，请检查网关能力与 Pi 版本；保持 SSE。','warning');
        } finally {
            if (generation===wsGeneration && !transport) paint(ctx);
        }
    }
    command('astra-reset','复位本扩展，不改 Pi 的模型设置',(_,ctx)=>{reset(ctx);state(ctx);});
    for (const flag of ['fast','ultra'] as const) command(flag,flag==='fast'?'请求 Fast（增加额度消耗）':'Pi 子代理协作策略（非原生推理档）',(arg,ctx)=>{
        if (!['on','off'].includes(arg)) return note(ctx,`/${flag} on|off`,'warning');
        if (flag==='ultra' && arg==='on' && !pi.getActiveTools().includes('subagent')) return note(ctx,'没有启用 subagent 工具，未开启 Ultra。','warning');
        if (flag==='fast') returnedTier='';
        s[flag]=arg==='on';state(ctx);
        if (s[flag]) note(ctx,flag==='fast'?'仅请求高速档，是否兑现取决于上游；可能额外消耗额度。':'由主模型判断是否委派，不改变当前思考档位。','warning');
    },['on','off']);
    for (const [name,choices] of [['vision',['auto','original','high','low']],['verbosity',['auto','high','medium','low']]] as const) {
        command(name,`Astra ${name} ${choices.join('|')}`,(arg,ctx)=>{
            if (!(choices as readonly string[]).includes(arg)) return note(ctx,`/${name} ${choices.join('|')}`,'warning');
            s[name]=arg;state(ctx);
            if (arg==='original') note(ctx,'普通附件可能已由 Pi 缩放；使用 /astra-media image 发送原始字节。');
        },[...choices]);
    }
    command('astra-schema','选择性开启 developer 消息和封闭 schema 的 strict 标记',(arg,ctx)=>{
        if (arg==='off') {s.strict=false;s.developer=false;}
        else if (['strict','developer','both'].includes(arg)) {s.strict=arg!=='developer';s.developer=arg!=='strict';}
        else return note(ctx,'/astra-schema strict|developer|both|off','warning');
        state(ctx);
    },['off','strict','developer','both']);
    command('native-tools','启用指定的上游托管工具；可能额外消耗额度',(arg,ctx)=>{
        const tools:Record<string,unknown>[]=[];
        for (const token of arg==='off'?[]:arg.split(/\s+/)) {
            if (token==='web') tools.push({type:'web_search'});
            else if (token==='image') tools.push({type:'image_generation', output_format:'png'});
            else if (token==='code') tools.push({type:'code_interpreter', container:{type:'auto'}});
            else if (/^files:vs_[\w-]{1,128}$/.test(token)) tools.push({type:'file_search',vector_store_ids:[token.slice(6)]});
            else return note(ctx,'/native-tools off 或 /native-tools web image code files:vs_…（可选其一）','warning');
        }
        if (new Set(tools.map(t=>t.type)).size!==tools.length) return note(ctx,'工具类型不能重复。','warning');
        replay.clear();s.tools=tools;image=undefined;state(ctx);
        if (tools.length) note(ctx,'上游直接执行托管工具，可能消耗额外额度；不会自动降级。','warning');
    },['off','web','image','code']);
    command('astra-compact','试用服务端压缩：设置阈值（tokens）或关闭',(arg,ctx)=>{
        if (arg==='off') s.threshold=0;
        else if (/^\d{5,6}$/.test(arg) && +arg>=16000 && +arg < ctx.model!.contextWindow) s.threshold=Number(arg);
        else return note(ctx,'/astra-compact off|<16000 到上下文窗口以内的阈值>','warning');
        replay.clear();state(ctx);
    },['off','200000']);
    command('astra-save-image','把最近一次上游 PNG 结果另存到新文件',async(arg,ctx)=>{
        try {await saveImage(image,ctx.cwd,arg);note(ctx,'PNG 已保存。');}
        catch {note(ctx,'需要有效的上游 PNG 和一个不存在的本地 .png 路径。','warning');}
    });
    command('astra-media','单次发送原图、音频或已上传的视频 ID',async(arg,ctx)=>{
        if (!ctx.hasUI) return;
        const n=epoch;
        let request;
        try {request=parseMedia(arg);} catch {return note(ctx,mediaUsage,'warning');}
        const ok=await ctx.ui.confirm('发送给当前上游？',`${request.kind}: ${request.source}\n本次任务含工具续轮均可访问此媒体。`);
        if (!ok || n!==epoch || !ctx.isIdle()) return;
        try {
            const item=await attachment(request,ctx.cwd);
            if (n!==epoch || !ctx.isIdle()) return;
            submit(`${item.tag}\n${request.question}`,armed,item);
        } catch {discardPending();note(ctx,'发送失败：检查本地媒体路径、文件格式和 20 MiB 上限。','error');}
    });
    command('persistent','下一任务使用有界续跑或公开 API beta；stop 停止当前任务',(arg,ctx)=>{
        if (!arg || arg==='status') return state(ctx);
        if (arg==='off' || arg==='stop') {
            const active=run && run.mode!=='off';
            if (run?.mode==='native') {replay.clear();capture=undefined;}
            discardPending(); armed='off'; if (run) run.mode='off';
            if (active && arg==='stop') ctx.abort();
            state(ctx);return;
        }
        const match=/^(?:agent|on)(?: ([1-5]))?$/.exec(arg);
        if (match) {armed='agent';limit=Number(match[1]??3);}
        else if (arg==='native') {
            if (s.route==='auto') return note(ctx,'先用 /astra-route siwc 或 codex 指定通过握手的通道；该模式使用公开 beta 协议。','warning');
            armed='native';note(ctx,'实验：下一任务请求公开 beta 的 24h 窗口。订阅通道可能拒绝（400）或大量消耗额度；日常请用 /persistent agent。Esc 可中止。','warning');
        } else return note(ctx,'/persistent agent [1-5]|native|status|off|stop','warning');
        state(ctx);
    },['agent','native','status','off','stop']);
    command('goal','启动一次有界目标任务（默认 Pi 续跑）',(arg,ctx)=>{
        if (!arg) return note(ctx,'/goal <明确目标与验收标准>','warning');
        if (armed==='off') limit=3;
        submit(arg,armed==='off'?'agent':armed);paint(ctx);
    });

    pi.on('input',e=>{
        if (pending && (e.source!=='extension' || e.text!==pending.prompt)) discardPending();
    });
    pi.on('message_start',(e,ctx)=>{
        if (!run || e.message.role!=='user') return;
        if (!run.userSeen) {run.userSeen=true;return;}
        // Queued steering/follow-ups are delivered without another before_agent_start.
        if (media || run.mode!=='off') {
            run.mode='off'; media=undefined; capture=undefined; replay.clear();paint(ctx);
        }
    });
    pi.on('before_agent_start',async (e,ctx)=>{
        if (!target(ctx.model) || e.messageType!=='user') return;
        if (s.route!=='auto' && routeBase!==ctx.model!.baseUrl) {reset(ctx);return;}
        // Check once, before the first user request. Never retry after /astra-ws off or SSE fallback.
        if (wsPending) {
            const n=epoch;
            await enableSocket(ctx,true);
            if (n!==epoch) return;
        }
        const submission=pending?.prompt===e.prompt ? pending : undefined;
        media=submission?.item; discardPending();
        run={mode:submission?.mode ?? armed, remaining:limit, started:Date.now(),tokens:0,last:'',seen:new Set(),confirmed:false,failed:false,userSeen:false};
        armed='off';
        const hint=instructions(s.ultra && pi.getActiveTools().includes('subagent'),run.mode);
        paint(ctx);
        // Pi folds system patches into the first message for this adapter. Append a
        // task-local note instead so enabling /goal doesn't rewrite the entire prefix.
        if (hint) return {message:{customType:'astra-task',display:false,
            content:'[Pi task settings: for the immediately preceding user request only; expire on the next user request.]\n'+hint}};
    });
    function replayFailure(ctx:ExtensionContext, reason:string) {
        const native=run?.mode==='native';
        if (run) {run.failed=true;run.mode='off';}
        replay.clear();capture=undefined;paint(ctx);
        note(ctx,'原生事件无法安全回放：'+reason+(native?'，已中止以防重复计时。':''),'warning');
        if (native) ctx.abort();
    }
    pi.on('turn_start',()=>{capture=undefined;if(run) run.retryableLimit=false;});
    pi.on('before_provider_headers',(e,ctx)=>{
        if (run && target(ctx.model) && s.route!=='auto' && routeBase===ctx.model!.baseUrl)
            e.headers['X-SIWC-Upstream']=s.route;
    });
    pi.on('before_provider_request',(e,ctx)=>{
        const p=e.payload as any;
        if (!run || !target(ctx.model) || p?.model!==MODEL || !Array.isArray(p.input)) return;
        const native=run.mode==='native';
        capture=(native || s.tools.length || s.threshold || media?.tool) ? new Capture() : undefined;
        if (!capture && !media && !s.fast && !s.developer && !s.strict && s.vision==='auto' && s.verbosity==='auto') return;
        let missing=false;
        const next=transform(p,s,replay,native,media,()=>{missing=true;});
        if (native && (!next || next.input.some((v:any)=>v.type==='configuration_update' && v.reasoning?.effort))) {
            replayFailure(ctx,'与已有会话协议不兼容');return;
        }
        if (missing) {replayFailure(ctx,'历史锚点缺失或已修改');return;}
        return next;
    });
    pi.on('provider_stream_event',(e,ctx)=>{
        if (!run || e.provider!==PROVIDER || e.model!==MODEL || e.api!==API) return;
        capture?.receive(e.data);
        const event=e.data as {type?:string,response?:{service_tier?:unknown}};
        if (!s.fast || event?.type!=='response.completed') return;
        const tier=event.response?.service_tier;
        const actual=typeof tier==='string' && ['default','priority','fast','flex','standard','auto'].includes(tier) ? tier : '';
        if (actual!==returnedTier) {
            returnedTier=actual;paint(ctx);
            if (actual==='default') note(ctx,'Fast 已请求，但上游返回 default，未确认加速。','warning');
        }
    });
    pi.on('turn_end',(e,ctx)=>{
        const m=e.message;
        if (!run || !target(ctx.model) || m.role!=='assistant') return;
        if (e.outcome!=='completed' || !['stop','toolUse'].includes(m.stopReason)) {
            // Pi may retry after turn_end. Keep the task and its replay anchors
            // intact until that attempt succeeds or the whole agent settles.
            if (m.stopReason==='error' && run.retryableLimit) {capture=undefined;return;}
            run.failed=true;capture=undefined;
            if (run.mode==='native') {run.mode='off';replay.clear();paint(ctx);}
            return;
        }
        run.tokens+=m.usage?.output ?? 0;
        run.last=m.content.filter(b=>b.type==='text').map(b=>b.text).join('\n').trim();
        const response=capture?.complete;
        capture=undefined;
        if (!response || !response.id || response.id!==m.responseId) {
            if (run.mode==='native' && m.stopReason==='toolUse') replayFailure(ctx,'缺少完整响应');
            return;
        }
        if (run.mode==='native' && response.output.some(hasDeadline)) {run.confirmed=true;paint(ctx);}
        if (s.tools.some(t=>t.type==='image_generation')) {
            const img=response.output.find((v:any)=>v.type==='image_generation_call' && typeof v.result==='string');
            if (img && img.result.length<=24*1024*1024) {image=img.result;note(ctx,'上游 PNG 已就绪：/astra-save-image <新文件.png>');}
        }
        const error=replay.record(response,s,run.mode==='native',!!media?.tool);
        if (error) replayFailure(ctx,error);
        else if (run.mode==='native' && !run.confirmed && m.stopReason==='toolUse') replayFailure(ctx,'未确认原生时间窗口');
    });
    pi.on('agent_before_settle',(e,ctx)=>{
        // An assistant-final context cannot continue *until* our custom_message is committed.
        // Pi validates canContinue on the rebuilt projection after this hook returns.
        if (run?.mode!=='agent' || run.failed || !target(ctx.model) || e.outcome!=='completed' || e.continue ||
            ctx.signal?.aborted || ctx.hasPendingMessages() || e.context.pendingMessages.length ||
            e.context.llmMessages.at(-1)?.role!=='assistant') return;
        const lines=run.last.split(/\r?\n/);
        if (lines.pop()?.trim()!==MARK) return;
        const step=lines.join(' ').trim().replace(/\s+/g,' ').slice(-800);
        if (!step || run.seen.has(step) || !run.remaining || run.tokens>=MAX_OUTPUT || Date.now()-run.started>=MAX_REVIEW_MS) {
            note(ctx,'未继续：没有新进展或达到自动续跑预算。','warning');return;
        }
        run.seen.add(step);run.remaining--;run.last='';paint(ctx);
        return {entries:[...e.entries,{type:'custom_message',customType:'astra-review',display:false,
            content:`Continue the active user objective with the next concrete check. Stay within the original scope. Stop if complete, blocked or waiting for permission. Additional review turns remaining: ${run.remaining}.`}],continue:true};
    });
    pi.on('agent_settled',(e,ctx)=>{
        if (!run) return;
        if (run.mode==='native' && !e.aborted && !run.confirmed && !run.retryableLimit)
            note(ctx,'没有观察到 reasoning_deadline，不能确认原生持续模式生效。','warning');
        if (run.mode==='native' || media || e.aborted || run.failed || run.retryableLimit) replay.clear();
        run=undefined;capture=undefined;media=undefined;paint(ctx);
    });
}
