// Per-extension transport. Pi's OpenAI adapter still owns prompt conversion, SSE
// parsing, tool calls, usage, diagnostics, callbacks, and its session transcript.
import {createHash} from 'node:crypto';
import {isDeepStrictEqual} from 'node:util';
import {MODEL} from './protocol.mjs';
import {retryTime} from './native.mjs';

const encoder = new TextEncoder();
const digest = value => createHash('sha256').update(JSON.stringify(value)).digest('hex');
const ends = new Set(['response.completed','response.failed','response.incomplete','error']);
const IDLE_MS = 200_000;
const MAX_AGE_MS = 39 * 60_000;
const BACKOFF = [2000,4000,8000];
const MAX_QUEUE = 32 * 1024 * 1024;

// Pi emits the normalized assistant message on the next request. Only remove
// fields with known empty/default wire values. An edit must force a full input.
function outputMatches(expected, actual) {
    if (expected?.type !== actual?.type || !expected?.id || expected.id !== actual.id) return false;
    // Some clients preserve the wire object, including empty logprobs. Others (Pi)
    // rebuild it from content. Exact replay never needs normalization.
    if (isDeepStrictEqual(expected, actual)) return true;
    if (expected.type === 'message') {
        if (expected.role !== 'assistant' || actual.role !== 'assistant' || expected.phase !== actual.phase ||
            !Array.isArray(expected.content) || expected.content.length !== 1 || expected.content[0].type !== 'output_text') return false;
        const {annotations = [], logprobs = [], ...content} = expected.content[0];
        if (annotations?.length || logprobs?.length) return false;
        return isDeepStrictEqual(actual, {type:'message',id:expected.id,role:'assistant',status:'completed',
            ...(expected.phase == null ? {} : {phase:expected.phase}),content:[{...content,annotations:[]}]});
    }
    if (expected.type==='function_call') {
        try {
            return isDeepStrictEqual({...expected,arguments:JSON.stringify(JSON.parse(expected.arguments))}, actual);
        } catch { return false; }
    }
    return isDeepStrictEqual(expected,actual);
}

export function plan(body, last) {
    const {input, stream, background, max_output_tokens, ...settings}=body;
    const signature=digest(settings);
    const mark={signature,length:input.length,hash:digest(input)};
    const full={type:'response.create',...settings,input};
    if (max_output_tokens!==undefined) full.max_output_tokens=max_output_tokens;
    if (last && last.signature===signature && input.length>last.length+last.output.length &&
        digest(input.slice(0,last.length))===last.hash &&
        last.output.every((item,i)=>outputMatches(item,input[last.length+i]))) {
        return {mark,frame:{...full,previous_response_id:last.id,input:input.slice(last.length+last.output.length)}};
    }
    return {mark,frame:full};
}

// A different account cannot resolve server-side files, vector stores or
// containers. Check the full Pi input even if the wire frame was a delta.
function accountBound(body) {
    return (Array.isArray(body.tools) && body.tools.some(t=>['file_search','video_read','code_interpreter'].includes(t?.type))) ||
        body.input.some(item=>item?.file_id || item?.container_id ||
            (Array.isArray(item?.content) && item.content.some(part=>part?.file_id)));
}

export function wsOnlyError(message='WS Only：本轮无法使用 WebSocket，未发送 HTTP 推理请求。') {
    return Response.json({error:{type:'siwc_ws_only',message}}, {status:400});
}

function errorResponse() {
    // A deterministic response rather than a fetch exception: the SDK must not
    // retry a possibly executed create as an ordinary network failure.
    return Response.json({error:{type:'siwc_ws_interrupted',message:'WebSocket 中断，无法确认上游执行结果。未自动重发，请先核对上轮操作。'}}, {status:400});
}

export class Transport {
    constructor(report, Socket=globalThis.WebSocket, {only=false,resume=false}={}) {
        this.report=report;
        this.Socket=Socket;
        this.only=only;
        this.resume=only && resume;
        this.stats={full:0,delta:0,fallback:0,reconnect:0,resumes:0,bytes:0,fullBytes:0,input:0,read:0};
        this.disabled=false;
    }
    release(code=1000) {
        clearTimeout(this.expiry);
        const ws=this.socket;
        this.socket=undefined;
        this.last=undefined;
        this.scope=undefined;
        if (ws && ws.readyState<2) {try {ws.close(code);} catch { /* already disconnected */ }}
    }
    dispose() {
        this.disabled=true;
        this.cancel?.();
        this.release();
    }
    async send(url, init, originalFetch, endpoint, signal, idleMs=300000) {
        const fallback=()=>this.only ? wsOnlyError() : originalFetch(url,init);
        if (init?.signal?.aborted || signal?.aborted) throw new DOMException('Cancelled','AbortError');
        if (this.disabled || !this.Socket || this.busy || init?.method!=='POST' || typeof init.body!=='string'
            || String(url)!==endpoint) return fallback();
        let dest,h,body;
        try {dest=new URL(endpoint);h=new Headers(init.headers);body=JSON.parse(init.body);}
        catch {return fallback();}
        if (dest.pathname!=='/v1/responses' || dest.username || dest.password || dest.search || dest.hash ||
            !['https:','http:'].includes(dest.protocol)) return fallback();
        const auth=h.get('authorization'), sid=h.get('session-id'), route=h.get('x-siwc-upstream');
        if (!auth?.startsWith('Bearer ') || !sid || (route && !['siwc','codex'].includes(route))) return fallback();
        if (body?.model!==MODEL || !body.stream || body.store!==false || !body.prompt_cache_key ||
            !Array.isArray(body.input) || !body.input.length || body.previous_response_id || body.background ||
            ['conversation','stream_id','generate','reasoning_effort','type'].some(k=>k in body)) return fallback();
        const scope=digest([endpoint,auth,sid,route,body.prompt_cache_key]);
        const signals=[...new Set([signal,init.signal].filter(Boolean))];
        const safeFallback=()=>{
            this.release();this.disabled=true;this.stats.fallback++;
            this.report('SSE');
            return fallback();
        };
        clearTimeout(this.expiry);
        if (this.scope!==scope || this.socket?.readyState!==1 || Date.now()-this.opened>=MAX_AGE_MS) this.release();
        const {mark,frame}=plan(body,this.last);
        let encoded=JSON.stringify(frame);
        let delta=!!frame.previous_response_id;
        const headers={Authorization:auth,'session-id':sid};
        if (route) headers['X-SIWC-Upstream']=route;
        dest.protocol=dest.protocol==='https:'?'wss:':'ws:';
        let ws=this.socket, fresh=!ws;
        this.busy=true;
        return new Promise((resolve,reject)=>{
            let timer,finished=false,sent=false,delivered=false,controller;
            let preparing=false,ticket,resuming=false,received=0,attempts=0;
            const resetTimer=ms=>{
                clearTimeout(timer);timer=setTimeout(interrupted, ms);timer.unref?.();
            };
            const detach=(keep,recovering=false)=>{
                clearTimeout(timer);
                if (ws) ws.onmessage=ws.onopen=ws.onclose=ws.onerror=null;
                if (keep) {
                    this.expiry=setTimeout(()=>this.release(),IDLE_MS);this.expiry.unref?.();
                    const saved=ws;
                    ws.onclose=()=>{if(this.socket===saved)this.release();};
                } else {
                    // A voluntary timeout while a ticket is live is not an Esc/cancel.
                    this.release(recovering ? 4001 : 1000);ws=undefined;
                }
            };
            const cleanup=keep=>{
                finished=true;this.busy=false;this.cancel=undefined;
                for (const s of signals) s.removeEventListener('abort',abort);
                detach(keep);
            };
            const abort=()=>{
                if (finished) return;
                cleanup(false);
                const err=new DOMException('Cancelled','AbortError');
                if (delivered) controller.error(err); else reject(err);
            };
            const stop=()=>{
                cleanup(false);
                if (!this.only) this.disabled=true;
                this.report('WS interrupted');
                if (delivered) controller.error(Error('WS interrupted; not replayed'));
                else resolve(sent ? errorResponse() : wsOnlyError('WebSocket 无法连接或重连次数已用尽，未回退 HTTP。'));
            };
            // A lost connection is not a negative acknowledgement. Once sent,
            // only subscribe to the old request; never send another create unless
            // the gateway explicitly confirms that the old one did not execute.
            const reconnect=()=>{
                if ((sent && !ticket) || attempts>=BACKOFF.length) {stop();return;}
                detach(false,sent);
                fresh=true;preparing=false;resuming=sent;
                if (!resuming) {
                    ticket=undefined;
                    if (delta) {delta=false;encoded=JSON.stringify(plan(body).frame);}
                }
                const delay=BACKOFF[attempts++];
                this.stats.reconnect++;
                this.report((resuming?'WS 恢复 ':'WS 重连 ')+attempts+'/'+BACKOFF.length);
                timer=setTimeout(connect,delay);
            };
            const interrupted=()=>{
                if (finished) return;
                if (this.only) {reconnect();return;}
                if (!sent) {cleanup(false);resolve(safeFallback());return;}
                stop();
            };
            const submit=()=>{
                sent=true;this.last=undefined;
                try {ws.send(encoded);} catch {interrupted();return;}
                this.stats[delta?'delta':'full']++;
                this.stats.bytes+=Buffer.byteLength(encoded);this.stats.fullBytes+=Buffer.byteLength(init.body);
                this.report(delta?'WS Δ':'WS full');resetTimer(idleMs||300000);
            };
            const start=()=>{
                if (finished) return;
                if (signals.some(s=>s.aborted)) {abort();return;}
                if (!this.resume) {submit();return;}
                preparing=!resuming;
                try {
                    ws.send(JSON.stringify(resuming ? {type:'siwc.ws.resume',id:ticket,offset:received} :
                        {type:'siwc.ws.prepare'}));
                } catch {interrupted();return;}
                resetTimer(resuming ? idleMs||300000 : 7000);
            };
            const message=event=>{
                if (finished) return;
                let e;
                try {e=JSON.parse(event.data);} catch {stop();return;}
                if (!e || typeof e.type!=='string') {stop();return;}
                if (preparing) {
                    if (e.type!=='siwc.ws.ready' || typeof e.id!=='string' || !/^[0-9a-f]{48}$/.test(e.id)) {
                        stop();return;
                    }
                    preparing=false;ticket=e.id;submit();return;
                }
                const code=e.error?.code ?? e.response?.error?.code ?? e.code;
                const unavailable=e.type==='siwc.ws.unavailable';
                const lost=delta && code==='previous_response_not_found' && (this.only ?
                    e.type==='error' && !e.response && !e.response_id : ['error','response.failed'].includes(e.type));
                if (!delivered && (unavailable || (this.only && lost) ||
                    (e.type==='error' && e.code==='siwc_ws_busy')) && accountBound(body)) {
                    cleanup(false);
                    resolve(Response.json({error:{code:'siwc_ws_bound',message:'本轮引用账号专属资源，未自动重发。'}},
                        {status:400}));return;
                }
                if (sent && !delivered && (unavailable || lost)) {
                    if (this.only) {sent=false;reconnect();return;}
                    cleanup(false);
                    if (!fresh && unavailable) resolve(this.send(url,init,originalFetch,endpoint,signal,idleMs));
                    else resolve(safeFallback());
                    return;
                }
                if (!sent || e.type.startsWith('siwc.')) {stop();return;}
                if (e.type==='error' && e.code==='siwc_ws_busy') {
                    // Old gateways also used this code for response.failed. Require
                    // explicit pre-generation confirmation. Only Pi owns retries.
                    if (sent && !delivered && e.status_code===429 && e.retryable===true) {
                        cleanup(false);this.report('WS 429');
                        const at=Math.max(retryTime(e.headers,e),retryTime({},e.error));
                        const retry=at ? {'retry-after-ms':String(Math.max(1,at-Date.now()))} : {};
                        resolve(Response.json({error:{code:'siwc_ws_busy',message:'上游暂时限流，本轮尚未开始。'}},
                            {status:429,headers:retry}));return;
                    }
                    // Never let a status or provider text restart a partial stream.
                    e={type:'error',code:e.code,message:delivered ? '本轮已开始，未自动重发。' :
                        '本轮未自动重发，请检查可用账号或等待额度恢复。'};
                }
                resetTimer(idleMs||300000);
                if (!delivered) {
                    const bodyStream=new ReadableStream({start(c){controller=c;},cancel:abort},new ByteLengthQueuingStrategy({highWaterMark:MAX_QUEUE}));
                    delivered=true;
                    resolve(new Response(bodyStream,{headers:{'content-type':'text/event-stream','x-siwc-transport':delta?'ws-delta':'ws-full'}}));
                }
                if (controller.desiredSize<=0) {stop();return;}
                received++;
                controller.enqueue(encoder.encode(`data: ${JSON.stringify(e)}\n\n`));
                if (!ends.has(e.type)) return;
                const response=e.response;
                const ok=e.type==='response.completed' && response?.status==='completed' && typeof response.id==='string'
                    && response.id && Array.isArray(response.output) && response.output.length>0;
                if (ok) {
                    if (Buffer.byteLength(JSON.stringify(response.output))<=16*1024*1024)
                        this.last={...mark,id:response.id,output:response.output};
                    const total=response.usage?.input_tokens, cached=response.usage?.input_tokens_details?.cached_tokens;
                    if (Number.isSafeInteger(total) && Number.isSafeInteger(cached) && total>0 && cached>=0 && cached<=total) {
                        this.stats.input+=total;this.stats.read+=cached;
                    }
                }
                if (resuming && ok) {this.stats.resumes++;this.report('WS 已恢复');}
                // A recovery subscriber is read-only, not a continuation socket.
                cleanup(!!ok && !resuming);controller.close();
            };
            const connect=()=>{
                if (finished) return;
                if (signals.some(s=>s.aborted)) {abort();return;}
                if (fresh) {
                    try {ws=new this.Socket(dest.href,{headers});}
                    catch {interrupted();return;}
                    this.socket=ws;this.scope=scope;this.opened=Date.now();
                }
                ws.onclose=ws.onerror=interrupted;
                ws.onmessage=message;
                if (fresh) {ws.onopen=start;resetTimer(7000);}
                else start();
            };
            this.cancel=abort;
            for (const s of signals) s.addEventListener('abort',abort,{once:true});
            connect();
        });
    }
}
