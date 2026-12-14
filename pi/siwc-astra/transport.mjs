// Per-extension transport. Pi's OpenAI adapter still owns prompt conversion, SSE
// parsing, tool calls, usage, diagnostics, callbacks, and its session transcript.
import {createHash} from 'node:crypto';
import {isDeepStrictEqual} from 'node:util';
import {MODEL} from './protocol.mjs';

const encoder = new TextEncoder();
const digest = value => createHash('sha256').update(JSON.stringify(value)).digest('hex');
const ends = new Set(['response.completed','response.failed','response.incomplete','error']);
const IDLE_MS = 200_000;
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

function errorResponse() {
    // A deterministic response rather than a fetch exception: the SDK must not
    // retry a possibly executed create as an ordinary network failure.
    return Response.json({error:{type:'siwc_ws_interrupted',message:'WebSocket interrupted after submission; not replayed. Check the result before continuing.'}}, {status:400});
}

export class Transport {
    constructor(report, Socket=globalThis.WebSocket) {
        this.report=report;
        this.Socket=Socket;
        this.stats={full:0,delta:0,fallback:0,bytes:0,fullBytes:0,input:0,read:0};
        this.disabled=false;
    }
    release() {
        clearTimeout(this.expiry);
        const ws=this.socket;
        this.socket=undefined;
        this.last=undefined;
        this.scope=undefined;
        if (ws && ws.readyState<2) {try {ws.close();} catch { /* already disconnected */ }}
    }
    dispose() {
        this.disabled=true;
        this.cancel?.();
        this.release();
    }
    async send(url, init, originalFetch, endpoint, signal, idleMs=300000) {
        const fallback=()=>originalFetch(url,init);
        if (init?.signal?.aborted || signal?.aborted) throw new DOMException('Cancelled','AbortError');
        if (this.disabled || !this.Socket || this.busy || init?.method!=='POST' || typeof init.body!=='string'
            || String(url)!==endpoint) return fallback();
        const dest=new URL(endpoint);
        if (dest.pathname!=='/v1/responses' || dest.username || dest.password || dest.search || dest.hash ||
            !['https:','http:'].includes(dest.protocol)) return fallback();
        const h=new Headers(init.headers);
        const auth=h.get('authorization'), sid=h.get('session-id'), route=h.get('x-siwc-upstream');
        if (!auth?.startsWith('Bearer ') || !sid || (route && !['siwc','codex'].includes(route))) return fallback();
        const body=JSON.parse(init.body);
        if (body.model!==MODEL || !body.stream || body.store!==false || !body.prompt_cache_key ||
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
        if (this.scope!==scope || this.socket?.readyState!==1) this.release();
        const {mark,frame}=plan(body,this.last);
        const encoded=JSON.stringify(frame);
        const delta=!!frame.previous_response_id;
        const headers={Authorization:auth,'session-id':sid};
        if (route) headers['X-SIWC-Upstream']=route;
        dest.protocol=dest.protocol==='https:'?'wss:':'ws:';
        let ws=this.socket;
        const fresh=!ws;
        if (!ws) {
            try {ws=new this.Socket(dest.href,{headers});}
            catch {return safeFallback();}
            this.socket=ws;this.scope=scope;
        }
        this.busy=true;
        return new Promise((resolve,reject)=>{
            let timer,finished=false,sent=false,delivered=false,controller;
            const resetTimer=ms=>{
                clearTimeout(timer);timer=setTimeout(interrupted, ms);timer.unref?.();
            };
            const cleanup=keep=>{
                finished=true;this.busy=false;this.cancel=undefined;clearTimeout(timer);
                for (const s of signals) s.removeEventListener('abort',abort);
                ws.onmessage=ws.onopen=ws.onclose=ws.onerror=null;
                if (keep) {
                    this.expiry=setTimeout(()=>this.release(),IDLE_MS);this.expiry.unref?.();
                    ws.onclose=()=>{if(this.socket===ws)this.release();};
                } else this.release();
            };
            const abort=()=>{
                if (finished) return;
                cleanup(false);
                const err=new DOMException('Cancelled','AbortError');
                if (delivered) controller.error(err); else reject(err);
            };
            const interrupted=()=>{
                if (finished) return;
                cleanup(false);
                if (!sent) {resolve(safeFallback());return;}
                this.disabled=true;this.report('WS interrupted');
                if (delivered) controller.error(Error('WS interrupted; not replayed'));
                else resolve(errorResponse());
            };
            const start=()=>{
                if (finished) return;
                if (signals.some(s=>s.aborted)) {abort();return;}
                sent=true;this.last=undefined;
                try {ws.send(encoded);} catch {interrupted();return;}
                this.stats[delta?'delta':'full']++;
                this.stats.bytes+=Buffer.byteLength(encoded);this.stats.fullBytes+=Buffer.byteLength(init.body);
                this.report(delta?'WS Δ':'WS full');resetTimer(idleMs||300000);
            };
            this.cancel=abort;
            ws.onclose=ws.onerror=interrupted;
            ws.onmessage=event=>{
                if (finished) return;
                let e;
                try {e=JSON.parse(event.data);} catch {interrupted();return;}
                if (!e || typeof e.type!=='string') {interrupted();return;}
                const code=e.error?.code ?? e.response?.error?.code ?? e.code;
                if (!delivered && (e.type==='siwc.ws.unavailable' ||
                    (e.type==='error' && e.code==='siwc_ws_busy')) && accountBound(body)) {
                    cleanup(false);
                    resolve(Response.json({error:{code:'siwc_ws_bound',message:'本轮引用账号专属资源，未自动重发。'}},
                        {status:400}));return;
                }
                // The gateway invalidated a warm socket *before* submitting this
                // create (e.g. new quota snapshot). Reconnect once with full input.
                if (sent && !delivered && !fresh && e.type==='siwc.ws.unavailable') {
                    cleanup(false);
                    resolve(this.send(url,init,originalFetch,endpoint,signal,idleMs));return;
                }
                // Explicitly not executed: denied upgrade / expired reference. Never
                // fall back after receiving a response event or on ambiguous close.
                if (sent && !delivered && (e.type==='siwc.ws.unavailable' ||
                    (delta && ['error','response.failed'].includes(e.type) && code==='previous_response_not_found'))) {
                    cleanup(false);resolve(safeFallback());return;
                }
                if (e.type.startsWith('siwc.')) {interrupted();return;}
                if (e.type==='error' && e.code==='siwc_ws_busy') {
                    // Old gateways also used this code for response.failed. Require
                    // explicit pre-generation confirmation. Only Pi owns retries.
                    if (sent && !delivered && e.status_code===429 && e.retryable===true) {
                        cleanup(false);this.report('WS 429');
                        resolve(Response.json({error:{code:'siwc_ws_busy',message:'上游暂时限流，本轮尚未开始。'}},
                            {status:429}));return;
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
                if (controller.desiredSize<=0) {interrupted();return;}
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
                cleanup(!!ok);controller.close();
            };
            for (const s of signals) s.addEventListener('abort',abort,{once:true});
            if (signals.some(s=>s.aborted)) {abort();return;}
            if (fresh) {ws.onopen=start;resetTimer(7000);}
            else start();
        });
    }
}
