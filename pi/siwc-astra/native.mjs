// Persistent reasoning uses an absolute deadline, not a renewable subscription quota.
// No timers survive a Pi turn, and a saved session never dispatches work by itself.
import {createHash} from 'node:crypto';
import {setTimeout as sleep} from 'node:timers/promises';

const HOUR = 3_600_000;
const WINDOW = 24 * HOUR;
const RENEW_BEFORE = 15 * 60_000;
const MAX_WAIT = 6 * HOUR;
const MAX_WAITS = 2; // consecutive denials without a completed model step
export const CHECKPOINT = 'siwc-astra.native.v1';
export const RESUME = '继续本会话刚才中断的原生任务。先从最近的记录、摘要和实际工作区核对目标、进度与未完成项。不要重复提交已执行或结果不明的操作；如目标不清、需要授权或无法确认副作用，请先询问我。仅完成原范围并验证结果。';

export function instant(value) {
    if (typeof value === 'string' && /^\d{4}-\d{2}-\d{2}T.*(?:Z|[+-]\d\d:\d\d)$/i.test(value)) {
        const t=Date.parse(value);
        return t>0 ? t : 0;
    }
    if (!/^\d{10}(?:\.\d+)?$|^\d{13}$/.test(String(value))) return 0;
    return Math.ceil(Number(value) * (Number(value) < 1e11 ? 1000 : 1));
}

export function localTime(ms) {
    return new Date(ms).toLocaleString('zh-CN', {hour12:false});
}

function duration(s) {
    if (typeof s !== 'string' || !/^(?:\d+(?:\.\d+)?(?:ms|s|m|h))+$/.test(s)) return 0;
    const units = {h:HOUR, m:60_000, s:1000, ms:1};
    return Array.from(s.matchAll(/(\d+(?:\.\d+)?)(ms|s|m|h)/g))
        .reduce((total,[,amount,unit])=>total+Number(amount)*units[unit],0);
}

// Only called on a denial. Do not mistake a non-exhausted weekly window for a 5h reset.
// Pick the latest applicable hint so a shorter retry hint never overrides a longer limit.
export function retryTime(headers={}, error={}, now=Date.now()) {
    const h = Object.fromEntries(Object.entries(headers??{}).map(([k,v])=>[k.toLowerCase(),String(v).trim()]));
    const times = [];
    const after = (n,unit=1000) => {
        if (/^\d+(?:\.\d+)?$/.test(String(n)) && Number(n)>0) times.push(now+Math.ceil(Number(n)*unit));
    };
    const retry = h['retry-after'];
    if (retry && /[a-z]/i.test(retry)) times.push(Date.parse(retry));
    else after(retry);
    after(h['retry-after-ms'],1);
    for (const key of ['retry_after','retry_after_seconds','resets_in_seconds','reset_after_seconds']) after(error?.[key]);
    after(error?.retry_after_ms,1);
    times.push(instant(error?.resets_at),instant(error?.reset_at),instant(h['x-ratelimit-reset']));
    for (const name of ['primary','secondary']) {
        const prefix = `x-codex-${name}-`;
        if (Number(h[prefix+'used-percent'])>=100) {
            times.push(instant(h[prefix+'reset-at']));
            after(h[prefix+'reset-after-seconds']);
        }
    }
    for (const key of ['requests','tokens']) {
        if (Number(h['x-ratelimit-remaining-'+key])>0) continue;
        const time=h['x-ratelimit-reset-'+key];
        times.push(instant(time) || now+duration(time));
    }
    return Math.max(0,...times.filter(t=>Number.isSafeInteger(t) && t>now && t<8.64e15));
}

function jsonError(message) {
    const start=message.indexOf('{');
    if (start<0) return {};
    try {
        const parsed=JSON.parse(message.slice(start,message.lastIndexOf('}')+1));
        return parsed?.error ?? parsed;
    } catch {return {};}
}

const toolOutput = item => ['function_call_output','custom_tool_call_output'].includes(item?.type) && !!item.call_id;
export class NativeTask {
    deadline=0;
    renewals=0;
    waits=0;
    waitingUntil=0;
    turns=0;
    confirmed=false;
    forceRenew=false;
    controller=new AbortController();
    constructor(extra=0,hybrid=false,now=Date.now()) {
        this.extra=extra;
        this.hybrid=hybrid;
        this.until=now+WINDOW*(1+extra);
        this.resetAttempt();
    }
    resetAttempt() {
        this.status=0;
        this.resetAt=0;
        this.streamStarted=false;
        this.streamCode='';
        this.update=undefined;
        this.canRenew=false;
        this.retryEntry='';
        this.failure=undefined;
        this.noRetry=false;
    }
    // Pi's local summary is NOT the API's compaction item. Its input prefix changed:
    // start a new segment, never transplant a clock item onto the edited transcript.
    rebase() {
        this.resetAttempt();
        this.confirmed=false;
        this.forceRenew=false;
        // Keep the original local budget (including time waiting, across all segments).
    }
    prepare(payload,now=Date.now()) {
        if (now>=this.until) return '已到达本次任务的总时间上限';
        if (this.controller.signal.aborted) return '任务已取消';
        this.canRenew=this.confirmed && this.renewals<this.extra && toolOutput(payload.input.at(-1));
        if (this.canRenew && (this.forceRenew || now>=this.deadline-RENEW_BEFORE)) {
            this.update={type:'configuration_update',reasoning:{experimental:{persistent:{deadline:'24h'}}}};
            payload.input=[...payload.input,this.update];
        } else if (this.forceRenew || (this.deadline && now>=this.deadline)) {
            return '原生时间窗口已到期，无法在此处安全续期';
        }
    }
    validate(output) {
        const item=output.findLast(v=>v?.type==='reasoning_deadline');
        const next=instant(item?.deadline);
        if (item && !next) return '上游截止时间格式无效';
        if (this.update && (item?.reason!=='updated' || next<=this.deadline)) return '上游没有确认新的截止时间';
        if (!next && !this.confirmed) return '未确认原生时间窗口';
    }
    accept(output) {
        const issue=this.validate(output);
        if (issue) return issue;
        const next=instant(output.findLast(v=>v?.type==='reasoning_deadline')?.deadline);
        if (this.update) {
            this.renewals++;
            this.forceRenew=false;
        }
        if (next) {
            this.deadline=next;
            this.confirmed=true;
        }
        this.turns++;
        this.waits=0;
    }
    http(status,headers) {
        this.status=status;
        this.resetAt=status===429 ? retryTime(headers) : 0;
        this.noRetry=headers?.['x-should-retry']==='false';
    }
    observe(e) {
        if (e?.type==='error' || e?.type==='response.failed' || e?.type==='response.incomplete') {
            const error=e.response?.error ?? e.error ?? e;
            this.streamCode=e.response?.incomplete_details?.reason ?? error.code ?? error.type;
            // A failed stream is not proof of a rejected submission, even if it says 429.
            if (e.type!=='error' || e.retryable!==true || e.status_code!==429) this.streamStarted=true;
            else this.status=429;
            this.resetAt=Math.max(this.resetAt,retryTime(e.headers,error));
        } else if (e?.type?.startsWith('response.')) this.streamStarted=true;
    }
    // An explicit rejection can be retried without replaying tools. Never turn partial
    // output, billing failures, or an unknown reset time into a timed resubmission.
    classify(message,now=Date.now()) {
        const text=message.errorMessage??'';
        const codes=`${this.streamCode} ${message.rawStopReason??''} ${text}`;
        const partial=!!(message.responseId || message.content?.length || this.streamStarted);
        if (/reasoning_deadline_exceeded/i.test(codes)) {
            if (!partial && this.status===400 && this.canRenew && !this.update && !this.forceRenew && now<this.until) {
                this.forceRenew=true;
                return {reason:'上游原生窗口到期，准备续期',renew:true};
            }
            return {reason:'上游原生窗口到期，已暂停'};
        }
        // Let Pi compact an explicit context rejection, even if the gateway emitted
        // response.created first. Never retry a partial output as a context error.
        if (!message.content?.length && /context_length_exceeded|exceeds the context window|context window exceeded/i.test(codes)) return;
        if (partial) return {reason:'上游响应已开始或结果不明，未自动重发',at:this.resetAt};
        if (this.status!==429 && !/usage_limit_reached|subscription_sharing_\w*usage_limit_exceeded|insufficient_quota/i.test(codes)) return;
        if (this.noRetry || /insufficient_quota|billing|usage_not_included|workplace_individual_usage_limit|out of budget/i.test(codes)) {
            return {reason:'账号、工作区或计费限制，需人工检查'};
        }
        const at=Math.max(this.resetAt,retryTime({},jsonError(text),now));
        if (this.status!==429 || !at) {
            // Leave ordinary, short transient throttles to Pi's existing retry budget.
            if (this.status===429 && !/usage[_ ]limit|quota|allowance|额度|用量|限额|resets?_at/i.test(codes)) return;
            return {reason:'上游额度不足，未获得可自动重试的时间',at};
        }
        const wake=Math.max(now+1000,at+1000);
        if (wake-now>MAX_WAIT || wake>=this.until || (this.deadline && wake>=this.deadline && !this.canRenew) || this.waits>=MAX_WAITS) {
            return {reason:'重置时间或重试次数超出本次自动等待预算',at};
        }
        return {reason:'上游限额，等待额度恢复',at,wake};
    }
    async wait(wake,signal) {
        const combined=AbortSignal.any([signal,this.controller.signal]);
        this.waits++;
        try {
            while (Date.now()<wake) await sleep(Math.min(wake-Date.now(),60_000),undefined,{signal:combined});
            return !combined.aborted && Date.now()<this.until;
        } catch (err) {
            if (err.name!=='AbortError') throw err;
            return false;
        } finally {this.waitingUntil=0;}
    }
    label() {
        const status=this.waitingUntil ? '等待额度至 '+localTime(this.waitingUntil) :
            this.confirmed ? '原生至 '+localTime(Math.min(this.until,this.deadline)) : '原生 API?';
        return `${status} · 续期 ${this.renewals}/${this.extra}${this.hybrid?' · 混合':''}`;
    }
}

// Only a branch-local bookmark. Never persist the request, timing objects, credentials,
// media, or opaque provider state here. The Pi projection owns the actual work history.
export function scope(ctx) {
    return createHash('sha256').update(JSON.stringify([ctx.sessionManager.getSessionId(),ctx.cwd,
        ctx.model?.provider,ctx.model?.id,ctx.model?.baseUrl])).digest('hex');
}
export function checkpoint(ctx) {
    const branch=ctx.sessionManager.getBranch();
    const entry=branch.findLast(e=>e.type==='custom' && e.customType===CHECKPOINT);
    const data=entry?.data;
    if (!data || data.closed || data.scope!==scope(ctx) || !['siwc','codex'].includes(data.route) ||
        !Number.isSafeInteger(data.retryAt) || data.retryAt<0 || data.retryAt>=8.64e15 ||
        !Number.isSafeInteger(data.turns) || !Number.isSafeInteger(data.at) || typeof data.user!=='string') return;
    const user=branch.findLast(e=>e.type==='message' && e.message.role==='user');
    if (user?.id!==data.user || !branch.some(e=>e.id===data.origin && e.type==='message' && e.message.role==='user')) return;
    if (branch.some(e=>e.type==='context_edit' && (e.targetId===data.origin || e.targetId===data.user))) return;
    // A crash between committing a final answer and agent_settled must not make
    // the previous "running" bookmark actionable again.
    if (branch.slice(branch.indexOf(entry)+1).some(e=>e.type==='message' && e.message.role==='assistant' && e.message.stopReason==='stop')) return;
    return data;
}
