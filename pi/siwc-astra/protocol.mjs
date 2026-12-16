// Stateless OpenAI Responses adapter. No network, disk, global state or dependency on Pi internals.
import {createHash} from 'node:crypto';
import {isDeepStrictEqual} from 'node:util';
export const MODEL = 'gpt-6.3-astra';
export const API = 'openai-responses';
export const PROVIDER = 'gxy-gpt';
export const target = m => m?.provider === PROVIDER && m.api === API && m.id === MODEL;
/** @typedef {{mode:'auto',threshold?:never} | {mode:'codex'|'fixed',threshold:number}} Compaction */
export const defaults = () => ({ route: 'auto', fast: false, ultra: false, verbosity: 'auto',
    vision: 'original', tools: [], compaction: /** @type {Compaction|null} */ (null), developer: false, strict: false });

const timing = new Set(['reasoning_deadline', 'current_time_reminder', 'clock_call', 'clock_call_output']);
const passthrough = new Set([...timing, 'web_search_call', 'video_read_call', 'video_read_call_output',
    'file_search_call', 'image_generation_call', 'code_interpreter_call', 'compaction', 'configuration_update']);
const standard = new Set(['message', 'reasoning', 'function_call', 'custom_tool_call']);
const key = item => item?.id ? `${item.type}:${item.id}` : null;
const isRecord = v => !!v && typeof v === 'object' && !Array.isArray(v);
export const hasDeadline = item => item?.type === 'reasoning_deadline' &&
    ((typeof item.deadline === 'string' && /^\d{4}-\d\d-\d\dT.+(?:Z|[+-]\d\d:\d\d)$/.test(item.deadline) &&
      Number.isFinite(Date.parse(item.deadline))) || (Number.isFinite(item.deadline) && item.deadline > 0));

// Replaying a clock/compaction item onto edited history can change its meaning.
// Compare the semantically stable fields Pi carries forward, not SSE-only status or annotations.
function fingerprint(v) {
    let data;
    if (v.type === 'message') data = [v.role, v.phase, v.content?.map(c => c.text ?? c.refusal).join('')];
    else if (v.type === 'reasoning') data = v.encrypted_content;
    else {
        let args = v.arguments ?? v.input;
        if (v.type === 'function_call' && typeof args === 'string') {
            try {args = JSON.parse(args);} catch { /* retain malformed arguments as text */ }
        }
        data = [v.call_id, v.name, args];
    }
    return createHash('sha256').update(JSON.stringify([key(v), data])).digest('hex');
}

// A response can contain both .done events and a terminal snapshot. Use each index once.
// Do not save partial streams, or accept unknown items as user/assistant instructions.
export class Capture {
    pending = new Map();
    /** @type {{length:number,hash:string}|undefined} */
    prefix;
    /** @type {{id:string, output:Record<string,any>[], inputTokens?:number} | null} */
    complete = null;
    receive(e) {
        if (e?.type === 'response.created') { this.pending.clear(); this.complete = null; }
        if (e?.type === 'response.output_item.done' && Number.isSafeInteger(e.output_index) && e.output_index >= 0)
            this.pending.set(e.output_index, e.item);
        if (e?.type === 'response.completed' && e.response?.status === 'completed') {
            const {id, usage} = e.response;
            let {output} = e.response;
            if (!Array.isArray(output) || output.length < this.pending.size) {
                const ordered = [...this.pending.entries()].sort(([a], [b]) => a-b);
                if (!ordered.every(([i], n) => i === n)) {this.complete=null;return;}
                output = ordered.map(([, v]) => v);
            }
            // Raw input_tokens includes cache reads. It is not the server's trigger threshold.
            const tokens=usage?.input_tokens;
            this.complete = {id, output, inputTokens:Number.isSafeInteger(tokens) && tokens>=0 ? tokens : undefined};
        }
        if (['response.incomplete', 'response.failed', 'error'].includes(e?.type)) this.complete = null;
    }
}

// Bind each encrypted summary to the *entire* Pi prefix it summarized, not only to
// the assistant message next to it. Never persist plaintext or opaque state here.
export function inputPrefix(input, length=input.length) {
    const digest=createHash('sha256');
    for (let i=0;i<length;i++) digest.update(JSON.stringify(input[i])).update('\n');
    return {length,hash:digest.digest('hex')};
}
export const isCompact = v => v?.type==='compaction' && typeof v.encrypted_content==='string' && !!v.encrypted_content.trim();

// Pi owns the conversation. Save only the items it omits, attached to stable IDs on
// the SAME assistant turn. Never restore a removed message or wholesale replace history.
export class Replay {
    batches = [];
    bytes = 0;
    latest = null;
    clear() { this.batches = []; this.bytes = 0; this.latest = null; }
    // This is a stateless /responses input, never a previous_response_id delta.
    // A changed prefix makes the WS adapter send a new full frame. Keep all system
    // and developer constraints and the complete suffix (including config updates).
    compact(input) {
        const cut=this.latest ? input.indexOf(this.latest) : -1;
        if (cut<1) return input;
        const keep=input.slice(0,cut).filter(x=>x.role==='system' || x.role==='developer');
        if (keep.length===cut) return input;
        const tail=input.slice(cut);
        const calls=new Set();
        for (const x of tail) {
            if (['function_call','custom_tool_call'].includes(x.type)) calls.add(x.call_id);
            if (['function_call_output','custom_tool_call_output'].includes(x.type) && !calls.has(x.call_id)) return input;
        }
        return [...keep,...tail];
    }
    /** @param {Record<string,unknown>} [renewal]
     *  @param {{length:number,hash:string}} [source] */
    record({id, output}, settings, native, video, renewal, source) {
        if (!id || !Array.isArray(output) || this.batches.some(b => b.id === id)) return;
        // Stateless input must include our configuration_update *before* this response,
        // not just its resulting deadline. Commit once, only after server confirmation.
        const anchors = [], extras = native && renewal ? [{at:0,item:renewal}] : [];
        for (const item of output) {
            if (!isRecord(item)) return 'invalid output';
            if (standard.has(item.type)) {
                if (!key(item)) return 'missing output ID';
                anchors.push({key:key(item), hash:fingerprint(item)});
            } else if (passthrough.has(item.type)) {
                if (timing.has(item.type) && !native) continue;
                if (item.type.startsWith('video_read_') && !video) continue;
                if (['configuration_update', 'compaction'].includes(item.type) && !settings.compaction) continue;
                if (item.type === 'compaction' && !isCompact(item)) return 'invalid encrypted compaction';
                if (item.type === 'configuration_update' && !extras.some(x => isCompact(x.item))) continue;
                if (['image_generation_call', 'file_search_call', 'web_search_call', 'code_interpreter_call'].includes(item.type)
                    && !settings.tools.some(t => `${t.type}_call` === item.type)) continue;
                extras.push({at: anchors.length, item});
            }
        }
        if (!extras.length) return;
        if (!anchors.length) return 'no replay anchor';
        if (new Set(anchors.map(x => x.key)).size !== anchors.length) return 'duplicate output ID';
        const size = Buffer.byteLength(JSON.stringify(extras));
        const summary=extras.findLast(x=>isCompact(x.item))?.item;
        const replace=summary && source && !native && !video && !settings.tools.length;
        if ((replace ? 0 : this.bytes) + size > 16 * 1024 * 1024 || (!replace && this.batches.length >= 256)) return 'replay limit';
        // Plain inline compaction supersedes older summaries. Avoid accumulating
        // every encrypted window for the life of a long conversation.
        if (replace) {
            this.clear();
            this.latest=summary;
        }
        this.batches.push({id, anchors, extras, prefix:summary ? source : undefined});
        this.bytes += size;
    }
    apply(input, onMissing = () => {}) {
        if (!this.batches.length) return input;
        const positions = new Map(), anonymous = [];
        input.forEach((v, i) => {
            const k = key(v);
            if (k) positions.set(k, positions.has(k) ? -1 : i);
            else if (passthrough.has(v?.type)) anonymous.push(v);
        });
        const add = new Map();
        for (const b of this.batches) {
            const start = positions.get(b.anchors[0].key);
            if (start == null || start < 0 || (b.prefix && (start!==b.prefix.length ||
                inputPrefix(input,start).hash!==b.prefix.hash)) || !b.anchors.every((a,i) =>
                positions.get(a.key) === start+i && fingerprint(input[start+i]) === a.hash)) {
                onMissing();
                continue;
            }
            for (const {at, item} of b.extras) {
                const k = key(item);
                if (k && positions.has(k)) continue;
                const slot = start+at;
                if (!k && anonymous.some(v => isDeepStrictEqual(v,item))) continue;
                if (!add.has(slot)) add.set(slot, []);
                add.get(slot).push(item);
                if (k) positions.set(k, -1);
            }
        }
        if (!add.size) return input;
        const result = [];
        for (let i=0; i<=input.length; i++) {
            if (add.has(i)) result.push(...add.get(i));
            if (i<input.length) result.push(input[i]);
        }
        return result;
    }
}

// Never tighten an optional field, rewrite a schema, or mark a tool strict if the
// schema is open. Unsupported strict constraints are left to the upstream validator.
function closedSchema(schema) {
    if (!isRecord(schema) || schema.$ref || schema.allOf || schema.oneOf || schema.anyOf) return false;
    if (schema.type === 'object') {
        const properties = schema.properties;
        return isRecord(properties) && schema.additionalProperties === false && Array.isArray(schema.required) &&
            Object.entries(properties).every(([k,v]) => schema.required.includes(k) && closedSchema(v));
    }
    if (schema.type === 'array') return closedSchema(schema.items);
    return ['number','integer','string','boolean','null'].includes(schema.type);
}

function addTool(tools, tool) {
    if (!tools.some(t => t.type === tool.type)) tools.push(tool);
}
export function transform(payload, s, replay, native, media, onMissing) {
    if (payload?.model !== MODEL || !Array.isArray(payload.input) || payload.previous_response_id) return;
    const result = {...payload};
    const tools = [...(payload.tools ?? [])];
    // Both subscription catalogs list Fast under the id "priority" (not "fast").
    if (s.fast) result.service_tier = 'priority';
    if (s.verbosity !== 'auto') result.text = {...payload.text, verbosity: s.verbosity};
    if (s.compaction) {
        // Server-managed compaction omits the threshold entirely, including on tool turns.
        result.context_management = [s.compaction.mode==='auto' ? {type:'compaction'} :
            {type:'compaction',compact_threshold:s.compaction.threshold}];
        result.store=false;
        result.include=[...new Set([...(payload.include ?? []),'reasoning.encrypted_content'])];
    }
    let input = replay.apply(payload.input, onMissing);
    if (s.developer || s.vision !== 'auto') {
        input = input.map(msg => {
            if (msg.role === 'system' && s.developer) return {...msg, role: 'developer'};
            const field = msg.role === 'user' ? 'content' : msg.type === 'function_call_output' ? 'output' : null;
            if (!field || !Array.isArray(msg[field]) || s.vision === 'auto') return msg;
            return {...msg, [field]: msg[field].map(c => c.type === 'input_image' ? {...c, detail:s.vision} : c)};
        });
    }
    if (media) {
        // The anchor is generated in the slash command, not derived from assistant input.
        let attached = false;
        input = input.map(m => {
            if (attached || m.role !== 'user' || !Array.isArray(m.content) ||
                !m.content.some(c => c.type === 'input_text' && c.text?.startsWith(media.tag+'\n'))) return m;
            attached = true;
            if (media.tool) addTool(tools, media.tool);
            return {...m, content:[...m.content, media.part]};
        });
    }
    if (native) {
        // Public Responses beta, NOT the private Codex disabled-effort convention.
        const reasoning = {...payload.reasoning};
        delete reasoning.effort;
        delete result.reasoning_effort;
        reasoning.experimental = {...reasoning.experimental, persistent: {deadline:'24h'}};
        result.reasoning = reasoning;
        result.store = false;
        result.include = [...new Set([...(payload.include ?? []), 'reasoning.encrypted_content'])];
        addTool(tools, {type:'clock'});
    }
    for (const t of s.tools) addTool(tools, t);
    if (tools.length) result.tools = s.strict ? tools.map(t => t.type === 'function' && t.strict == null &&
        t.parameters?.type === 'object' && closedSchema(t.parameters) ? {...t, strict:true} : t) : tools;
    result.input = input;
    return result;
}

// The subscription client uses an ordinary local function and a client-owned
// cutoff, not the public Responses hosted clock. Never mint API timing items.
export const CLIENT_CLOCK = 'curr_time';
export const isClientClock = tool => tool?.type === 'function' && tool.name === CLIENT_CLOCK;
export function clientRequest(payload, started, deadline) {
    if (!payload || payload.previous_response_id || payload.conversation || payload.background ||
        payload.reasoning?.experimental?.persistent || payload.tools?.some(t => t.type === 'clock') ||
        !payload.tools?.some(isClientClock) ||
        payload.input.some(t => t.type === 'configuration_update' && (t.reasoning?.effort || t.reasoning?.experimental?.persistent))) return;
    const at = payload.input.findLastIndex(t => t.role === 'user');
    if (at < 0) return;
    // Keep this item byte-stable across tool turns, WS reconnects and retries.
    // Fresh time is obtained from curr_time, not by rewriting an old reminder.
    const budget = {role:'developer', content:`For this task only: started ${new Date(started).toISOString()}, finish by ${new Date(deadline).toISOString()}. ` +
        'Work toward the requested result, verify it and correct failures within scope. Use curr_time if you need the time. ' +
        'Finish early when done, blocked or awaiting permission. Do not wait out the budget or expand scope.'};
    const {reasoning_effort, ...rest} = payload;
    return {...rest, store:false, reasoning:{...payload.reasoning, effort:'disabled'},
        include:[...new Set([...(payload.include ?? []),'reasoning.encrypted_content'])],
        input:[...payload.input.slice(0,at),budget,...payload.input.slice(at)]};
}

export function catalogSummary(caps) {
    if (caps?.object !== 'siwc.capabilities' || caps.version !== 1 || caps.model !== MODEL ||
        caps.features?.route_selection !== true) throw Error('unsupported gateway');
    return ['codex','siwc'].map(route => {
        const row = caps.routes?.[route];
        if (typeof row?.listed !== 'boolean' || !isRecord(row.metadata)) throw Error('invalid route');
        if (!row.listed) return `${route}: 未找到独立目录（不代表不可用）`;
        const m = row.metadata;
        const flags = ['audio','image'].filter(t => m.input_modalities?.includes(t));
        if (m.experimental_supported_tools?.includes('clock')) flags.push('clock');
        if (m.service_tiers?.some(t => ['priority','fast'].includes(t?.id))) flags.push('Fast');
        if (m.supports_image_detail_original) flags.push('original');
        for (const effort of ['ultra','persistent'])
            if (m.supported_reasoning_levels?.some(x => (x.effort ?? x) === effort)) flags.push(effort);
        const seconds = m.persistent_turn_budget?.budget_seconds;
        if (Number.isSafeInteger(seconds)) flags.push(`${seconds}s`);
        return `${route}: ${flags.join(' · ') || '已列出'}`;
    }).join('\n');
}
