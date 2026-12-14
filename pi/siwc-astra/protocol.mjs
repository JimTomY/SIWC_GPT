// Stateless OpenAI Responses adapter. No network, disk, global state or dependency on Pi internals.
import {createHash} from 'node:crypto';
import {isDeepStrictEqual} from 'node:util';
export const MODEL = 'gpt-6.3-astra';
export const API = 'openai-responses';
export const PROVIDER = 'gxy-gpt';
export const target = m => m?.provider === PROVIDER && m.api === API && m.id === MODEL;
export const defaults = () => ({ route: 'auto', fast: false, ultra: false, verbosity: 'auto',
    vision: 'auto', tools: [], threshold: 0, developer: false, strict: false });

const timing = new Set(['reasoning_deadline', 'current_time_reminder', 'clock_call', 'clock_call_output']);
const passthrough = new Set([...timing, 'web_search_call', 'video_read_call', 'video_read_call_output',
    'file_search_call', 'image_generation_call', 'code_interpreter_call', 'compaction', 'configuration_update']);
const standard = new Set(['message', 'reasoning', 'function_call', 'custom_tool_call']);
const key = item => item?.id ? `${item.type}:${item.id}` : null;
const isRecord = v => !!v && typeof v === 'object' && !Array.isArray(v);
export const hasDeadline = item => item?.type === 'reasoning_deadline' &&
    ((typeof item.deadline === 'string' && !!item.deadline.trim()) ||
     (Number.isFinite(item.deadline) && item.deadline > 0));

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
    /** @type {{id:string, output:Record<string,any>[]} | null} */
    complete = null;
    receive(e) {
        if (e?.type === 'response.created') { this.pending.clear(); this.complete = null; }
        if (e?.type === 'response.output_item.done' && Number.isSafeInteger(e.output_index) && e.output_index >= 0)
            this.pending.set(e.output_index, e.item);
        if (e?.type === 'response.completed' && e.response?.status === 'completed') {
            const {id, output} = e.response;
            if (Array.isArray(output) && output.length >= this.pending.size) {
                this.complete = {id, output};
            } else {
                const ordered = [...this.pending.entries()].sort(([a], [b]) => a-b);
                if (ordered.every(([i], n) => i === n)) this.complete = {id, output: ordered.map(([, v]) => v)};
            }
        }
        if (['response.incomplete', 'response.failed', 'error'].includes(e?.type)) this.complete = null;
    }
}

// Pi owns the conversation. Save only the items it omits, attached to stable IDs on
// the SAME assistant turn. Never restore a removed message or wholesale replace history.
export class Replay {
    batches = [];
    bytes = 0;
    clear() { this.batches = []; this.bytes = 0; }
    record({id, output}, settings, native, video) {
        if (!id || !Array.isArray(output) || this.batches.some(b => b.id === id)) return;
        const anchors = [], extras = [];
        for (const item of output) {
            if (!isRecord(item)) return 'invalid output';
            if (standard.has(item.type)) {
                if (!key(item)) return 'missing output ID';
                anchors.push({key:key(item), hash:fingerprint(item)});
            } else if (passthrough.has(item.type)) {
                if (timing.has(item.type) && !native) continue;
                if (item.type.startsWith('video_read_') && !video) continue;
                if (['configuration_update', 'compaction'].includes(item.type) && !settings.threshold) continue;
                if (item.type === 'configuration_update' && !extras.some(x => x.item.type === 'compaction')) continue;
                if (['image_generation_call', 'file_search_call', 'web_search_call', 'code_interpreter_call'].includes(item.type)
                    && !settings.tools.some(t => `${t.type}_call` === item.type)) continue;
                extras.push({at: anchors.length, item});
            }
        }
        if (!extras.length) return;
        if (!anchors.length) return 'no replay anchor';
        if (new Set(anchors.map(x => x.key)).size !== anchors.length) return 'duplicate output ID';
        const size = Buffer.byteLength(JSON.stringify(extras));
        if (this.bytes + size > 16 * 1024 * 1024 || this.batches.length >= 256) return 'replay limit';
        this.batches.push({id, anchors, extras});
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
            if (start == null || start < 0 || !b.anchors.every((a,i) =>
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
    if (s.threshold) result.context_management = [{type: 'compaction', compact_threshold: s.threshold}];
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
