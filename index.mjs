/**
 * 后台生成中转 / Background Generation Relay — SillyTavern server plugin.
 *
 * 浏览器把生成请求交给本插件，插件以「同一用户、同一会话」的身份回环调用 SillyTavern 自己的生成接口，
 * 并把上游返回的字节完整缓存下来。浏览器断开（关页面、锁屏、切后台、断网）不会中止上游请求；
 * 浏览器回来后可以从断点续传，或在下次打开聊天时取回完整结果。
 *
 * 只代理 SillyTavern 自己的生成接口，请求内容原样转发，因此与任何 API / 预设 / 插件兼容。
 */
import http from 'node:http';
import https from 'node:https';
import fs from 'node:fs';
import path from 'node:path';
import { StringDecoder } from 'node:string_decoder';

export const info = {
    id: 'bg-gen',
    name: 'Background Generation Relay',
    description: 'Keeps generations running on the server when the browser disconnects, and lets the page resume or collect the result later.',
};

const VERSION = '1.1.0';
const LOG = '[bg-gen]';
const DATA_DIR = path.join(import.meta.dirname, 'data');
const ALLOWED_TARGETS = new Set([
    '/api/backends/chat-completions/generate',
    '/api/backends/text-completions/generate',
    '/api/backends/kobold/generate',
    '/api/novelai/generate',
]);
const HOP_BY_HOP = new Set([
    'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization', 'te', 'trailer', 'trailers',
    'transfer-encoding', 'upgrade', 'content-length', 'content-type', 'content-encoding', 'accept-encoding', 'expect',
]);
const MAX_JOB_BYTES = 64 * 1024 * 1024;
const MAX_MAIN_JOBS_PER_USER = 40;
const MAIN_TTL_MS = 7 * 24 * 3600_000;
const AUX_TTL_MS = 15 * 60_000;
const ACKED_GRACE_MS = 2 * 60_000;
const AUX_DETACHED_ABORT_MS = 5 * 60_000;
const MAX_RUNTIME_MS = 3 * 3600_000;
/** 只用来找结束原因：单行（未换行的部分）超过这个长度就不再缓存 */
const MAX_INSPECT_LINE = 8 * 1024 * 1024;
/** 非流式响应体不超过这个大小时，结束后整体解析一次 */
const MAX_INSPECT_JSON = 8 * 1024 * 1024;

// 回环请求用独立的普通 Agent：SillyTavern 的私有地址过滤会替换全局 Agent（agent:false 也会继承它），
// 而这里访问的是 SillyTavern 自己，不属于需要拦截的外部请求。
const loopbackAgents = {
    http: new http.Agent({ keepAlive: false }),
    https: new https.Agent({ keepAlive: false, rejectUnauthorized: false }),
};

/** @type {Map<string, Job>} */
const jobs = new Map();
const loadedUsers = new Set();
let sweepTimer = null;

/**
 * @typedef {object} Job
 * @property {string} id
 * @property {string} handle
 * @property {any} meta
 * @property {string} target
 * @property {'main'|'aux'} kind
 * @property {number} createdAt
 * @property {number|null} headAt
 * @property {number|null} finishedAt
 * @property {'running'|'done'|'error'|'aborted'} state
 * @property {{status:number,statusText:string,contentType:string|null}|null} head
 * @property {Buffer[]} chunks
 * @property {number} length
 * @property {string|null} error
 * @property {string|null} owner
 * @property {Set<import('express').Response>} attached
 * @property {number} lastDetachAt
 * @property {boolean} acked
 * @property {number} ackedAt
 * @property {http.ClientRequest|null} upstream
 * @property {Set<() => void>} listeners
 * @property {string|null} source  请求的来源（chat_completion_source / api_type），只用于日志
 * @property {string|null} model
 * @property {Inspector|null} inspect
 * @property {Outcome|null} outcome  上游回复是怎么结束的
 */

/**
 * @typedef {object} Outcome
 * @property {'claude'|'openai'|'gemini'|null} format
 * @property {string|null} stop   原始结束原因（stop_reason / finish_reason / finishReason）
 * @property {string|null} error  流里或响应里的错误
 * @property {boolean} ended      收到了结束标记（Claude message_stop、OpenAI [DONE]、Gemini finishReason）
 * @property {'ok'|'max_tokens'|'refusal'|'filtered'|'context'|'error'|'incomplete'|'other'|'aborted'|'unknown'} code
 */

// ------------------------------------------------------------------ helpers

function handleOf(req) {
    return req.user?.profile?.handle || null;
}

function safeName(value) {
    return String(value).replace(/[^a-zA-Z0-9_-]/g, '_');
}

function validId(id) {
    return typeof id === 'string' && /^[a-zA-Z0-9_-]{8,80}$/.test(id);
}

function userDir(handle) {
    return path.join(DATA_DIR, safeName(handle));
}

function jobFile(job) {
    return path.join(userDir(job.handle), `${job.id}.json`);
}

function notify(job) {
    for (const fn of [...job.listeners]) {
        try { fn(); } catch (error) { console.warn(LOG, 'listener failed', error); }
    }
}

function publicStatus(job) {
    return {
        id: job.id,
        kind: job.kind,
        state: job.state,
        length: job.length,
        head: job.head,
        error: job.error,
        owner: job.owner,
        attached: job.attached.size,
        acked: job.acked,
        createdAt: job.createdAt,
        headAt: job.headAt,
        finishedAt: job.finishedAt,
        outcome: job.outcome,
        meta: job.meta,
    };
}

function newJob({ id, handle, meta, target, createdAt = Date.now() }) {
    return {
        id,
        handle,
        meta: meta && typeof meta === 'object' ? meta : {},
        target,
        kind: meta?.kind === 'main' ? 'main' : 'aux',
        createdAt,
        headAt: null,
        finishedAt: null,
        state: 'running',
        head: null,
        chunks: [],
        length: 0,
        error: null,
        owner: typeof meta?.client === 'string' ? meta.client : null,
        attached: new Set(),
        lastDetachAt: Date.now(),
        acked: false,
        ackedAt: 0,
        claimedAt: 0,
        upstream: null,
        listeners: new Set(),
        source: null,
        model: null,
        inspect: newInspector(),
        outcome: null,
    };
}

// ------------------------------------------------------------------ outcome (why did the upstream reply end?)
//
// SillyTavern 自己不处理返回流里的结束原因：Claude 中途发来 error 事件、stop_reason 是 max_tokens / refusal、
// 或者连接在中途断开，页面都只会默默留下半截内容。这里边转发边解析流，记下回复是怎么结束的。

const CLAUDE_EVENT = /^(message_start|message_delta|message_stop|content_block_start|content_block_delta|content_block_stop|ping|error)$/;
const CLAUDE_OK = new Set(['end_turn', 'stop_sequence', 'tool_use']);
const OPENAI_OK = new Set(['stop', 'end_turn', 'stop_sequence', 'eos', 'eos_token', 'end', 'complete', 'completed', 'tool_calls', 'tool_use', 'function_call']);
const GEMINI_FILTER = new Set(['SAFETY', 'PROHIBITED_CONTENT', 'BLOCKLIST', 'SPII', 'RECITATION', 'IMAGE_SAFETY', 'LANGUAGE']);

/**
 * @typedef {object} Inspector
 * @property {StringDecoder} decoder
 * @property {string} tail
 * @property {boolean} sse
 * @property {Outcome['format']} format
 * @property {string|null} stop
 * @property {string|null} error
 * @property {boolean} ended
 * @property {boolean} blocked
 */

/** @returns {Inspector} */
function newInspector() {
    return { decoder: new StringDecoder('utf8'), tail: '', sse: false, format: null, stop: null, error: null, ended: false, blocked: false };
}

function describeError(error) {
    if (!error) return null;
    if (typeof error === 'string') return error.slice(0, 300);
    if (typeof error !== 'object') return 'error';
    const kind = error.type || error.code || error.status || '';
    const message = typeof error.message === 'string' ? error.message : '';
    return [kind, message].filter(Boolean).join(': ').slice(0, 300) || 'error';
}

/** @param {Inspector} ins */
function noteObject(ins, obj) {
    if (!obj || typeof obj !== 'object') return;
    // Claude（Anthropic Messages 流式事件；非流式时为 type: message）
    if (typeof obj.type === 'string' && (CLAUDE_EVENT.test(obj.type) || (obj.type === 'message' && 'stop_reason' in obj))) {
        ins.format = 'claude';
        if (obj.type === 'message_delta' && obj.delta?.stop_reason) ins.stop = String(obj.delta.stop_reason);
        else if (obj.type === 'message_stop') ins.ended = true;
        else if (obj.type === 'error') ins.error = describeError(obj.error) || 'error';
        else if (obj.type === 'message' && obj.stop_reason) {
            ins.stop = String(obj.stop_reason);
            ins.ended = true;
        }
        return;
    }
    if (obj.error) ins.error = describeError(obj.error);
    // OpenAI 兼容（含 OpenRouter、各类中转、Text Completion 后端）
    if (Array.isArray(obj.choices)) {
        ins.format ??= 'openai';
        for (const choice of obj.choices) {
            if (choice?.finish_reason) ins.stop = String(choice.finish_reason);
        }
    }
    // Gemini
    if (Array.isArray(obj.candidates)) {
        ins.format ??= 'gemini';
        for (const candidate of obj.candidates) {
            if (candidate?.finishReason) {
                ins.stop = String(candidate.finishReason);
                ins.ended = true;
            }
        }
    }
    if (obj.promptFeedback?.blockReason) {
        ins.format ??= 'gemini';
        ins.stop = String(obj.promptFeedback.blockReason);
        ins.blocked = true;
    }
}

/** @param {Inspector} ins */
function inspectLine(ins, raw) {
    const line = raw.endsWith('\r') ? raw.slice(0, -1) : raw;
    if (!line.startsWith('data:')) return;
    ins.sse = true;
    const data = line.slice(5).trim();
    if (!data) return;
    if (data === '[DONE]') {
        ins.format ??= 'openai';
        ins.ended = true;
        return;
    }
    // 内容增量占了绝大多数行：先粗筛，不必每行都 JSON.parse（正文里的引号是转义过的，不会误中）
    if (data.includes('"type":"content_block_delta"')) {
        ins.format = 'claude';
        return;
    }
    let obj;
    try {
        obj = JSON.parse(data);
    } catch {
        return;
    }
    noteObject(ins, obj);
}

function inspectChunk(job, chunk) {
    const ins = job.inspect;
    if (!ins) return;
    const text = ins.tail + ins.decoder.write(chunk);
    let start = 0;
    for (let nl = text.indexOf('\n'); nl !== -1; nl = text.indexOf('\n', start)) {
        inspectLine(ins, text.slice(start, nl));
        start = nl + 1;
    }
    ins.tail = text.slice(start);
    // 非流式响应（一整块 JSON）不按行缓存，结束后整体解析
    if (ins.tail.length > MAX_INSPECT_LINE || (!ins.sse && ins.tail.length > 64 * 1024 && !ins.tail.startsWith('data:'))) ins.tail = '';
}

/** @returns {Outcome['code']} */
function classify(ins) {
    if (ins.error) return 'error';
    const stop = ins.stop;
    switch (ins.format) {
        case 'claude':
            if (!stop) return ins.ended ? 'ok' : 'incomplete';
            if (CLAUDE_OK.has(stop)) return 'ok';
            if (stop === 'max_tokens') return 'max_tokens';
            if (stop === 'refusal') return 'refusal';
            if (stop === 'model_context_window_exceeded') return 'context';
            return 'other';
        case 'openai': {
            // 很多 OpenAI 兼容接口根本不发 finish_reason：没有就当正常，只标出明确的异常
            const value = String(stop || '').toLowerCase();
            if (!value || OPENAI_OK.has(value)) return 'ok';
            if (['length', 'max_tokens', 'model_length'].includes(value)) return 'max_tokens';
            if (['content_filter', 'safety'].includes(value)) return 'filtered';
            if (value === 'refusal') return 'refusal';
            if (value === 'error') return 'error';
            return 'other';
        }
        case 'gemini':
            if (!stop || stop === 'STOP' || stop === 'FINISH_REASON_UNSPECIFIED') return ins.blocked ? 'filtered' : 'ok';
            if (stop === 'MAX_TOKENS') return 'max_tokens';
            if (GEMINI_FILTER.has(stop) || ins.blocked) return 'filtered';
            return 'other';
        default:
            return 'unknown';
    }
}

/** @returns {Outcome|null} */
function buildOutcome(job, state) {
    const ins = job.inspect;
    job.inspect = null;
    if (!ins) return null;
    try {
        inspectLine(ins, ins.tail + ins.decoder.end());
        if (!ins.sse && job.length > 0 && job.length <= MAX_INSPECT_JSON && job.head?.status < 400) {
            try { noteObject(ins, JSON.parse(Buffer.concat(job.chunks).toString('utf8'))); } catch { /* 不是 JSON */ }
        }
    } catch (error) {
        console.warn(LOG, 'outcome inspection failed', error.message);
    }
    return {
        format: ins.format,
        stop: ins.stop,
        error: ins.error,
        ended: ins.ended,
        code: state === 'aborted' ? 'aborted' : classify(ins),
    };
}

function formatDuration(ms) {
    const secs = Math.max(0, Math.round(ms / 1000));
    return secs >= 60 ? `${Math.floor(secs / 60)}m${String(secs % 60).padStart(2, '0')}s` : `${secs}s`;
}

/** 每个任务结束时在 SillyTavern 日志里写一行：谁、哪个模型、用了多久、怎么结束的（不含提示词或回复内容） */
function logOutcome(job) {
    const o = job.outcome;
    const who = [job.handle, job.kind, [job.source, job.model].filter(Boolean).join('/')].filter(Boolean).join(' ');
    const parts = [
        `${job.state}${job.error ? ` (${job.error})` : ''}`,
        job.head ? `HTTP ${job.head.status}` : null,
        formatDuration((job.finishedAt || Date.now()) - job.createdAt),
        `${(job.length / 1024).toFixed(1)} KB`,
    ].filter(Boolean);
    let line = `${LOG} ${who}: ${parts.join(', ')}`;
    if (o) {
        const why = [o.stop && `stop=${o.stop}`, o.error && `error=${o.error}`, o.format === 'claude' && !o.ended && 'no message_stop'].filter(Boolean);
        line += ` → ${o.code}${why.length ? ` (${why.join(', ')})` : ''}`;
    }
    const abnormal = o && !['ok', 'unknown', 'aborted'].includes(o.code);
    (abnormal ? console.warn : console.log)(line);
}

function append(job, chunk) {
    if (job.state !== 'running') return;
    try { inspectChunk(job, chunk); } catch (error) {
        console.warn(LOG, 'outcome inspection disabled for', job.id, error.message);
        job.inspect = null;
    }
    job.chunks.push(chunk);
    job.length += chunk.length;
    if (job.length > MAX_JOB_BYTES) {
        abortUpstream(job);
        finish(job, 'error', 'response too large');
        return;
    }
    notify(job);
}

function finish(job, state, error = null) {
    if (job.state !== 'running') return;
    job.state = state;
    job.error = error;
    job.finishedAt = Date.now();
    job.upstream = null;
    if (!job.head) {
        // 连接在拿到响应头之前就失败了：模拟 SillyTavern 自己的 502 错误响应
        job.head = { status: 502, statusText: 'Bad Gateway', contentType: 'application/json; charset=utf-8' };
        job.headAt = job.finishedAt;
        const body = Buffer.from(JSON.stringify({ error: { message: error || 'Generation failed' } }));
        job.chunks.push(body);
        job.length += body.length;
    }
    job.outcome = buildOutcome(job, state);
    logOutcome(job);
    notify(job);
    if (job.kind === 'main' && !job.acked && state !== 'aborted') {
        persist(job).catch(err => console.warn(LOG, 'persist failed', err));
    }
}

function abortUpstream(job) {
    const upstream = job.upstream;
    job.upstream = null;
    if (upstream) {
        try { upstream.destroy(); } catch { /* ignore */ }
    }
}

async function persist(job) {
    const dir = userDir(job.handle);
    await fs.promises.mkdir(dir, { recursive: true });
    const record = {
        v: 1,
        id: job.id,
        handle: job.handle,
        meta: job.meta,
        target: job.target,
        createdAt: job.createdAt,
        headAt: job.headAt,
        finishedAt: job.finishedAt,
        state: job.state,
        head: job.head,
        error: job.error,
        outcome: job.outcome,
        source: job.source,
        model: job.model,
        body: Buffer.concat(job.chunks).toString('base64'),
    };
    const file = jobFile(job);
    const tmp = `${file}.${process.pid}.tmp`;
    await fs.promises.writeFile(tmp, JSON.stringify(record));
    await fs.promises.rename(tmp, file);
    if (job.acked) await unpersist(job); // 写盘期间已经被确认，删掉
}

async function unpersist(job) {
    try {
        await fs.promises.unlink(jobFile(job));
    } catch (error) {
        if (error?.code !== 'ENOENT') console.warn(LOG, 'unlink failed', error);
    }
}

function ensureUserLoaded(handle) {
    if (loadedUsers.has(handle)) return;
    loadedUsers.add(handle);
    const dir = userDir(handle);
    let files = [];
    try {
        files = fs.readdirSync(dir).filter(f => f.endsWith('.json'));
    } catch {
        return;
    }
    for (const file of files) {
        const full = path.join(dir, file);
        try {
            const record = JSON.parse(fs.readFileSync(full, 'utf8'));
            if (!validId(record.id) || record.handle !== handle || jobs.has(record.id)) continue;
            if (Date.now() - (record.finishedAt || 0) > MAIN_TTL_MS) {
                fs.unlinkSync(full);
                continue;
            }
            const job = newJob({ id: record.id, handle, meta: record.meta, target: record.target, createdAt: record.createdAt });
            const body = Buffer.from(record.body || '', 'base64');
            job.kind = 'main';
            job.state = ['done', 'error'].includes(record.state) ? record.state : 'error';
            job.head = record.head;
            job.headAt = record.headAt ?? record.finishedAt;
            job.finishedAt = record.finishedAt;
            job.error = record.error;
            job.outcome = record.outcome ?? null;
            job.source = record.source ?? null;
            job.model = record.model ?? null;
            job.inspect = null;
            job.chunks = body.length ? [body] : [];
            job.length = body.length;
            job.owner = null; // 原页面早已不在
            jobs.set(job.id, job);
        } catch (error) {
            console.warn(LOG, 'failed to load', full, error.message);
        }
    }
}

function forwardHeaders(incoming) {
    const headers = {};
    for (const [key, value] of Object.entries(incoming)) {
        const lower = key.toLowerCase();
        if (lower.startsWith(':') || HOP_BY_HOP.has(lower) || lower.startsWith('x-bg-')) continue;
        headers[lower] = value;
    }
    return headers;
}

function startUpstream(job, req, payload) {
    const source = payload.chat_completion_source ?? payload.api_type ?? null;
    job.source = typeof source === 'string' ? source.slice(0, 40) : null;
    job.model = typeof payload.model === 'string' ? payload.model.slice(0, 80) : null;
    const body = Buffer.from(JSON.stringify(payload));
    const local = String(req.socket.localAddress || '');
    const host = local.includes(':') && !local.startsWith('::ffff:') ? '::1' : '127.0.0.1';
    const headers = forwardHeaders(req.headers);
    headers['content-type'] = 'application/json';
    headers['content-length'] = String(body.length);
    headers['accept-encoding'] = 'identity';
    headers['x-bg-gen-relay'] = job.id;
    const tls = !!req.socket.encrypted;
    const upstream = (tls ? https : http).request({
        host,
        port: req.socket.localPort,
        method: 'POST',
        path: job.target,
        headers,
        agent: tls ? loopbackAgents.https : loopbackAgents.http,
    });
    job.upstream = upstream;

    upstream.on('response', (res) => {
        job.head = {
            status: res.statusCode || 502,
            statusText: String(res.statusMessage || '').replace(/[^\t\x20-\x7e]/g, ''),
            contentType: typeof res.headers['content-type'] === 'string' ? res.headers['content-type'] : null,
        };
        job.headAt = Date.now();
        notify(job);
        res.on('data', chunk => append(job, chunk));
        res.on('end', () => finish(job, 'done'));
        res.on('error', error => finish(job, 'error', error.message));
        res.on('close', () => {
            if (!res.complete) finish(job, job.upstream === null && job.state === 'running' ? 'aborted' : 'error', 'connection closed');
        });
    });
    upstream.on('error', (error) => finish(job, job.state === 'running' && job.upstream === null ? 'aborted' : 'error', error.message));
    upstream.end(body);
}

/** 找到 offset 所在的分块位置 */
function locate(job, offset) {
    let pos = 0;
    for (let i = 0; i < job.chunks.length; i++) {
        const len = job.chunks[i].length;
        if (offset < pos + len) return { index: i, inner: offset - pos };
        pos += len;
    }
    return { index: job.chunks.length, inner: 0 };
}

/**
 * 把任务从 offset 开始的字节写给客户端，并持续推送新数据直到任务结束。
 */
function serveStream(job, req, res, offset) {
    let closed = false;
    let cursor = null;
    let waitingDrain = false;

    const cleanup = () => {
        if (closed) return;
        closed = true;
        job.listeners.delete(onUpdate);
        if (job.attached.delete(res)) job.lastDetachAt = Date.now();
    };
    res.on('close', cleanup);
    req.on('aborted', cleanup);

    const sendHead = () => {
        // 和 SillyTavern 原生的流式响应一样不带 Content-Type（原生响应能顺畅穿过 nginx / Cloudflare）
        res.status(200);
        res.set({
            'Cache-Control': 'no-cache, no-store, no-transform',
            'X-Accel-Buffering': 'no',
            'X-BG-Job': job.id,
            'X-BG-Status': String(job.head.status),
            'X-BG-Status-Text': encodeURIComponent(job.head.statusText || ''),
            'X-BG-Content-Type': encodeURIComponent(job.head.contentType || ''),
        });
        res.flushHeaders();
        cursor = locate(job, offset);
    };

    const pump = () => {
        if (closed || waitingDrain) return;
        if (!cursor) {
            if (!job.head) return;
            sendHead();
        }
        while (cursor.index < job.chunks.length) {
            const chunk = job.chunks[cursor.index];
            const slice = cursor.inner ? chunk.subarray(cursor.inner) : chunk;
            cursor.index++;
            cursor.inner = 0;
            if (!res.write(slice)) {
                waitingDrain = true;
                res.once('drain', () => { waitingDrain = false; pump(); });
                return;
            }
        }
        if (job.state !== 'running') {
            cleanup();
            res.end();
        }
    };
    const onUpdate = () => pump();

    job.attached.add(res);
    job.listeners.add(onUpdate);
    pump();
}

function getOwnJob(req, res) {
    const handle = handleOf(req);
    if (!handle) {
        res.sendStatus(403);
        return null;
    }
    ensureUserLoaded(handle);
    const job = jobs.get(String(req.params.id));
    if (!job || job.handle !== handle) {
        res.status(404).json({ error: 'not_found' });
        return null;
    }
    return job;
}

function enforceUserLimit(handle) {
    const mains = [...jobs.values()]
        .filter(j => j.handle === handle && j.kind === 'main' && !j.acked && j.state !== 'running')
        .sort((a, b) => (a.finishedAt || 0) - (b.finishedAt || 0));
    while (mains.length > MAX_MAIN_JOBS_PER_USER) {
        const old = mains.shift();
        jobs.delete(old.id);
        unpersist(old);
    }
}

function sweep() {
    const now = Date.now();
    for (const job of jobs.values()) {
        if (job.acked && now - job.ackedAt > ACKED_GRACE_MS && job.attached.size === 0) {
            jobs.delete(job.id);
            continue;
        }
        if (job.state === 'running') {
            if (now - job.createdAt > MAX_RUNTIME_MS) {
                abortUpstream(job);
                finish(job, 'aborted', 'max runtime exceeded');
            } else if (job.kind === 'aux' && job.attached.size === 0 && now - job.lastDetachAt > AUX_DETACHED_ABORT_MS) {
                // 后台辅助请求（总结等）所在页面已经不在了，没有人会用结果：按原版行为停止以免浪费
                abortUpstream(job);
                finish(job, 'aborted', 'client gone');
            }
            continue;
        }
        const age = now - (job.finishedAt || now);
        if (job.kind === 'aux' && age > AUX_TTL_MS && job.attached.size === 0) {
            jobs.delete(job.id);
        } else if (job.kind === 'main' && age > MAIN_TTL_MS) {
            jobs.delete(job.id);
            unpersist(job);
        }
    }
}

// ------------------------------------------------------------------ routes

/**
 * @param {import('express').Router} router
 */
export async function init(router) {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    sweepTimer = setInterval(sweep, 60_000);
    sweepTimer.unref?.();

    router.get('/health', (req, res) => {
        res.json({ ok: true, version: VERSION, user: handleOf(req) });
    });

    router.post('/start', (req, res) => {
        const handle = handleOf(req);
        if (!handle) return res.sendStatus(403);
        const { id, target, meta, payload } = req.body || {};
        if (!validId(id) || !ALLOWED_TARGETS.has(target) || !payload || typeof payload !== 'object') {
            return res.status(400).json({ error: 'bad_request' });
        }
        ensureUserLoaded(handle);
        let job = jobs.get(id);
        if (job) {
            // 同一个任务的重试（首个请求的响应在路上丢了）：直接接上
            if (job.handle !== handle) return res.status(409).json({ error: 'conflict' });
        } else {
            job = newJob({ id, handle, meta, target });
            jobs.set(id, job);
            try {
                startUpstream(job, req, payload);
            } catch (error) {
                finish(job, 'error', error.message);
            }
            if (job.kind === 'main') enforceUserLimit(handle);
        }
        serveStream(job, req, res, 0);
    });

    router.get('/stream/:id', (req, res) => {
        const job = getOwnJob(req, res);
        if (!job) return;
        const client = typeof req.query.client === 'string' ? req.query.client : '';
        if (client && job.owner && client !== job.owner) {
            return res.status(409).json({ error: 'claimed', owner: job.owner });
        }
        const offset = Math.max(0, Number.parseInt(String(req.query.offset ?? '0'), 10) || 0);
        if (offset > job.length) return res.status(416).json({ error: 'bad_offset', length: job.length });
        if (client && !job.owner) job.owner = client;
        serveStream(job, req, res, offset);
    });

    router.get('/status/:id', (req, res) => {
        const job = getOwnJob(req, res);
        if (!job) return;
        const status = publicStatus(job);
        delete status.meta;
        res.json(status);
    });

    router.get('/jobs', (req, res) => {
        const handle = handleOf(req);
        if (!handle) return res.sendStatus(403);
        ensureUserLoaded(handle);
        const list = [...jobs.values()]
            .filter(j => j.handle === handle && j.kind === 'main' && !j.acked && j.state !== 'aborted')
            .sort((a, b) => a.createdAt - b.createdAt)
            .map(publicStatus);
        res.json({ now: Date.now(), jobs: list });
    });

    router.post('/claim/:id', (req, res) => {
        const job = getOwnJob(req, res);
        if (!job) return;
        const client = String(req.body?.client || '');
        if (!client) return res.status(400).json({ error: 'bad_request' });
        if (job.acked) return res.status(410).json({ error: 'acked' });
        if (job.owner === client) {
            job.claimedAt = Date.now();
            return res.json({ ok: true });
        }
        // 另一个页面刚接手（正在写入）：不要重复写
        if (job.claimedAt && Date.now() - job.claimedAt < 120_000) {
            return res.status(409).json({ error: 'claimed' });
        }
        const finishedLongAgo = job.state !== 'running' && Date.now() - (job.finishedAt || 0) > 20_000;
        if (job.attached.size > 0 && !finishedLongAgo) {
            return res.status(409).json({ error: 'attached', attached: job.attached.size });
        }
        job.owner = client;
        job.claimedAt = Date.now();
        // 旧页面可能还挂着半死的连接：结束它们，让它们去确认归属
        for (const r of [...job.attached]) {
            try { r.end(); } catch { /* ignore */ }
        }
        res.json({ ok: true });
    });

    router.post('/ack/:id', (req, res) => {
        const job = getOwnJob(req, res);
        if (!job) return;
        job.acked = true;
        job.ackedAt = Date.now();
        unpersist(job);
        res.json({ ok: true });
    });

    router.post('/abort/:id', (req, res) => {
        const job = getOwnJob(req, res);
        if (!job) return;
        if (job.state === 'running') {
            abortUpstream(job);
            finish(job, 'aborted', 'aborted by user');
        }
        job.acked = true;
        job.ackedAt = Date.now();
        unpersist(job);
        res.json({ ok: true });
    });

    console.log(`${LOG} v${VERSION} ready (data: ${DATA_DIR})`);
}

export async function exit() {
    clearInterval(sweepTimer);
}

export default { info, init, exit };
