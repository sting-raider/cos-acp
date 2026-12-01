#!/usr/bin/env node
// ACP agent that runs each T3 Code session as one Chat On Steroids worker.
// Credential discovery and worker routes follow cos-bridge (MIT, github.com/abdulsalamgs/cos-bridge).
import { agent, methods, ndJsonStream, PROTOCOL_VERSION, RequestError } from '@agentclientprotocol/sdk';
import { randomUUID, createHash } from 'node:crypto';
import fsSync, { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Readable, Writable } from 'node:stream';
import { DirectJournal, consumeJournalStream } from './direct-journal.mjs';
import { createToolRelay } from './mcp-relay.mjs';
import { fileURLToPath } from 'node:url';

const MAX_TASK = 4000; // CoS caps worker task, context and message text at 4000 chars each
// Stock CoS allows 600 reads/min and 30 actions/min (patch-cos-app.mjs raises both); each turn polls 2 reads per tick.
const POLL_MS = Number(process.env.COS_ACP_POLL_MS) || 5000;
const MAX_WORKERS = Number(process.env.COS_ACP_MAX_WORKERS) || 16; // busy CoS workers across all bridge processes
const UNREACHABLE_GIVE_UP_MS = Number(process.env.COS_ACP_UNREACHABLE_GIVE_UP_MS) || 10 * 60_000;
const BACKOFF_MS = Number(process.env.COS_ACP_BACKOFF_MS) || 2000;
const DONE = new Set(['sleeping', 'finished', 'failed']);
const SETTLE_MS = Number(process.env.COS_ACP_SETTLE_MS ?? 5000);
const DRAIN_GIVE_UP_MS = Number(process.env.COS_ACP_DRAIN_GIVE_UP_MS) || 60_000;
const DIRECT_PICKUP_MS = 120_000;
const REPLY_SETTLE_MS = 15_000;
const DIRECT_POLL_MS = Number(process.env.COS_ACP_DIRECT_POLL_MS) || 750;
const DIRECT_RECONCILE_MS = 4000;
const DEFAULT_MODEL = 'default';
const LEGACY_WORKERS = process.env.COS_ACP_LEGACY_WORKERS === '1';
const EFFORT_OPTION = 'reasoningEffort';
const COMMANDS = [
  { name: 'goal', description: 'Work across turns until the objective is met or blocked. Stop to interrupt.', input: { hint: 'objective and completion criteria' } },
  { name: 'loop', description: 'Keep taking the next step until you press Stop.', input: { hint: 'work to continue' } },
];

function dataDir() {
  if (process.env.COS_DATA_DIR) return process.env.COS_DATA_DIR;
  if (process.platform === 'win32') return path.join(process.env.APPDATA ?? '', 'chat-on-steroids');
  const base = process.platform === 'darwin' ? path.join(os.homedir(), 'Library/Application Support')
    : process.env.XDG_CONFIG_HOME || path.join(os.homedir(), '.config');
  return path.join(base, 'chat-on-steroids');
}

// Re-read every call: CoS rewrites the port/token when the control API restarts.
async function credentials() {
  const dir = path.join(dataDir(), 'control-api');
  try {
    const endpoint = JSON.parse(await fs.readFile(path.join(dir, 'endpoint.json'), 'utf8'));
    if (endpoint.protocol !== 1 || !Number.isInteger(endpoint.port)) throw new Error('Unsupported CoS control API endpoint.');
    return { port: endpoint.port, token: (await fs.readFile(path.join(dir, 'token'), 'utf8')).trim() };
  } catch (error) {
    if (error.code === 'ENOENT') throw new Error('CoS control API is off. Enable Settings > General > For developers > Local control API and Allow actions.');
    throw error;
  }
}

async function cos(route, body, signal) {
  const { port, token } = await credentials();
  const res = await fetch(`http://127.0.0.1:${port}${route}`, {
    method: body === undefined ? 'GET' : 'POST', signal: signal ? AbortSignal.any([signal, AbortSignal.timeout(25_000)]) : AbortSignal.timeout(25_000),
    headers: { authorization: `Bearer ${token}`, ...(body === undefined ? {} : { 'content-type': 'application/json' }) },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const value = await res.json().catch(() => ({}));
  // Only surface CoS's machine error code; never echo a server message that could hold the token.
  if (!res.ok) {
    const code = /^[a-z_]{1,80}$/.test(value.error) ? value.error : 'http_' + res.status;
    throw Object.assign(new Error(`CoS ${route.split('/').slice(0, 3).join('/')}: ${code}`),
      { status: res.status, code, retryAfterMs: Number(res.headers.get('retry-after')) * 1000 || 0 });
  }
  return value;
}

function defaultEffort(model) {
  return model.efforts.includes('high') ? 'high' : model.efforts[0];
}

async function readCatalog() {
  try {
    const { state, models } = await cos('/v1/models', undefined, AbortSignal.timeout(2500));
    return state === 'ready' && Array.isArray(models) ? models.filter(model =>
      typeof model?.id === 'string' && model.id !== DEFAULT_MODEL && typeof model.label === 'string' &&
      Array.isArray(model.efforts) && model.efforts.length && model.efforts.every(effort => typeof effort === 'string')) : [];
  } catch { return []; } // The existing worker route is still available when model discovery is offline.
}

function sessionOptions(session) {
  const choices = session.catalog.length ? session.catalog : [{ id: DEFAULT_MODEL, label: 'CoS default (legacy)' }];
  const selected = session.catalog.find(model => model.id === session.model);
  const configOptions = [
    { id: 'model', type: 'select', category: 'model', name: 'Model', currentValue: selected?.id ?? choices[0].id,
      options: choices.map(({ id, label }) => ({ value: id, name: label })) },
  ];
  if (selected) configOptions.push({ id: EFFORT_OPTION, type: 'select', category: 'thought_level', name: 'Reasoning',
    currentValue: session.effort, options: selected.efforts.map(value => ({ value, name: effortLabel(value) })) });
  return configOptions;
}

const effortLabel = value => value.charAt(0).toUpperCase() + value.slice(1);

async function sessionSetup(session, client) {
  session.catalog = session.workerId ? [] : await readCatalog();
  if (!session.workerId && !session.catalog.length && !LEGACY_WORKERS)
    throw new Error('CoS model catalog is unavailable. Connect the ChatGPT browser and retry; no fallback worker will be created.');
  const selected = session.catalog.find(model => model.id === session.model)
    ?? (session.model === undefined || session.model === DEFAULT_MODEL && !session.workerId ? session.catalog[0] : null);
  session.model = selected?.id ?? session.model ?? DEFAULT_MODEL;
  if (selected && !selected.efforts.includes(session.effort)) session.effort = defaultEffort(selected);
  if (!session.workerId && session.catalog.length) {
    await client.notify(methods.client.session.update, { sessionId: session.id,
      update: { sessionUpdate: 'available_commands_update', availableCommands: COMMANDS } });
  }
  // T3 reads the per-model option data before the user selects a model.
  const configOptions = sessionOptions(session);
  const models = { currentModelId: configOptions[0].currentValue, availableModels: configOptions[0].options.map(({ value, name }) => {
    const model = session.catalog.find(entry => entry.id === value);
    return { modelId: value, name, _meta: model ? {
      reasoningEffort: model.id === session.model ? session.effort : defaultEffort(model),
      reasoningEfforts: model.efforts.map(effort => ({ value: effort, label: effortLabel(effort) })),
    } : { supportsReasoningEffort: false } };
  }) };
  return { configOptions, models };
}

// Rate limits, CoS restarting/closed, 5xx and timeouts pass; other 4xx are real refusals.
// A 429 is refused before CoS acts, so any call may repeat it; other transient failures leave a
// mutation's outcome unknown, so those callers check state before repeating (see spawn/message).
export const isTransient = error => error.status === 429 || error.status >= 500 || error.status === undefined;

// Runs `attempt` until it succeeds, a non-transient error occurs, or CoS stays unreachable too long.
// `uncertain(error)` runs before repeating after an ambiguous failure and may return a result instead.
async function withRetry(attempt, signal, { notify, uncertain } = {}) {
  let delay = BACKOFF_MS, failingSince = null, told = false;
  for (;;) {
    try { return await attempt(); }
    catch (error) {
      if (signal?.aborted || !isTransient(error)) throw error;
      failingSince ??= Date.now();
      if (Date.now() - failingSince > UNREACHABLE_GIVE_UP_MS) {
        throw new Error(`${error.message}; CoS unreachable for ${Math.round(UNREACHABLE_GIVE_UP_MS / 60_000)} min. The worker may still be running in CoS.`);
      }
      if (!told && notify) { told = true; await notify(`(CoS busy or unreachable: ${error.code ?? error.message}. Retrying; the worker keeps running.)\n`); }
      await sleep(Math.max(error.retryAfterMs ?? 0, delay) * (0.75 + Math.random() / 2), signal ?? new AbortController().signal);
      delay = Math.min(delay * 2, 60_000);
      if (error.status !== 429 && uncertain) {
        const settled = await uncertain().catch(() => undefined);
        if (settled !== undefined) return settled;
      }
    }
  }
}

async function promptText(blocks, session) {
  return (await Promise.all(blocks.map(async block => {
    if (block.type === 'text') return block.text;
    if (block.type === 'resource' && 'text' in block.resource) return `<file uri="${block.resource.uri}">\n${block.resource.text}\n</file>`;
    if (block.type === 'resource_link') return `[file: ${block.uri}]`;
    if (block.type === 'image' && typeof block.data === 'string') {
      const extension = { 'image/png': 'png', 'image/jpeg': 'jpg', 'image/webp': 'webp', 'image/gif': 'gif' }[block.mimeType];
      if (!extension) throw new Error('Unsupported image type in ACP prompt: ' + block.mimeType);
      const bytes = Buffer.from(block.data, 'base64');
      if (!bytes.length || bytes.length > 16 * 1024 * 1024) throw new Error('ACP image is empty or exceeds 16 MiB.');
      const file = await writePayload(session.id, bytes, extension);
      return `[Attached image: ${file}. Open using the CoS image-reading tool before answering.]`;
    }
    if (block.type === 'audio') throw new Error('CoS control API does not accept ACP audio attachments.');
    if (block.type === 'resource' && typeof block.resource?.blob === 'string') {
      const bytes = Buffer.from(block.resource.blob, 'base64');
      if (bytes.length > 16 * 1024 * 1024) throw new Error('ACP resource exceeds 16 MiB.');
      const file = await writePayload(session.id, bytes, 'bin');
      return `[Embedded resource: ${block.resource.uri}; local copy: ${file}]`;
    }
    throw new Error('Unsupported ACP prompt block: ' + block.type);
  }))).filter(Boolean).join('\n\n').trim();
}

// Spawn takes task + context (4000 each), so a first prompt can be up to 8000 chars.
// shortcut: splits long briefs mid-text into context (head) + task (tail); upgrade if CoS raises its caps.
export function splitFirstPrompt(text) {
  if (text.length <= MAX_TASK) return { task: text };
  // T3's generic preamble alone can exceed the cap; drop its head and keep the tail, where the task is.
  if (text.length > 2 * MAX_TASK) text = text.slice(-2 * MAX_TASK);
  return { context: text.slice(0, -MAX_TASK), task: text.slice(-MAX_TASK) };
}

// Reports are framed for a ChatGPT prime: "[worker-1 reported] …" plus broker notes such as
// "(worker-1 sleeping; …)" or "(1 message(s) you sent worker-1 arrived after its last step …)".
// Only trailing notes are stripped, so a worker quoting one mid-answer keeps it.
const BROKER_NOTE = /^\((worker-\d+ (sleeping|finished)|\d+ message\(s\) you sent worker-\d+ ).*\)$/;
export const cleanReport = text => {
  const lines = text.replace(/^\[worker-\d+ reported\]\s*/, '').trimEnd().split('\n');
  while (lines.length && BROKER_NOTE.test(lines.at(-1).trim())) lines.pop();
  return lines.join('\n').trim();
};

const sessions = new Map(); // ACP sessionId -> { ownerId, runId, workerId, reports, cancelled, abort }

// T3 reopens a thread in a fresh process via session/resume, so the session -> CoS worker link lives
// on disk, one file per session (several bridge processes may run at once).
const STATE_DIR = process.env.COS_ACP_STATE_DIR || path.join(os.homedir(), '.cos-acp', 'sessions');
async function writePayload(id, value, extension) {
  if (!/^[a-z0-9-]{8,64}$/i.test(id)) throw new Error('Invalid session ID');
  const dir = path.join(path.dirname(STATE_DIR), 'payloads', id);
  await fs.mkdir(dir, { recursive: true, mode: 0o700 });
  const hash = createHash('sha256').update(value).digest('hex');
  const file = path.join(dir, `${hash}.${extension}`);
  await fs.writeFile(file, value, { mode: 0o600 });
  return file;
}
const stateFile = id => path.join(STATE_DIR, `${id.replace(/[^A-Za-z0-9_-]/g, '_')}.json`);
async function saveSession({ id, ownerId, runId, workerId, cancelled, directId, pendingInput, cursor, model, effort, compactionId }) {
  await fs.mkdir(STATE_DIR, { recursive: true });
  const file = stateFile(id);
  const temp = `${file}.${randomUUID()}.tmp`;
  try {
    await fs.writeFile(temp, JSON.stringify({ ownerId, runId, workerId, cancelled: cancelled === true,
      directId, pendingInput, cursor, model, effort, compactionId }));
    await fs.rename(temp, file);
  } finally { await fs.rm(temp, { force: true }); }
}
const LOG_FILE = path.join(path.dirname(STATE_DIR), 'bridge.log');
async function logError(line) {
  console.error('cos-acp:', line);
  await fs.mkdir(path.dirname(LOG_FILE), { recursive: true }).then(() => fs.appendFile(LOG_FILE, `${new Date().toISOString()} ${line}
`)).catch(() => {});
}
async function loadSession(id) {
  try { return { ...JSON.parse(await fs.readFile(stateFile(id), 'utf8')), id, reports: 0, abort: null }; }
  catch (error) { if (error.code === 'ENOENT') return null; throw error; }
}
const sleep = (ms, signal) => new Promise(resolve => {
  if (signal.aborted) return resolve();
  const done = () => { clearTimeout(timer); signal.removeEventListener('abort', done); resolve(); };
  const timer = setTimeout(done, ms);
  signal.addEventListener('abort', done, { once: true });
});
const jitter = ms => ms * (0.8 + Math.random() * 0.4);

// Cross-process worker cap: one lock file per busy worker. A lock whose process died is reclaimed.
const SLOT_DIR = path.join(path.dirname(STATE_DIR), 'slots');
const heldSlots = new Set();
const alive = pid => { try { process.kill(pid, 0); return true; } catch (error) { return error.code === 'EPERM'; } };
async function acquireSlot(sessionId, signal, notify) {
  await fs.mkdir(SLOT_DIR, { recursive: true });
  let told = false;
  while (!signal.aborted) {
    for (let i = 0; i < MAX_WORKERS; i++) {
      const file = path.join(SLOT_DIR, `slot-${i}.json`);
      try {
        await fs.writeFile(file, JSON.stringify({ pid: process.pid, sessionId }), { flag: 'wx' });
        heldSlots.add(file);
        return file;
      } catch (error) {
        if (error.code !== 'EEXIST') throw error;
        const owner = await fs.readFile(file, 'utf8').then(JSON.parse).catch(() => null);
        if (owner && !alive(owner.pid)) await fs.unlink(file).catch(() => {}); // reclaim; retried next pass
      }
    }
    if (!told) { told = true; await notify(`(Queued: ${MAX_WORKERS} CoS workers are already busy. Waiting for a free slot.)\n`); }
    await sleep(jitter(POLL_MS), signal);
  }
  return null;
}
async function releaseSlot(file) {
  if (!file || !heldSlots.delete(file)) return;
  await fs.unlink(file).catch(() => {});
}
process.on('exit', () => { for (const file of heldSlots) try { fsSync.unlinkSync(file); } catch {} });

const workerStatus = async (session, signal) => (await cos(`/v1/workers/${session.ownerId}?runId=${session.runId}`, undefined, signal))
  .workers.find(w => w.id === session.workerId);

async function startWorker(session, text, signal, notify) {
  const health = await withRetry(() => cos('/v1/health', undefined, signal), signal, { notify });
  if (!health.routes?.includes('/v1/workers/{ownerId}')) throw new Error('This CoS build has no worker API; update CoS.');
  const spawned = await withRetry(
    () => cos(`/v1/workers/${session.ownerId}/spawn`, { workers: [{ label: 'T3 Code', task: text.task }], ...(text.context ? { context: text.context } : {}) }, signal),
    signal, {
      notify,
      // The owner id is unique to this session, so any worker under it is the one this spawn made.
      uncertain: async () => {
        const { runId, workers } = await cos(`/v1/workers/${session.ownerId}`, undefined, signal);
        return workers?.length ? { runId: workers[0].runId ?? runId, workers } : undefined;
      },
    });
  session.runId = spawned.runId;
  session.workerId = spawned.workers[0].id;
  await saveSession(session);
}

async function messageWorker(session, text, signal, notify) {
  const before = await withRetry(() => workerStatus(session, signal), signal, { notify });
  if (!before) throw new Error('This thread\'s CoS worker no longer exists (cleared in CoS?). Start a new task.');
  await withRetry(
    () => cos(`/v1/workers/${session.ownerId}/message`, { runId: session.runId, messages: [{ to: session.workerId, text }] }, signal),
    signal, {
      notify,
      // Delivered if the worker now has more queued messages, or woke, compared with before the attempt.
      uncertain: async () => {
        const now = await workerStatus(session, signal);
        return now && (now.pending > before.pending || (DONE.has(before.state) && !DONE.has(now.state))) ? {} : undefined;
      },
    });
}

// Polls until the worker's turn is over. `onReport` receives each new report from this worker.
// Every CoS hiccup is retried, so this ends only when the worker itself has settled or stopped.
async function waitForWorker(session, signal, { onReport, notify, untilReported }) {
  let settledSince = null, reported = false;
  while (!signal.aborted) {
    const { messages } = await withRetry(() => cos(`/v1/workers/${session.ownerId}/reports?runId=${session.runId}`, undefined, signal), signal, { notify });
    const mine = messages.filter(m => m.from === session.workerId);
    for (const m of mine) await onReport(m);
    if (messages.length) await withRetry(() => cos(`/v1/workers/${session.ownerId}/ack`, { runId: session.runId, messageIds: messages.map(m => m.id) }, signal), signal, { notify });
    reported ||= mine.length > 0;
    const worker = await withRetry(() => workerStatus(session, signal), signal, { notify });
    if (!worker || isOverState(worker.state)) return { worker, reported }; // stopped for good: safe to report
    // Workers flap to "sleeping" between steps and can send a second report, so require a report
    // (when asked) and SETTLE_MS of staying settled with nothing further arriving.
    const settled = DONE.has(worker.state) && !worker.pending && mine.length === 0;
    settledSince = settled ? settledSince ?? Date.now() : null;
    if (reported && settled && Date.now() - settledSince >= SETTLE_MS) return { worker, reported };
    // shortcut: a cancelled task that settles without ever reporting is let go after DRAIN_GIVE_UP_MS.
    if (!untilReported && settled && Date.now() - settledSince >= DRAIN_GIVE_UP_MS) return { worker, reported };
    await sleep(jitter(POLL_MS), signal);
  }
  return null;
}

async function runTurn(session, text, signal, onText) {
  if (session.draining) { await onText('(Waiting for the cancelled CoS task to finish first...)\n'); await session.draining; }
  else if (session.cancelled) { await onText('(Waiting for the cancelled CoS task to finish first...)\n'); await drain(session, signal); }
  if (signal.aborted) return 'cancelled';
  if (session.workerId && text.length > MAX_TASK) throw new Error(`Follow-ups to a CoS worker are capped at ${MAX_TASK} chars (got ${text.length}).`);
  session.slot = await acquireSlot(session.id, signal, onText);
  if (!session.slot) return 'cancelled';
  if (!session.workerId) await startWorker(session, text, signal, onText);
  else await messageWorker(session, text, signal, onText);
  const result = await waitForWorker(session, signal, { onReport: m => onText(cleanReport(m.text) + '\n'), notify: onText, untilReported: true });
  if (!result) return 'cancelled'; // handlePrompt keeps the slot until the worker really settles
  if (!result.worker) throw new Error('CoS worker disappeared (cleared in CoS?).');
  if (result.worker.state === 'failed' && !result.reported) throw new Error('CoS worker failed without a report.');
  return 'end_turn';
}

const missing = error => error.status === 404;
const readDirectEvents = (id, from, signal) => cos(`/v1/sessions/${id}/events?from=${from}&limit=100&kinds=user_message,turn_start,assistant_message,turn_end,tool_call,handoff`, undefined, signal)
  .catch(error => { if (missing(error)) return { events: [], nextFrom: from }; throw error; });

async function openDirectStream(id, signal, onEvent, onReady) {
  const { port, token } = await credentials();
  const response = await fetch(`http://127.0.0.1:${port}/v1/sessions/${id}/events/stream?from=0`, {
    headers: { authorization: `Bearer ${token}`, accept: 'text/event-stream' }, signal,
  });
  if (response.ok && response.headers.get('content-type')?.includes('text/event-stream')) onReady();
  await consumeJournalStream(response, onEvent, signal);
}

async function reconcileJournal(id, journal, signal, attempt) {
  let from = 0;
  for (;;) {
    const page = await attempt(() => readDirectEvents(id, from, signal));
    journal.add(page.events ?? []);
    // nextFrom is a journal position, not the number of filtered events.
    if (page.nextFrom <= from || (page.events?.length ?? 0) < 100) return page.nextFrom ?? from;
    from = page.nextFrom;
  }
}

function directUpdates(onText, notify, buffered) {
  const emitted = new Map();
  let lastMessage;
  return async events => {
    for (const event of events ?? []) {
      if (event.kind === 'assistant_message' && !buffered) {
        const key = 'message:' + (event.messageId ?? event.seq);
        const next = event.message?.text ?? '';
        const prev = emitted.get(key) ?? '';
        if (next !== prev && next.startsWith(prev)) {
          await onText((!prev && lastMessage && lastMessage !== key ? '\n\n' : '') + next.slice(prev.length));
          emitted.set(key, next);
          lastMessage = key;
        } else if (event.final && next !== prev) {
          // ACP chunks cannot retract text. Keep the corrected final visible.
          await onText((prev ? '\n\n' : '') + next);
          emitted.set(key, next);
          lastMessage = key;
        }
      }
      if (event.kind === 'tool_call' && event.tool && notify) {
        const tool = event.tool;
        const toolCallId = String(tool.callId ?? event.seq);
        const key = 'tool:' + toolCallId;
        const status = /fail|error|reject|nonzero|denied/i.test(tool.outcome ?? '') ? 'failed'
          : tool.outcome ? 'completed' : 'in_progress';
        if (emitted.get(key) === status) continue;
        const summary = [tool.summary?.title, tool.summary?.metric].filter(v => typeof v === 'string').join(' · ');
        const output = typeof tool.result?.text === 'string' ? tool.result.text.slice(0, 16000) : '';
        const detail = output || summary;
        await notify({ sessionUpdate: emitted.has(key) ? 'tool_call_update' : 'tool_call',
          toolCallId, title: tool.name ?? 'CoS tool', status,
          ...(detail ? { content: [{ type: 'content', content: { type: 'text', text: detail } }] } : {}) });
        emitted.set(key, status);
      }
    }
  };
}

// User-configured capacity for this installation, not a measured model limit.
// A capacity reported by CoS or an explicit environment override takes precedence.
export function contextWindowFor(session, info = {}, env = process.env) {
  const reported = info.contextWindowSize;
  if (Number.isSafeInteger(reported) && reported > 0) return { size: reported, source: 'CoS' };
  const override = env.COS_ACP_CONTEXT_WINDOW;
  if (override !== undefined && override.trim() !== '') {
    const size = Number(override);
    if (Number.isSafeInteger(size) && size >= 0) return { size, source: 'configured' };
  }
  if (session.effort == null || session.model === DEFAULT_MODEL)
    return { size: 0, source: 'unknown' };
  if (Number.isSafeInteger(info.configuredLimit) && info.configuredLimit > 0)
    return { size: info.configuredLimit, source: 'CoS configured maximum' };
  return { size: 533000, source: 'user-configured maximum' };
}

async function localContextSettings(id) {
  // CoS control API v1 does not publish the settings or committed handoff ID.
  // Read only these fields from its local files, never any credentials or handoff text.
  const config = await fs.readFile(path.join(dataDir(), 'config.json'), 'utf8').then(JSON.parse).catch(() => ({}));
  const meta = /^[a-z0-9-]{8,64}$/i.test(id)
    ? await fs.readFile(path.join(dataDir(), 'sessions', id, 'meta.json'), 'utf8').then(JSON.parse).catch(() => ({})) : {};
  return { configuredLimit: config.sessions?.limitTokens,
    threshold: config.compaction?.auto === true ? config.compaction.autoTokens : undefined,
    compactionId: meta.id === id ? meta.lastCommittedResumeHandoffId : undefined };
}

async function publishUsage(session, signal, notify, id = session.directId) {
  if (!notify || !id || signal.aborted) return;
  try {
    const { session: info } = await cos(`/v1/sessions/${id}`, undefined,
      AbortSignal.any([signal, AbortSignal.timeout(1000)]));
    const used = info?.contextTokens ?? info?.estimatedTokens;
    if (!Number.isFinite(used) || used < 0) return;
    const local = await localContextSettings(id);
    const { size, source } = contextWindowFor(session, { ...info, configuredLimit: local.configuredLimit });
    if (typeof local.compactionId === 'string' && local.compactionId !== session.compactionId) {
      await notify({ sessionUpdate: 'compaction_update', compactionId: local.compactionId, status: 'completed' });
      session.compactionId = local.compactionId;
      await saveSession(session);
    }
    // T3 accepts size=0 as unknown and still displays the token count.
    await notify({
      sessionUpdate: 'usage_update', used: Math.round(used), size,
      _meta: { estimated: true, source: 'CoS', capacitySource: source,
        ...(Number.isSafeInteger(local.threshold) && local.threshold > 0 ? { autoCompactThreshold: local.threshold } : {}) },
    });
  } catch { /* usage is optional; it must never block a completed answer */ }
}

async function readInput(id, signal) {
  const { inputs } = await cos('/v1/inputs?limit=500', undefined, signal);
  return inputs.find(input => input.id === id);
}

async function finishInput(session, input, nextFrom, delivered) {
  if (delivered) {
    session.directId = input.sessionId;
    session.cursor = nextFrom;
  }
  session.pendingInput = null;
  await saveSession(session);
}

// The app journals a confirmed input separately from turn events. Match the input ID (or the
// outbox's native message ID) and its time before accepting a turn, even if its echo comes late.
async function waitForInput(session, input, signal, onText, { stopping = false, notify, buffered = false } = {}) {
  let journal = new DirectJournal();
  const updates = directUpdates(onText, notify, buffered || stopping);
  const attempt = work => stopping ? work() : withRetry(work, signal, { notify: onText });
  const deadline = Date.now() + DIRECT_PICKUP_MS;
  let streamAbort = new AbortController();
  let outbox, endedAt, from = 0, lastSnapshot = 0, lastInputRead = 0, lastUsage = 0;
  let streaming = false, connecting = false, lastConnect = 0, changed = false, wake;
  let stopSent = false, stoppedAt, lastTurnId;
  const signalChange = () => { changed = true; wake?.(); };
  const connect = () => {
    if (connecting || Date.now() - lastConnect < DIRECT_RECONCILE_MS) return;
    connecting = true;
    lastConnect = Date.now();
    const controller = streamAbort;
    openDirectStream(input.sessionId, AbortSignal.any([signal, controller.signal]), event => {
      if (controller !== streamAbort) return;
      journal.add([event]);
      signalChange();
    }, () => { if (controller === streamAbort) { streaming = true; signalChange(); } })
      .catch(() => {}).finally(() => { if (controller === streamAbort) { connecting = false; streaming = false; signalChange(); } });
  };
  const pause = ms => new Promise(resolve => {
    if (changed || signal.aborted) return resolve();
    const done = () => { clearTimeout(timer); signal.removeEventListener('abort', done); wake = undefined; resolve(); };
    const timer = setTimeout(done, ms);
    wake = done;
    signal.addEventListener('abort', done, { once: true });
  });
  try {
    while (!signal.aborted) {
      changed = false;
      connect();
      const interval = stopping ? 300 : streaming ? DIRECT_RECONCILE_MS : DIRECT_POLL_MS;
      if (Date.now() - lastSnapshot >= interval) {
        from = await reconcileJournal(input.sessionId, journal, signal, attempt);
        lastSnapshot = Date.now();
      }
      let match = journal.match(input, outbox);
      if ((!match.user || !outbox) && Date.now() - lastInputRead >= DIRECT_POLL_MS) {
        outbox = await attempt(() => readInput(input.id, signal));
        lastInputRead = Date.now();
        if (outbox?.state === 'sent' && outbox.deliveredSessionId && outbox.deliveredSessionId !== input.sessionId) {
          streamAbort.abort(); streamAbort = new AbortController();
          journal = new DirectJournal();
          input.sessionId = outbox.deliveredSessionId;
          await saveSession(session);
          from = lastSnapshot = lastConnect = 0;
          streaming = connecting = false;
          continue;
        }
        match = journal.match(input, outbox);
      }
      const original = match;
      match = journal.continuation(match);
      const { user, turnId, answer, end, events } = match;
      if (lastTurnId !== turnId) { lastTurnId = turnId; endedAt = stoppedAt = undefined; stopSent = false; }
      if (!user && (outbox?.state === 'failed' || outbox?.delivery === 'not_sent' && outbox?.state === 'cancelled')) {
        await finishInput(session, input, from, false);
        if (stopping) return { stopReason: 'cancelled' };
        throw new Error(`CoS did not send the message${outbox.error ? ` (${outbox.error})` : '.'}`);
      }
      if (!stopping) { if (match.continued) await updates(original.events); await updates(events); }
      if (!stopping && !end && turnId && Date.now() - lastUsage >= 5000) {
        lastUsage = Date.now();
        await publishUsage(session, signal, notify, input.sessionId);
      }
      if (end) endedAt ??= Date.now();
      if (stopping && match.pending) throw new Error('CoS compaction is between turns; its control API has no compaction-cancel action.');
      // CoS stops an interrupted turn before writing its compaction handoff.
      // Allow its internal continuation to appear, but never delay an explicit T3 Stop.
      if (!stopping && end?.outcome === 'stopped') {
        stoppedAt ??= Date.now();
        if (Date.now() - stoppedAt < (match.pending ? 15 * 60_000 : 25000)) {
          await pause(DIRECT_POLL_MS);
          continue;
        }
      }
      if (end && (answer !== undefined || end.outcome !== 'completed' || stopping)) {
        await finishInput(session, input, from, true);
        if (stopping || end.outcome === 'stopped') return { stopReason: 'cancelled' };
        if (end.outcome !== 'completed') throw new Error(`CoS turn ended with ${end.outcome ?? 'unknown outcome'}.`);
        return { answer, stopReason: 'end_turn' };
      }
      if (endedAt && Date.now() - endedAt >= REPLY_SETTLE_MS) {
        await finishInput(session, input, from, true);
        // A completed browser turn can retain only streaming revisions when the
        // next input arrives before its final message is captured. Preserve the
        // already streamed answer rather than reporting an erroneous failure.
        const partial = events?.filter(e => e.kind === 'assistant_message').map(e => e.message?.text ?? '').filter(Boolean).join('\n\n');
        if (end?.outcome === 'completed' && partial) return { answer: partial, stopReason: 'end_turn' };
        throw new Error('CoS finished the turn without a recorded final reply.');
      }
      if (stopping && turnId && !end && !stopSent) {
        const result = await cos(`/v1/sessions/${input.sessionId}/stop`, { turnId }, signal)
          .catch(error => { if (error.code === 'turn_not_running') return null; throw error; });
        stopSent = Boolean(result);
      }
      if (!turnId && !original.turnId && Date.now() > deadline) {
        throw new Error(outbox?.error || 'CoS did not pick up the message within two minutes. Check its browser connection and outbox.');
      }
      await pause(stopping ? 300 : DIRECT_POLL_MS);
    }
    signal.throwIfAborted();
  } finally { streamAbort.abort(); }
}

async function stopDirect(session, onText) {
  const input = session.pendingInput;
  if (!input) return;
  input.stopRequested = true;
  await saveSession(session);
  const signal = AbortSignal.timeout(6500);
  try {
    const result = await cos(`/v1/inputs/${input.id}/cancel`, {}, signal)
      .catch(error => { if (error.status === 409 || missing(error)) return null; throw error; });
    if (result?.input?.delivery === 'not_sent') await finishInput(session, input, 0, false);
    else await waitForInput(session, input, signal, onText, { stopping: true });
  } catch {
    await onText('T3 stopped sending follow-ups. CoS could not confirm Stop for the current message. Check that chat in CoS.\n');
  }
}

async function runDirect(session, text, automation, signal, onText, notify, toolContext = '') {
  const hash = createHash('sha256').update(text).digest('hex');
  if (session.pendingInput) {
    const pending = session.pendingInput;
    if (pending.stopRequested) await stopDirect(session, onText);
    else {
      const same = pending.promptHash === hash;
      const recovered = await waitForInput(session, pending, signal, same ? onText : () => {},
        { notify: same ? notify : undefined, buffered: !same });
      if (same) {
        await publishUsage(session, signal, notify);
        return recovered.stopReason;
      }
    }
    if (session.pendingInput) throw new Error('The previous CoS message is still pending. Wait for it to settle or stop it in CoS before sending another.');
  }
  if (session.model !== DEFAULT_MODEL && !session.catalog.some(model => model.id === session.model)) {
    throw new Error('The selected model is unavailable in CoS. Refresh the account model catalog or choose an available model.');
  }
  const selection = session.model === DEFAULT_MODEL ? {} : { model: session.model, reasoningEffort: session.effort };
  await publishUsage(session, signal, notify);
  const marker = automation?.mode === 'goal' ? `COS_GOAL_DONE_${randomUUID()}` : null;
  const instructions = marker
    ? `Goal: ${automation.objective}\nWork toward this goal and verify the result. Only once the goal is met, start your final reply with ${marker} on a line by itself. If you need user input or are genuinely blocked, start with ${marker}_BLOCKED instead and explain why.`
    : automation ? `Loop task: ${automation.objective}\nTake the next useful step. If you need user input or are blocked, start your reply with COS_LOOP_BLOCKED on a line by itself.` : text;
  let next = instructions;
  do {
    signal.throwIfAborted();
    let payload = toolContext ? `${toolContext}\n\n${next}` : next;
    if (payload.length > 64_000) {
      // T3's inline cross-provider handoff can exceed the CoS input API limit.
      // Preserve it in a private local file instead of clipping history or dropping the task.
      const file = await writePayload(session.id, next, 'txt');
      payload = `${toolContext}\n\nThe complete T3 request and context handoff exceed the CoS direct message limit. Read the local text file ${file} in full (page through it if needed), then carry out the request. This file is the original prompt, not a replacement summary.`.trim();
    }
    const id = randomUUID();
    const input = { id, sessionId: session.directId ?? id, promptHash: hash };
    session.pendingInput = input;
    await saveSession(session);
    try {
      await withRetry(() => cos('/v1/inputs', { id, ...(session.directId ? { sessionId: session.directId } : {}),
        text: payload, ...selection }), signal, { notify: onText });
    } catch (error) {
      if (!isTransient(error)) await finishInput(session, input, 0, false);
      throw error;
    }
    const result = await waitForInput(session, input, signal, onText, { notify, buffered: Boolean(automation) });
    if (result.stopReason === 'cancelled') return 'cancelled';
    const lines = result.answer.trimStart().split('\n');
    const terminal = automation && (marker ? [marker, `${marker}_BLOCKED`] : ['COS_LOOP_BLOCKED']).includes(lines[0].trim());
    const reply = (terminal ? lines.slice(1).join('\n') : result.answer).trimEnd();
    if (automation && reply) await onText(reply + '\n\n');
    await publishUsage(session, signal, notify);
    if (!automation || terminal) return 'end_turn';
    next = `Continue from your last result. Take the next useful step without waiting for a nudge.\n\n${instructions}`;
    await sleep(DIRECT_POLL_MS, signal);
  } while (!signal.aborted);
  return 'cancelled';
}

// Waits out a cancelled task and drops its report, so it is not mistaken for the next answer.
async function drain(session, signal) {
  const result = await waitForWorker(session, signal, { onReport: () => {}, untilReported: false });
  if (result) { session.cancelled = false; await saveSession(session).catch(() => {}); }
}
const isOverState = state => state === 'finished' || state === 'failed';
const processAbort = new AbortController(); // background drains outlive the turn, not the process

export const app = agent({ name: 'cos-acp' })
  .onRequest(methods.agent.initialize, () => ({
    protocolVersion: PROTOCOL_VERSION,
    agentCapabilities: { loadSession: false, promptCapabilities: { embeddedContext: true, image: true }, mcpCapabilities: { http: true }, sessionCapabilities: { resume: {} } },
    agentInfo: { name: 'cos-acp', title: 'Chat On Steroids', version: '0.1.0' },
    authMethods: [],
  }))
  .onRequest(methods.agent.session.new, async ({ client, params }) => {
    const sessionId = randomUUID();
    const session = { id: sessionId, ownerId: randomUUID(), runId: null, workerId: null, reports: 0, abort: null };
    session.cwd = params.cwd;
    session.mcpServers = params.mcpServers ?? [];
    sessions.set(sessionId, session);
    const setup = await sessionSetup(session, client);
    await saveSession(session);
    return { sessionId, ...setup };
  })
  .onRequest(methods.agent.session.resume, async ({ params, client, signal }) => {
    // Unknown id (state deleted, or a turn that never reached CoS): start fresh under the same id.
    if (!sessions.has(params.sessionId)) sessions.set(params.sessionId, await loadSession(params.sessionId)
      ?? { id: params.sessionId, ownerId: randomUUID(), runId: null, workerId: null, reports: 0, abort: null });
    const session = sessions.get(params.sessionId);
    session.cwd = params.cwd;
    session.mcpServers = params.mcpServers ?? [];
    const setup = await sessionSetup(session, client);
    await publishUsage(session, signal, update => client.notify(methods.client.session.update, { sessionId: session.id, update }));
    return session.workerId || !session.catalog.length ? {} : setup;
  })
  .onRequest(methods.agent.session.setConfigOption, async ({ params, client, signal }) => {
    const session = sessions.get(params.sessionId);
    if (!session || session.abort || !sessionOptions(session).some(option => option.id === params.configId &&
        option.options.some(choice => choice.value === params.value))) {
      throw new RequestError(-32602, 'This model or reasoning setting is unavailable in the current CoS session.');
    }
    if (params.configId === 'model') {
      const model = session.catalog.find(entry => entry.id === params.value);
      if (session.model !== params.value) session.effort = model ? defaultEffort(model) : null;
      session.model = params.value;
    } else session.effort = params.value;
    await saveSession(session);
    await publishUsage(session, signal, update => client.notify(methods.client.session.update, { sessionId: session.id, update }));
    return { configOptions: sessionOptions(session) };
  })
  .onRequest(methods.agent.session.prompt, ctx => handlePrompt(ctx).catch(async error => {
    // The SDK masks a plain Error as "Internal error"; log it and surface the real message instead.
    const blocks = (ctx.params.prompt ?? []).map(b => b.type).join(',');
    await logError(`prompt session=${ctx.params.sessionId} known=${sessions.has(ctx.params.sessionId)} blocks=${blocks}: ${error.stack ?? error}`);
    throw error instanceof RequestError ? error : new RequestError(-32603, `cos-acp: ${error.message}`);
  }))
  .onNotification(methods.agent.session.cancel, ({ params }) => { sessions.get(params.sessionId)?.abort?.abort(); });

async function handlePrompt({ params, signal, client }) {
    const session = sessions.get(params.sessionId);
    if (!session) throw new Error('Unknown session.');
  const raw = await promptText(params.prompt, session);
    if (!raw) throw new Error('Empty prompt.');
    if (session.abort) throw new Error('This CoS session is already running.');
    const command = raw.match(/^\/(loop|goal)(?:\s+([\s\S]*))?$/);
    const automation = command && { mode: command[1], objective: command[2]?.trim() };
    const notify = update => client.notify(methods.client.session.update, { sessionId: params.sessionId, update });
    const onText = text => notify({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } });
    if (automation && !automation.objective) {
      await onText(`Enter /${automation.mode} followed by the work you want CoS to do. Use T3's Stop button to interrupt.\n`);
      return { stopReason: 'end_turn' };
    }
    if (automation && session.workerId) throw new Error('Loop and Goal need a new CoS thread. This thread is linked to an existing CoS worker.');
    session.abort = new AbortController();
    const turnSignal = AbortSignal.any([signal, session.abort.signal]);
    const direct = session.directId || session.pendingInput || automation || (!session.workerId && session.model !== DEFAULT_MODEL);
  let relay;
    try {
    if (direct) {
      relay = await createToolRelay(session.id, session.mcpServers, session.cwd, turnSignal, path.join(path.dirname(STATE_DIR), 'payloads', session.id));
      const script = fileURLToPath(new URL('./t3-tool.mjs', import.meta.url));
      const quote = s => process.platform === 'win32' ? "'" + s.replaceAll("'", "''") + "'" : "'" + s.replaceAll("'", "'\\''") + "'";
      const prefix = relay ? `node ${quote(script)} ${quote(relay.address)}` : '';
      const toolContext = relay ? `<cos_acp_tools>\nUse the CoS terminal to call the actual T3 MCP servers for this thread. These commands are session-scoped and use the existing T3 permissions. Available servers: ${relay.names.join(', ')}.\nDiscover: ${prefix} list t3-code (or another listed server).\nSchema: ${prefix} schema t3-code orchestrator_capabilities\nCall: ${process.platform === 'win32' ? "'{}' | " : "printf '%s' '{}' | "}${prefix} call t3-code orchestrator_capabilities\nReplace the server, tool and JSON arguments with the requested operation. Read the tool schema first. Do not expose credentials, use this route outside the current thread, or bypass confirmation requirements. The ordinary T3 terminal fallback environment may not exist in CoS.\nWorking directory: ${session.cwd ?? '(not provided)'}\n</cos_acp_tools>` : '';
      return { stopReason: await runDirect(session, raw, automation, turnSignal, onText, notify, toolContext) };
    }
      return { stopReason: await runTurn(session, session.workerId ? raw : splitFirstPrompt(raw), turnSignal, onText) };
    } catch (error) {
      if (direct && session.pendingInput && turnSignal.aborted) await stopDirect(session, onText);
      if (!turnSignal.aborted) throw error;
      return { stopReason: 'cancelled' }; // the abort landed mid-request; still a cancel, not an error
    } finally {
    relay?.close();
      const slot = session.slot;
      session.slot = null;
      if (turnSignal.aborted && session.workerId) {
        // CoS cannot stop a worker, so it keeps running: keep its slot and drain it in the background.
        session.cancelled = true;
        session.draining = drain(session, processAbort.signal)
          .catch(error => logError(`drain session=${session.id}: ${error.message}`))
          .finally(() => { session.draining = null; return releaseSlot(slot); });
      } else await releaseSlot(slot);
      if (session.workerId) await saveSession(session).catch(error => logError('could not save session: ' + error.message));
      session.abort = null;
    }
}

if (process.argv[1]?.endsWith('cos-acp.mjs')) {
  const connection = app.connect(ndJsonStream(Writable.toWeb(process.stdout), Readable.toWeb(process.stdin)));
  await connection.closed;
}
