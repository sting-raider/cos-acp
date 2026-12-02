#!/usr/bin/env node
// ACP agent that runs each T3 Code session as one Chat On Steroids worker.
// Credential discovery and worker routes follow cos-bridge (MIT, github.com/abdulsalamgs/cos-bridge).
import { agent, methods, ndJsonStream, PROTOCOL_VERSION, RequestError, McpOverAcpCaller } from '@agentclientprotocol/sdk/unstable';
import { randomUUID, createHash } from 'node:crypto';
import { spawn } from 'node:child_process';
import fsSync, { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Readable, Writable } from 'node:stream';
import { DirectJournal, consumeJournalStream, displayMessage } from './direct-journal.mjs';
import { createToolRelay } from './mcp-relay.mjs';
import { fileURLToPath } from 'node:url';
import { discoverSkills, selectedSkillContext } from './skills.mjs';
import { acquireSessionLease } from './session-lease.mjs';
import { openToolLedger } from './tool-ledger.mjs';

const MAX_TASK = 4000; // CoS caps worker task, context and message text at 4000 chars each
// Stock CoS allows 600 reads/min and 30 actions/min (patch-cos-app.mjs raises both); each turn polls 2 reads per tick.
const POLL_MS = Number(process.env.COS_ACP_POLL_MS) || 5000;
const MAX_WORKERS = Number(process.env.COS_ACP_MAX_WORKERS) || 16; // busy CoS workers across all bridge processes
const UNREACHABLE_GIVE_UP_MS = Number(process.env.COS_ACP_UNREACHABLE_GIVE_UP_MS) || 10 * 60_000;
const BACKOFF_MS = Number(process.env.COS_ACP_BACKOFF_MS) || 2000;
const DONE = new Set(['sleeping', 'finished', 'failed']);
const SETTLE_MS = Number(process.env.COS_ACP_SETTLE_MS ?? 5000);
const DRAIN_GIVE_UP_MS = Number(process.env.COS_ACP_DRAIN_GIVE_UP_MS) || 60_000;
const DIRECT_PICKUP_MS = Number(process.env.COS_ACP_PICKUP_MS) || 15 * 60_000;
const REPLY_SETTLE_MS = 15_000;
// A turn CoS keeps open while its page runs nothing (no generation, tool call or Stop) has stalled.
const STALL_MS = Number(process.env.COS_ACP_STALL_MS) || 5 * 60_000;
const DIRECT_POLL_MS = Number(process.env.COS_ACP_DIRECT_POLL_MS) || 750;
const DIRECT_RECONCILE_MS = 4000;
const IDLE_USAGE_MS = Math.max(500, Number(process.env.COS_ACP_IDLE_USAGE_MS) || 15000);
// T3 retires unresponsive ACP agents after a 15-second cancellation timeout.
// Keep the prompt response bounded, then finish an explicit Stop under the
// same session lease even if browser pickup takes longer than that timeout.
const STOP_SLICE_MS = Math.max(500, Math.min(6500, Number(process.env.COS_ACP_STOP_SLICE_MS) || 5000));
const STOP_DRAIN_MS = 120_000;
const STOP_WATCHDOG_MS = Math.max(1000, Math.min(15 * 60_000, Number(process.env.COS_ACP_STOP_WATCHDOG_MS) || 15 * 60_000));
const STOP_WATCHDOG = process.env.COS_ACP_STOP_WATCHDOG !== '0';
const DEFAULT_MODEL = 'default';
const VERSION = JSON.parse(fsSync.readFileSync(new URL('./package.json', import.meta.url), 'utf8')).version;
const TIMING = process.env.COS_ACP_TIMING === '1';
const timing = (stage, input, fields = {}) => {
  if (TIMING) console.error('cos-acp timing', JSON.stringify({ stage, input: input.id.slice(0, 8), ...fields }));
};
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
  const observed = session.workerId ? [] : await readCatalog();
  // A transient catalog outage must not prevent recovery of an already
  // submitted direct input. Cached choices are never used to send a new input
  // without rechecking the live account catalog.
  const canRecover = !session.workerId && (session.directId || session.pendingInput);
  session.catalog = observed.length ? observed : canRecover ? session.catalog ?? [] : [];
  session.catalogStale = !observed.length && !!canRecover;
  if (observed.length) session.lastObservedCatalog = observed;
  if (canRecover && !session.catalog.length && session.model && session.model !== DEFAULT_MODEL && session.effort) {
    session.catalog = [{ id: session.model, label: session.model + ' (last selected)', efforts: [session.effort] }];
  }
  if (!session.workerId && !session.catalog.length && !LEGACY_WORKERS && !canRecover)
    throw new Error('CoS model catalog is unavailable. Connect the ChatGPT browser and retry; no fallback worker will be created.');
  const selected = session.catalog.find(model => model.id === session.model)
    ?? (session.model === undefined || session.model === DEFAULT_MODEL && !session.workerId ? session.catalog[0] : null);
  session.model = selected?.id ?? session.model ?? DEFAULT_MODEL;
  if (selected && !selected.efforts.includes(session.effort)) session.effort = defaultEffort(selected);
  if (!session.workerId && session.catalog.length) {
    session.skills = await discoverSkills(session.cwd);
    await client.notify(methods.client.session.update, { sessionId: session.id,
      update: { sessionUpdate: 'available_commands_update', availableCommands: [...COMMANDS, ...session.skills.map(skill => ({ name: '$' + skill.name, description: skill.description, input: { hint: 'task for the selected skill' } }))] } });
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
async function saveSession({ id, ownerId, runId, workerId, cancelled, directId, pendingInput, cursor, model, effort, compactionId, relayId, lastObservedCatalog }) {
  await fs.mkdir(STATE_DIR, { recursive: true });
  const file = stateFile(id);
  const temp = `${file}.${randomUUID()}.tmp`;
  try {
    await fs.writeFile(temp, JSON.stringify({ ownerId, runId, workerId, cancelled: cancelled === true,
      directId, pendingInput, cursor, model, effort, compactionId, relayId, lastObservedCatalog }), { mode: 0o600 });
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
  if (!/^[a-z0-9-]{8,64}$/i.test(id)) return null;
  try {
    const saved = JSON.parse(await fs.readFile(stateFile(id), 'utf8'));
    return { ...saved, catalog: saved.lastObservedCatalog ?? [], id, reports: 0, abort: null };
  }
  catch (error) { if (error.code === 'ENOENT') return null; throw error; }
}
// An idle ACP process can retain an older copy after another process has
// finished a turn. Read durable fields again while holding the session lease.
async function refreshSession(session) {
  const saved = await loadSession(session.id);
  if (!saved) throw new Error('ACP session mapping disappeared; refusing to start a replacement chat.');
  for (const key of ['ownerId', 'runId', 'workerId', 'cancelled', 'directId', 'pendingInput', 'cursor', 'model', 'effort', 'compactionId', 'relayId', 'lastObservedCatalog']) {
    session[key] = saved[key];
  }
}
async function acquireSessionForTurn(id, signal) {
  const deadline = Date.now() + STOP_DRAIN_MS;
  let waitingForStop = false;
  for (;;) {
    signal.throwIfAborted();
    try { return await acquireSessionLease(STATE_DIR, id); }
    catch (error) {
      if (error.code !== 'session_busy' || Date.now() >= deadline) throw error;
      waitingForStop ||= (await loadSession(id))?.pendingInput?.stopRequested === true;
      if (!waitingForStop) throw error;
      await sleep(150, signal);
    }
  }
}

async function withSessionLease(id, signal, work) {
  await sessions.get(id)?.idleCheck;
  let release;
  try { release = await acquireSessionForTurn(id, signal); }
  catch (error) { if (error.code === 'session_busy') throw new RequestError(-32602, error.message); throw error; }
  try { return await work(); } finally { await release(); }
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

async function openDirectStream(id, from, signal, onEvent, onReady) {
  const { port, token } = await credentials();
  const response = await fetch(`http://127.0.0.1:${port}/v1/sessions/${id}/events/stream?from=${from}&kinds=user_message,turn_start,assistant_message,turn_end,tool_call,handoff`, {
    headers: { authorization: `Bearer ${token}`, accept: 'text/event-stream' }, signal,
  });
  if (response.ok && response.headers.get('content-type')?.includes('text/event-stream')) onReady();
  await consumeJournalStream(response, onEvent, signal);
}

async function reconcileJournal(id, journal, signal, attempt, initialFrom = 0) {
  let from = initialFrom;
  for (;;) {
    const page = await attempt(() => readDirectEvents(id, from, signal));
    journal.add(page.events ?? []);
    // CoS readSessionEvents explicitly returns max revision seq + 1. Old
    // display positions can be revised with a new seq and are still retrieved.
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
        const next = displayMessage(event);
        const prev = emitted.get(key) ?? '';
        if (next !== prev && next.startsWith(prev)) {
          await onText((!prev && lastMessage && lastMessage !== key ? '\n\n' : '') + next.slice(prev.length), event.messageId);
          emitted.set(key, next);
          lastMessage = key;
        } else if (event.final && next !== prev) {
          // ACP chunks cannot retract text. Keep the corrected final visible.
          await onText((prev ? '\n\n[CoS revised the preceding message]\n' : '') + next, event.messageId);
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
  if (Number.isSafeInteger(info.configuredLimit) && info.configuredLimit > 0)
    return { size: info.configuredLimit, source: 'CoS configured maximum' };
  if (session.effort == null || session.model === DEFAULT_MODEL)
    return { size: 0, source: 'unknown' };
  return { size: 533333, source: 'user-configured maximum' };
}

async function localContextSettings(id) {
  // CoS control API v1 does not publish the settings or committed handoff ID.
  // Read only these fields from its local files, never any credentials or handoff text.
  const config = await fs.readFile(path.join(dataDir(), 'config.json'), 'utf8').then(JSON.parse).catch(() => ({}));
  const meta = /^[a-z0-9-]{8,64}$/i.test(id)
    ? await fs.readFile(path.join(dataDir(), 'sessions', id, 'meta.json'), 'utf8').then(JSON.parse).catch(() => ({})) : {};
  return { configuredLimit: config.sessions?.limitTokens,
    threshold: config.compaction?.auto === true ? config.compaction.autoTokens : undefined,
    compactionId: meta.id === id ? meta.lastCommittedResumeHandoffId : undefined,
    currentTokens: meta.id === id ? meta.contextTokens : undefined,
    conversationId: meta.id === id ? meta.conversationId : undefined,
    compacted: meta.id === id && (Boolean(meta.lastCommittedResumeHandoffId) || meta.chatIds?.length > 1) };
}

async function publishUsage(session, signal, notify, id = session.directId, { onlyChanged = false, info: providedInfo } = {}) {
  if (!notify || !id || signal.aborted) return;
  try {
    const info = providedInfo !== undefined ? providedInfo : (await cos(`/v1/sessions/${id}`, undefined,
      AbortSignal.any([signal, AbortSignal.timeout(1000)])).catch(() => null))?.session;
    if (signal.aborted) return false;
    const local = await localContextSettings(id);
    // A local handoff can commit while an API read is in flight. Never pair
    // the successor's reset with the superseded conversation's token count.
    const stale = local.conversationId && info?.conversationId && local.conversationId !== info.conversationId;
    const used = stale ? local.currentTokens : info?.contextTokens ?? local.currentTokens ?? (local.compacted ? undefined : info?.estimatedTokens);
    if (!Number.isFinite(used) || used < 0) return false;
    const { size, source } = contextWindowFor(session, { ...info, configuredLimit: local.configuredLimit });
    const reset = typeof local.compactionId === 'string' && local.compactionId !== session.compactionId;
    if (reset) {
      await notify({ sessionUpdate: 'compaction_update', compactionId: local.compactionId, status: 'completed' });
    }
    // T3 accepts size=0 as unknown and still displays the token count.
    const update = {
      sessionUpdate: 'usage_update', used: Math.round(used), size,
      _meta: { estimated: true, source: 'CoS', capacitySource: source,
        ...(Number.isSafeInteger(local.threshold) && local.threshold > 0 ? { autoCompactThreshold: local.threshold } : {}) },
    };
    const signature = JSON.stringify(update);
    if (reset || !onlyChanged || signature !== session.lastUsageSignature) await notify(update);
    if (reset) {
      // Persist the reset only after both notifications have been emitted.
      const previous = session.compactionId;
      session.compactionId = local.compactionId;
      try { await saveSession(session); } catch (error) { session.compactionId = previous; throw error; }
    }
    session.lastUsageSignature = signature;
    return true;
  } catch { /* usage is optional; it must never block a completed answer */ }
}

// T3's installed ACP runtime accepts usage updates outside an active turn.
// Watch metadata changes, not entire transcripts, and skip busy sessions.
function watchIdleUsage(session, client) {
  clearInterval(session.idleUsageTimer);
  let checking = false, previous;
  const notify = update => client.notify(methods.client.session.update, { sessionId: session.id, update });
  const tick = () => {
    if (checking || session.abort || session.draining || (!session.directId && !session.pendingInput?.stopRequested) || processAbort.signal.aborted || !sessions.has(session.id)) return;
    checking = true;
    session.idleCheck = (async () => {
    let release;
    try {
      const id = session.pendingInput?.sessionId ?? session.directId;
      const files = [stateFile(session.id), path.join(dataDir(), 'config.json'), ...(id ? [path.join(dataDir(), 'sessions', id, 'meta.json')] : [])];
      const signature = (await Promise.all(files.map(file => fs.stat(file).then(s => `${s.mtimeMs}:${s.size}`).catch(() => 'missing')))).join('|');
      if (signature === previous && !session.pendingInput?.stopRequested || session.abort) return;
      release = await acquireSessionLease(STATE_DIR, session.id);
      if (session.abort || !sessions.has(session.id)) return;
      await refreshSession(session);
      if (session.pendingInput?.stopRequested) {
        // Recover a cancelled input even if the original ACP process was killed.
        // No new input is posted, and no late assistant chunks reach T3.
        await stopDirect(session, AbortSignal.timeout(STOP_SLICE_MS));
      }
      if (await publishUsage(session, processAbort.signal, notify, session.directId, { onlyChanged: true })) previous = signature;
    } catch { /* another process is using this session, or CoS is offline */ }
    finally { await release?.(); checking = false; session.idleCheck = null; }
    })();
  };
  session.idleUsageTimer = setInterval(tick, IDLE_USAGE_MS);
  session.idleUsageTimer.unref();
  if (session.pendingInput?.stopRequested) setImmediate(tick);
}

async function readInput(id, signal) {
  // The common case is a recently admitted input. Avoid pulling up to 500
  // projected prompts from unrelated sessions on every active poll.
  const recent = await cos('/v1/inputs?limit=32', undefined, signal);
  const found = recent.inputs?.find(input => input.id === id);
  if (found || recent.total <= 32 || recent.inputs?.length < 32) return found;
  const older = await cos('/v1/inputs?limit=500', undefined, signal);
  return older.inputs?.find(input => input.id === id);
}

function adoptDelivery(input, outbox) {
  if (outbox?.deliveredSessionId && outbox.deliveredSessionId !== input.sessionId) {
    input.sessionId = outbox.deliveredSessionId;
    input.from = 0;
  }
}

// The same input ID and exact body are idempotent in CoS control API v1.
// Persist the body BEFORE posting. After an ambiguous crash, never invent a
// replacement ID, even when the browser has moved to a compacted conversation.
async function submitPending(session, input, signal, notify) {
  if (!input.submission || input.accepted) return;
  if (input.attempted) {
    // The previous process may have died after admission but before saving the
    // acknowledgement. Adopt the outbox entry or confirmed journal echo first.
    const known = await withRetry(() => readInput(input.id, signal), signal, { notify });
    if (known) {
      input.accepted = true;
      adoptDelivery(input, known);
      await saveSession(session);
      return known;
    }
    const journal = new DirectJournal();
    await reconcileJournal(input.sessionId, journal, signal, work => withRetry(work, signal, { notify }));
    if (journal.match(input).user) {
      input.accepted = true;
      await saveSession(session);
      return;
    }
  }
  input.attempted = true;
  await saveSession(session);
  try {
    const started = Date.now();
    const result = await withRetry(() => cos('/v1/inputs', input.submission, signal), signal, { notify });
    timing('admitted', input, { apiMs: Date.now() - started });
    input.accepted = true;
    adoptDelivery(input, result.input);
    await saveSession(session);
    return result.input;
  } catch (error) {
    // A first-input ID can be retired from the outbox after delivery. The journal
    // is still authoritative; never create a second browser chat in this case.
    if (error.code === 'already_delivered') {
      input.accepted = true;
      await saveSession(session);
      return;
    }
    if (error.code === 'not_delivered' && !input.submission.sessionId) {
      // CoS v1 explicitly reports this only when it opened the first chat but
      // has no recorded first user message. Verify that proof independently;
      // use the opened logical session rather than spawning another chat.
      const detail = await readLive(input.sessionId, signal);
      const journal = new DirectJournal();
      await reconcileJournal(input.sessionId, journal, signal, work => withRetry(work, signal, { notify }));
      const receipt = await readInput(input.id, signal);
      if (detail?.session?.id === input.sessionId && detail.session.conversationId && detail.session.userMessages === 0 &&
          detail.live && !detail.session.activeTurnId && !detail.live.activeTurnId && !compactingLive(detail.live) &&
          !detail.live.stopPending && !(detail.live.recovery?.length) && !receipt && !journal.match(input).user) {
        const old = input.id;
        input.id = randomUUID();
        input.replaces = old;
        input.submission = { ...input.submission, id: input.id, sessionId: input.sessionId };
        input.from = 0;
        input.attempted = input.accepted = false;
        session.directId = input.sessionId;
        await saveSession(session);
        return submitPending(session, input, signal, notify);
      }
    }
    throw error;
  }
}

const readLive = (id, signal) => cos(`/v1/sessions/${id}?live=1`, undefined,
  AbortSignal.any([signal, AbortSignal.timeout(2000)])).catch(() => null);
const compactingLive = live => Boolean(live?.job?.busy || live?.recovery?.some(r => r.kind === 'compaction'));

async function waitForSessionReady(id, signal) {
  const deadline = Date.now() + 15 * 60_000;
  for (;;) {
    signal.throwIfAborted();
    // An explicit null live snapshot means the attached conversation changed
    // while CoS was reading it. Do not confuse that with a settled session.
    const detail = await withRetry(() => cos(`/v1/sessions/${id}?live=1`, undefined,
      AbortSignal.any([signal, AbortSignal.timeout(2500)])), signal);
    if (!detail?.session || (detail.session.id && detail.session.id !== id))
      throw new Error('CoS logical session is missing or changed; no new input was submitted.');
    if (detail.live !== null && !compactingLive(detail.live) && !detail.live?.stopPending &&
        !detail.live?.activeTurnId && !detail.session.activeTurnId) return detail.session;
    if (Date.now() >= deadline) throw new Error('CoS session has not settled; no new input was submitted.');
    await sleep(1000, signal);
  }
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
async function waitForInput(session, input, signal, onText, { stopping = false, notify, buffered = false, initialOutbox } = {}) {
  let journal = new DirectJournal();
  const updates = directUpdates(onText, notify, buffered || stopping);
  const deadline = Date.now() + DIRECT_PICKUP_MS;
  let streamAbort = new AbortController();
  let readAbort = new AbortController(), snapshotRead, receiptRead, usageRead;
  const initialFrom = Number.isSafeInteger(input.from) && input.from >= 0 ? input.from : 0;
  let outbox = initialOutbox, endedAt, from = initialFrom, lastSnapshot = 0, lastInputRead = 0, lastUsage = 0, lastLiveRead = 0, live, liveUnknown = false, lastFullRead = 0;
  let streaming = false, connecting = false, lastConnect = 0, changed = false, wake;
  let lastStallRead = 0, stallKey, stallSince;
  let stopSent = false, stoppedAt, lastTurnId, lastUserId, orphanSettledAt, orphanKey, deliveryLogged = false, lastCancel = Date.now();
  const signalChange = () => { changed = true; wake?.(); };
  // A slow reconciliation HTTP request must not hold up a proven SSE event.
  // Reads are single-flight, abortable, and scoped to the current journal.
  // Mutations and durable state changes remain serialized in the main loop.
  const launchRead = (work, retry = true) => {
    const controller = readAbort;
    const readSignal = AbortSignal.any([signal, controller.signal]);
    const job = { done: false };
    Promise.resolve().then(() => retry && !stopping ? withRetry(() => work(readSignal), readSignal) : work(readSignal))
      .then(value => { job.value = value; }, error => { job.error = error; })
      .finally(() => { job.done = true; if (controller === readAbort && !readSignal.aborted) signalChange(); });
    return job;
  };
  const snapshot = start => {
    const target = journal, id = input.sessionId;
    return launchRead(s => reconcileJournal(id, target, s, work => stopping ? work() : withRetry(work, s), start), false);
  };
  const connect = () => {
    if (connecting || Date.now() - lastConnect < DIRECT_RECONCILE_MS) return;
    connecting = true;
    lastConnect = Date.now();
    const controller = streamAbort;
    openDirectStream(input.sessionId, from, AbortSignal.any([signal, controller.signal]), event => {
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
      if (snapshotRead?.done) {
        if (snapshotRead.error) throw snapshotRead.error;
        from = snapshotRead.value;
        snapshotRead = undefined;
        lastSnapshot = Date.now();
      }
      if (!snapshotRead && Date.now() - lastSnapshot >= interval) snapshotRead = snapshot(from);
      let match = journal.match(input, outbox);
      if (receiptRead?.done) {
        if (receiptRead.error) throw receiptRead.error;
        outbox = receiptRead.value ?? outbox;
        receiptRead = undefined;
        lastInputRead = Date.now();
        if (!deliveryLogged && outbox?.state === 'sent') {
          deliveryLogged = true;
          const elapsed = value => Number.isFinite(value) && Number.isFinite(outbox.createdAt) ? value - outbox.createdAt : undefined;
          timing('browser-delivery', input, { offeredMs: elapsed(outbox.offeredAt), authorizedMs: elapsed(outbox.sendAuthorizedAt), deliveredMs: elapsed(outbox.deliveredAt) });
        }
        if (outbox?.state === 'sent' && outbox.deliveredSessionId && outbox.deliveredSessionId !== input.sessionId) {
          streamAbort.abort(); streamAbort = new AbortController();
          readAbort.abort(); readAbort = new AbortController();
          snapshotRead = receiptRead = usageRead = undefined;
          journal = new DirectJournal();
          adoptDelivery(input, outbox);
          await saveSession(session);
          from = lastSnapshot = lastConnect = 0;
          streaming = connecting = false;
          continue;
        }
        match = journal.match(input, outbox);
      }
      if (!receiptRead && (!match.user || outbox?.state !== 'sent') && Date.now() - lastInputRead >= (outbox?.state === 'sent' ? 4000 : DIRECT_POLL_MS)) {
        receiptRead = launchRead(s => readInput(input.id, s));
      }
      let original = match;
      if (!snapshotRead && !original.user && initialFrom > 0 && (outbox?.state === 'sent' || input.accepted && Date.now() - (deadline - DIRECT_PICKUP_MS) > 5000) && Date.now() - lastFullRead >= 30000) {
        // A journal rewrite or a stale cursor must not strand an input. Once
        // delivery is confirmed, reconcile from the origin if the echo is absent.
        lastFullRead = Date.now();
        snapshotRead = snapshot(0);
      }
      match = journal.continuation(match);
      const { user, turnId, answer, end, events } = match;
      if (stopping && !user && outbox?.state !== 'sent' && Date.now() - lastCancel >= 1500) {
        lastCancel = Date.now();
        // Opening a new chat (and already-authorized delivery) can refuse
        // cancellation. Retry while queued; once delivered, stop the exact turn.
        const receipt = await cancelDirectInput(input, signal);
        if (receipt?.delivery === 'not_sent') {
          await finishInput(session, input, from, false);
          return { stopReason: 'cancelled' };
        }
      }
      const userId = user?.messageId ?? user?.position;
      if (lastTurnId !== turnId || lastUserId !== userId) {
        lastTurnId = turnId; lastUserId = userId;
        endedAt = stoppedAt = undefined; stopSent = false;
        live = undefined; liveUnknown = false; lastLiveRead = 0;
        orphanSettledAt = orphanKey = undefined;
      }
      // Include stopped segments even when the successor has no boundaries.
      // Buffered callers need the complete logical reply, not only its tail.
      const prior = match.segments.slice(0, -1).flatMap(segment => (segment.events ?? [])
        .filter(e => e.kind === 'assistant_message').map(displayMessage)).filter(Boolean);
      const combined = tail => [...prior, tail].filter(Boolean).join('\n\n');
      if (!stopping) { for (const segment of match.segments) await updates(segment.events); }
      if (!turnId && match.orphanFinal && outbox?.state === 'sent' && outbox.delivery === 'sent') {
        const final = match.orphanFinal;
        const key = `${final.messageId}:${final.seq}`;
        if (key !== orphanKey) { orphanKey = key; orphanSettledAt = undefined; lastLiveRead = 0; }
        if (Date.now() - lastLiveRead >= 1000) {
          lastLiveRead = Date.now();
          const detail = await readLive(input.sessionId, signal);
          const info = detail?.session, controls = detail?.live;
          const settled = info && controls && info.activeTurnId === null && controls.activeTurnId === null &&
            !compactingLive(controls) && !controls.blocked && !controls.finishWaiting &&
            !(controls.recovery?.length) && !info.activityExpiresAt &&
            Number.isFinite(final.time) && Number.isFinite(info.lastAssistantFinalAt) && info.lastAssistantFinalAt >= final.time;
          if (settled) orphanSettledAt ??= Date.now();
          else orphanSettledAt = undefined;
          // SSE may have supplied a newer user, turn boundary or message
          // revision during the asynchronous live-state read.
          const latest = journal.continuation(journal.match(input, outbox));
          const unchanged = !latest.turnId && latest.user?.messageId === user?.messageId &&
            latest.orphanFinal?.messageId === final.messageId && latest.orphanFinal?.seq === final.seq;
          if (!unchanged) { orphanSettledAt = undefined; continue; }
          if (settled && Date.now() - orphanSettledAt >= 1000) {
            if (!stopping) await updates(match.orphanEvents);
            timing('settled-final-without-boundaries', input);
            await finishInput(session, input, Math.max(from, (final.seq ?? 0) + 1), true);
            const tail = match.orphanEvents.map(displayMessage).filter(Boolean).join('\n\n');
            return stopping ? { stopReason: 'cancelled' } : { stopReason: 'end_turn', answer: combined(tail), finalSegment: tail };
          }
        }
      } else { orphanSettledAt = orphanKey = undefined; }
      if (!user && ['failed', 'cancelled'].includes(outbox?.state)) {
        if (outbox.delivery === 'not_sent') {
          await finishInput(session, input, from, false);
          if (stopping) return { stopReason: 'cancelled' };
          throw new Error('CoS confirmed that the message was not sent.');
        }
        if (!stopping) throw new Error('CoS reported an uncertain browser delivery. The original input is retained; recover or explicitly stop it before submitting another prompt.');
      }
      if (usageRead?.done) {
        const info = usageRead.value?.session ?? null;
        usageRead = undefined;
        await publishUsage(session, signal, notify, input.sessionId, { onlyChanged: true, info });
      }
      if (!stopping && notify && user && !usageRead && Date.now() - lastUsage >= 5000) {
        lastUsage = Date.now();
        const id = input.sessionId;
        usageRead = launchRead(s => cos(`/v1/sessions/${id}`, undefined, AbortSignal.any([s, AbortSignal.timeout(1000)])), false);
      }
      if (!stopping && turnId && !end && Date.now() - lastStallRead >= Math.min(15_000, STALL_MS / 4)) {
        lastStallRead = Date.now();
        const key = `${turnId}|${events?.filter(e => e.kind !== 'progress').length}`; // CoS writes progress notes while it retries recovery
        const detail = await readLive(input.sessionId, signal);
        const live = detail?.live;
        const stalled = Boolean(detail?.session?.activeTurnId && live && !live.activeTurnId && !live.stopPending && !compactingLive(live));
        if (!stalled || key !== stallKey) { stallKey = key; stallSince = stalled ? Date.now() : undefined; }
        else if (Date.now() - stallSince >= STALL_MS) {
          // CoS's own recovery did not resume it. Stop the turn so the chat accepts the next prompt.
          await cos(`/v1/sessions/${input.sessionId}/stop`, { turnId: detail.session.activeTurnId }, signal)
            .catch(error => { if (error.status === 409 || missing(error)) return null; throw error; });
          await finishInput(session, input, from, true);
          throw new Error(`CoS's browser turn stopped and did not resume within ${Math.round(STALL_MS / 60_000)} minutes, so the bridge stopped it. Send a follow-up to continue.`);
        }
      }
      if (end) endedAt ??= Date.now();
      if ((match.pending || end?.outcome === 'stopped' || stopping && match.continued && !end) && Date.now() - lastLiveRead >= (stopping ? 500 : 3000)) {
        lastLiveRead = Date.now();
        const detail = await readLive(input.sessionId, signal);
        live = detail?.live;
        liveUnknown = !detail || live === null;
      }
      if (stopping && (match.pending || compactingLive(live) || liveUnknown && end?.outcome === 'stopped')) {
        // Only stop a turn proven to belong to this input's compaction chain.
        // CoS does not expose a job-cancel API for the interval between turns.
        const active = match.continued && turnId && !end ? match : match.handoffTurn;
        if (match.pending && active?.end?.outcome === 'stopped' && live && !compactingLive(live) && !live.activeTurnId && !live.stopPending && !(live.recovery?.length)) {
          await finishInput(session, input, from, true);
          return { stopReason: 'cancelled' };
        }
        if (active?.turnId && !active.end && live?.activeTurnId === active.turnId && !stopSent) {
          const result = await cos(`/v1/sessions/${input.sessionId}/stop`, { turnId: active.turnId }, signal)
            .catch(error => { if (error.status === 409 || missing(error)) return null; throw error; });
          stopSent = Boolean(result);
        }
        await pause(300);
        continue;
      }
      // CoS stops an interrupted turn before writing its compaction handoff.
      // Allow its internal continuation to appear, but never delay an explicit T3 Stop.
      if (!stopping && end?.outcome === 'stopped') {
        stoppedAt ??= Date.now();
        if ((match.pending || compactingLive(live) || liveUnknown) && Date.now() - stoppedAt >= 15 * 60_000) {
          throw new Error('CoS compaction is still unresolved; the input remains pending for recovery.');
        }
        if (Date.now() - stoppedAt < (match.pending || compactingLive(live) || liveUnknown ? 15 * 60_000 : 25000)) {
          await pause(DIRECT_POLL_MS);
          continue;
        }
      }
      if (end && (answer !== undefined || end.outcome !== 'completed' || stopping)) {
        await finishInput(session, input, from, true);
        if (stopping || end.outcome === 'stopped') return { stopReason: 'cancelled' };
        if (end.outcome !== 'completed') throw new Error(`CoS turn ended with ${end.outcome ?? 'unknown outcome'}.`);
        return { answer: combined(answer), finalSegment: answer, stopReason: 'end_turn' };
      }
      if (endedAt && Date.now() - endedAt >= REPLY_SETTLE_MS) {
        await finishInput(session, input, from, true);
        // A completed browser turn can retain only streaming revisions when the
        // next input arrives before its final message is captured. Preserve the
        // already streamed answer rather than reporting an erroneous failure.
        const partial = events?.filter(e => e.kind === 'assistant_message').map(displayMessage).filter(Boolean).join('\n\n');
        if (end?.outcome === 'completed' && partial) return { answer: combined(partial), finalSegment: partial, stopReason: 'end_turn' };
        throw new Error('CoS finished the turn without a recorded final reply.');
      }
      if (stopping && turnId && !end && !stopSent) {
        const result = await cos(`/v1/sessions/${input.sessionId}/stop`, { turnId }, signal)
          .catch(error => { if (error.status === 409 || missing(error)) return null; throw error; });
        stopSent = Boolean(result);
      }
      if (!turnId && !original.turnId && Date.now() > deadline) {
        throw new Error(outbox?.error || `CoS did not pick up the message within ${Math.round(DIRECT_PICKUP_MS / 60_000)} minutes. Check its browser connection and outbox.`);
      }
      await pause(stopping ? 300 : DIRECT_POLL_MS);
    }
    signal.throwIfAborted();
  } finally { streamAbort.abort(); readAbort.abort(); }
}

async function cancelDirectInput(input, signal) {
  const result = await cos(`/v1/inputs/${input.id}/cancel`, {}, signal)
    .catch(error => { if (error.status === 409 || missing(error)) return null; throw error; });
  return result?.input;
}

async function stopDirect(session, signal) {
  const input = session.pendingInput;
  if (!input) return true;
  if (!input.stopRequested) {
    input.stopRequested = true;
    await saveSession(session);
  }
  if (input.submission && !input.attempted && !input.accepted) {
    await finishInput(session, input, 0, false);
    return true;
  }
  try {
    const receipt = await cancelDirectInput(input, signal);
    if (receipt?.delivery === 'not_sent') await finishInput(session, input, 0, false);
    else await waitForInput(session, input, signal, () => {}, { stopping: true, initialOutbox: receipt });
  } catch { /* The durable stop intent is retried, not discarded. */ }
  return !session.pendingInput;
}

// Only an explicitly stopped, durably recorded input may be reconciled by
// this process. It never submits prompts or attaches to a different input.
async function launchStopWatchdog(session) {
  const input = session.pendingInput;
  if (!STOP_WATCHDOG || !input?.stopRequested) return false;
  if (session.stopWatchdogId === input.id) return true;
  session.stopWatchdogId = input.id;
  const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => /^(APPDATA|LOCALAPPDATA|USERPROFILE|HOME|XDG_CONFIG_HOME|SYSTEMROOT|WINDIR|TEMP|TMP|TMPDIR|PATH|COS_DATA_DIR|COS_ACP_STATE_DIR|COS_ACP_DIRECT_POLL_MS|COS_ACP_STOP_SLICE_MS|COS_ACP_STOP_WATCHDOG_MS)$/i.test(key)));
  try {
    const child = spawn(process.execPath, [fileURLToPath(import.meta.url), '--recover-stop', session.id, input.id], {
      env, detached: true, windowsHide: true, stdio: ['ignore', 'ignore', 'ignore', 'ipc'], shell: false,
    });
    // Detach the startup channel as soon as the helper confirms it has read
    // the durable Stop. The normal ACP response never waits for CoS delivery.
    const ready = await new Promise(resolve => {
      const timer = setTimeout(() => finish(false), 2000);
      function finish(ready) { clearTimeout(timer); resolve(ready); }
      child.once('message', message => finish(message === input.id));
      child.on('error', () => finish(false));
      child.once('exit', () => {
        if (session.stopWatchdogId === input.id) session.stopWatchdogId = null;
        finish(false);
      });
    });
    if (child.connected) child.disconnect();
    child.unref();
    if (ready) return true;
  } catch { /* The in-process drain and durable resume are still available. */ }
  session.stopWatchdogId = null;
  void logError(`Detached Stop recovery did not acknowledge ACP session ${session.id}; Stop remains durable.`);
  return false;
}

async function recoverStopOnly(id, inputId) {
  if (!/^[a-z0-9-]{8,64}$/i.test(id ?? '') || !/^[a-z0-9-]{8,64}$/i.test(inputId ?? '')) return;
  const deadline = Date.now() + STOP_WATCHDOG_MS;
  const signal = AbortSignal.timeout(STOP_WATCHDOG_MS);
  let acknowledged = false;
  while (!signal.aborted && Date.now() < deadline) {
    let release;
    try {
      // An unlocked read is only an exit hint. Recheck under the lease before
      // any mutation; an active provider may have already settled this input.
      const hint = await loadSession(id);
      if (!hint?.pendingInput?.stopRequested || hint.pendingInput.id !== inputId) return;
      if (!acknowledged && process.connected) {
        process.send(inputId, () => {}); // A parent that already exited cannot prevent recovery.
        acknowledged = true;
      }
      release = await acquireSessionLease(STATE_DIR, id);
      const session = await loadSession(id);
      if (!session?.pendingInput?.stopRequested || session.pendingInput.id !== inputId) return;
      if (await stopDirect(session, AbortSignal.any([signal, AbortSignal.timeout(STOP_SLICE_MS)]))) return;
    } catch (error) {
      if (error.code !== 'session_busy') await logError(`Stop recovery session=${id}: ${error.code ?? error.name ?? 'error'}`);
    } finally { await release?.(); }
    await sleep(500, signal);
  }
  await logError(`Stop still unconfirmed for ACP session ${id}; durable intent retained for resume.`);
}

async function settleDirectStop(session, signal) {
  while (session.pendingInput?.stopRequested && !signal.aborted) {
    if (await stopDirect(session, AbortSignal.any([signal, AbortSignal.timeout(STOP_SLICE_MS)]))) return;
    await sleep(250, signal);
  }
}

async function drainDirectStop(session, notify) {
  // Explicit Stop remains valid through a clean ACP EOF.
  await settleDirectStop(session, AbortSignal.timeout(STOP_DRAIN_MS));
  if (!processAbort.signal.aborted) await publishUsage(session, AbortSignal.timeout(1500), notify);
  if (session.pendingInput?.stopRequested) await logError(`Stop still pending for ACP session ${session.id}; will reconcile on idle/resume.`);
}

async function savedGoalMarker(session, input) {
  if (input.goalMarker) return input.goalMarker;
  // Older pending inputs carried the marker only in the submitted prompt.
  let prompt = input.submission?.text ?? '';
  const file = prompt.match(/Read the local text file (.+) in full \(page through it if needed\), then carry out the request\. This file is the original prompt, not a replacement summary\.$/)?.[1];
  if (file) {
    const name = path.basename(file);
    if (/^[a-f0-9]{64}\.txt$/.test(name) && file === path.join(path.dirname(STATE_DIR), 'payloads', session.id, name)) {
      prompt = await fs.readFile(file, 'utf8').catch(() => '');
    }
  }
  return prompt.match(/^Work toward this goal and verify the result\. Only once the goal is met, start your final reply with (COS_GOAL_DONE_[a-f0-9-]{36}) on a line by itself\./m)?.[1];
}

async function sendDirectTurn(session, text, { hash, marker, toolContext, signal, onText, notify, buffered }) {
  if (session.catalogStale) {
    const catalog = await readCatalog();
    if (!catalog.length) throw new Error('CoS account model catalog is unavailable. Existing context is preserved; retry when the browser reconnects.');
    session.catalog = session.lastObservedCatalog = catalog;
    session.catalogStale = false;
    await saveSession(session);
  }
  if (session.model !== DEFAULT_MODEL && !session.catalog.some(model => model.id === session.model && model.efforts.includes(session.effort))) {
    throw new Error('The selected model is unavailable in CoS. Refresh the account model catalog or choose an available model.');
  }
  const selection = session.model === DEFAULT_MODEL ? {} : { model: session.model, reasoningEffort: session.effort };
  signal.throwIfAborted();
  let payload = toolContext ? `${toolContext}\n\n${text}` : text;
  if (payload.length > 64_000) {
    // Keep large T3 handoffs intact without exceeding the direct-input limit.
    const file = await writePayload(session.id, text, 'txt');
    payload = `${toolContext}\n\nThe complete T3 request and context handoff exceed the CoS direct message limit. Read the local text file ${file} in full (page through it if needed), then carry out the request. This file is the original prompt, not a replacement summary.`.trim();
  }
  // Let any compaction bind its successor conversation before posting.
  if (session.directId) {
    const info = await waitForSessionReady(session.directId, signal);
    await publishUsage(session, signal, notify, session.directId, { info });
  }
  signal.throwIfAborted();
  const id = randomUUID();
  const input = { id, sessionId: session.directId ?? id, promptHash: hash, goalMarker: marker ?? undefined,
    from: Math.max(0, (session.cursor ?? 0) - 32),
    submission: { id, ...(session.directId ? { sessionId: session.directId } : {}), text: payload, ...selection }, accepted: false };
  session.pendingInput = input;
  await saveSession(session);
  let receipt;
  try {
    receipt = await submitPending(session, input, signal, onText);
  } catch (error) {
    if (!isTransient(error) && !['id_conflict', 'not_delivered'].includes(error.code)) await finishInput(session, input, 0, false);
    throw error;
  }
  return waitForInput(session, input, signal, onText, { notify, buffered, initialOutbox: receipt });
}

async function runDirect(session, text, automation, signal, onText, notify, toolContext = '') {
  const hash = createHash('sha256').update(text).digest('hex');
  let recovered, previousMarker;
  if (session.pendingInput) {
    const pending = session.pendingInput;
    if (pending.stopRequested) await settleDirectStop(session, AbortSignal.any([signal, AbortSignal.timeout(STOP_DRAIN_MS)]));
    else {
      const same = pending.promptHash === hash;
      if (same && automation?.mode === 'goal') previousMarker = await savedGoalMarker(session, pending);
      // Recover a crash before POST with the original ID and body.
      const receipt = !pending.accepted && pending.submission ? await submitPending(session, pending, signal, onText) : undefined;
      const result = await waitForInput(session, pending, signal, same ? onText : () => {},
        { notify: same ? notify : undefined, buffered: !same || Boolean(automation), initialOutbox: receipt });
      if (same) recovered = result;
    }
    if (session.pendingInput) throw new Error('The previous CoS message is still pending. Wait for it to settle or stop it in CoS before sending another.');
  }
  const marker = automation?.mode === 'goal' ? previousMarker ?? `COS_GOAL_DONE_${randomUUID()}` : null;
  const instructions = marker
    ? `Goal: ${automation.objective}\nWork toward this goal and verify the result. Only once the goal is met, start your final reply with ${marker} on a line by itself. If you need user input or are genuinely blocked, start with ${marker}_BLOCKED instead and explain why.`
    : automation ? `Loop task: ${automation.objective}\nTake the next useful step. If you need user input or are blocked, start your reply with COS_LOOP_BLOCKED on a line by itself.` : text;
  let next = instructions;
  do {
    signal.throwIfAborted();
    const result = recovered ?? await sendDirectTurn(session, next,
      { hash, marker, toolContext, signal, onText, notify, buffered: Boolean(automation) });
    recovered = undefined;
    if (result.stopReason === 'cancelled') return 'cancelled';
    const tail = result.finalSegment ?? result.answer;
    const lines = tail.trimStart().split('\n');
    const terminal = automation && (marker ? [marker, `${marker}_BLOCKED`] : ['COS_LOOP_BLOCKED']).includes(lines[0].trim());
    const reply = (terminal ? result.answer.slice(0, result.answer.length - tail.length) + lines.slice(1).join('\n') : result.answer).trimEnd();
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

const mcpCaller = new McpOverAcpCaller({ clientInfo: { name: 'cos-acp', version: VERSION } });
export const app = agent({ name: 'cos-acp' })
  .onRequest(methods.agent.initialize, () => ({
    protocolVersion: PROTOCOL_VERSION,
    agentCapabilities: { loadSession: false, promptCapabilities: { embeddedContext: true, image: true }, mcpCapabilities: { http: true, acp: true }, sessionCapabilities: { resume: {}, close: {}, additionalDirectories: {} } },
    agentInfo: { name: 'cos-acp', title: 'Chat On Steroids', version: VERSION },
    authMethods: [],
  }))
  .onRequest(methods.agent.session.new, async ({ client, params }) => {
    const sessionId = randomUUID();
    const session = { id: sessionId, ownerId: randomUUID(), runId: null, workerId: null, reports: 0, abort: null };
    session.cwd = params.cwd;
    session.additionalDirectories = params.additionalDirectories ?? [];
    session.mcpServers = params.mcpServers ?? [];
    sessions.set(sessionId, session);
    const setup = await sessionSetup(session, client);
    await saveSession(session);
    watchIdleUsage(session, client);
    return { sessionId, ...setup };
  })
  .onRequest(methods.agent.session.resume, async ({ params, client, signal }) => withSessionLease(params.sessionId, signal, async () => {
    // Never claim an old logical session was restored when its mapping is gone.
    if (!sessions.has(params.sessionId)) {
      const restored = await loadSession(params.sessionId);
      if (!restored) throw new RequestError(-32602, 'Unknown CoS ACP session; create a new session with T3 context handoff.');
      sessions.set(params.sessionId, restored);
    }
    const session = sessions.get(params.sessionId);
    if (session.abort || session.draining) throw new RequestError(-32602, 'This CoS session is still running.');
    await refreshSession(session);
    session.cwd = params.cwd;
    session.additionalDirectories = params.additionalDirectories ?? [];
    session.mcpServers = params.mcpServers ?? [];
    const setup = await sessionSetup(session, client);
    await saveSession(session);
    await publishUsage(session, signal, update => client.notify(methods.client.session.update, { sessionId: session.id, update }));
    watchIdleUsage(session, client);
    return session.workerId || !session.catalog.length ? {} : setup;
  }))
  .onRequest(methods.agent.session.setConfigOption, async ({ params, client, signal }) => withSessionLease(params.sessionId, signal, async () => {
    const session = sessions.get(params.sessionId);
    if (session && !session.abort && !session.draining) await refreshSession(session);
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
  }))
  .onRequest(methods.agent.session.close, ({ params }) => {
    const session = sessions.get(params.sessionId);
    if (session?.abort) throw new RequestError(-32602, 'Stop the active CoS turn before closing its ACP session.');
    clearInterval(session?.idleUsageTimer);
    sessions.delete(params.sessionId);
    return {}; // Keep the durable logical mapping for future session/resume.
  })
  .onRequest(methods.agent.session.prompt, ctx => handlePrompt(ctx).catch(async error => {
    // The SDK masks a plain Error as "Internal error"; log it and surface the real message instead.
    const blocks = (ctx.params.prompt ?? []).map(b => b.type).join(',');
    await logError(`prompt session=${ctx.params.sessionId} known=${sessions.has(ctx.params.sessionId)} blocks=${blocks}: ${error.stack ?? error}`);
    throw error instanceof RequestError ? error : new RequestError(-32603, `cos-acp: ${error.message}`);
  }))
  .onNotification(methods.agent.session.cancel, ({ params }) => { sessions.get(params.sessionId)?.abort?.abort(); })
  .onNotification(methods.agent.mcp.message, mcpCaller.handleNotification);

async function handlePrompt({ params, signal, client }) {
    const session = sessions.get(params.sessionId);
    if (!session) throw new Error('Unknown session.');
    if (session.abort) throw new Error('This CoS session is already running.');
    session.abort = new AbortController();
    const turnSignal = AbortSignal.any([signal, session.abort.signal, processAbort.signal]);
    let release, relay, direct = false;
    const notify = update => client.notify(methods.client.session.update, { sessionId: params.sessionId, update });
    const onText = (text, messageId) => notify({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text }, ...(messageId ? { messageId } : {}) });
    try {
    while (session.draining && !turnSignal.aborted) await sleep(100, turnSignal);
    await session.idleCheck;
    turnSignal.throwIfAborted();
    release = await acquireSessionForTurn(session.id, turnSignal);
    await refreshSession(session);
    const raw = await promptText(params.prompt, session);
    if (!raw) throw new Error('Empty prompt.');
    const command = raw.match(/^\/(loop|goal)(?:\s+([\s\S]*))?$/);
    const automation = command && { mode: command[1], objective: command[2]?.trim() };
    if (automation && !automation.objective) {
      await onText(`Enter /${automation.mode} followed by the work you want CoS to do. Use T3's Stop button to interrupt.\n`);
      return { stopReason: 'end_turn' };
    }
    if (automation && session.workerId) throw new Error('Loop and Goal need a new CoS thread. This thread is linked to an existing CoS worker.');
    direct = session.directId || session.pendingInput || automation || (!session.workerId && session.model !== DEFAULT_MODEL);
    if (direct) {
      // Keep the relay address stable across a process crash while a submitted
      // prompt still contains that address. New sessions use an opaque ID.
      if (!session.pendingInput || !session.relayId) {
        session.relayId = session.pendingInput ? session.id : randomUUID();
        await saveSession(session);
      }
      const ledger = await openToolLedger(path.dirname(STATE_DIR), session.id, notify);
      relay = await createToolRelay(session.relayId, session.mcpServers, session.cwd, turnSignal, path.join(path.dirname(STATE_DIR), 'payloads', session.id), { client, caller: mcpCaller, notify, ledger });
      const script = fileURLToPath(new URL('./t3-tool.mjs', import.meta.url));
      const quote = s => process.platform === 'win32' ? "'" + s.replaceAll("'", "''") + "'" : "'" + s.replaceAll("'", "'\\''") + "'";
      const prefix = relay ? `node ${quote(script)} ${quote(relay.address)}` : '';
      const toolContext = relay ? `<cos_acp_tools>\nUse the CoS terminal to call the actual T3 MCP servers for this thread. These commands are session-scoped and use the existing T3 permissions. Available servers: ${relay.names.join(', ')}.\nDiscover: ${prefix} list t3-code (or another listed server).\nSchema: ${prefix} schema t3-code orchestrator_capabilities\nCall: ${process.platform === 'win32' ? "'{}' | " : "printf '%s' '{}' | "}${prefix} call t3-code orchestrator_capabilities\nReplace the server, tool and JSON arguments with the requested operation. Read the tool schema first. Do not expose credentials, use this route outside the current thread, or bypass confirmation requirements. The ordinary T3 terminal fallback environment may not exist in CoS. If this active turn is compacted, retain these exact relay commands and any in-flight tool operation identities in the handoff; do not repeat an uncertain mutation. A later user prompt supplies a fresh relay address.\nWorking directory: ${session.cwd ?? '(not provided)'}\n</cos_acp_tools>` : '';
      const workspaceContext = `<cos_acp_workspace>\nT3 working directory: ${session.cwd ?? '(not provided)'}\n${session.additionalDirectories?.length ? 'Additional T3 workspace roots: ' + session.additionalDirectories.join('; ') + '\n' : ''}Use these paths with CoS tools, following the existing CoS and T3 workspace permissions.\n</cos_acp_workspace>`;
      const skillContext = selectedSkillContext(raw, session.skills ?? []);
      const recoveryContext = ledger.recovery.length ? `<cos_acp_tool_recovery>\nPreviously interrupted native MCP operations: ${JSON.stringify(ledger.recovery)}. Do not repeat a mutation with an uncertain outcome without inspecting the native state first. ${prefix ? `Inspect recovery records with ${prefix} recovery and acknowledge a specific record only after resolving it with ${prefix} ack-recovery <toolCallId>.` : 'Recovery records remain durable until a relay is available to acknowledge them.'}\n</cos_acp_tool_recovery>` : '';
      return { stopReason: await runDirect(session, raw, automation, turnSignal, onText, notify, [workspaceContext, skillContext, toolContext, recoveryContext].filter(Boolean).join('\n\n')) };
    }
      return { stopReason: await runTurn(session, session.workerId ? raw : splitFirstPrompt(raw), turnSignal, onText) };
    } catch (error) {
      if (release && direct && session.pendingInput && session.abort.signal.aborted) {
        if (!session.pendingInput.stopRequested) {
          session.pendingInput.stopRequested = true;
          await saveSession(session);
        }
        const watchdog = session.pendingInput.attempted || session.pendingInput.accepted
          ? await launchStopWatchdog(session) : false;
        const confirmed = await stopDirect(session, AbortSignal.timeout(STOP_SLICE_MS));
        if (!confirmed && !processAbort.signal.aborted) await onText(watchdog
          ? 'Stop requested. The recovery helper is tracking this input until CoS settles it.\n'
          : 'Stop requested. CoS has not confirmed cancellation yet. The request is saved and will be retried while connected or on resume.\n');
        if (confirmed) await publishUsage(session, AbortSignal.timeout(1500), notify);
      }
      if (!turnSignal.aborted) throw error;
      return { stopReason: 'cancelled' }; // the abort landed mid-request; still a cancel, not an error
    } finally {
    await relay?.close();
      const slot = session.slot;
      session.slot = null;
      if (release && turnSignal.aborted && session.workerId) {
        // CoS cannot stop a worker, so it keeps running: keep its slot and drain it in the background.
        session.cancelled = true;
        session.draining = drain(session, processAbort.signal)
          .catch(error => logError(`drain session=${session.id}: ${error.message}`))
          .finally(async () => { await releaseSlot(slot); await release(); session.draining = null; });
      } else if (release && session.pendingInput?.stopRequested) {
        // Transfer the lease to the cancellation drain before returning the
        // ACP prompt. T3 stays responsive but the exact pending input stays owned.
        session.draining = drainDirectStop(session, notify)
          .catch(error => logError(`stop drain session=${session.id}: ${error.message}`))
          .finally(async () => { await release(); session.draining = null; });
        await releaseSlot(slot);
      } else await releaseSlot(slot);
      if (release && session.workerId) await saveSession(session).catch(error => logError('could not save session: ' + error.message));
      if (!session.draining) await release?.();
      session.abort = null;
    }
}

if (process.argv[1]?.endsWith('cos-acp.mjs') && process.argv[2] === '--recover-stop') {
  await recoverStopOnly(process.argv[3], process.argv[4]);
} else if (process.argv[1]?.endsWith('cos-acp.mjs')) {
  // A lost ACP transport is not user consent to stop the browser generation.
  // Release local resources and let a new ACP process adopt the pending input.
  process.stdin.once('end', () => processAbort.abort());
  process.stdout.once('error', () => processAbort.abort());
  const connection = app.connect(ndJsonStream(Writable.toWeb(process.stdout), Readable.toWeb(process.stdin)));
  try { await connection.closed; }
  finally {
    processAbort.abort();
    for (const session of sessions.values()) clearInterval(session.idleUsageTimer);
  }
}
