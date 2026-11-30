#!/usr/bin/env node
// ACP agent that runs each T3 Code session as one Chat On Steroids worker.
// Credential discovery and worker routes follow cos-bridge (MIT, github.com/abdulsalamgs/cos-bridge).
import { agent, methods, ndJsonStream, PROTOCOL_VERSION, RequestError } from '@agentclientprotocol/sdk';
import { randomUUID } from 'node:crypto';
import fsSync, { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Readable, Writable } from 'node:stream';

const MAX_TASK = 4000; // CoS caps worker task, context and message text at 4000 chars each
// Stock CoS allows 600 reads/min and 30 actions/min (patch-cos-app.mjs raises both); each turn polls 2 reads per tick.
const POLL_MS = Number(process.env.COS_ACP_POLL_MS) || 5000;
const MAX_WORKERS = Number(process.env.COS_ACP_MAX_WORKERS) || 16; // busy CoS workers across all bridge processes
const UNREACHABLE_GIVE_UP_MS = Number(process.env.COS_ACP_UNREACHABLE_GIVE_UP_MS) || 10 * 60_000;
const BACKOFF_MS = Number(process.env.COS_ACP_BACKOFF_MS) || 2000;
const DONE = new Set(['sleeping', 'finished', 'failed']);
const SETTLE_MS = Number(process.env.COS_ACP_SETTLE_MS ?? 5000);
const DRAIN_GIVE_UP_MS = Number(process.env.COS_ACP_DRAIN_GIVE_UP_MS) || 60_000;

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

function promptText(blocks) {
  return blocks.map(block => {
    if (block.type === 'text') return block.text;
    if (block.type === 'resource' && 'text' in block.resource) return `<file uri="${block.resource.uri}">\n${block.resource.text}\n</file>`;
    if (block.type === 'resource_link') return `[file: ${block.uri}]`;
    return ''; // images/audio: CoS workers take text only
  }).filter(Boolean).join('\n\n').trim();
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
const stateFile = id => path.join(STATE_DIR, `${id.replace(/[^A-Za-z0-9_-]/g, '_')}.json`);
async function saveSession({ id, ownerId, runId, workerId, cancelled }) {
  await fs.mkdir(STATE_DIR, { recursive: true });
  await fs.writeFile(stateFile(id), JSON.stringify({ ownerId, runId, workerId, cancelled: cancelled === true }));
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
  const timer = setTimeout(resolve, ms);
  signal.addEventListener('abort', () => { clearTimeout(timer); resolve(); }, { once: true });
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
    agentCapabilities: { loadSession: false, promptCapabilities: { embeddedContext: true }, sessionCapabilities: { resume: {} } },
    agentInfo: { name: 'cos-acp', title: 'Chat On Steroids', version: '0.1.0' },
    authMethods: [],
  }))
  .onRequest(methods.agent.session.new, () => {
    const sessionId = randomUUID();
    sessions.set(sessionId, { id: sessionId, ownerId: randomUUID(), runId: null, workerId: null, reports: 0, abort: null });
    return { sessionId };
  })
  .onRequest(methods.agent.session.resume, async ({ params }) => {
    // Unknown id (state deleted, or a turn that never reached CoS): start fresh under the same id.
    if (!sessions.has(params.sessionId)) sessions.set(params.sessionId, await loadSession(params.sessionId)
      ?? { id: params.sessionId, ownerId: randomUUID(), runId: null, workerId: null, reports: 0, abort: null });
    return {};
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
    const raw = promptText(params.prompt);
    if (!raw) throw new Error('Empty prompt.');
    session.abort = new AbortController();
    const turnSignal = AbortSignal.any([signal, session.abort.signal]);
    const onText = text => client.notify(methods.client.session.update, { sessionId: params.sessionId, update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text } } });
    try {
      return { stopReason: await runTurn(session, session.workerId ? raw : splitFirstPrompt(raw), turnSignal, onText) };
    } catch (error) {
      if (!turnSignal.aborted) throw error;
      return { stopReason: 'cancelled' }; // the abort landed mid-request; still a cancel, not an error
    } finally {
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
    }
}

if (process.argv[1]?.endsWith('cos-acp.mjs')) {
  const connection = app.connect(ndJsonStream(Writable.toWeb(process.stdout), Readable.toWeb(process.stdin)));
  await connection.closed;
}
