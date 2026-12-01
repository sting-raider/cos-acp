#!/usr/bin/env node
// Opt-in validation of T3's real provider switch RPC. Use only on a dedicated
// test thread with title "CoS ACP smoke ...". No credentials are written to disk.
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { randomUUID } from 'node:crypto';

const [threadId, expectedTitle, from, to, model, effort] = process.argv.slice(2);
const token = process.env.COS_TEST_T3_TOKEN;
if (!threadId || !expectedTitle?.startsWith('CoS ACP smoke') || !from || !to || !model || !token) {
  console.error('Usage: node scripts/live-t3-switch.mjs <threadId> <exact smoke title> <current provider> <target provider> <model> [effort]');
  process.exit(2);
}
const runtime = JSON.parse(await fs.readFile(path.join(process.env.T3CODE_HOME || path.join(os.homedir(), '.t3'), 'userdata', 'server-runtime.json'), 'utf8'));
if (!Number.isInteger(runtime.port) || runtime.port < 1 || runtime.port > 65535) throw new Error('Invalid local T3 runtime port');
const base = 'http://127.0.0.1:' + runtime.port;
const ticketResponse = await fetch(base + '/api/auth/websocket-ticket/rpc', {
  method: 'POST', headers: { authorization: 'Bearer ' + token }, signal: AbortSignal.timeout(8000)
});
if (!ticketResponse.ok) throw new Error('T3 ticket HTTP ' + ticketResponse.status);
const { ticket } = await ticketResponse.json();
if (typeof ticket !== 'string' || !ticket) throw new Error('No websocket ticket issued');
const url = new URL(base.replace('http:', 'ws:') + '/ws');
url.searchParams.set('orchestrationProtocol', '2');
url.searchParams.set('wsTicket', ticket);
const socket = new WebSocket(url);
const pending = new Map();
let next = 0;
socket.addEventListener('message', event => {
  try {
    const value = JSON.parse(event.data);
    for (const msg of Array.isArray(value) ? value : [value]) {
      if (msg._tag !== 'Exit') continue;
      const waiter = pending.get(msg.requestId);
      if (!waiter) continue;
      pending.delete(msg.requestId);
      if (msg.exit._tag === 'Success') waiter.resolve(msg.exit.value);
      else waiter.reject(new Error('T3 RPC rejected the request; inspect the isolated thread in T3.'));
    }
  } catch { /* non-RPC frames */ }
});
function call(tag, payload) {
  return new Promise((resolve, reject) => {
    const id = String(++next);
    const timer = setTimeout(() => { pending.delete(id); reject(new Error('T3 RPC timed out: ' + tag)); }, 12000);
    pending.set(id, { resolve: value => { clearTimeout(timer); resolve(value); }, reject: err => { clearTimeout(timer); reject(err); } });
    socket.send(JSON.stringify({ _tag: 'Request', id, tag, payload, headers: [] }));
  });
}
try {
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('T3 websocket timeout')), 8000);
    socket.addEventListener('open', () => { clearTimeout(timer); resolve(); }, { once: true });
    socket.addEventListener('error', () => { clearTimeout(timer); reject(new Error('T3 websocket connection failed')); }, { once: true });
  });
  const projection = await call('orchestration.getThreadProjection', { threadId });
  const thread = projection.thread;
  if (thread.id !== threadId || thread.title !== expectedTitle || thread.modelSelection?.instanceId !== from)
    throw new Error('Refusing to change a nonmatching smoke thread or unexpected provider');
  if (projection.runs.some(run => ['running', 'pending', 'queued', 'starting', 'waiting'].includes(run.status)))
    throw new Error('Refusing to switch a busy thread');
  const result = await call('orchestration.dispatchCommand', {
    type: 'provider.switch', commandId: randomUUID(), threadId,
    modelSelection: { instanceId: to, model, ...(effort ? { options: { reasoningEffort: effort } } : {}) }
  });
  console.log(JSON.stringify({ from, to, model, sequence: result.sequence }));
} finally {
  socket.close();
}
