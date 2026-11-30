// End-to-end over real stdio against a fake CoS control API.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { spawn } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import readline from 'node:readline';
import { splitFirstPrompt, cleanReport } from './cos-acp.mjs';

test('cleanReport strips prime framing, keeps failures visible', () => {
  assert.equal(cleanReport('[worker-1 reported] PONG from CoS.\n(worker-1 sleeping; 2 of 2 worker slots are free. Reuse first: agents action=message to="worker-1".)\n'), 'PONG from CoS.');
  assert.equal(cleanReport('OK\n(1 message(s) you sent worker-1 arrived after its last step — f4e30711. They are still queued for it and reach it next; there is no need to send them again.)\n'), 'OK');
  assert.match(cleanReport('[worker-1 failed] The worker did not start'), /^\[worker-1 failed\]/);
  // Found by the CoS worker itself in the first live T3 delegation: mid-text lines must survive.
  assert.equal(cleanReport('Start\n(worker-1 sleeping; quoted evidence)\nEnd'), 'Start\n(worker-1 sleeping; quoted evidence)\nEnd');
  assert.equal(cleanReport('A\n(worker-1 sleeping; x)\n(1 message(s) you sent worker-1 arrived after its last step — y.)'), 'A');
});

test('splitFirstPrompt', () => {
  assert.deepEqual(splitFirstPrompt('hi'), { task: 'hi' });
  const long = 'a'.repeat(1000) + 'b'.repeat(4000);
  assert.deepEqual(splitFirstPrompt(long), { context: 'a'.repeat(1000), task: 'b'.repeat(4000) });
  assert.deepEqual(splitFirstPrompt('h' + 'c'.repeat(4000) + 't'.repeat(4000)), { context: 'c'.repeat(4000), task: 't'.repeat(4000) });
});

// Fake CoS: `onSpawn`/`onMessage` script the worker via the shared `w` (state + inbox).
async function harness(t, { onSpawn, onMessage, stateDir, resumeId, intercept, env = {} }) {
  const calls = [];
  const w = { state: resumeId ? 'sleeping' : 'active', spawned: !!resumeId, inbox: [], report(text, ms) { setTimeout(() => { this.inbox.push({ id: 'r' + Math.random(), from: 'worker-1', text }); this.state = 'sleeping'; }, ms); } };
  const server = http.createServer(async (req, res) => {
    assert.equal(req.headers.authorization, 'Bearer tok');
    let body = ''; for await (const c of req) body += c;
    const call = `${req.method} ${req.url.split('?')[0].replace(/[0-9a-f-]{36}/, 'OWNER')}`;
    calls.push(call);
    const reply = v => res.end(JSON.stringify(v));
    const forced = intercept?.(call, w);
    if (forced) { res.statusCode = forced.status; return reply(forced.body); }
    if (req.url === '/v1/health') return reply({ protocol: 1, routes: ['/v1/workers/{ownerId}'] });
    if (req.url.endsWith('/spawn')) { w.spawned = true; w.state = 'active'; onSpawn(w, JSON.parse(body)); if (w.failSpawnAfterCreate) { w.failSpawnAfterCreate = false; res.statusCode = 500; return reply({ error: 'internal' }); } return reply({ runId: '11111111-1111-4111-8111-111111111111', workers: [{ id: 'worker-1' }] }); }
    if (req.url.endsWith('/message')) { w.state = 'active'; onMessage(w, JSON.parse(body)); return reply({ queued: [] }); }
    if (req.url.includes('/reports')) { const m = w.inbox; w.inbox = []; return reply({ messages: m }); }
    if (req.url.endsWith('/ack')) return reply({ acknowledged: JSON.parse(body).messageIds });
    return reply({ runId: '11111111-1111-4111-8111-111111111111', workers: w.spawned ? [{ id: 'worker-1', runId: '11111111-1111-4111-8111-111111111111', state: w.state, pending: 0 }] : [] });
  });
  await new Promise(r => server.listen(0, '127.0.0.1', r));
  const dir = mkdtempSync(path.join(tmpdir(), 'cos-'));
  mkdirSync(path.join(dir, 'control-api'));
  writeFileSync(path.join(dir, 'control-api/endpoint.json'), JSON.stringify({ protocol: 1, port: server.address().port }));
  writeFileSync(path.join(dir, 'control-api/token'), 'tok');
  const child = spawn(process.execPath, [path.join(import.meta.dirname, 'cos-acp.mjs')], { env: { ...process.env, COS_DATA_DIR: dir, COS_ACP_POLL_MS: '20', COS_ACP_SETTLE_MS: '100', COS_ACP_STATE_DIR: stateDir ?? path.join(dir, 'state'), COS_ACP_BACKOFF_MS: '20', ...env } });
  t.after(() => { child.kill(); server.close(); });
  const seen = [], waiters = new Map();
  readline.createInterface({ input: child.stdout }).on('line', l => { const m = JSON.parse(l); seen.push(m); waiters.get(m.id)?.(m); });
  let id = 0;
  const write = m => child.stdin.write(JSON.stringify({ jsonrpc: '2.0', ...m }) + '\n');
  const rpc = (method, params) => new Promise(r => { waiters.set(++id, r); write({ id, method, params }); });
  assert.ok((await rpc('initialize', { protocolVersion: 1, clientCapabilities: {} })).result);
  const init = seen.find(m => m.id === 1).result;
  assert.ok(init.agentCapabilities.sessionCapabilities.resume);
  let sessionId = resumeId;
  if (resumeId) assert.deepEqual((await rpc('session/resume', { sessionId, cwd: dir, mcpServers: [] })).result, {});
  else ({ result: { sessionId } } = await rpc('session/new', { cwd: dir, mcpServers: [] }));
  return {
    calls,
    sessionId,
    prompt: text => rpc('session/prompt', { sessionId, prompt: [{ type: 'text', text }] }),
    cancel: () => write({ method: 'session/cancel', params: { sessionId } }),
    chunks: () => seen.filter(m => m.method === 'session/update').map(m => m.params.update.content.text),
  };
}

test('prompt spawns a worker, streams its report, ends turn; follow-up messages it', async t => {
  const h = await harness(t, {
    onSpawn: (w, body) => { assert.equal(body.workers[0].task, 'do X'); w.report('[worker-1 reported] X done', 50); },
    onMessage: w => w.report('Y done', 50),
  });
  assert.equal((await h.prompt('do X')).result?.stopReason, 'end_turn');
  assert.deepEqual(h.chunks(), ['X done\n']);
  assert.equal((await h.prompt('now Y')).result?.stopReason, 'end_turn');
  assert.deepEqual(h.chunks(), ['X done\n', 'Y done\n']);
  for (const c of ['POST /v1/workers/OWNER/spawn', 'POST /v1/workers/OWNER/message', 'POST /v1/workers/OWNER/ack']) assert.ok(h.calls.includes(c), c);
});

test('a second report for the same task stays in that turn', async t => {
  const h = await harness(t, {
    onSpawn: w => { w.report('part 1', 30); setTimeout(() => { w.state = 'active'; }, 60); w.report('part 2', 110); },
    onMessage: w => w.report('next', 30),
  });
  await h.prompt('task');
  assert.deepEqual(h.chunks(), ['part 1\n', 'part 2\n']);
  await h.prompt('follow-up');
  assert.equal(h.chunks().at(-1), 'next\n');
});

test('a cancelled task\'s late report is not taken as the next answer', async t => {
  // Real workers flap to "sleeping" between steps (seen live), which must not end the drain.
  const flap = w => { setTimeout(() => { w.state = 'sleeping'; }, 120); setTimeout(() => { w.state = 'active'; }, 220); };
  const h = await harness(t, { onSpawn: w => { flap(w); w.report('LATE essay', 400); }, onMessage: w => w.report('fresh answer', 50) });
  const first = h.prompt('long essay');
  setTimeout(h.cancel, 100);
  assert.equal((await first).result?.stopReason, 'cancelled');
  assert.equal((await h.prompt('quick question')).result?.stopReason, 'end_turn');
  assert.ok(!h.chunks().some(c => c.includes('LATE')), JSON.stringify(h.chunks()));
  assert.equal(h.chunks().at(-1), 'fresh answer\n');
});

test('a new bridge process resumes the session onto the same CoS worker', async t => {
  const stateDir = mkdtempSync(path.join(tmpdir(), 'cos-state-'));
  const a = await harness(t, { stateDir, onSpawn: w => w.report('first', 30), onMessage: () => {} });
  await a.prompt('task');
  const b = await harness(t, { stateDir, resumeId: a.sessionId, onSpawn: () => assert.fail('must not respawn'), onMessage: (w, body) => {
    assert.equal(body.messages[0].to, 'worker-1'); assert.equal(body.runId, '11111111-1111-4111-8111-111111111111'); w.report('resumed answer', 30); } });
  assert.equal((await b.prompt('follow-up')).result?.stopReason, 'end_turn');
  assert.deepEqual(b.chunks(), ['resumed answer\n']);
  assert.ok(!b.calls.some(c => c.endsWith('/spawn')));
});

test('rate_limited mid-run is retried: the turn stays running and still gets the final report', async t => {
  let limited = 0;
  const h = await harness(t, {
    onSpawn: w => w.report('final report', 150), onMessage: () => {},
    intercept: call => call === 'GET /v1/workers/OWNER/reports' && limited++ < 3 ? { status: 429, body: { error: 'rate_limited' } } : undefined,
  });
  const r = await h.prompt('task');
  assert.equal(r.result?.stopReason, 'end_turn', JSON.stringify(r));
  assert.ok(limited > 3, 'all three 429s were absorbed');
  assert.match(h.chunks()[0], /CoS busy or unreachable: rate_limited/);
  assert.equal(h.chunks().at(-1), 'final report\n');
});

test('a spawn that fails after CoS created the worker is adopted, not repeated', async t => {
  const h = await harness(t, { onSpawn: w => { w.failSpawnAfterCreate ??= true; w.report('done', 50); }, onMessage: () => {} });
  assert.equal((await h.prompt('task')).result?.stopReason, 'end_turn');
  assert.equal(h.calls.filter(c => c.endsWith('/spawn')).length, 1);
  assert.equal(h.chunks().at(-1), 'done\n');
});

test('worker cap is shared across bridge processes: the second task queues until the first finishes', async t => {
  const stateDir = path.join(mkdtempSync(path.join(tmpdir(), 'cos-cap-')), 'sessions');
  const env = { COS_ACP_MAX_WORKERS: '1' };
  const a = await harness(t, { stateDir, env, onSpawn: w => w.report('A done', 400), onMessage: () => {} });
  const b = await harness(t, { stateDir, env, onSpawn: w => w.report('B done', 50), onMessage: () => {} });
  const pa = a.prompt('A');
  await new Promise(r => setTimeout(r, 100));
  const pb = b.prompt('B');
  assert.equal((await pa).result?.stopReason, 'end_turn');
  assert.equal((await pb).result?.stopReason, 'end_turn');
  assert.match(b.chunks()[0], /Queued: 1 CoS workers are already busy/);
  assert.equal(b.chunks().at(-1), 'B done\n');
});

test('a cancelled worker keeps its slot until it really finishes', async t => {
  const stateDir = path.join(mkdtempSync(path.join(tmpdir(), 'cos-cap-')), 'sessions');
  const env = { COS_ACP_MAX_WORKERS: '1' };
  const a = await harness(t, { stateDir, env, onSpawn: w => w.report('A late', 500), onMessage: () => {} });
  const b = await harness(t, { stateDir, env, onSpawn: w => w.report('B done', 30), onMessage: () => {} });
  const pa = a.prompt('A');
  await new Promise(r => setTimeout(r, 100));
  a.cancel();
  assert.equal((await pa).result?.stopReason, 'cancelled');
  const started = Date.now();
  assert.equal((await b.prompt('B')).result?.stopReason, 'end_turn');
  assert.ok(Date.now() - started > 250, 'B must wait for the cancelled A worker to finish');
  assert.ok(!a.chunks().some(c => c.includes('A late')));
});
