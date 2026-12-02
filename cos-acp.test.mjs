// End-to-end over real stdio against a fake CoS control API.
import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { spawn } from 'node:child_process';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import readline from 'node:readline';
import { once } from 'node:events';
import { randomUUID, createHash } from 'node:crypto';
import { splitFirstPrompt, cleanReport, contextWindowFor } from './cos-acp.mjs';
import { DirectJournal, displayMessage } from './direct-journal.mjs';
import { discoverSkills, selectedSkillContext } from './skills.mjs';
import { openToolLedger } from './tool-ledger.mjs';
import { safeTelemetry, createToolRelay } from './mcp-relay.mjs';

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
async function harness(t, { onSpawn, onMessage, stateDir, resumeId, intercept, serve, stream, env = {}, mcpServers = [], config, beforeSetup, clientRequest }) {
  const calls = [];
  const w = { state: resumeId ? 'sleeping' : 'active', spawned: !!resumeId, inbox: [], report(text, ms) { setTimeout(() => { this.inbox.push({ id: 'r' + Math.random(), from: 'worker-1', text }); this.state = 'sleeping'; }, ms); } };
  const server = http.createServer(async (req, res) => {
    assert.equal(req.headers.authorization, 'Bearer tok');
    let body = ''; for await (const c of req) body += c;
    const call = `${req.method} ${req.url.split('?')[0].replace(/[0-9a-f-]{36}/, 'OWNER')}`;
    calls.push(call);
    if (stream && new URL(req.url, 'http://localhost').pathname.endsWith('/events/stream')) {
      return stream(req, res);
    }
    const reply = v => res.end(JSON.stringify(v));
    const forced = intercept?.(call, w);
    if (forced) { res.statusCode = forced.status; return reply(forced.body); }
    const direct = await serve?.(new URL(req.url, 'http://localhost'), body && JSON.parse(body));
    if (direct) { res.statusCode = direct.status ?? 200; return reply(direct.body); }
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
  if (config) writeFileSync(path.join(dir, 'config.json'), JSON.stringify(config));
  beforeSetup?.(dir);
  const child = spawn(process.execPath, [path.join(import.meta.dirname, 'cos-acp.mjs')], { env: { ...process.env, COS_DATA_DIR: dir, COS_ACP_POLL_MS: '20', COS_ACP_SETTLE_MS: '100', COS_ACP_STATE_DIR: stateDir ?? path.join(dir, 'state'), COS_ACP_BACKOFF_MS: '20', COS_ACP_SKILL_DIRS: '', COS_ACP_STOP_WATCHDOG: '0', COS_ACP_LEGACY_WORKERS: serve ? '0' : '1', ...env } });
  t.after(() => { child.kill(); server.close(); });
  const seen = [], waiters = new Map();
  let id = 0;
  const write = m => child.stdin.write(JSON.stringify({ jsonrpc: '2.0', ...m }) + '\n');
  readline.createInterface({ input: child.stdout }).on('line', l => {
    const m = JSON.parse(l); seen.push(m);
    if (m.method && m.id !== undefined) {
      Promise.resolve().then(() => clientRequest?.(m)).then(result => {
        if (result === undefined) write({ id: m.id, error: { code: -32601, message: 'Unknown client method' } });
        else write({ id: m.id, result });
      }, error => write({ id: m.id, error: { code: error.code ?? -32603, message: error.message } }));
    } else if (m.method && m.id === undefined) clientRequest?.(m);
    else waiters.get(m.id)?.(m);
  });
  const rpc = (method, params) => new Promise(r => { waiters.set(++id, r); write({ id, method, params }); });
  assert.ok((await rpc('initialize', { protocolVersion: 1, clientCapabilities: {} })).result);
  const init = seen.find(m => m.id === 1).result;
  assert.ok(init.agentCapabilities.sessionCapabilities.resume);
  let sessionId = resumeId;
  const { result: setup } = await (resumeId
    ? rpc('session/resume', { sessionId, cwd: dir, mcpServers })
    : rpc('session/new', { cwd: dir, mcpServers }));
  assert.ok(setup);
  sessionId ??= setup.sessionId;
  return {
    calls,
    dir,
    sessionId,
    setup,
    init,
    seen,
    commands: () => seen.flatMap(m => m.params?.update?.availableCommands ?? []),
    set: (configId, value) => rpc('session/set_config_option', { sessionId, configId, value }),
    prompt: text => rpc('session/prompt', { sessionId, prompt: [{ type: 'text', text }] }),
    promptBlocks: prompt => rpc('session/prompt', { sessionId, prompt }),
    cancel: () => write({ method: 'session/cancel', params: { sessionId } }),
    cancelRequest: () => write({ method: '$/cancel_request', params: { requestId: id } }),
    kill: () => child.kill(),
    exit: () => once(child, 'exit'),
    disconnect: () => child.stdin.end(),
    rpc,
    updates: () => seen.flatMap(m => m.params?.update ? [m.params.update] : []),
    chunks: () => seen.filter(m => m.params?.update?.sessionUpdate === 'agent_message_chunk').map(m => m.params.update.content.text),
  };
}

function directAPI(replyText, { onInput, contextTokens } = {}) {
  const inputs = [], events = [], stops = [], subscribers = new Set();
  let sessionId;
  const append = event => {
    const entry = { seq: events.length, position: events.length, ...event };
    events.push(entry);
    for (const res of subscribers) res.write(`id: ${entry.seq}\nevent: ${entry.kind}\ndata: ${JSON.stringify(entry)}\n\n`);
    return entry;
  };
  return { inputs, stops, append, stream(req, res) {
    res.writeHead(200, { 'Content-Type': 'text/event-stream' });
    res.write(': open\n\n');
    for (const entry of events) res.write(`id: ${entry.seq}\ndata: ${JSON.stringify(entry)}\n\n`);
    subscribers.add(res);
    res.on('close', () => subscribers.delete(res));
  }, serve(url, body) {
    const route = url.pathname;
    if (route === '/v1/models') return { body: { state: 'ready', models: [
      { id: 'gpt-a', label: 'GPT A', efforts: ['none', 'high'] },
      { id: 'gpt-b', label: 'GPT B', efforts: ['medium', 'high'] },
    ] } };
    if (route === '/v1/inputs' && body) {
      const input = { ...body, sessionId: body.sessionId ?? body.id, messageId: `msg-${body.id}`, state: 'sent', delivery: 'sent' };
      sessionId ??= input.sessionId;
      assert.equal(input.sessionId, sessionId);
      inputs.push(input);
      const turnId = `turn-${inputs.length}`, time = inputs.length * 10;
      const position = events.length;
      append({ kind: 'turn_start', turnId, time: time - 1, position: position + 1 });
      append({ kind: 'user_message', inputId: input.id, inputDelivery: 'confirmed', messageId: input.messageId, time, position });
      const answer = replyText(input, inputs.length);
      if (answer) {
        append({ kind: 'assistant_message', turnId, final: true, message: { text: answer } });
        append({ kind: 'turn_end', turnId, outcome: 'completed' });
      }
      onInput?.(input, { append, turnId });
      return { status: 202, body: { input } };
    }
    if (route === '/v1/inputs') return { body: { inputs } };
    if (route.endsWith('/cancel')) return { status: 409, body: { error: 'not_cancellable' } };
    if (route.endsWith('/stop')) {
      stops.push(body.turnId);
      append({ kind: 'turn_end', turnId: body.turnId, outcome: 'stopped' });
      return { status: 202, body: { live: { stopPending: true } } };
    }
    if (route.endsWith('/events')) return { body: { events: events.slice(Number(url.searchParams.get('from'))), nextFrom: events.length } };
    if (route.startsWith('/v1/sessions/')) return { body: { session: { contextTokens } } };
  } };
}

// The actual CoS new-chat opening is not cancellable until browser delivery
// succeeds. Before that, even the logical session's journal may return 404.
function delayedOpeningAPI({ failedUnconfirmed = false, followup } = {}) {
  const api = directAPI(() => followup);
  let receipt, delivered = false;
  const posts = [], stops = [];
  return { posts, stops, stream: api.stream, deliver() {
    assert.ok(receipt);
    delivered = true;
    receipt = { ...receipt, state: 'sent', delivery: 'sent', deliveredSessionId: receipt.sessionId, messageId: 'late-echo' };
    api.append({ kind: 'user_message', inputId: receipt.id, inputDelivery: 'confirmed', messageId: receipt.messageId, turnId: receipt.messageId });
    api.append({ kind: 'turn_start', turnId: 'late-generation' });
  }, serve(url, body) {
    if (url.pathname === '/v1/inputs' && body) {
      posts.push(body);
      if (followup && posts.length > 1) {
        assert.equal(body.sessionId, receipt.sessionId);
        assert.deepEqual(stops, ['late-generation']);
        return api.serve(url, body);
      }
      assert.equal(posts.length, 1, 'cancel recovery must never submit another prompt');
      receipt = { ...body, sessionId: body.id, state: failedUnconfirmed ? 'failed' : 'queued', delivery: failedUnconfirmed ? 'unconfirmed' : 'pending' };
      return { status: 202, body: { input: receipt } };
    }
    if (url.pathname === '/v1/inputs') return { body: { inputs: receipt ? [receipt] : [] } };
    if (url.pathname.endsWith('/cancel')) return { status: 409, body: { error: 'not_cancellable', input: receipt } };
    if (url.pathname.endsWith('/stop')) {
      assert.ok(delivered);
      assert.equal(body.turnId, 'late-generation');
      stops.push(body.turnId);
      api.append({ kind: 'turn_end', turnId: body.turnId, outcome: 'stopped' });
      return { status: 202, body: { live: { stopPending: true } } };
    }
    if (!delivered && url.pathname.startsWith('/v1/sessions/')) return { status: 404, body: { error: 'session_not_found' } };
    if (delivered && url.searchParams.has('live')) {
      const activeTurnId = stops.length ? null : 'late-generation';
      return { body: { session: { id: receipt.sessionId, activeTurnId, contextTokens: 100 }, live: { activeTurnId, stopPending: false, recovery: [] } } };
    }
    return api.serve(url, body);
  } };
}

async function eventually(predicate, ms = 5000) {
  const deadline = Date.now() + ms;
  while (!predicate() && Date.now() < deadline) await new Promise(resolve => setTimeout(resolve, 25));
  assert.ok(predicate());
}

test('Stop survives the ACP prompt deadline and cancels a newly opened chat delivered late', { timeout: 18000 }, async t => {
  const api = delayedOpeningAPI();
  const h = await harness(t, { serve: api.serve, stream: api.stream, env: { COS_ACP_DIRECT_POLL_MS: '50', COS_ACP_STOP_SLICE_MS: '500' } });
  const file = path.join(h.dir, 'state', h.sessionId + '.json');
  const read = () => JSON.parse(readFileSync(file, 'utf8'));
  const prompt = h.prompt('cancel while first chat is opening');
  await eventually(() => api.posts.length === 1);
  h.cancel();
  assert.equal((await prompt).result?.stopReason, 'cancelled');
  assert.equal(read().pendingInput.stopRequested, true);
  // Deliberately exceed the original production 6.5-second stop budget.
  await new Promise(resolve => setTimeout(resolve, 7000));
  api.deliver();
  await eventually(() => read().pendingInput === null);
  assert.deepEqual(api.stops, ['late-generation']);
  assert.equal(api.posts.length, 1);
  assert.equal(read().directId, api.posts[0].id);
  assert.ok(!h.chunks().join('').includes('could not confirm Stop'));
});

test('persisted Stop is recovered on idle ACP resume without another prompt', { timeout: 10000 }, async t => {
  const api = delayedOpeningAPI();
  const stateDir = path.join(mkdtempSync(path.join(tmpdir(), 'cos-stop-resume-')), 'sessions');
  const env = { COS_ACP_DIRECT_POLL_MS: '50', COS_ACP_STOP_SLICE_MS: '500', COS_ACP_IDLE_USAGE_MS: '500' };
  const a = await harness(t, { serve: api.serve, stream: api.stream, stateDir, env });
  const file = path.join(stateDir, a.sessionId + '.json');
  const read = () => JSON.parse(readFileSync(file, 'utf8'));
  const prompt = a.prompt('cancel opening and restart');
  await eventually(() => api.posts.length === 1);
  a.cancel();
  assert.equal((await prompt).result?.stopReason, 'cancelled');
  assert.equal(read().pendingInput.stopRequested, true);
  const exited = a.exit(); a.kill(); await exited;
  const b = await harness(t, { serve: api.serve, stream: api.stream, stateDir, env, resumeId: a.sessionId });
  api.deliver();
  await eventually(() => read().pendingInput === null);
  assert.deepEqual(api.stops, ['late-generation']);
  assert.equal(api.posts.length, 1);
  assert.equal(b.chunks().length, 0, 'idle recovery must not generate a new T3 answer');
});

test('an interrupt-and-restart steer waits for the original CoS input to stop', { timeout: 12000 }, async t => {
  const api = delayedOpeningAPI({ followup: 'Updated direction complete.' });
  const stateDir = path.join(mkdtempSync(path.join(tmpdir(), 'cos-steer-resume-')), 'sessions');
  const env = { COS_ACP_DIRECT_POLL_MS: '50', COS_ACP_STOP_SLICE_MS: '500' };
  const a = await harness(t, { serve: api.serve, stream: api.stream, stateDir, env });
  const prompt = a.prompt('original direction');
  await eventually(() => api.posts.length === 1);
  a.cancel();
  assert.equal((await prompt).result?.stopReason, 'cancelled');
  const exited = a.exit(); a.kill(); await exited;

  const b = await harness(t, { serve: api.serve, stream: api.stream, stateDir, env, resumeId: a.sessionId });
  const steering = b.prompt('updated direction');
  await new Promise(resolve => setTimeout(resolve, 900));
  assert.equal(api.posts.length, 1);
  api.deliver();
  assert.equal((await steering).result?.stopReason, 'end_turn');
  assert.deepEqual(api.stops, ['late-generation']);
  assert.equal(api.posts.length, 2);
  assert.equal(b.chunks().join(''), 'Updated direction complete.');
});

test('an unconfirmed failed browser send retains the exact pending input and recovers without replay', { timeout: 10000 }, async t => {
  const api = delayedOpeningAPI({ failedUnconfirmed: true });
  const h = await harness(t, { serve: api.serve, stream: api.stream, env: { COS_ACP_DIRECT_POLL_MS: '50' } });
  const file = path.join(h.dir, 'state', h.sessionId + '.json');
  const response = await h.prompt('uncertain native send');
  assert.ok(response.error, 'uncertain delivery must not be reported as success');
  const pending = JSON.parse(readFileSync(file, 'utf8')).pendingInput;
  assert.equal(pending?.id, api.posts[0].id, 'unconfirmed failure must retain the admitted input');
  api.deliver();
  // A later Stop/recovery must still refer to the original input. No automatic
  // replay or replacement ID is allowed after unconfirmed native Send.
  const retry = h.prompt('uncertain native send');
  await new Promise(resolve => setTimeout(resolve, 150));
  h.cancel();
  assert.equal((await retry).result?.stopReason, 'cancelled');
  assert.equal(api.posts.length, 1);
  assert.deepEqual(api.stops, ['late-generation']);
});

test('explicit Stop is reconciled after the original ACP process exits without a provider resume', { timeout: 12000 }, async t => {
  const api = delayedOpeningAPI();
  const h = await harness(t, { serve: api.serve, stream: api.stream, env: { COS_ACP_DIRECT_POLL_MS: '50', COS_ACP_STOP_SLICE_MS: '500', COS_ACP_STOP_WATCHDOG: '1', COS_ACP_STOP_WATCHDOG_MS: '7000' } });
  const file = path.join(h.dir, 'state', h.sessionId + '.json');
  const read = () => JSON.parse(readFileSync(file, 'utf8'));
  const prompt = h.prompt('explicit Stop before provider switch');
  await eventually(() => api.posts.length === 1);
  h.cancel();
  assert.equal((await prompt).result?.stopReason, 'cancelled');
  assert.equal(read().pendingInput.stopRequested, true);
  const exited = h.exit(); h.kill(); await exited;
  api.deliver();
  await eventually(() => read().pendingInput === null, 5000);
  assert.deepEqual(api.stops, ['late-generation']);
  assert.equal(api.posts.length, 1);
});

test('advertises the CoS account model catalog and uses the selected model and effort after resume', async t => {
  const stateDir = mkdtempSync(path.join(tmpdir(), 'cos-direct-'));
  const api = directAPI(input => input.text.replace(/^<cos_acp_workspace>[\s\S]*?<\/cos_acp_workspace>\s*/, ''));
  const first = await harness(t, { serve: api.serve, stateDir });
  assert.deepEqual(first.setup.configOptions[0].options.map(option => option.value), ['gpt-a', 'gpt-b']);
  assert.deepEqual(first.setup.models.availableModels[1]._meta.reasoningEfforts.map(option => option.value), ['medium', 'high']);
  assert.deepEqual(first.commands().map(command => command.name), ['goal', 'loop']);
  assert.equal((await first.set('model', 'gpt-b')).result.configOptions[0].currentValue, 'gpt-b');
  assert.equal((await first.set('reasoningEffort', 'none')).error.code, -32602);
  assert.equal((await first.set('reasoningEffort', 'medium')).result.configOptions[1].currentValue, 'medium');
  assert.equal((await first.prompt('one')).result?.stopReason, 'end_turn');
  const resumed = await harness(t, { serve: api.serve, stateDir, resumeId: first.sessionId });
  assert.equal(resumed.setup.configOptions[1].currentValue, 'medium');
  assert.equal((await resumed.prompt('two')).result?.stopReason, 'end_turn');
  assert.deepEqual(api.inputs.map(input => [input.model, input.reasoningEffort]), [['gpt-b', 'medium'], ['gpt-b', 'medium']]);
  assert.deepEqual(resumed.chunks(), ['two']);
});

test('context capacity uses the configured 533K maximum with explicit and reported overrides', () => {
  const session = { model: 'gpt-6-2', effort: 'high' };
  assert.deepEqual(contextWindowFor(session, {}, {}), { size: 533333, source: 'user-configured maximum' });
  assert.equal(contextWindowFor({ ...session, effort: 'none' }, {}, {}).size, 533333);
  assert.equal(contextWindowFor(session, {}, { COS_ACP_CONTEXT_WINDOW: '128000' }).size, 128000);
  assert.equal(contextWindowFor(session, { contextWindowSize: 200000 }, { COS_ACP_CONTEXT_WINDOW: '128000' }).size, 200000);
  assert.equal(contextWindowFor(session, {}, { COS_ACP_CONTEXT_WINDOW: '0' }).size, 0);
  assert.equal(contextWindowFor(session, {}, { COS_ACP_CONTEXT_WINDOW: 'invalid' }).size, 533333);
  assert.equal(contextWindowFor({ ...session, effort: null }, {}, {}).size, 0);
  assert.equal(contextWindowFor(session, { configuredLimit: 533333 }, {}).size, 533333);
});

test('ACP reports context after a turn, on model effort changes, and on resume without configuring a limit', async t => {
  const stateDir = mkdtempSync(path.join(tmpdir(), 'cos-usage-'));
  const api = directAPI(() => 'OK', { contextTokens: 23456.4 });
  const env = { COS_ACP_CONTEXT_WINDOW: '' };
  const a = await harness(t, { serve: api.serve, stateDir, env });
  assert.equal((await a.prompt('context')).result?.stopReason, 'end_turn');
  assert.ok(a.updates().some(u => u.sessionUpdate === 'usage_update' && u.used === 23456 && u.size === 533333 && u._meta.estimated));
  assert.ok((await a.set('reasoningEffort', 'none')).result);
  assert.equal(a.updates().filter(u => u.sessionUpdate === 'usage_update').at(-1).size, 533333);
  const b = await harness(t, { serve: api.serve, stateDir, resumeId: a.sessionId, env });
  assert.ok(b.updates().some(u => u.sessionUpdate === 'usage_update' && u.used === 23456 && u.size === 533333));
  const c = await harness(t, { serve: api.serve, stateDir, resumeId: a.sessionId, env: { COS_ACP_CONTEXT_WINDOW: '0' } });
  assert.ok(c.updates().some(u => u.sessionUpdate === 'usage_update' && u.used === 23456 && u.size === 0));
});

test('journal associates turns by position and merges a late final revision at an earlier position', () => {
  const journal = new DirectJournal();
  journal.add([
    { kind: 'turn_start', seq: 1, position: 4, time: 100, turnId: 'a' },
    { kind: 'user_message', seq: 2, position: 1, time: 200, inputId: 'input', inputDelivery: 'confirmed', messageId: 'synthetic', turnId: 'synthetic' },
    { kind: 'assistant_message', seq: 3, position: 5, turnId: 'a', messageId: 'reply', final: false, message: { text: 'Hel' } },
    { kind: 'turn_end', seq: 4, position: 7, turnId: 'a', outcome: 'completed' },
  ]);
  assert.equal(journal.match({ id: 'input' }).turnId, 'a');
  assert.equal(journal.match({ id: 'input' }).answer, undefined);
  journal.add([{ kind: 'assistant_message', seq: 8, position: 5, turnId: 'a', messageId: 'reply', final: true, message: { text: 'Hello' } }]);
  assert.equal(journal.match({ id: 'input' }).answer, 'Hello');
  journal.add([{ kind: 'assistant_message', seq: 3, position: 5, turnId: 'a', messageId: 'reply', final: false, message: { text: 'Hel' } }]);
  assert.equal(journal.match({ id: 'input' }).answer, 'Hello');
});

test('journal waits for the final message rather than an earlier partial final and removes ChatGPT-only references', () => {
  const journal = new DirectJournal();
  journal.add([
    { kind: 'user_message', seq: 1, position: 1, inputId: 'i', inputDelivery: 'confirmed', turnId: 't' },
    { kind: 'turn_start', seq: 2, position: 2, turnId: 't' },
    { kind: 'assistant_message', seq: 3, position: 3, turnId: 't', messageId: 'a', final: true, message: { text: 'First' } },
    { kind: 'assistant_message', seq: 4, position: 4, turnId: 't', messageId: 'b', final: false, message: { text: 'Second\n::chatgpt-content-reference{index="0"}' } },
    { kind: 'turn_end', seq: 5, position: 5, turnId: 't', outcome: 'completed' },
  ]);
  assert.equal(journal.match({ id: 'i' }).answer, undefined);
  journal.add([{ kind: 'assistant_message', seq: 6, position: 4, turnId: 't', messageId: 'b', final: true, message: { text: 'Second\n::chatgpt-content-reference{index="0"}' } }]);
  assert.equal(journal.match({ id: 'i' }).answer.trim(), 'First\n\nSecond');
  assert.match(displayMessage({ final: true, message: { text: 'partial', truncated: true } }), /truncated this message/);
});

test('local skills are advertised and selected instructions are scoped to the current request', async t => {
  const root = mkdtempSync(path.join(tmpdir(), 'cos-skills-'));
  const file = path.join(root, 'my-skill', 'SKILL.md');
  mkdirSync(path.dirname(file), { recursive: true });
  writeFileSync(file, '---\nname: my-skill\ndescription: Test skill\n---\n# Skill\n');
  mkdirSync(path.join(root, 'disabled'), { recursive: true });
  writeFileSync(path.join(root, 'disabled', 'SKILL.md'), '---\nname: disabled\ndescription: Disabled\n---\n');
  const env = { COS_ACP_SKILL_DIRS: root, COS_ACP_DISABLED_SKILLS: 'disabled' };
  const skills = await discoverSkills(root, env);
  assert.deepEqual(skills.map(s => s.name), ['my-skill']);
  assert.equal(selectedSkillContext('<history>$my-skill</history>\n<user_request>no skill</user_request>', skills), '');
  const api = directAPI(() => 'OK');
  const a = await harness(t, { serve: api.serve, env });
  assert.ok(a.commands().some(c => c.name === '$my-skill' && c.description === 'Test skill'));
  assert.equal((await a.prompt('$my-skill do the test')).result?.stopReason, 'end_turn');
  assert.ok(api.inputs[0].text.includes('<cos_acp_selected_skills>'));
  assert.ok(api.inputs[0].text.includes(skills[0].file));
});

test('a crash before input POST submits the persisted body exactly once on resume', async t => {
  const stateDir = mkdtempSync(path.join(tmpdir(), 'cos-unsent-'));
  const api = directAPI(() => 'recovered');
  const a = await harness(t, { serve: api.serve, stateDir });
  a.kill();
  const stateFile = path.join(stateDir, a.sessionId + '.json');
  const state = JSON.parse(readFileSync(stateFile, 'utf8'));
  const id = randomUUID(), text = 'persisted-before-post';
  const submission = { id, text, model: 'gpt-a', reasoningEffort: 'high' };
  state.pendingInput = { id, sessionId: id, promptHash: createHash('sha256').update(text).digest('hex'), submission, accepted: false, attempted: true };
  writeFileSync(stateFile, JSON.stringify(state));
  const b = await harness(t, { serve: api.serve, stateDir, resumeId: a.sessionId });
  assert.equal((await b.prompt(text)).result?.stopReason, 'end_turn');
  assert.equal(api.inputs.length, 1);
  assert.equal(api.inputs[0].id, id);
  assert.equal(api.inputs[0].text, text);
  assert.equal(JSON.parse(readFileSync(stateFile, 'utf8')).pendingInput, null);
});

test('fast confirmed reply without turn boundaries completes only after settled live evidence', { timeout: 10000 }, async t => {
  let sent, finalTime, liveReads = 0;
  const events = [];
  const h = await harness(t, { env: { COS_ACP_DIRECT_POLL_MS: '50' }, serve(url, body) {
    if (url.pathname === '/v1/models') return { body: { state: 'ready', models: [{ id: 'gpt-a', label: 'GPT A', efforts: ['high'] }] } };
    if (url.pathname === '/v1/inputs' && body) {
      sent = { ...body, messageId: 'echo', sessionId: body.id, state: 'sent', delivery: 'sent' };
      finalTime = Date.now();
      events.push({ kind: 'user_message', seq: 0, position: 0, time: finalTime - 1, messageId: 'echo', turnId: 'echo', inputId: body.id, inputDelivery: 'confirmed' },
        { kind: 'assistant_message', seq: 1, position: 1, time: finalTime, messageId: 'answer', final: true, message: { text: 'FAST OK' } });
      return { status: 202, body: { input: sent } };
    }
    if (url.pathname === '/v1/inputs') return { body: { inputs: sent ? [sent] : [] } };
    if (url.pathname.endsWith('/events')) return { body: { events: events.filter(e => e.seq >= Number(url.searchParams.get('from'))), nextFrom: events.length } };
    if (url.pathname.startsWith('/v1/sessions/')) {
      const activeTurnId = url.searchParams.has('live') && ++liveReads === 1 ? 'still-running' : null;
      return { body: { session: { activeTurnId, lastAssistantFinalAt: finalTime, contextTokens: 10 }, live: { activeTurnId, blocked: '', recovery: [] } } };
    }
  } });
  const start = Date.now();
  assert.equal((await h.prompt('quick')).result?.stopReason, 'end_turn');
  assert.ok(liveReads >= 3, 'must observe active and then two settled snapshots');
  assert.ok(Date.now() - start >= 2000);
  assert.equal(h.chunks().join(''), 'FAST OK');
});

test('unowned final is not adopted from a later user input or another agent', () => {
  const journal = new DirectJournal();
  journal.add([{ kind: 'user_message', seq: 0, position: 0, messageId: 'u', turnId: 'u', inputId: 'i', inputDelivery: 'confirmed' },
    { kind: 'assistant_message', seq: 1, position: 1, agent: 'worker', final: true, message: { text: 'unrelated' } }]);
  assert.equal(journal.match({ id: 'i' }).orphanFinal, undefined);
  journal.add([{ kind: 'user_message', seq: 2, position: 2, messageId: 'later', turnId: 'later' },
    { kind: 'assistant_message', seq: 3, position: 3, final: true, message: { text: 'another prompt' } }]);
  assert.equal(journal.match({ id: 'i' }).orphanFinal, undefined);
});

test('ACP follows a stopped turn through the matching CoS handoff without a new T3 session', async t => {
  const stateDir = mkdtempSync(path.join(tmpdir(), 'cos-compaction-'));
  let stopped;
  const api = directAPI((input, count) => count === 1 ? undefined : 'follow-up OK', { onInput(input, { append, turnId }) {
    if (stopped) return;
    stopped = true;
    append({ kind: 'assistant_message', turnId, messageId: 'partial', final: false, message: { text: 'Before compact.' } });
    append({ kind: 'turn_end', turnId, outcome: 'stopped' });
    setTimeout(() => {
      append({ kind: 'user_message', messageId: 'handoff-user', message: { text: '[[CLF-HANDOFF:matching-token]]' } });
      append({ kind: 'turn_start', turnId: 'internal-handoff' });
      append({ kind: 'assistant_message', turnId: 'internal-handoff', messageId: 'handoff-answer', final: true, message: { text: 'PRIVATE HANDOFF' } });
      append({ kind: 'turn_end', turnId: 'internal-handoff', outcome: 'completed' });
      append({ kind: 'handoff', handoffId: 'committed-handoff', reason: 'compact and resume' });
      append({ kind: 'user_message', messageId: 'resume-user', message: { text: '[[CLF-RESUME:matching-token]]' } });
      append({ kind: 'turn_start', turnId: 'continued-turn' });
      append({ kind: 'assistant_message', turnId: 'continued-turn', messageId: 'resumed-answer', final: true, message: { text: 'After compact.' } });
      append({ kind: 'turn_end', turnId: 'continued-turn', outcome: 'completed' });
    }, 80);
  }, contextTokens: 41000 });
  const a = await harness(t, { serve: api.serve, stream: api.stream, stateDir, config: { sessions: { limitTokens: 533333 }, compaction: { auto: true, autoTokens: 400000 } } });
  assert.equal((await a.prompt('continue task')).result?.stopReason, 'end_turn');
  assert.match(a.chunks().join(''), /Before compact\.[\s\S]*After compact\./);
  assert.ok(!a.chunks().join('').includes('PRIVATE HANDOFF'));
  assert.ok(a.updates().some(u => u.sessionUpdate === 'usage_update' && u.size === 533333 && u._meta.autoCompactThreshold === 400000));
  assert.equal((await a.prompt('next prompt')).result?.stopReason, 'end_turn');
  assert.equal(api.inputs[0].sessionId, api.inputs[1].sessionId);
  const sid = api.inputs[0].sessionId;
  const b = await harness(t, { serve: api.serve, stateDir, resumeId: a.sessionId, beforeSetup(dir) {
    const meta = path.join(dir, 'sessions', sid); mkdirSync(meta, { recursive: true });
    writeFileSync(path.join(meta, 'meta.json'), JSON.stringify({ id: sid, lastCommittedResumeHandoffId: 'committed-handoff' }));
  } });
  assert.ok(b.updates().some(u => u.sessionUpdate === 'compaction_update' && u.status === 'completed' && u.compactionId === 'committed-handoff'));
  assert.equal((await b.prompt('after restart')).result?.stopReason, 'end_turn');
  assert.equal(b.updates().filter(u => u.sessionUpdate === 'compaction_update').length, 1);
  assert.equal(api.inputs[2].sessionId, sid);
});

test('two ACP processes cannot submit to the same logical session concurrently and stale state refreshes', { timeout: 15000 }, async t => {
  const stateDir = path.join(mkdtempSync(path.join(tmpdir(), 'cos-lease-')), 'sessions');
  let begin, complete;
  const started = new Promise(resolve => begin = resolve);
  const api = directAPI((_, count) => count === 1 ? undefined : 'second', { onInput(_, { append, turnId }) {
    if (complete) return;
    complete = () => { append({ kind: 'assistant_message', turnId, final: true, message: { text: 'first' } }); append({ kind: 'turn_end', turnId, outcome: 'completed' }); };
    begin();
  } });
  const a = await harness(t, { serve: api.serve, stream: api.stream, stateDir });
  const b = await harness(t, { serve: api.serve, stream: api.stream, stateDir, resumeId: a.sessionId });
  const first = a.prompt('one'); await started;
  const rejected = await b.prompt('two');
  assert.match(rejected.error?.message ?? '', /owned by another active process/);
  assert.equal(api.inputs.length, 1);
  complete(); assert.equal((await first).result?.stopReason, 'end_turn');
  assert.equal((await b.prompt('two')).result?.stopReason, 'end_turn');
  assert.equal(api.inputs.length, 2);
  assert.equal(api.inputs[1].sessionId, api.inputs[0].sessionId);
  assert.equal(b.chunks().join(''), 'second');
});

test('restart during chained compactions preserves original pending input and all continuation segments', { timeout: 15000 }, async t => {
  const stateDir = path.join(mkdtempSync(path.join(tmpdir(), 'cos-chain-')), 'sessions');
  let began, chain;
  const started = new Promise(resolve => began = resolve);
  const api = directAPI(() => undefined, { onInput(_, { append, turnId }) {
    chain = append;
    append({ kind: 'assistant_message', turnId, final: false, messageId: 'one', message: { text: 'Segment one' } });
    append({ kind: 'turn_end', turnId, outcome: 'stopped' });
    append({ kind: 'user_message', messageId: 'h1', message: { text: '[[CLF-HANDOFF:token-one]]' } });
    append({ kind: 'turn_start', turnId: 'brief1' }); began();
  } });
  const a = await harness(t, { serve: api.serve, stream: api.stream, stateDir });
  a.prompt('continue twice'); await started;
  const exited = a.exit(); a.kill(); await exited;
  const append = chain;
  append({ kind: 'assistant_message', turnId: 'brief1', final: true, message: { text: 'INTERNAL ONE' } });
  append({ kind: 'turn_end', turnId: 'brief1', outcome: 'completed' });
  append({ kind: 'handoff', reason: 'compact and resume', handoffId: 'first' });
  append({ kind: 'user_message', messageId: 'r1', message: { text: '[[CLF-RESUME:token-one]]' } });
  append({ kind: 'turn_start', turnId: 'middle' });
  append({ kind: 'assistant_message', turnId: 'middle', final: false, messageId: 'two', message: { text: 'Segment two' } });
  append({ kind: 'turn_end', turnId: 'middle', outcome: 'stopped' });
  append({ kind: 'user_message', agent: 'worker-1', messageId: 'worker-user', message: { text: 'Unrelated child work' } });
  append({ kind: 'user_message', messageId: 'h2', message: { text: '[[CLF-HANDOFF:token-two]]' } });
  append({ kind: 'turn_start', turnId: 'brief2' });
  append({ kind: 'assistant_message', turnId: 'brief2', final: true, message: { text: 'INTERNAL TWO' } });
  append({ kind: 'turn_end', turnId: 'brief2', outcome: 'completed' });
  append({ kind: 'handoff', reason: 'compact and resume', handoffId: 'second' });
  append({ kind: 'user_message', messageId: 'r2', message: { text: '[[CLF-RESUME:token-two]]' } });
  append({ kind: 'turn_start', turnId: 'last' });
  append({ kind: 'assistant_message', turnId: 'last', final: true, messageId: 'three', message: { text: 'Segment three' } });
  append({ kind: 'turn_end', turnId: 'last', outcome: 'completed' });
  const b = await harness(t, { serve: api.serve, stream: api.stream, stateDir, resumeId: a.sessionId });
  assert.equal((await b.prompt('continue twice')).result?.stopReason, 'end_turn');
  assert.equal(api.inputs.length, 1);
  assert.match(b.chunks().join(''), /Segment one[\s\S]*Segment two[\s\S]*Segment three/);
  assert.ok(!b.chunks().join('').includes('INTERNAL'));
  const persisted = JSON.parse(readFileSync(path.join(stateDir, a.sessionId + '.json'), 'utf8'));
  assert.equal(persisted.pendingInput, null);
  assert.equal(persisted.directId, api.inputs[0].sessionId);
});

test('subsequent prompt waits through superseded conversation and busy compaction without duplicate submission', { timeout: 12000 }, async t => {
  const api = directAPI(() => 'OK');
  let phase = 0;
  const h = await harness(t, { serve(url, body) {
    if (url.searchParams.has('live') && url.pathname.startsWith('/v1/sessions/') && api.inputs.length === 1) {
      phase++;
      const session = { id: api.inputs[0].sessionId, contextTokens: phase < 3 ? 401000 : 39000 };
      return { body: { session, live: phase === 1 ? null : { job: { busy: phase === 2 }, activeTurnId: null } } };
    }
    return api.serve(url, body);
  } });
  assert.equal((await h.prompt('first')).result?.stopReason, 'end_turn');
  const second = h.prompt('after compaction');
  await new Promise(resolve => setTimeout(resolve, 350));
  assert.equal(api.inputs.length, 1);
  assert.equal((await second).result?.stopReason, 'end_turn');
  assert.ok(phase >= 3);
  assert.equal(api.inputs.length, 2);
  assert.equal(api.inputs[0].sessionId, api.inputs[1].sessionId);
});

test('buffered automation retains pre-compaction text and settles a boundaryless successor', { timeout: 10000 }, async t => {
  let finalTime;
  const api = directAPI(() => undefined, { onInput(_, { append, turnId }) {
    append({ kind: 'assistant_message', turnId, messageId: 'before', final: false, message: { text: 'Before reset' } });
    append({ kind: 'turn_end', turnId, outcome: 'stopped' });
    append({ kind: 'user_message', messageId: 'h', message: { text: '[[CLF-HANDOFF:buffered]]' } });
    append({ kind: 'turn_start', turnId: 'brief' });
    append({ kind: 'assistant_message', turnId: 'brief', final: true, message: { text: 'INTERNAL' } });
    append({ kind: 'turn_end', turnId: 'brief', outcome: 'completed' });
    append({ kind: 'handoff', reason: 'compact and resume' });
    finalTime = Date.now();
    append({ kind: 'user_message', messageId: 'r', turnId: 'r', time: finalTime - 1, message: { text: '[[CLF-RESUME:buffered]]' } });
    append({ kind: 'assistant_message', messageId: 'after', time: finalTime, final: true, message: { text: 'COS_LOOP_BLOCKED\nAfter reset' } });
  } });
  const h = await harness(t, { stream: api.stream, serve(url, body) {
    if (url.searchParams.has('live') && url.pathname.startsWith('/v1/sessions/')) return { body: { session: { activeTurnId: null, lastAssistantFinalAt: finalTime }, live: { activeTurnId: null, recovery: [] } } };
    return api.serve(url, body);
  } });
  assert.equal((await h.prompt('/loop task')).result?.stopReason, 'end_turn');
  assert.equal(h.chunks().join('').trim(), 'Before reset\n\nAfter reset');
  assert.equal(api.inputs.length, 1);
});

test('Stop targets the resumed generation instead of a superseded compaction turn', { timeout: 10000 }, async t => {
  let resume, started;
  const ready = new Promise(resolve => started = resolve);
  const api = directAPI(() => undefined, { onInput(_, { append, turnId }) {
    append({ kind: 'turn_end', turnId, outcome: 'stopped' });
    append({ kind: 'user_message', messageId: 'h', message: { text: '[[CLF-HANDOFF:stop-chain]]' } });
    append({ kind: 'turn_start', turnId: 'brief' });
    append({ kind: 'turn_end', turnId: 'brief', outcome: 'completed' });
    resume = () => {
      append({ kind: 'handoff', reason: 'compact and resume' });
      append({ kind: 'user_message', messageId: 'r', message: { text: '[[CLF-RESUME:stop-chain]]' } });
      append({ kind: 'turn_start', turnId: 'successor' });
    };
    started();
  } });
  let resumed = false;
  const h = await harness(t, { stream: api.stream, env: { COS_ACP_DIRECT_POLL_MS: '50' }, serve(url, body) {
    if (url.searchParams.has('live') && url.pathname.startsWith('/v1/sessions/')) {
      const activeTurnId = api.stops.length ? null : resumed ? 'successor' : null;
      return { body: { session: { activeTurnId }, live: { activeTurnId, job: { busy: !api.stops.length }, recovery: [] } } };
    }
    return api.serve(url, body);
  } });
  const prompt = h.prompt('stop after compaction'); await ready;
  h.cancel();
  await new Promise(resolve => setTimeout(resolve, 300));
  resumed = true; resume();
  assert.equal((await prompt).result?.stopReason, 'cancelled');
  assert.deepEqual(api.stops, ['successor']);
  assert.equal(api.inputs.length, 1);
  assert.equal(JSON.parse(readFileSync(path.join(h.dir, 'state', h.sessionId + '.json'), 'utf8')).pendingInput, null);
});

test('idle usage emits a committed compaction reset instead of lifetime token total', { timeout: 10000 }, async t => {
  const api = directAPI(() => 'OK', { contextTokens: 401000 });
  let compacted = false;
  const h = await harness(t, { env: { COS_ACP_IDLE_USAGE_MS: '500' }, config: { sessions: { limitTokens: 533333 }, compaction: { auto: true, autoTokens: 400000 } }, serve(url, body) {
    if (compacted && url.pathname.startsWith('/v1/sessions/') && !url.pathname.endsWith('/events'))
      return { body: { session: { conversationId: 'old', contextTokens: 401000, estimatedTokens: 445000 } } };
    return api.serve(url, body);
  } });
  assert.equal((await h.prompt('first')).result?.stopReason, 'end_turn');
  const sid = api.inputs[0].sessionId;
  const metaDir = path.join(h.dir, 'sessions', sid);
  mkdirSync(metaDir, { recursive: true });
  compacted = true;
  writeFileSync(path.join(metaDir, 'meta.json'), JSON.stringify({ id: sid, conversationId: 'new', chatIds: ['old', 'new'], contextTokens: 44000, estimatedTokens: 445000, lastCommittedResumeHandoffId: 'idle-compact' }));
  const until = Date.now() + 5000;
  while (!h.updates().some(u => u.sessionUpdate === 'usage_update' && u.used === 44000) && Date.now() < until) await new Promise(r => setTimeout(r, 100));
  assert.ok(h.updates().some(u => u.sessionUpdate === 'usage_update' && u.used === 44000 && u.size === 533333 && u._meta.estimated));
  assert.ok(h.updates().some(u => u.sessionUpdate === 'compaction_update' && u.compactionId === 'idle-compact'));
  assert.ok(!h.updates().some(u => u.sessionUpdate === 'usage_update' && u.used === 445000));
  const resetIndex = h.updates().findIndex(u => u.sessionUpdate === 'compaction_update');
  assert.ok(!h.updates().slice(resetIndex).some(u => u.sessionUpdate === 'usage_update' && u.used === 401000));
  assert.equal(api.inputs.length, 1);
});

test('native tool crash ledger recovers uncertain status without storing or replaying arguments', async () => {
  const root = mkdtempSync(path.join(tmpdir(), 'cos-tool-ledger-'));
  const id = randomUUID(), updates = [];
  const a = await openToolLedger(root, id, async u => updates.push(u));
  await a.started({ toolCallId: 'call-1', name: 'mcp__t3-code__delegate_task', title: 'Delegate', args: { token: 'never-persist' } });
  await a.started({ toolCallId: 'call-2', name: 'mcp__t3-code__html_render', title: 'Render' });
  await a.finished('call-2', 'completed');
  const file = path.join(root, 'tool-state', id + '.json');
  assert.ok(!readFileSync(file, 'utf8').includes('never-persist'));
  const b = await openToolLedger(root, id, async u => updates.push(u));
  assert.deepEqual(b.recovery.map(x => x.status), ['unknown', 'completed']);
  assert.ok(updates.some(u => u.toolCallId === 'call-1' && u._meta.outcomeUnknown));
  assert.ok(updates.some(u => u.toolCallId === 'call-2' && u.status === 'completed'));
  const count = updates.length;
  const c = await openToolLedger(root, id, async u => updates.push(u));
  assert.deepEqual(c.recovery, b.recovery);
  assert.equal(updates.length, count, 'reconnect does not repeat the recovery notification');
  await assert.rejects(c.acknowledge('another-session-call'), /No recovered native operation/);
  await c.acknowledge('call-1');
  const d = await openToolLedger(root, id, async u => updates.push(u));
  assert.deepEqual(d.recovery.map(x => x.toolCallId), ['call-2']);
  await d.acknowledge('call-2');
  assert.deepEqual(JSON.parse(readFileSync(file, 'utf8')), []);
});

test('telemetry redacts secret fields and their JSON text duplicates without changing actual tool data', () => {
  const raw = { structuredContent: { secretRef: 'one-use-value', safe: 7, api_key: 'secret-key' }, content: [{ type: 'text', text: '{"access_token":"private-token","value":42}' }] };
  const sanitized = safeTelemetry(raw);
  assert.equal(sanitized.structuredContent.secretRef, '[redacted]');
  assert.equal(sanitized.structuredContent.safe, 7);
  assert.equal(JSON.parse(sanitized.content[0].text).access_token, '[redacted]');
  assert.equal(raw.structuredContent.secretRef, 'one-use-value');
  assert.ok(!JSON.stringify(sanitized).includes('secret-key'));
});

test('ACP transport EOF leaves a delivered prompt recoverable instead of issuing Stop', { timeout: 10000 }, async t => {
  const stateDir = path.join(mkdtempSync(path.join(tmpdir(), 'cos-eof-')), 'sessions');
  let begin;
  const started = new Promise(resolve => begin = resolve);
  const api = directAPI(() => undefined, { onInput(_, turn) { begin(turn); } });
  const a = await harness(t, { serve: api.serve, stream: api.stream, stateDir });
  a.prompt('continue after disconnect');
  const { append, turnId } = await started;
  const exited = a.exit(); a.disconnect(); await exited;
  assert.deepEqual(api.stops, []);
  append({ kind: 'assistant_message', turnId, final: true, message: { text: 'EOF recovered' } });
  append({ kind: 'turn_end', turnId, outcome: 'completed' });
  const b = await harness(t, { serve: api.serve, stream: api.stream, stateDir, resumeId: a.sessionId });
  assert.equal((await b.prompt('continue after disconnect')).result?.stopReason, 'end_turn');
  assert.equal(api.inputs.length, 1);
  assert.equal(b.chunks().join(''), 'EOF recovered');
});

test('RPC request cancellation is not an explicit session Stop', { timeout: 10000 }, async t => {
  let begin;
  const started = new Promise(resolve => begin = resolve);
  const api = directAPI(() => undefined, { onInput(_, turn) { begin(turn); } });
  const h = await harness(t, { serve: api.serve, stream: api.stream });
  const prompt = h.prompt('preserve valid generation when client stops waiting');
  const { append, turnId } = await started;
  h.cancelRequest();
  await prompt;
  assert.deepEqual(api.stops, []);
  const file = path.join(h.dir, 'state', h.sessionId + '.json');
  assert.equal(JSON.parse(readFileSync(file, 'utf8')).pendingInput?.id, api.inputs[0].id);
  append({ kind: 'assistant_message', turnId, final: true, message: { text: 'Still valid' } });
  append({ kind: 'turn_end', turnId, outcome: 'completed' });
  assert.equal((await h.prompt('preserve valid generation when client stops waiting')).result?.stopReason, 'end_turn');
  assert.equal(api.inputs.length, 1);
  assert.equal(h.chunks().join(''), 'Still valid');
});

test('delivered-session remap resets the persisted journal cursor before restart', { timeout: 10000 }, async t => {
  const stateDir = path.join(mkdtempSync(path.join(tmpdir(), 'cos-remap-')), 'sessions');
  const old = randomUUID(), successor = randomUUID();
  let sent, events = [], delivered = false;
  const serve = (url, body) => {
    if (url.pathname === '/v1/models') return { body: { state: 'ready', models: [{ id: 'gpt-a', label: 'GPT A', efforts: ['high'] }] } };
    if (url.pathname === '/v1/inputs' && body) { sent = { ...body, state: 'sent', delivery: 'sent', sessionId: old, deliveredSessionId: successor, messageId: 'echo' }; return { status: 202, body: { input: sent } }; }
    if (url.pathname === '/v1/inputs') return { body: { inputs: sent ? [sent] : [] } };
    if (url.pathname.endsWith('/events')) return { body: { events: url.pathname.includes(successor) ? events.filter(e => e.seq >= Number(url.searchParams.get('from'))) : [], nextFrom: url.pathname.includes(successor) ? events.length : 0 } };
    if (url.pathname.startsWith('/v1/sessions/')) return { body: { session: { contextTokens: 50 }, live: { activeTurnId: null } } };
  };
  const a = await harness(t, { serve, stateDir });
  const stateFile = path.join(stateDir, a.sessionId + '.json');
  const state = JSON.parse(readFileSync(stateFile, 'utf8'));
  state.directId = old; state.cursor = 9000;
  writeFileSync(stateFile, JSON.stringify(state));
  a.prompt('remapped pending');
  const until = Date.now() + 5000;
  while (Date.now() < until) {
    const p = JSON.parse(readFileSync(stateFile, 'utf8')).pendingInput;
    if (p?.accepted && p.sessionId === successor) { assert.equal(p.from, 0); delivered = true; break; }
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  assert.ok(delivered);
  const exited = a.exit(); a.kill(); await exited;
  events = [{ kind: 'user_message', seq: 0, position: 0, inputId: sent.id, inputDelivery: 'confirmed', messageId: 'echo' },
    { kind: 'turn_start', seq: 1, position: 1, turnId: 'new-turn' },
    { kind: 'assistant_message', seq: 2, position: 2, turnId: 'new-turn', final: true, message: { text: 'remap recovered' } },
    { kind: 'turn_end', seq: 3, position: 3, turnId: 'new-turn', outcome: 'completed' }];
  const b = await harness(t, { serve, stateDir, resumeId: a.sessionId });
  assert.equal((await b.prompt('remapped pending')).result?.stopReason, 'end_turn');
  assert.equal(b.chunks().join(''), 'remap recovered');
  assert.equal(JSON.parse(readFileSync(stateFile, 'utf8')).directId, successor);
});

test('CoS confirmed first chat opened but never delivered recovers into that chat, not a second chat', async t => {
  const posts = [], events = [];
  let receipt;
  const h = await harness(t, { serve(url, body) {
    if (url.pathname === '/v1/models') return { body: { state: 'ready', models: [{ id: 'gpt-a', label: 'GPT A', efforts: ['high'] }] } };
    if (url.pathname === '/v1/inputs' && body) {
      posts.push(body);
      if (posts.length === 1) return { status: 409, body: { error: 'not_delivered' } };
      assert.equal(body.sessionId, posts[0].id);
      assert.notEqual(body.id, posts[0].id);
      assert.equal(body.text, posts[0].text);
      receipt = { ...body, state: 'sent', delivery: 'sent', messageId: 'confirmed' };
      events.push({ kind: 'user_message', seq: 0, position: 0, inputId: body.id, inputDelivery: 'confirmed', messageId: 'confirmed' },
        { kind: 'turn_start', seq: 1, position: 1, turnId: 'turn' },
        { kind: 'assistant_message', seq: 2, position: 2, turnId: 'turn', final: true, message: { text: 'Recovered opened chat' } },
        { kind: 'turn_end', seq: 3, position: 3, turnId: 'turn', outcome: 'completed' });
      return { status: 202, body: { input: receipt } };
    }
    if (url.pathname === '/v1/inputs') return { body: { inputs: receipt ? [receipt] : [] } };
    if (url.pathname.endsWith('/events')) return { body: { events: events.filter(e => e.seq >= Number(url.searchParams.get('from'))), nextFrom: events.length } };
    if (url.pathname.startsWith('/v1/sessions/')) return { body: { session: { id: posts[0]?.id, conversationId: 'already-opened', userMessages: receipt ? 1 : 0, activeTurnId: null, contextTokens: 10 }, live: { activeTurnId: null, recovery: [] } } };
  } });
  assert.equal((await h.prompt('first chat')).result?.stopReason, 'end_turn');
  assert.equal(posts.length, 2);
  assert.equal(h.chunks().join(''), 'Recovered opened chat');
});

test('streamable HTTP MCP preserves session headers, SSE result and image artifact, with sanitized telemetry', { timeout: 10000 }, async t => {
  const calls = [], updates = [], dir = mkdtempSync(path.join(tmpdir(), 'cos-http-mcp-'));
  const png = 'iVBORw0KGgo=';
  const server = http.createServer(async (req, res) => {
    assert.equal(req.headers.authorization, 'Bearer test-only-header');
    if (req.method === 'DELETE') { res.statusCode = 204; res.end(); return; }
    let body = ''; for await (const chunk of req) body += chunk;
    const m = JSON.parse(body); calls.push(m);
    if (m.method === 'initialize') {
      res.setHeader('mcp-session-id', 'http-test-session');
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify({ jsonrpc: '2.0', id: m.id, result: { protocolVersion: '2025-11-25', capabilities: { tools: {} }, serverInfo: { name: 'test', version: '1' } } })); return;
    }
    assert.equal(req.headers['mcp-session-id'], 'http-test-session');
    if (m.method === 'notifications/initialized') { res.statusCode = 202; res.end(); return; }
    if (m.method === 'tools/list') {
      res.setHeader('content-type', 'application/json'); res.end(JSON.stringify({ jsonrpc: '2.0', id: m.id, result: { tools: [{ name: 'visual_tool', inputSchema: { type: 'object' } }] } })); return;
    }
    assert.equal(m.params.arguments.secretRef, 'reference-for-tool-only');
    res.setHeader('content-type', 'text/event-stream');
    const result = { structuredContent: { width: 320, secretRef: 'reference-returned' }, content: [{ type: 'image', mimeType: 'image/png', data: png }] };
    res.end('data: ' + JSON.stringify({ jsonrpc: '2.0', id: m.id, result }) + '\n\n');
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => server.close());
  const controller = new AbortController();
  const relay = await createToolRelay(randomUUID(), [{ name: 'http-test', type: 'http', url: 'http://127.0.0.1:' + server.address().port, headers: [{ name: 'authorization', value: 'Bearer test-only-header' }] }], dir, controller.signal, dir, { notify: async u => updates.push(u) });
  t.after(() => relay.close());
  const script = path.join(import.meta.dirname, 't3-tool.mjs');
  async function cli(action, ...args) {
    const p = spawn(process.execPath, [script, relay.address, action, ...args], { stdio: ['pipe', 'pipe', 'pipe'] });
    let stdout = '', stderr = ''; p.stdout.on('data', x => stdout += x); p.stderr.on('data', x => stderr += x);
    p.stdin.end('{"secretRef":"reference-for-tool-only"}'); const [code] = await once(p, 'close');
    assert.equal(code, 0, stderr); return JSON.parse(stdout);
  }
  assert.equal((await cli('list', 'http-test'))[0].name, 'visual_tool');
  const result = await cli('call', 'http-test', 'visual_tool');
  assert.equal(result.structuredContent.secretRef, 'reference-returned');
  const file = result.content[0].text.match(/MCP image result: (.+?)\. Open/)[1];
  assert.equal(readFileSync(file).toString('base64'), png);
  assert.ok(!JSON.stringify(updates).includes('reference-for-tool-only'));
  assert.ok(!JSON.stringify(updates).includes('reference-returned'));
  assert.equal(calls.filter(x => x.method === 'tools/call').length, 1);
  await relay.close();
});

test('provider-switch handoff exceeding the CoS input cap is preserved verbatim in a local payload', async t => {
  const api = directAPI(() => 'OK');
  const a = await harness(t, { serve: api.serve });
  const handoff = 'Context handoff (full_thread_summary):\n' + 'History. '.repeat(8000) + '\nActual user task.';
  assert.equal((await a.prompt(handoff)).result?.stopReason, 'end_turn');
  const file = api.inputs[0].text.match(/Read the local text file (.+?) in full/)[1];
  assert.equal(readFileSync(file, 'utf8'), handoff);
  assert.ok(api.inputs[0].text.length < 64000);
  assert.equal((await a.promptBlocks([{ type: 'image', mimeType: 'image/png', data: 'iVBORw0KGgo=' }])).result?.stopReason, 'end_turn');
  const image = api.inputs[1].text.match(/Attached image: (.+?)\. Open/)[1];
  assert.equal(readFileSync(image).toString('base64'), 'iVBORw0KGgo=');
});

test('ACP relays declared T3 MCP server tools to the model terminal with credentials kept local', { timeout: 15000 }, async t => {
  const fakeServer = `import readline from 'node:readline';
  for await (const line of readline.createInterface({ input: process.stdin })) {
    const m = JSON.parse(line); if (m.id === undefined) continue;
    const result = m.method === 'initialize' ? { protocolVersion: '2025-11-25', capabilities: { tools: {} }, serverInfo: { name: 't3-test', version: '1' } }
      : m.method === 'tools/list' ? { tools: [{ name: 'orchestrator_capabilities', description: 'List providers', inputSchema: { type: 'object' } }] }
      : { content: [{ type: 'text', text: process.env.TEST_LOCAL_AUTH === 'test-only-secret' ? 'T3 tool worked' : 'missing local auth' }] };
    console.log(JSON.stringify({ jsonrpc: '2.0', id: m.id, result }));
  }`;
  let deliver;
  const inputReady = new Promise(r => deliver = r);
  let complete;
  const api = directAPI(() => undefined, { onInput(input, { append, turnId }) {
    complete = () => {
      append({ kind: 'assistant_message', turnId, messageId: 'done', final: true, message: { text: 'OK' } });
      append({ kind: 'turn_end', turnId, outcome: 'completed' });
    };
    deliver(input);
  } });
  const a = await harness(t, { serve: api.serve, stream: api.stream, mcpServers: [{ name: 't3-code', command: process.execPath,
    args: ['--input-type=module', '-e', fakeServer], env: [{ name: 'TEST_LOCAL_AUTH', value: 'test-only-secret' }] }] });
  const pending = a.prompt('use T3 tools');
  const input = await inputReady;
  assert.ok(input.text.includes('<cos_acp_tools>'));
  assert.ok(!input.text.includes('test-only-secret'));
  const match = input.text.match(/Discover: node '([^']+)' '([^']+)' list t3-code/);
  assert.ok(match);
  const [, script, socket] = match;
  async function cli(action, ...args) {
    const p = spawn(process.execPath, [script, socket, action, ...args], { stdio: ['pipe', 'pipe', 'pipe'] });
    let stdout = '', stderr = '';
    p.stdout.on('data', x => stdout += x); p.stderr.on('data', x => stderr += x);
    p.stdin.end('{}');
    const [code] = await once(p, 'close');
    return { code, stdout, stderr };
  }
  assert.deepEqual(JSON.parse((await cli('servers')).stdout), ['t3-code']);
  assert.equal(JSON.parse((await cli('list', 't3-code')).stdout)[0].name, 'orchestrator_capabilities');
  assert.equal(JSON.parse((await cli('schema', 't3-code', 'orchestrator_capabilities')).stdout).inputSchema.type, 'object');
  assert.equal(JSON.parse((await cli('call', 't3-code', 'orchestrator_capabilities')).stdout).content[0].text, 'T3 tool worked');
  assert.notEqual((await cli('call', 'not-declared', 'orchestrator_capabilities')).code, 0);
  complete();
  assert.equal((await pending).result?.stopReason, 'end_turn');
  assert.notEqual((await cli('servers')).code, 0);
});

test('T3 ACP-native MCP transport negotiates, paginates, invokes and reports native tool items', { timeout: 15000 }, async t => {
  let inputReady, complete;
  const ready = new Promise(resolve => inputReady = resolve);
  const api = directAPI(() => undefined, { onInput(input, { append, turnId }) {
    complete = () => { append({ kind: 'assistant_message', turnId, messageId: 'done', final: true, message: { text: 'Native OK' } }); append({ kind: 'turn_end', turnId, outcome: 'completed' }); };
    inputReady(input);
  } });
  const observed = [];
  const h = await harness(t, { serve: api.serve, stream: api.stream, mcpServers: [{ type: 'acp', name: 't3-code', serverId: 't3-code' }], clientRequest(m) {
    observed.push(m);
    if (m.method === 'mcp/connect') { assert.equal(m.params.serverId, 't3-code'); return { connectionId: 'native-connection' }; }
    if (m.method === 'mcp/disconnect') { assert.equal(m.params.connectionId, 'native-connection'); return {}; }
    if (m.method !== 'mcp/message') return undefined;
    const { connectionId, method, params } = m.params;
    assert.equal(connectionId, 'native-connection');
    if (method === 'initialize') return { protocolVersion: '2025-11-25', capabilities: { tools: {} }, serverInfo: { name: 'T3', version: '1' } };
    if (method === 'tools/list') return params?.cursor ? { tools: [{ name: 'orchestrator_capabilities', inputSchema: { type: 'object' } }] } : { tools: [{ name: 'other', inputSchema: { type: 'object' } }], nextCursor: 'page-2' };
    if (method === 'resources/list') return { resources: [{ uri: 'skill://test', name: 'Test skill' }] };
    if (method === 'resources/read') return { contents: [{ uri: params.uri, text: '# Test skill' }] };
    if (method === 'resources/templates/list') return { resourceTemplates: [{ uriTemplate: 'skill://{name}', name: 'Skill' }] };
    if (method === 'prompts/list') return { prompts: [{ name: 'test-prompt' }] };
    if (method === 'prompts/get') return { messages: [{ role: 'user', content: { type: 'text', text: 'Use the prompt' } }] };
    if (method === 'tools/call') {
      if (params.name === 't3_thread_send') return { structuredContent: { mode: params.arguments.mode } };
      assert.deepEqual(params, { name: 'orchestrator_capabilities', arguments: { example: true } });
      return { content: [{ type: 'text', text: 'actual native result' }], isError: false, structuredContent: { ok: true } };
    }
  } });
  assert.equal(h.init.agentCapabilities.mcpCapabilities.acp, true);
  const pending = h.prompt('native tools');
  const input = await ready;
  const [, script, socket] = input.text.match(/Discover: node '([^']+)' '([^']+)' list t3-code/);
  async function cli(action, ...args) {
    const input = typeof args.at(-1) === 'object' ? args.pop() : { example: true };
    const p = spawn(process.execPath, [script, socket, action, ...args], { stdio: ['pipe', 'pipe', 'pipe'] });
    let stdout = '', stderr = ''; p.stdout.on('data', x => stdout += x); p.stderr.on('data', x => stderr += x);
    p.stdin.end(JSON.stringify(input)); const [code] = await once(p, 'close');
    assert.equal(code, 0, stderr); return JSON.parse(stdout);
  }
  assert.deepEqual((await cli('list', 't3-code')).map(x => x.name), ['other', 'orchestrator_capabilities']);
  assert.equal((await cli('schema', 't3-code', 'orchestrator_capabilities')).inputSchema.type, 'object');
  assert.deepEqual((await cli('call', 't3-code', 'orchestrator_capabilities')).structuredContent, { ok: true });
  for (const [message, mode, expected] of [['/goal Finish', undefined, 'queue'], ['/loop Keep going', 'auto', 'queue'], ['/goal Finish', 'restart', 'restart'], ['ordinary steering', 'auto', 'auto']]) {
    const result = await cli('call', 't3-code', 't3_thread_send', { threadId: 'thread-fixture', message, mode });
    assert.equal(result.structuredContent.mode, expected);
  }
  assert.equal((await cli('resources', 't3-code'))[0].uri, 'skill://test');
  assert.equal((await cli('read-resource', 't3-code', 'skill://test')).contents[0].text, '# Test skill');
  assert.equal((await cli('resource-templates', 't3-code'))[0].uriTemplate, 'skill://{name}');
  assert.equal((await cli('prompts', 't3-code'))[0].name, 'test-prompt');
  assert.equal((await cli('get-prompt', 't3-code', 'test-prompt')).messages[0].content.text, 'Use the prompt');
  assert.ok(h.updates().some(u => u.sessionUpdate === 'tool_call' && u.name === 'mcp__t3-code__orchestrator_capabilities' && u.status === 'in_progress'));
  assert.ok(h.updates().some(u => u.sessionUpdate === 'tool_call_update' && u.status === 'completed' && u.rawOutput?.structuredContent?.ok));
  complete();
  assert.equal((await pending).result?.stopReason, 'end_turn');
  assert.equal(observed.filter(m => m.method === 'mcp/connect').length, 1);
  assert.ok(observed.some(m => m.params?.method === 'notifications/initialized'));
});

test('SSE delivers partial chunks before completion and late final without duplicate text', { timeout: 10000 }, async t => {
  let started;
  const ready = new Promise(r => { started = r; });
  const api = directAPI(() => undefined, { contextTokens: 12345, onInput: (_, turn) => started(turn) });
  const h = await harness(t, { serve: api.serve, stream: api.stream, env: { COS_ACP_DIRECT_POLL_MS: '2000', COS_ACP_CONTEXT_WINDOW: '128000' } });
  const result = h.prompt('stream');
  const { append, turnId } = await ready;
  const partial = append({ kind: 'assistant_message', turnId, messageId: 'reply', final: false, message: { text: 'Hel' } });
  const deadline = Date.now() + 1500;
  while (!h.chunks().length && Date.now() < deadline) await new Promise(r => setTimeout(r, 20));
  assert.equal(h.chunks().join(''), 'Hel', 'partial update must arrive before the fallback poll');
  append({ kind: 'tool_call', turnId, tool: { callId: 'tool-1', name: 'read', outcome: 'ok' } });
  append({ kind: 'turn_end', turnId, outcome: 'completed' });
  append({ kind: 'assistant_message', turnId, messageId: 'reply', position: partial.position, final: true, message: { text: 'Hello' } });
  assert.equal((await result).result?.stopReason, 'end_turn');
  assert.deepEqual(h.chunks(), ['Hel', 'lo']);
  assert.ok(h.updates().some(u => u.sessionUpdate === 'tool_call' && u.status === 'completed'));
  assert.ok(h.updates().some(u => u.sessionUpdate === 'usage_update' && u.used === 12345 && u.size === 128000));
});

test('SSE text is not held behind a slow snapshot or context read', { timeout: 10000 }, async t => {
  let begin, reading, usageReading;
  const started = new Promise(resolve => begin = resolve);
  const snapshotStarted = new Promise(resolve => reading = resolve);
  const usageStarted = new Promise(resolve => usageReading = resolve);
  const api = directAPI(() => undefined, { contextTokens: 12345, onInput: (_, turn) => begin(turn) });
  const h = await harness(t, { stream: api.stream, env: { COS_ACP_DIRECT_POLL_MS: '100' }, async serve(url, body) {
    if (url.pathname.endsWith('/events')) {
      reading();
      await new Promise(resolve => setTimeout(resolve, 1300));
    } else if (url.pathname.startsWith('/v1/sessions/') && !url.searchParams.has('live')) {
      usageReading();
      await new Promise(resolve => setTimeout(resolve, 700));
    }
    return api.serve(url, body);
  } });
  const result = h.prompt('stream without head-of-line blocking');
  const { append, turnId } = await started;
  await snapshotStarted;
  let at = Date.now();
  const first = append({ kind: 'assistant_message', turnId, messageId: 'fast-reply', final: false, message: { text: 'First' } });
  await eventually(() => h.chunks().join('') === 'First', 2500);
  const snapshotDelay = Date.now() - at;
  await usageStarted;
  at = Date.now();
  append({ kind: 'assistant_message', turnId, messageId: 'fast-reply', position: first.position, final: false, message: { text: 'First second' } });
  await eventually(() => h.chunks().join('') === 'First second', 2500);
  const usageDelay = Date.now() - at;
  append({ kind: 'assistant_message', turnId, messageId: 'fast-reply', position: first.position, final: true, message: { text: 'First second final' } });
  append({ kind: 'turn_end', turnId, outcome: 'completed' });
  assert.equal((await result).result?.stopReason, 'end_turn');
  assert.equal(h.chunks().join(''), 'First second final');
  console.log(`SSE forwarding during 1300ms snapshot: ${snapshotDelay}ms; during 700ms context read: ${usageDelay}ms`);
  assert.ok(snapshotDelay < 400, `snapshot blocked SSE: ${snapshotDelay}ms`);
  assert.ok(usageDelay < 400, `context read blocked SSE: ${usageDelay}ms`);
});

test('snapshot fallback finds a late final at an old journal position', { timeout: 10000 }, async t => {
  const api = directAPI(() => undefined, { onInput: (_, { append, turnId }) => {
    const partial = append({ kind: 'assistant_message', turnId, messageId: 'reply', final: false, message: { text: 'First' } });
    append({ kind: 'turn_end', turnId, outcome: 'completed' });
    setTimeout(() => append({ kind: 'assistant_message', turnId, messageId: 'reply', position: partial.position, final: true, message: { text: 'First and last' } }), 80);
  } });
  const h = await harness(t, { serve: api.serve, env: { COS_ACP_DIRECT_POLL_MS: '40' } });
  assert.equal((await h.prompt('poll')).result?.stopReason, 'end_turn');
  assert.equal(h.chunks().join(''), 'First and last');
});

test('reconnecting the same pending prompt adopts the existing CoS input', { timeout: 10000 }, async t => {
  const stateDir = mkdtempSync(path.join(tmpdir(), 'cos-reconnect-'));
  let started;
  const ready = new Promise(r => { started = r; });
  const api = directAPI(() => undefined, { onInput: (_, turn) => started(turn) });
  const a = await harness(t, { serve: api.serve, stateDir });
  a.prompt('recover');
  const { append, turnId } = await ready;
  a.kill();
  append({ kind: 'assistant_message', turnId, final: true, message: { text: 'Recovered' } });
  append({ kind: 'turn_end', turnId, outcome: 'completed' });
  const b = await harness(t, { serve: api.serve, stateDir, resumeId: a.sessionId });
  assert.equal((await b.prompt('recover')).result?.stopReason, 'end_turn');
  assert.equal(b.chunks().join(''), 'Recovered');
  assert.equal(api.inputs.length, 1);
});

test('Goal asks for another turn and ends when the CoS reply confirms completion', async t => {
  const api = directAPI((input, i) => i === 1 ? 'In progress.' : `${input.text.match(/COS_GOAL_DONE_[a-f0-9-]+/)[0]}\nComplete.`);
  const h = await harness(t, { serve: api.serve });
  assert.equal((await h.prompt('/goal Verify the result')).result?.stopReason, 'end_turn');
  assert.equal(api.inputs.length, 2);
  assert.deepEqual(h.chunks(), ['In progress.\n\n', 'Complete.\n\n']);
});

for (const [mode, completedBeforeResume] of [['goal', false], ['goal', true], ['loop', false]]) {
  test(`${mode} handles a ${completedBeforeResume ? 'terminal' : 'nonterminal'} pending reply after reconnect`, { timeout: 10000 }, async t => {
    const stateDir = mkdtempSync(path.join(tmpdir(), 'cos-automation-resume-'));
    const prompt = `/${mode} Continue the work`;
    let firstInput, admitted;
    const ready = new Promise(resolve => { admitted = resolve; });
    const markerOf = input => input.text.match(/COS_GOAL_DONE_[a-f0-9-]{36}/)?.[0];
    const api = directAPI((input, number) => {
      if (number === 1) return;
      assert.match(input.text, /Continue from your last result/);
      assert.equal(markerOf(input), markerOf(firstInput));
      return `${markerOf(input) ?? 'COS_LOOP_BLOCKED'}\nFinished.`;
    }, { onInput: (input, turn) => { firstInput ??= input; admitted(turn); } });

    const a = await harness(t, { serve: api.serve, stateDir });
    void a.prompt(prompt);
    const { append, turnId } = await ready;
    const exited = a.exit();
    a.kill();
    await exited;
    append({ kind: 'assistant_message', turnId, final: true,
      message: { text: completedBeforeResume ? `${markerOf(firstInput)}\nFinished.` : 'Step one.' } });
    append({ kind: 'turn_end', turnId, outcome: 'completed' });

    const b = await harness(t, { serve: api.serve, stateDir, resumeId: a.sessionId });
    assert.equal((await b.prompt(prompt)).result?.stopReason, 'end_turn');
    assert.equal(api.inputs.length, completedBeforeResume ? 1 : 2);
    assert.deepEqual(b.chunks(), completedBeforeResume ? ['Finished.\n\n'] : ['Step one.\n\n', 'Finished.\n\n']);
  });
}

test('T3 Stop stops the current CoS loop turn and prevents another follow-up', async t => {
  let active;
  const started = new Promise(resolve => { active = resolve; });
  const api = directAPI((input, i) => { if (i === 1) return 'Step 1.'; active(); });
  const h = await harness(t, { serve: api.serve });
  const result = h.prompt('/loop Continue the work');
  await started;
  h.cancel();
  assert.equal((await result).result?.stopReason, 'cancelled');
  assert.deepEqual(api.stops, ['turn-2']);
  assert.equal(api.inputs.length, 2);
});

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

test('a turn CoS keeps open while its page runs nothing is stopped and reported', { timeout: 10000 }, async t => {

  const api = directAPI(() => undefined);
  const serve = (url, body) => url.pathname.startsWith('/v1/sessions/') && url.searchParams.has('live') && !url.pathname.endsWith('/stop')
    ? (api.append({ kind: 'progress', turnId: 'turn-1' }), { body: { session: { activeTurnId: 'turn-1' }, live: { activeTurnId: null, stopPending: false, recovery: [] } } })
    : api.serve(url, body);
  const h = await harness(t, { serve, stream: api.stream, env: { COS_ACP_DIRECT_POLL_MS: '50', COS_ACP_STALL_MS: '600' } });
  const reply = await h.prompt('long task');
  assert.match(reply.error?.message ?? '', /did not resume within/);
  assert.deepEqual(api.stops, ['turn-1']);
});
