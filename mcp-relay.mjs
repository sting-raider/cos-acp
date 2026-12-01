import net from 'node:net';
import path from 'node:path';
import os from 'node:os';
import { spawn } from 'node:child_process';
import { promises as fs } from 'node:fs';
import { createInterface } from 'node:readline';
import { createHash, randomUUID } from 'node:crypto';
import pkg from './package.json' with { type: 'json' };

const LIMIT = 16 * 1024 * 1024;
const protocolVersion = '2025-11-25';
const clientInfo = { name: 'cos-acp', version: pkg.version };
const pipeFor = id => process.platform === 'win32' ? '\\\\.\\pipe\\cos-acp-' + id : path.join(os.tmpdir(), 'cos-acp-' + id + '.sock');
const records = entries => Object.fromEntries((entries ?? []).map(({ name, value }) => [name, value]));
const TELEMETRY_LIMIT = 1024 * 1024;
// The tool receives and returns the exact schema data. Only the duplicate
// transcript telemetry is sanitized; secret references remain usable by the
// caller but are not copied into T3's raw tool history by this adapter.
export function safeTelemetry(value, depth = 0) {
  if (depth >= 64) return '[nested telemetry omitted]';
  if (Array.isArray(value)) return value.map(item => safeTelemetry(item, depth + 1));
  if (value && typeof value === 'object') return Object.fromEntries(Object.entries(value).map(([key, item]) => [key,
    /^(?:authorization|proxyauthorization|cookie|setcookie|password|passphrase|token|accesstoken|refreshtoken|apikey|secret|secretref|secretrefs|credential|privatekey|clientsecret|headers)$/i.test(key.replace(/[-_]/g, '')) ? '[redacted]' : safeTelemetry(item, depth + 1)]));
  if (typeof value === 'string') {
    // Several MCP servers duplicate structuredContent in a JSON text block.
    // Redact both copies, preserving the original wire result for the caller.
    if (/^\s*[\[{]/.test(value)) {
      try { return JSON.stringify(safeTelemetry(JSON.parse(value), depth + 1)); } catch { /* ordinary text */ }
    }
    return value.replace(/\bBearer\s+[A-Za-z0-9._~+\/-]{8,}/gi, 'Bearer [redacted]')
      .replace(/\b(?:sk-(?:proj-)?[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9_]{16,}|github_pat_[A-Za-z0-9_]{16,})\b/g, '[redacted]');
  }
  return value;
}

function stdioClient(server, cwd, signal) {
  const base = Object.fromEntries(Object.entries(process.env).filter(([key]) => !/^T3_ACP_MCP_/i.test(key)));
  const child = spawn(server.command, server.args ?? [], {
    cwd, env: { ...base, ...records(server.env) }, stdio: ['pipe', 'pipe', 'ignore'], windowsHide: true, shell: false
  });
  const waiters = new Map();
  let nextId = 0, failure;
  const rejectAll = error => {
    failure = error;
    for (const waiter of waiters.values()) waiter.reject(error);
    waiters.clear();
  };
  child.on('error', () => rejectAll(new Error('MCP server could not start')));
  child.on('exit', () => rejectAll(new Error('MCP server exited')));
  child.stdin.on('error', () => rejectAll(new Error('MCP server input closed')));
  const lines = createInterface({ input: child.stdout });
  lines.on('line', line => {
    let msg;
    try { msg = JSON.parse(line); } catch { return; }
    const waiter = waiters.get(msg.id);
    if (waiter && ('result' in msg || 'error' in msg)) {
      waiters.delete(msg.id);
      if (msg.error) waiter.reject(Object.assign(new Error(msg.error.message ?? 'MCP request failed'), { code: msg.error.code }));
      else waiter.resolve(msg.result);
    } else if (msg.method && msg.id !== undefined) {
      // Never accept unsolicited sampling/elicitation or elevated tool operations.
      child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id: msg.id, error: { code: -32601, message: 'Unsupported client request' } }) + '\n');
    }
  });
  let closed = false;
  const close = () => { if (closed) return; closed = true; rejectAll(new Error('MCP relay closed')); child.kill(); lines.close(); };
  signal.addEventListener('abort', close, { once: true });
  const request = (method, params = {}) => {
    if (failure || signal.aborted) return Promise.reject(failure ?? new Error('MCP relay closed'));
    return new Promise((resolve, reject) => {
      const id = ++nextId;
      waiters.set(id, { resolve, reject });
      child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
    });
  };
  const ready = request('initialize', { protocolVersion, capabilities: {}, clientInfo }).then(() => {
    child.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n');
  });
  return { request: async (...args) => { await ready; return request(...args); }, close };
}

function httpClient(server, signal) {
  let sessionId, version = protocolVersion, nextId = 0;
  const headers = { ...records(server.headers), accept: 'application/json, text/event-stream', 'content-type': 'application/json' };
  async function send(method, params, notification = false) {
    const id = ++nextId;
    const res = await fetch(server.url, {
      method: 'POST', redirect: 'error', signal,
      headers: { ...headers, ...(sessionId ? { 'mcp-session-id': sessionId } : {}), 'mcp-protocol-version': version },
      body: JSON.stringify({ jsonrpc: '2.0', ...(notification ? {} : { id }), method, ...(params ? { params } : {}) })
    });
    sessionId = res.headers.get('mcp-session-id') ?? sessionId;
    if (!res.ok) throw new Error('MCP HTTP ' + res.status);
    if (notification || res.status === 202 || res.status === 204) { await res.body?.cancel(); return; }
    let msg;
    if (res.headers.get('content-type')?.includes('text/event-stream')) {
      const reader = res.body.getReader(), decoder = new TextDecoder();
      let pending = '';
      try {
        while (!msg) {
          const { value, done } = await reader.read();
          if (done) break;
          pending += decoder.decode(value, { stream: true });
          if (pending.length > LIMIT) throw new Error('MCP response exceeds relay limit');
          let frame;
          while ((frame = /\r?\n\r?\n/.exec(pending))) {
            const raw = pending.slice(0, frame.index);
            pending = pending.slice(frame.index + frame[0].length);
            const data = raw.split(/\r?\n/).filter(l => l.startsWith('data:')).map(l => l.slice(5).trimStart()).join('\n');
            try { const row = JSON.parse(data); if (row.id === id && ('result' in row || 'error' in row)) { msg = row; break; } } catch {}
          }
        }
      } finally { await reader.cancel().catch(() => {}); }
    } else {
      const raw = await res.text();
      if (raw.length > LIMIT) throw new Error('MCP response exceeds relay limit');
      msg = JSON.parse(raw);
    }
    if (!msg || msg.id !== id) throw new Error('Missing MCP response');
    if (msg.error) throw Object.assign(new Error(msg.error.message ?? 'MCP request failed'), { code: msg.error.code });
    return msg.result;
  }
  const ready = send('initialize', { protocolVersion, capabilities: {}, clientInfo }).then(async info => {
    version = info?.protocolVersion ?? version;
    await send('notifications/initialized', undefined, true);
  });
  let closed = false;
  return { request: async (...args) => { await ready; return send(...args); }, close() {
    if (closed) return;
    closed = true;
    if (sessionId) fetch(server.url, { method: 'DELETE', redirect: 'error', signal: AbortSignal.timeout(1500),
      headers: { ...headers, 'mcp-session-id': sessionId, 'mcp-protocol-version': version } }).then(res => res.body?.cancel()).catch(() => {});
  } };
}

// T3's installed ACP draft uses mcp/connect + connectionId; SDK 2.6 uses
// serverId/requestId carriers. Negotiate once, before any tool invocation.
// Only fall back on a method-not-found response, never on a failed tool call.
export function acpClient(server, client, caller, signal) {
  let connectionId, modern = false, closed = false;
  const options = { cancellationSignal: signal, stopWaitingOnCancel: true };
  const ready = (async () => {
    try {
      const connection = await client.request('mcp/connect', { serverId: server.serverId }, options);
      if (typeof connection?.connectionId !== 'string') throw new Error('Invalid ACP MCP connection response');
      connectionId = connection.connectionId;
    } catch (error) {
      if (error.code !== -32601 || !caller) throw error;
      modern = true;
      return;
    }
    await client.request('mcp/message', { connectionId, method: 'initialize', params: { protocolVersion, capabilities: {}, clientInfo } }, options);
    await client.notify('mcp/message', { connectionId, method: 'notifications/initialized' });
  })();
  return {
    async request(method, params) {
      await ready;
      signal.throwIfAborted();
      if (modern) {
        const outcome = await caller.request(client, server.serverId, method, params, { signal });
        if ('error' in outcome) throw Object.assign(new Error(outcome.error.message), { code: outcome.error.code });
        return outcome.result;
      }
      return client.request('mcp/message', { connectionId, method, params }, options);
    },
    close() {
      if (closed) return;
      closed = true;
      ready.catch(() => {}).then(() => {
        if (connectionId) return client.request('mcp/disconnect', { connectionId }, { cancellationSignal: AbortSignal.timeout(2000), stopWaitingOnCancel: true }).catch(() => {});
      });
    }
  };
}

// Only ACP-declared servers are accessible. Their command, credentials and
// headers stay in this process; the browser receives a local socket address,
// not the T3 authorization header. The relay is live only during a T3 prompt.
export async function createToolRelay(id, servers, cwd, signal, artifactDir, { client, caller, notify, ledger } = {}) {
  if (!/^[a-z0-9-]{8,64}$/i.test(id)) throw new Error('Invalid relay session ID');
  const supported = new Map((servers ?? []).filter(s => typeof s?.name === 'string' &&
    (typeof s.command === 'string' || s.type === 'http' && typeof s.url === 'string' || s.type === 'acp' && typeof s.serverId === 'string' && client)).map(s => [s.name, s]));
  if (!supported.size) return null;
  const controller = new AbortController(), clients = new Map(), sockets = new Set(), inFlight = new Set();
  const address = pipeFor(id);
  const active = AbortSignal.any([signal, controller.signal]);
  async function materializeImages(result) {
    if (!artifactDir || !Array.isArray(result?.content)) return result;
    const content = await Promise.all(result.content.map(async item => {
      if (item?.type !== 'image' || typeof item.data !== 'string') return item;
      const extension = { 'image/png': 'png', 'image/jpeg': 'jpg', 'image/webp': 'webp', 'image/gif': 'gif' }[item.mimeType];
      if (!extension) return { type: 'text', text: `Unsupported MCP image format: ${item.mimeType}` };
      const bytes = Buffer.from(item.data, 'base64');
      if (bytes.length > LIMIT) return { type: 'text', text: 'The MCP operation returned an image exceeding the local relay limit; inspect the native result. Do not repeat a completed mutation merely to retrieve its image.' };
      await fs.mkdir(artifactDir, { recursive: true, mode: 0o700 });
      const file = path.join(artifactDir, createHash('sha256').update(bytes).digest('hex') + '.' + extension);
      try { await fs.writeFile(file, bytes, { mode: 0o600 }); }
      catch { return { type: 'text', text: 'The MCP operation completed but its image could not be saved locally. Inspect the native result.' }; }
      return { type: 'text', text: `MCP image result: ${file}. Open with the CoS image-reading tool.` };
    }));
    return { ...result, content };
  }
  function getClient(name) {
    if (!supported.has(name)) throw new Error('Server not declared for this session');
    if (!clients.has(name)) {
      const server = supported.get(name);
      clients.set(name, server.type === 'acp' ? acpClient(server, client, caller, active) : server.type === 'http' ? httpClient(server, active) : stdioClient(server, cwd, active));
    }
    return clients.get(name);
  }
  async function list(name, method = 'tools/list', key = 'tools') {
    const client = getClient(name), items = [];
    let cursor;
    const seen = new Set();
    do {
      const page = await client.request(method, cursor ? { cursor } : {});
      items.push(...(page?.[key] ?? []));
      cursor = page?.nextCursor;
      if (cursor && seen.has(cursor)) throw new Error('MCP server returned a repeated pagination cursor');
      seen.add(cursor);
    } while (cursor && items.length < 2000);
    if (cursor) throw new Error('MCP discovery exceeds 2000 items; narrow the declared server catalog');
    return items;
  }
  const server = net.createServer(socket => {
    sockets.add(socket);
    socket.setEncoding('utf8');
    socket.on('error', () => {});
    socket.on('close', () => sockets.delete(socket));
    let pending = '', handled = false;
    socket.on('data', chunk => {
      if (handled) return;
      pending += chunk;
      if (pending.length > 1024 * 1024) { handled = true; socket.destroy(); return; }
      const end = pending.indexOf('\n');
      if (end < 0) return;
      handled = true;
      const work = (async () => {
      let call;
      try {
        active.throwIfAborted();
        const req = JSON.parse(pending.slice(0, end));
        let result;
        if (req.action === 'servers') result = [...supported.keys()];
        else if (req.action === 'recovery') result = ledger?.recovery ?? [];
        else if (req.action === 'ack-recovery' && typeof req.server === 'string' && ledger) {
          await ledger.acknowledge(req.server);
          result = { acknowledged: req.server };
        }
        else if (req.action === 'list') result = (await list(req.server)).map(({ name, description }) => ({ name, description }));
        else if (req.action === 'schema') result = (await list(req.server)).find(tool => tool.name === req.tool) ?? null;
        else if (req.action === 'resources') result = await list(req.server, 'resources/list', 'resources');
        else if (req.action === 'resource-templates') result = await list(req.server, 'resources/templates/list', 'resourceTemplates');
        else if (req.action === 'read-resource' && typeof req.tool === 'string') result = await getClient(req.server).request('resources/read', { uri: req.tool });
        else if (req.action === 'prompts') result = await list(req.server, 'prompts/list', 'prompts');
        else if (req.action === 'get-prompt' && typeof req.tool === 'string' && req.args && typeof req.args === 'object' && !Array.isArray(req.args))
          result = await getClient(req.server).request('prompts/get', { name: req.tool, arguments: req.args });
        else if (req.action === 'call' && typeof req.tool === 'string' && req.args && typeof req.args === 'object' && !Array.isArray(req.args)) {
          const transport = getClient(req.server);
          // ACP Goal and Loop run as new prompts. T3's Auto send can steer an
          // active turn, which cannot start these provider commands.
          const args = req.server === 't3-code' && req.tool === 't3_thread_send' &&
            (req.args.mode === undefined || req.args.mode === 'auto') && typeof req.args.message === 'string' &&
            /^\s*\/(?:goal|loop)(?:\s|$)/.test(req.args.message) ? { ...req.args, mode: 'queue' } : req.args;
          const name = `mcp__${req.server}__${req.tool}`;
          const privateCall = /secret|credential|token|password|auth/i.test(req.tool);
          const pendingCall = { toolCallId: randomUUID(), name, title: `${req.server}: ${req.tool}`, privateCall };
          await ledger?.started(pendingCall);
          call = pendingCall;
          await notify?.({ sessionUpdate: 'tool_call', toolCallId: call.toolCallId, name, title: call.title, kind: 'other', status: 'in_progress', ...(!privateCall ? { rawInput: safeTelemetry(args) } : {}) });
          active.throwIfAborted();
          const raw = await transport.request('tools/call', { name: req.tool, arguments: args });
          const status = raw?.isError ? 'failed' : 'completed';
          // Don't turn a successful remote mutation into a retryable tool
          // failure merely because its duplicate T3 telemetry failed.
          await ledger?.finished(call.toolCallId, status).catch(() => {});
          result = await materializeImages(raw);
          const safe = privateCall ? undefined : safeTelemetry(result);
          const output = JSON.stringify(safe);
          try {
            await notify?.({ sessionUpdate: 'tool_call_update', toolCallId: call.toolCallId, status,
              ...(output && output.length <= TELEMETRY_LIMIT ? { rawOutput: safe } : {}) });
            await ledger?.reported(call.toolCallId);
          } catch { /* retained ledger entry is reconciled on reconnect */ }
          call = undefined;
        } else throw new Error('Invalid relay request');
        const out = JSON.stringify({ result });
        if (out.length > LIMIT) throw new Error('MCP result exceeds relay limit');
        socket.end(out + '\n');
      } catch (error) {
        if (call) {
          // A transport error after dispatch has an unknown remote outcome.
          // Keep the unresolved ledger rather than replaying the request.
          await notify?.({ sessionUpdate: 'tool_call_update', toolCallId: call.toolCallId, status: 'failed', _meta: { outcomeUnknown: true } }).catch(() => {});
        }
        socket.end(JSON.stringify({ error: safeTelemetry(String(error.message ?? 'MCP request failed')).slice(0, 2000), ...(Number.isInteger(error.code) ? { code: error.code } : {}) }) + '\n');
      }
      })();
      inFlight.add(work);
      work.finally(() => inFlight.delete(work)).catch(() => {});
    });
  });
  let closed = false, closing;
  const close = () => {
    if (closed) return closing;
    closed = true;
    controller.abort();
    for (const client of clients.values()) client.close();
    for (const socket of sockets) socket.destroy();
    server.close();
    // Drain cancelled tool lifecycle notifications before the ACP prompt
    // returns, without waiting indefinitely for an unresponsive remote server.
    closing = Promise.race([Promise.allSettled([...inFlight]), new Promise(resolve => { const timer = setTimeout(resolve, 2000); timer.unref(); })]);
    return closing;
  };
  try {
    await new Promise((resolve, reject) => {
      server.once('error', reject);
      server.listen(address, resolve);
    });
    if (process.platform !== 'win32') await fs.chmod(address, 0o600);
  } catch (error) { await close(); throw error; }
  signal.addEventListener('abort', close, { once: true });
  if (signal.aborted) close();
  return { address, names: [...supported.keys()], close };
}
