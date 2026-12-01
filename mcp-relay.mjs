import net from 'node:net';
import path from 'node:path';
import os from 'node:os';
import { spawn } from 'node:child_process';
import { promises as fs } from 'node:fs';
import { createInterface } from 'node:readline';
import { createHash } from 'node:crypto';

const LIMIT = 16 * 1024 * 1024;
const protocolVersion = '2025-11-25';
const clientInfo = { name: 'cos-acp', version: '1.1.0' };
const pipeFor = id => process.platform === 'win32' ? '\\\\.\\pipe\\cos-acp-' + id : path.join(os.tmpdir(), 'cos-acp-' + id + '.sock');
const records = entries => Object.fromEntries((entries ?? []).map(({ name, value }) => [name, value]));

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
      if (msg.error) waiter.reject(new Error(msg.error.message ?? 'MCP request failed'));
      else waiter.resolve(msg.result);
    } else if (msg.method && msg.id !== undefined) {
      // Never accept unsolicited sampling/elicitation or elevated tool operations.
      child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id: msg.id, error: { code: -32601, message: 'Unsupported client request' } }) + '\n');
    }
  });
  const close = () => { rejectAll(new Error('MCP relay closed')); child.kill(); lines.close(); };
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
    if (msg.error) throw new Error(msg.error.message ?? 'MCP request failed');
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

// Only ACP-declared servers are accessible. Their command, credentials and
// headers stay in this process; the browser receives a local socket address,
// not the T3 authorization header. The relay is live only during a T3 prompt.
export async function createToolRelay(id, servers, cwd, signal, artifactDir) {
  if (!/^[a-z0-9-]{8,64}$/i.test(id)) throw new Error('Invalid relay session ID');
  const supported = new Map((servers ?? []).filter(s => typeof s?.name === 'string' &&
    (typeof s.command === 'string' || s.type === 'http' && typeof s.url === 'string')).map(s => [s.name, s]));
  if (!supported.size) return null;
  const controller = new AbortController(), clients = new Map(), sockets = new Set();
  const address = pipeFor(id);
  const active = AbortSignal.any([signal, controller.signal]);
  async function materializeImages(result) {
    if (!artifactDir || !Array.isArray(result?.content)) return result;
    const content = await Promise.all(result.content.map(async item => {
      if (item?.type !== 'image' || typeof item.data !== 'string') return item;
      const extension = { 'image/png': 'png', 'image/jpeg': 'jpg', 'image/webp': 'webp', 'image/gif': 'gif' }[item.mimeType];
      if (!extension) return { type: 'text', text: `Unsupported MCP image format: ${item.mimeType}` };
      const bytes = Buffer.from(item.data, 'base64');
      if (bytes.length > LIMIT) throw new Error('MCP image exceeds relay limit');
      await fs.mkdir(artifactDir, { recursive: true, mode: 0o700 });
      const file = path.join(artifactDir, createHash('sha256').update(bytes).digest('hex') + '.' + extension);
      await fs.writeFile(file, bytes, { mode: 0o600 });
      return { type: 'text', text: `MCP image result: ${file}. Open with the CoS image-reading tool.` };
    }));
    return { ...result, content };
  }
  function getClient(name) {
    if (!supported.has(name)) throw new Error('Server not declared for this session');
    if (!clients.has(name)) {
      const server = supported.get(name);
      clients.set(name, server.type === 'http' ? httpClient(server, active) : stdioClient(server, cwd, active));
    }
    return clients.get(name);
  }
  async function list(name) {
    const client = getClient(name), tools = [];
    let cursor;
    const seen = new Set();
    do {
      const page = await client.request('tools/list', cursor ? { cursor } : {});
      tools.push(...(page?.tools ?? []));
      cursor = page?.nextCursor;
      if (seen.has(cursor)) break;
      seen.add(cursor);
    } while (cursor && tools.length < 2000);
    return tools;
  }
  const server = net.createServer(socket => {
    sockets.add(socket);
    socket.setEncoding('utf8');
    socket.on('error', () => {});
    socket.on('close', () => sockets.delete(socket));
    let pending = '', handled = false;
    socket.on('data', async chunk => {
      if (handled) return;
      pending += chunk;
      if (pending.length > 1024 * 1024) { handled = true; socket.destroy(); return; }
      const end = pending.indexOf('\n');
      if (end < 0) return;
      handled = true;
      try {
        const req = JSON.parse(pending.slice(0, end));
        let result;
        if (req.action === 'servers') result = [...supported.keys()];
        else if (req.action === 'list') result = (await list(req.server)).map(({ name, description }) => ({ name, description }));
        else if (req.action === 'schema') result = (await list(req.server)).find(tool => tool.name === req.tool) ?? null;
        else if (req.action === 'call' && typeof req.tool === 'string' && req.args && typeof req.args === 'object' && !Array.isArray(req.args)) {
          result = await materializeImages(await getClient(req.server).request('tools/call', { name: req.tool, arguments: req.args }));
        } else throw new Error('Invalid relay request');
        const out = JSON.stringify({ result });
        if (out.length > LIMIT) throw new Error('MCP result exceeds relay limit');
        socket.end(out + '\n');
      } catch (error) { socket.end(JSON.stringify({ error: String(error.message ?? 'MCP request failed').slice(0, 2000) }) + '\n'); }
    });
  });
  let closed = false;
  const close = () => {
    if (closed) return;
    closed = true;
    controller.abort();
    for (const client of clients.values()) client.close();
    for (const socket of sockets) socket.destroy();
    server.close();
  };
  try {
    await new Promise((resolve, reject) => {
      server.once('error', reject);
      server.listen(address, resolve);
    });
    if (process.platform !== 'win32') await fs.chmod(address, 0o600);
  } catch (error) { close(); throw error; }
  signal.addEventListener('abort', close, { once: true });
  if (signal.aborted) close();
  return { address, names: [...supported.keys()], close };
}
