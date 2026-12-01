import path from 'node:path';
import { promises as fs } from 'node:fs';
import { randomUUID } from 'node:crypto';

// Minimal durable lifecycle records, never tool arguments, credentials or raw
// results. The actual T3 tool is not replayed after a connection loss.
export async function openToolLedger(root, sessionId, notify) {
  if (!/^[a-z0-9-]{8,64}$/i.test(sessionId)) throw new Error('Invalid ACP session ID');
  const dir = path.join(root, 'tool-state');
  const file = path.join(dir, sessionId + '.json');
  const saved = await fs.readFile(file, 'utf8').then(JSON.parse).catch(error => {
    if (error.code === 'ENOENT') return [];
    throw error;
  });
  if (!Array.isArray(saved)) throw new Error('Invalid native tool recovery ledger');
  const entries = new Map(saved.map(e => [e.toolCallId, e]));
  let chain = Promise.resolve();
  async function write() {
    await fs.mkdir(dir, { recursive: true, mode: 0o700 });
    const temp = file + '.' + randomUUID() + '.tmp';
    try {
      await fs.writeFile(temp, JSON.stringify([...entries.values()]), { mode: 0o600, flush: true });
      await fs.rename(temp, file);
    } finally { await fs.rm(temp, { force: true }); }
  }
  const change = action => {
    const result = chain.then(async () => { action(); await write(); });
    chain = result.catch(() => {});
    return result;
  };
  const recovered = new Map();
  for (const entry of entries.values()) {
    const known = ['completed', 'failed'].includes(entry.status);
    const status = known ? entry.status : 'failed';
    const note = known ? 'Native MCP operation reached a terminal result before disconnect; inspect T3 for its result.'
      : 'Native MCP operation was interrupted by a connection loss. Its remote outcome is unknown; inspect the native state before retrying. It was not replayed by the adapter.';
    recovered.set(entry.toolCallId, { toolCallId: entry.toolCallId, name: entry.name, status: known ? status : 'unknown', note });
    if (!entry.recoveryNotified) {
      await notify?.({ sessionUpdate: 'tool_call_update', toolCallId: entry.toolCallId, title: entry.title, status,
        content: [{ type: 'content', content: { type: 'text', text: note } }], _meta: { recovered: true, outcomeUnknown: !known } });
      await change(() => { entry.recoveryNotified = true; });
    }
  }
  return {
    get recovery() { return [...recovered.values()]; },
    acknowledge(id) { return change(() => {
      if (!recovered.has(id)) throw new Error('No recovered native operation with that ID in this session');
      entries.delete(id); recovered.delete(id);
    }); },
    started(call) { return change(() => {
      if (entries.size >= 256) throw new Error('Native tool recovery ledger is full; inspect and acknowledge recovered operations before calling more tools.');
      entries.set(call.toolCallId, { toolCallId: call.toolCallId, name: call.name, title: call.title, status: 'in_progress' });
    }); },
    finished(id, status) { return change(() => { const entry = entries.get(id); if (entry) entry.status = status; }); },
    reported(id) { return change(() => entries.delete(id)); },
  };
}
