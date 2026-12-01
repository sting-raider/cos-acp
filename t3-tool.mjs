#!/usr/bin/env node
import net from 'node:net';

const [address, action, server, tool] = process.argv.slice(2);
if (!address || !['servers', 'recovery', 'ack-recovery', 'list', 'schema', 'call', 'resources', 'resource-templates', 'read-resource', 'prompts', 'get-prompt'].includes(action) || (!['servers', 'recovery'].includes(action) && !server) || (['call', 'schema', 'read-resource', 'get-prompt'].includes(action) && !tool)) {
  console.error('Usage: node t3-tool.mjs <socket> servers | recovery | ack-recovery <toolCallId> | list <server> | schema <server> <tool> | call <server> <tool> | resources <server> | resource-templates <server> | read-resource <server> <uri> | prompts <server> | get-prompt <server> <name> (JSON arguments on stdin for call/get-prompt)');
  process.exit(2);
}
let args = {};
if (action === 'call' || action === 'get-prompt') {
  let raw = '';
  for await (const chunk of process.stdin) raw += chunk;
  args = JSON.parse(raw || '{}');
}
const socket = net.createConnection(address);
socket.setEncoding('utf8');
socket.on('connect', () => socket.write(JSON.stringify({ action, server, tool, args }) + '\n'));
let data = '';
for await (const chunk of socket) data += chunk;
const result = JSON.parse(data);
if (result.error) { console.error(result.code === undefined ? result.error : `MCP ${result.code}: ${result.error}`); process.exitCode = 1; }
else console.log(JSON.stringify(result.result));
