#!/usr/bin/env node
import net from 'node:net';

const [address, action, server, tool] = process.argv.slice(2);
if (!address || !['servers', 'list', 'schema', 'call'].includes(action) || (action !== 'servers' && !server) || (['call', 'schema'].includes(action) && !tool)) {
  console.error('Usage: node t3-tool.mjs <socket> servers | list <server> | schema <server> <tool> | call <server> <tool> (JSON arguments on stdin)');
  process.exit(2);
}
let args = {};
if (action === 'call') {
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
if (result.error) { console.error(result.error); process.exitCode = 1; }
else console.log(JSON.stringify(result.result));
