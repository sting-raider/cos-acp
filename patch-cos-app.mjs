// Optional control API capacity patch for the Windows CoS desktop install.
import { execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';

const args = process.argv.slice(2);
if (args.length > 1 || args.some(arg => !['--check', '--undo'].includes(arg))) {
  throw new Error('Usage: node patch-cos-app.mjs [--check | --undo]');
}
if (process.platform !== 'win32' || !process.env.LOCALAPPDATA) {
  throw new Error('This patch targets the default Windows desktop install.');
}

const check = args.includes('--check');
const undo = args.includes('--undo');
if (!check) {
  const processes = execFileSync('tasklist.exe', ['/FO', 'CSV', '/NH', '/FI', 'IMAGENAME eq Chat On Steroids.exe'], {
    encoding: 'utf8',
    windowsHide: true,
  });
  if (/^"Chat On Steroids\.exe",/im.test(processes)) {
    throw new Error('Quit Chat On Steroids from its tray menu before editing app.asar.');
  }
}

const asar = path.join(process.env.LOCALAPPDATA, 'Programs', 'Chat On Steroids', 'resources', 'app.asar');
const original = fs.readFileSync(asar);
const patched = Buffer.from(original);
const limits = [
  ['const RATE_LIMIT = 600;', 'const RATE_LIMIT = 6e6;'],
  ['const ACTION_RATE_LIMIT = 30;', 'const ACTION_RATE_LIMIT =1e6;'],
  ['const MAX_PENDING_ACTIONS = 4;', 'const MAX_PENDING_ACTIONS =64;'],
  ['const MAX_UNFINISHED_READS = 8;', 'const MAX_UNFINISHED_READS =64;'],
];

let changed = false;
for (const [stock, replacement] of limits) {
  // Keep the bundled entry size and all offsets in the ASAR header intact.
  const raised = replacement.padEnd(stock.length, ' ');
  if (Buffer.byteLength(raised) !== Buffer.byteLength(stock)) throw new Error('Patch would change the archive size.');
  const [from, to] = undo ? [raised, stock] : [stock, raised];
  const position = original.indexOf(from);
  const target = original.indexOf(to);
  if (position < 0 && target >= 0 && original.indexOf(to, target + 1) < 0) continue;
  if (position < 0 || target >= 0 || original.indexOf(from, position + 1) >= 0) {
    throw new Error(`Unsupported or ambiguous CoS build (${stock}). No files changed.`);
  }
  patched.write(to, position, 'utf8');
  changed = true;
}

if (!changed) {
  console.log(undo ? 'Stock limits already present.' : 'Raised limits already present.');
} else if (check) {
  console.log('Compatible archive. Run without --check to raise the local control API limits.');
} else {
  if (!undo) {
    const backupDir = path.join(import.meta.dirname, 'cos-patch-backup');
    const hash = createHash('sha256').update(original).digest('hex');
    const backup = path.join(backupDir, `app-${hash}.asar`);
    fs.mkdirSync(backupDir, { recursive: true });
    if (!fs.existsSync(backup)) fs.writeFileSync(backup, original, { flag: 'wx' });
    console.log(`Backup saved at ${backup}`);
  }
  const temporary = `${asar}.${randomUUID()}.tmp`;
  try {
    fs.writeFileSync(temporary, patched, { flag: 'wx' });
    fs.renameSync(temporary, asar);
  } finally {
    fs.rmSync(temporary, { force: true });
  }
  console.log(undo ? 'Restored stock limits.' : 'Raised local control API limits.');
}
