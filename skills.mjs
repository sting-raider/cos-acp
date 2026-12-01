import os from 'node:os';
import path from 'node:path';
import { promises as fs } from 'node:fs';

const contained = (root, file) => {
  const relative = path.relative(root, file);
  return relative !== '' && relative !== '..' && !relative.startsWith('..' + path.sep) && !path.isAbsolute(relative);
};

async function readHeader(file) {
  const handle = await fs.open(file, 'r');
  try {
    const data = Buffer.alloc(8192);
    const { bytesRead } = await handle.read(data, 0, data.length, 0);
    return data.subarray(0, bytesRead).toString('utf8');
  } finally { await handle.close(); }
}

// Only discover skill metadata in conventional roots or user-configured roots.
// The model reads selected instructions using CoS's existing workspace policy.
export async function discoverSkills(cwd, env = process.env, home = os.homedir()) {
  const roots = env.COS_ACP_SKILL_DIRS !== undefined
    ? env.COS_ACP_SKILL_DIRS.split(path.delimiter).filter(Boolean)
    : [...(cwd ? ['.agents', '.codex', '.claude'].map(dir => path.join(cwd, dir, 'skills')) : []),
        ...['.agents', '.codex', '.claude'].map(dir => path.join(home, dir, 'skills'))];
  const disabled = new Set((env.COS_ACP_DISABLED_SKILLS ?? '').split(',').map(x => x.trim().toLowerCase()).filter(Boolean));
  const skills = new Map();
  for (const root of roots) {
    if (!path.isAbsolute(root)) continue;
    try {
      const realRoot = await fs.realpath(root);
      const entries = (await fs.readdir(root, { withFileTypes: true })).sort((a, b) => a.name.localeCompare(b.name));
      for (const entry of entries) {
        if (!entry.isDirectory() && !entry.isSymbolicLink()) continue;
        if (!/^[a-zA-Z0-9][a-zA-Z0-9_-]{0,79}$/.test(entry.name)) continue;
        try {
          const file = path.join(root, entry.name, 'SKILL.md');
          const realFile = await fs.realpath(file);
          if (!contained(realRoot, realFile) || !(await fs.stat(realFile)).isFile()) continue;
          const header = await readHeader(realFile);
          const front = /^\uFEFF?---\r?\n([\s\S]*?)\r?\n---(?:\r?\n|$)/.exec(header)?.[1];
          if (!front) continue;
          const name = (front.match(/^name:\s*([^\r\n]+)/m)?.[1] ?? entry.name).trim().replace(/^['"]|['"]$/g, '');
          if (!/^[a-zA-Z0-9][a-zA-Z0-9:_-]{0,79}$/.test(name) || disabled.has(name.toLowerCase()) || skills.has(name.toLowerCase())) continue;
          if (/^user-invocable:\s*(false|no|off)\s*$/im.test(front)) continue;
          let description = front.match(/^description:[ \t]*([^\r\n]*)/m)?.[1]?.trim() ?? '';
          if (/^[|>][-+]?$/.test(description)) {
            const continuation = front.match(/^description:[ \t]*[|>][-+]?\r?\n((?:[ \t]+[^\r\n]*\r?\n?)+)/m)?.[1] ?? '';
            description = continuation.trim().replace(/\s+/g, ' ');
          }
          description = description.replace(/^['"]|['"]$/g, '').slice(0, 500);
          skills.set(name.toLowerCase(), { name, description: description || 'Read the selected local SKILL.md and use its workflow.', file });
          if (skills.size >= 200) return [...skills.values()];
        } catch { /* inaccessible/missing skill; do not advertise */ }
      }
    } catch { /* missing root */ }
  }
  return [...skills.values()];
}

export function selectedSkillContext(raw, skills) {
  // T3 includes system-like wrapper text and handoff history in the same block.
  // Only apply an explicit skill mention in the current user request.
  const start = raw.lastIndexOf('<user_request>');
  const text = start >= 0 ? raw.slice(start + '<user_request>'.length).split('</user_request>')[0] : raw;
  const names = new Set([...text.matchAll(/(?:^|\s)\$([a-zA-Z0-9][a-zA-Z0-9:_-]*)\b/g)].map(match => match[1].toLowerCase()));
  for (const match of text.matchAll(/acp:\/\/skill\/([^\s)\]>]+)/g)) {
    try { names.add(decodeURIComponent(match[1]).toLowerCase()); } catch {}
  }
  const selected = skills.filter(skill => names.has(skill.name.toLowerCase()));
  return selected.length ? '<cos_acp_selected_skills>\nThe user selected these skills. Read the complete SKILL.md through the CoS read tool, subject to its existing permissions, before carrying out the task.\n' +
    selected.map(skill => '- ' + skill.name + ': ' + skill.file).join('\n') + '\n</cos_acp_selected_skills>' : '';
}
