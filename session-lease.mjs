import net from 'node:net';
import { promises as fs } from 'node:fs';
import { createHash } from 'node:crypto';

// Kernel-owned lock, released even after a crash. A filesystem lock with a
// stale-PID check can accidentally unlink another process's replacement lock.
// Windows named pipes and Linux abstract sockets have no stale filesystem entry.
// On other platforms, a loopback-only port is a conservative fallback; a port
// collision refuses the operation instead of allowing concurrent submissions.
export async function acquireSessionLease(root, id) {
  if (!/^[a-z0-9-]{8,64}$/i.test(id)) throw new Error('Invalid ACP session ID');
  await fs.mkdir(root, { recursive: true, mode: 0o700 });
  let canonical = await fs.realpath(root);
  if (process.platform === 'win32') canonical = canonical.toLowerCase();
  const hash = createHash('sha256').update(canonical + '\0' + id.toLowerCase()).digest('hex');
  const listen = process.platform === 'win32' ? { path: '\\\\.\\pipe\\cos-acp-lease-' + hash }
    : process.platform === 'linux' ? { path: '\0cos-acp-lease-' + hash }
    : { host: '127.0.0.1', port: 20000 + (parseInt(hash.slice(0, 8), 16) % 40000) };
  const server = net.createServer(socket => socket.destroy());
  try {
    await new Promise((resolve, reject) => {
      server.once('error', reject);
      server.listen({ ...listen, exclusive: true }, resolve);
    });
  } catch (error) {
    if (error.code === 'EADDRINUSE' || error.code === 'EACCES')
      throw Object.assign(new Error('This ACP session is owned by another active process. Stop or finish that turn before retrying; no new input was submitted.'), { code: 'session_busy' });
    throw error;
  }
  server.unref();
  let released = false;
  return async () => {
    if (released) return;
    released = true;
    await new Promise(resolve => server.close(resolve));
  };
}
