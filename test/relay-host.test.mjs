/**
 * `RELAY_HOST` (T-9124): `node server.mjs` with `RELAY_HOST=127.0.0.1` binds loopback only, so a
 * connect to one of this machine's LAN addresses is refused; unset, it listens on every interface.
 */
import { spawn } from 'node:child_process';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';

const SERVER = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'server.mjs');

/** @type {import('node:child_process').ChildProcess[]} */
const children = [];

afterEach(() => {
  for (const child of children.splice(0)) child.kill();
});

/** A port free at the moment of asking. */
function freePort() {
  return new Promise((resolve) => {
    const probe = net.createServer().listen(0, '127.0.0.1', () => {
      const { port } = /** @type {net.AddressInfo} */ (probe.address());
      probe.close(() => resolve(port));
    });
  });
}

/** Starts the relay with `env` and resolves its start-up line. */
function start(env) {
  const child = spawn(process.execPath, [SERVER], { env: { ...process.env, ...env } });
  children.push(child);
  return new Promise((resolve, reject) => {
    child.stdout.on('data', (chunk) => resolve(String(chunk)));
    child.once('exit', (code) => reject(new Error(`relay exited ${code}`)));
  });
}

/** Resolves true when a TCP connect to `host:port` succeeds, false when it is refused. */
function connects(host, port) {
  return new Promise((resolve) => {
    const socket = net.connect({ host, port });
    socket.once('connect', () => (socket.destroy(), resolve(true)));
    socket.once('error', () => resolve(false));
  });
}

/** One non-loopback IPv4 address of this machine, or undefined. */
const lan = Object.values(os.networkInterfaces())
  .flat()
  .find((each) => each?.family === 'IPv4' && !each.internal)?.address;

describe('RELAY_HOST (T-9124)', () => {
  it('binds 127.0.0.1 only and names it at start-up', async () => {
    const port = await freePort();
    const line = await start({ PORT: String(port), RELAY_HOST: '127.0.0.1' });
    expect(line).toContain(`relay listening on 127.0.0.1:${port}`);
    expect(await connects('127.0.0.1', port)).toBe(true);
    if (lan !== undefined) expect(await connects(lan, port)).toBe(false);
  });

  it('unset, listens on every interface as before', async () => {
    const port = await freePort();
    const line = await start({ PORT: String(port), RELAY_HOST: '' });
    expect(line).toContain(`relay listening on *:${port}`);
    expect(await connects('127.0.0.1', port)).toBe(true);
    if (lan !== undefined) expect(await connects(lan, port)).toBe(true);
  });
});
