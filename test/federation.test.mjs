/**
 * The relay's `/federation` namespace (`server.mjs`): an inviter and a joiner, one per paired
 * cluster, in rooms and a per-IP pool of their own, kept apart from the phone and cluster
 * namespaces. `relay-server.test.mjs` covers the shared pipe; these cover only what the third
 * namespace adds. Real sockets on an ephemeral port.
 */
import { afterEach, describe, expect, it } from 'vitest';
import WebSocket from 'ws';
import { createRelay, IDLE_MS } from '../server.mjs';

const ROOM = '9b2e0c4d6f8a1b3c5d7e9f0a2b4c6d8e';

/** @type {ReturnType<typeof createRelay> | undefined} */
let relay;
/** @type {WebSocket[]} */
const sockets = [];

afterEach(async () => {
  for (const socket of sockets.splice(0)) socket.terminate();
  await relay?.close();
  relay = undefined;
});

async function start(options = {}) {
  relay = createRelay(options);
  await new Promise((resolve) => relay.server.listen(0, '127.0.0.1', resolve));
  const address = relay.server.address();
  if (address === null || typeof address === 'string') throw new Error('no TCP port');
  return `ws://127.0.0.1:${address.port}`;
}

function connect(url) {
  const socket = new WebSocket(url);
  sockets.push(socket);
  return new Promise((resolve, reject) => {
    socket.once('open', () => resolve(socket));
    socket.once('error', reject);
  });
}

/** Connects on `path` and joins, resolving once the relay holds the socket in `held`'s room. */
async function joinAt(origin, path, held, role) {
  const before = held().get(ROOM)?.[role];
  const socket = await connect(`${origin}${path}`);
  socket.send(JSON.stringify({ type: 'join', room: ROOM, role }));
  await until(() => {
    const now = held().get(ROOM)?.[role];
    return now !== undefined && now !== before;
  });
  return socket;
}

const fedJoin = (origin, role) => joinAt(origin, '/federation', () => relay.federationRooms, role);
const clusterJoin = (origin, role) => joinAt(origin, '/cluster', () => relay.clusterRooms, role);
const phoneJoin = (origin, role) => joinAt(origin, '', () => relay.rooms, role);

function nextMessage(socket) {
  return new Promise((resolve) => socket.once('message', (data) => resolve(String(data))));
}

function closed(socket) {
  return new Promise((resolve) => socket.once('close', (code) => resolve(code)));
}

async function until(check) {
  for (let i = 0; i < 100 && !check(); i += 1) await new Promise((r) => setTimeout(r, 10));
}

describe('federation namespace (T-9026)', () => {
  it('forwards frames both ways between an inviter and a joiner, logging ns=federation (T-9026)', async () => {
    /** @type {string[]} */
    const lines = [];
    const origin = await start({ log: (line) => lines.push(line) });
    const inviter = await fedJoin(origin, 'inviter');
    const joiner = await fedJoin(origin, 'joiner');

    const atJoiner = nextMessage(joiner);
    inviter.send(Buffer.from('to-joiner'));
    expect(await atJoiner).toBe('to-joiner');
    const atInviter = nextMessage(inviter);
    joiner.send(Buffer.from('to-inviter'));
    expect(await atInviter).toBe('to-inviter');
    expect(relay.rooms.size + relay.clusterRooms.size).toBe(0);
    expect(lines).toContain(`join room=${ROOM.slice(0, 6)}… role=joiner ns=federation`);
  });

  it('closes 1008 on a role from another namespace, either way round (T-9026)', async () => {
    const origin = await start();
    const cases = [
      [`${origin}/federation`, 'server'],
      [`${origin}/federation?x=1`, 'phone'],
      [origin, 'inviter'],
      [`${origin}/cluster`, 'joiner'],
      [`${origin}/federation/`, 'inviter'],
    ];
    for (const [url, role] of cases) {
      const socket = await connect(url);
      const shut = closed(socket);
      socket.send(JSON.stringify({ type: 'join', room: ROOM, role }));
      expect(await shut).toBe(1008);
    }
    expect(relay.rooms.size + relay.clusterRooms.size + relay.federationRooms.size).toBe(0);
  });

  it('counts federation sockets per IP in a pool of its own, 4 by default (T-9026)', async () => {
    const origin = await start({ maxPerIp: 1, maxClusterPerIp: 2 });
    await phoneJoin(origin, 'dashboard');
    await clusterJoin(origin, 'server');
    for (let i = 0; i < 4; i += 1) await connect(`${origin}/federation`);
    await expect(connect(`${origin}/federation`)).rejects.toThrow(/429/);
    await clusterJoin(origin, 'system');
    await expect(connect(`${origin}/cluster`)).rejects.toThrow(/429/);
    await expect(connect(origin)).rejects.toThrow(/429/);
  });

  it('keeps one room name in three namespaces as three rooms, counts all three against maxRooms, and sweeps all three (T-9026)', async () => {
    let clock = 1_000_000;
    const origin = await start({ now: () => clock, maxRooms: 3 });
    const dashboard = await phoneJoin(origin, 'dashboard');
    const server = await clusterJoin(origin, 'server');
    const inviter = await fedJoin(origin, 'inviter');
    const joiner = await fedJoin(origin, 'joiner');
    const held = [relay.rooms, relay.clusterRooms, relay.federationRooms];
    expect(held.map((map) => map.has(ROOM))).toEqual([true, true, true]);

    const counts = [0, 0];
    dashboard.on('message', () => (counts[0] += 1));
    server.on('message', () => (counts[1] += 1));
    const atJoiner = nextMessage(joiner);
    inviter.send(Buffer.from('federation-only'));
    expect(await atJoiner).toBe('federation-only');
    expect(counts).toEqual([0, 0]);

    const extra = await connect(`${origin}/federation`);
    const full = closed(extra);
    const room = '0123456789abcdef0123456789abcdef';
    extra.send(JSON.stringify({ type: 'join', room, role: 'inviter' }));
    expect(await full).toBe(1013);

    const shut = Promise.all([dashboard, server, inviter, joiner].map(closed));
    clock += IDLE_MS + 1;
    relay.sweep();
    expect(relay.rooms.size + relay.clusterRooms.size + relay.federationRooms.size).toBe(0);
    expect(await shut).toEqual([1001, 1001, 1001, 1001]);
  });
});
