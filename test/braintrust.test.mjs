/**
 * The relay's `/braintrust` namespace (`server.mjs`): a Brain Trust server and one of its devices,
 * a room each, under limits no other namespace shares. `relay-server.test.mjs` covers the shared
 * pipe; these cover what this namespace adds. Real sockets on an ephemeral port; `IP_HEADER` lets
 * one test speak from several addresses.
 */
import { spawn } from 'node:child_process';
import path from 'node:path';
import v8 from 'node:v8';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it, vi } from 'vitest';
import WebSocket from 'ws';
import { createRelay, IDLE_MS, STALL_MS } from '../server.mjs';

const ROOM = '7c1d3e5f9a0b2c4d6e8f1a3b5c7d9e0f';
const OTHER = '0123456789abcdef0123456789abcdef';
const IP_HEADER = 'x-test-ip';
const MiB = 1024 * 1024;
const SPACES = {
  phone: ['', 'rooms', 'dashboard', 'phone'],
  cluster: ['/cluster', 'clusterRooms', 'server', 'system'],
  federation: ['/federation', 'federationRooms', 'inviter', 'joiner'],
  braintrust: ['/braintrust', 'braintrustRooms', 'server', 'client'],
};
const OTHERS = ['phone', 'cluster', 'federation'];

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
  relay = createRelay({ log: () => {}, clientIpHeader: IP_HEADER, ...options });
  await new Promise((resolve) => relay.server.listen(0, '127.0.0.1', resolve));
  const address = relay.server.address();
  if (address === null || typeof address === 'string') throw new Error('no TCP port');
  return `ws://127.0.0.1:${address.port}`;
}

function connect(url, { ip = '192.0.2.1', ...options } = {}) {
  const socket = new WebSocket(url, { headers: { [IP_HEADER]: ip }, ...options });
  sockets.push(socket);
  return new Promise((resolve, reject) => {
    socket.once('open', () => resolve(socket));
    socket.once('error', reject);
  });
}

/** Connects and joins `space`, resolving once the relay holds the socket in its room. */
async function join(origin, space, role, room = ROOM, options = {}) {
  const [at, rooms] = SPACES[space];
  const before = relay[rooms].get(room)?.[role];
  const socket = await connect(`${origin}${at}`, options);
  socket.send(JSON.stringify({ type: 'join', room, role }));
  await until(() => {
    const held = relay[rooms].get(room)?.[role];
    return held !== undefined && held !== before;
  });
  return socket;
}

/** Joins both roles of `room` in `space`; `held` is the relay's own socket to the second. */
async function joinPair(origin, space, room = ROOM, options = {}) {
  const [, rooms, first, second] = SPACES[space];
  const sender = await join(origin, space, first, room, options);
  const peer = await join(origin, space, second, room, options);
  return { sender, peer, held: relay[rooms].get(room)[second] };
}

/** Sends a join on `/braintrust` that the relay should refuse; resolves with the close code. */
async function refusedJoin(origin, join, options = {}) {
  const socket = await connect(`${origin}/braintrust`, options);
  const shut = closed(socket);
  socket.send(typeof join === 'object' && !Buffer.isBuffer(join) ? JSON.stringify(join) : join);
  return shut;
}

const asJoin = (role, room = ROOM) => ({ type: 'join', room, role });
const roomName = (i) => i.toString(16).padStart(32, '0');

/** Passes one frame each way through a pair. */
async function expectPasses({ sender, peer }) {
  for (const [from, to] of [
    [sender, peer],
    [peer, sender],
  ]) {
    const got = nextMessage(to);
    from.send(Buffer.from('ping me'));
    expect(await got).toBe('ping me');
  }
}

/** A pair in each other namespace joins and passes frames, from the address that filled this one. */
async function expectOthersOpen(origin) {
  for (const space of OTHERS) await expectPasses(await joinPair(origin, space));
}

function nextMessage(socket) {
  return new Promise((resolve) => socket.once('message', (data) => resolve(String(data))));
}

function closed(socket) {
  return new Promise((resolve) => socket.once('close', (code) => resolve(code)));
}

/** Resolves once the relay has handled all `socket` sent: it answers a ping in turn. */
function handled(socket) {
  socket.ping();
  return new Promise((resolve) => socket.once('pong', () => resolve()));
}

async function until(check, tries = 100) {
  for (let i = 0; i < tries && !check(); i += 1) await new Promise((r) => setTimeout(r, 10));
}

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

/** Pauses `peer` and sends 60,000-byte frames until over `bytes` wait in the relay for it. */
async function fill({ sender, peer, held }, bytes) {
  peer.pause();
  while (held.bufferedAmount <= bytes && held.readyState === WebSocket.OPEN) {
    sender.send(Buffer.alloc(60_000));
    await handled(sender);
  }
}

/** Makes the relay's socket `held` keep every frame; calling one returned callback lets one go out. */
function holdFrames(held) {
  const waiting = [];
  held.send = (_data, _options, sent) => waiting.push(sent);
  Object.defineProperty(held, 'bufferedAmount', { value: 1 });
  return waiting;
}

/** Runs `server.mjs` with `env` until its start line, or its exit code and stderr, which it returns. */
function startUp(env) {
  const server = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'server.mjs');
  const child = spawn(process.execPath, [server], {
    env: { ...process.env, PORT: '0', RELAY_HOST: '127.0.0.1', ...env },
  });
  let errors = '';
  child.stderr.on('data', (chunk) => (errors += chunk));
  return new Promise((resolve) => {
    child.stdout.once('data', (chunk) => {
      resolve(String(chunk));
      child.kill();
    });
    child.once('close', (code) => resolve(`exit ${code}: ${errors}`));
  });
}

describe('braintrust namespace (T-12090)', () => {
  it('forwards binary and text both ways unchanged, logging ns=braintrust and no contents (T-12090)', async () => {
    const lines = [];
    const origin = await start({ log: (line) => lines.push(line) });
    const { sender, peer } = await joinPair(origin, 'braintrust');
    const frames = [Buffer.from([0, 255, 128, 10]), 'sealed-text', Buffer.alloc(65_535, 7)];
    for (const [from, to] of [
      [sender, peer],
      [peer, sender],
    ]) {
      const got = [];
      to.on('message', (data, isBinary) => got.push(isBinary ? data : String(data)));
      for (const frame of frames) from.send(frame);
      await until(() => got.length === frames.length);
      expect(got).toEqual(frames);
    }
    expect(lines).toEqual([
      `join room=${ROOM.slice(0, 6)}… role=server ns=braintrust`,
      `join room=${ROOM.slice(0, 6)}… role=client ns=braintrust`,
    ]);
  });

  it('keeps one room name apart from every other namespace, both ways, and sweeps its own (T-12090)', async () => {
    let clock = 1_000_000;
    const origin = await start({ now: () => clock });
    const pairs = {};
    for (const space of Object.keys(SPACES)) pairs[space] = await joinPair(origin, space);
    const got = [];
    for (const [space, { peer }] of Object.entries(pairs)) {
      peer.on('message', (data) => got.push(`${space} got ${data}`));
    }
    for (const [space, { sender }] of Object.entries(pairs)) {
      sender.send(space);
      await handled(sender);
    }
    await until(() => got.length >= 4);
    await wait(50);
    expect(got.sort()).toEqual(
      Object.keys(SPACES)
        .map((space) => `${space} got ${space}`)
        .sort(),
    );

    const shut = Promise.all([pairs.braintrust.sender, pairs.braintrust.peer].map(closed));
    clock += IDLE_MS + 1;
    relay.sweep();
    expect(relay.braintrustRooms.size).toBe(0);
    expect(await shut).toEqual([1001, 1001]);
  });

  it('closes 1008 on a missing or malformed room or role, a foreign role, or no join (T-12090)', async () => {
    const origin = await start({ joinMs: 200 });
    const bad = [
      { type: 'join', role: 'server' },
      asJoin('server', ROOM.toUpperCase()),
      asJoin('server', ROOM.slice(1)),
      { type: 'join', room: ROOM },
      asJoin('constructor'),
      asJoin('phone'),
      asJoin('system'),
      asJoin('joiner'),
      'not json',
      Buffer.from(JSON.stringify(asJoin('server'))),
    ];
    for (const join of bad) expect(await refusedJoin(origin, join)).toBe(1008);
    expect(await closed(await connect(`${origin}/braintrust`))).toBe(1008);
    // The reverse: this namespace's `client` on another's path, a trailing slash being the phone's.
    for (const at of ['', '/cluster', '/federation', '/braintrust/']) {
      const socket = await connect(`${origin}${at}`);
      const shut = closed(socket);
      socket.send(JSON.stringify(asJoin('client')));
      expect(await shut).toBe(1008);
    }
    expect(relay.braintrustRooms.size + relay.rooms.size).toBe(0);
  });

  it('replaces a second socket of a role with 4000 and leaves its peer joined (T-12090)', async () => {
    const origin = await start();
    const { sender, peer } = await joinPair(origin, 'braintrust');
    const shut = closed(peer);
    const fresh = await join(origin, 'braintrust', 'client');
    expect(await shut).toBe(4000);
    await expectPasses({ sender, peer: fresh });
  });

  it('holds 64 sockets of a role per address, closing the 65th 4429 (T-12090)', async () => {
    const origin = await start();
    const servers = [];
    for (let i = 0; i < 64; i += 1) {
      servers.push(await join(origin, 'braintrust', 'server', roomName(i)));
    }
    expect(relay.braintrustRooms.size).toBe(64);
    expect(await refusedJoin(origin, asJoin('server', roomName(64)))).toBe(4429);
    // Even to replace its own: the replaced socket counts until it closes.
    expect(await refusedJoin(origin, asJoin('server', roomName(0)))).toBe(4429);
    expect(relay.braintrustRooms.size).toBe(64);

    const client = await join(origin, 'braintrust', 'client', roomName(0));
    await expectPasses({ sender: servers[0], peer: client });
    await joinPair(origin, 'braintrust', OTHER, { ip: '192.0.2.2' });
    await expectOthersOpen(origin);

    servers[1].terminate();
    await until(() => !relay.braintrustRooms.has(roomName(1)));
    await join(origin, 'braintrust', 'server', roomName(64));
    expect(relay.braintrustRooms.has(roomName(64))).toBe(true);
  }, 30_000);

  it('holds 16 sockets not yet joined per address, refusing the 17th with 429 (T-12090)', async () => {
    const origin = await start();
    const pair = await joinPair(origin, 'braintrust');
    const waiting = [];
    for (let i = 0; i < 16; i += 1) waiting.push(await connect(`${origin}/braintrust`));
    await expect(connect(`${origin}/braintrust`)).rejects.toThrow(/429/);
    await expectPasses(pair);
    await joinPair(origin, 'braintrust', OTHER, { ip: '192.0.2.2' });
    await expectOthersOpen(origin);

    // A join frees its place at once; the socket closing later must not free a second.
    waiting[0].send(JSON.stringify(asJoin('server', roomName(1))));
    await until(() => relay.braintrustRooms.has(roomName(1)));
    waiting[0].terminate();
    await until(() => !relay.braintrustRooms.has(roomName(1)));
    await connect(`${origin}/braintrust`);
    await expect(connect(`${origin}/braintrust`)).rejects.toThrow(/429/);

    // So does closing without a join, once the relay has seen it.
    waiting[1].terminate();
    let next;
    for (let i = 0; i < 100 && !next; i += 1) {
      next = await connect(`${origin}/braintrust`).catch(() => wait(10));
    }
    expect(next?.readyState).toBe(WebSocket.OPEN);
  });

  it('holds 1,000 rooms by default, closing a join to one more 1013 (T-12090)', async () => {
    const origin = await start();
    // 100 at a time: many more at once overrun the listen backlog, and are refused.
    for (let from = 0; from < 1_000; from += 100) {
      await Promise.all(
        Array.from({ length: 100 }, (_, i) => {
          const options = { ip: `198.51.100.${(from + i) % 16}` };
          return join(origin, 'braintrust', 'server', roomName(from + i), options);
        }),
      );
    }
    expect(relay.braintrustRooms.size).toBe(1_000);
    expect(await refusedJoin(origin, asJoin('server', roomName(1_000)))).toBe(1013);
  }, 30_000);

  it('caps its rooms apart from maxRooms, closing a new one past it 1013 (T-12090)', async () => {
    const origin = await start({ maxBraintrustRooms: 2, maxRooms: 3 });
    const server = await join(origin, 'braintrust', 'server');
    await join(origin, 'braintrust', 'server', OTHER);
    expect(await refusedJoin(origin, asJoin('server', roomName(1)))).toBe(1013);
    await expectPasses({ sender: server, peer: await join(origin, 'braintrust', 'client') });
    await expectOthersOpen(origin);
  });

  it('still joins with every other namespace full by rooms and sockets (T-12090)', async () => {
    const origin = await start({
      maxRooms: 3,
      maxPerIp: 2,
      maxClusterPerIp: 2,
      maxFederationPerIp: 2,
    });
    await expectOthersOpen(origin);
    for (const space of OTHERS) {
      await expect(connect(`${origin}${SPACES[space][0]}`)).rejects.toThrow(/429/);
    }
    await expectPasses(await joinPair(origin, 'braintrust'));
  });

  it('past its unsent total cuts the peer holding the most, whoever crossed it (T-12090)', async () => {
    const lines = [];
    const origin = await start({
      maxBraintrustUnsent: 1.5 * MiB,
      log: (line) => lines.push(line),
    });
    const most = await joinPair(origin, 'braintrust', roomName(1));
    const less = await joinPair(origin, 'braintrust', roomName(2));
    const last = await joinPair(origin, 'braintrust', roomName(3));
    await fill(most, 0.8 * MiB);
    await fill(less, 0.4 * MiB);
    expect([most, less].map(({ held }) => held.readyState)).toEqual([1, 1]);

    await fill(last, 0.3 * MiB);
    expect([most, less, last].map(({ held }) => held.readyState === WebSocket.OPEN)).toEqual([
      false,
      true,
      true,
    ]);
    expect(most.sender.readyState).toBe(WebSocket.OPEN);
    const cuts = lines.filter((line) => !line.startsWith('join') && !line.startsWith('leave'));
    expect(cuts).toEqual([`full room=${roomName(1).slice(0, 6)}… role=client ns=braintrust`]);
  });

  it('counts 512 bytes a frame in its unsent total, so tiny frames fill it (T-12090)', async () => {
    const lines = [];
    const origin = await start({
      maxBraintrustUnsent: 300 * 1024,
      log: (line) => lines.push(line),
    });
    const pair = await joinPair(origin, 'braintrust');
    await fill(pair, 0);
    for (let i = 0; i < 1_000; i += 1) pair.sender.send('x');
    await handled(pair.sender);
    expect(pair.held.readyState).not.toBe(WebSocket.OPEN);
    expect(lines.filter((line) => /^(full|slow)/.test(line))).toEqual([
      `full room=${ROOM.slice(0, 6)}… role=client ns=braintrust`,
    ]);
  });

  it('takes what waited for a closed socket off its unsent total (T-12090)', async () => {
    const lines = [];
    const origin = await start({
      maxBraintrustUnsent: 400 * 1024,
      log: (line) => lines.push(line),
    });
    const gone = await joinPair(origin, 'braintrust', roomName(1));
    const stays = await joinPair(origin, 'braintrust', roomName(2));
    holdFrames(gone.held);
    holdFrames(stays.held);
    for (let i = 0; i < 3; i += 1) gone.sender.send(Buffer.alloc(60_000));
    await handled(gone.sender);
    gone.peer.terminate();
    await until(() => !relay.braintrustRooms.get(roomName(1)).client);

    // Within the total alone, past it with the closed socket's three.
    for (let i = 0; i < 5; i += 1) stays.sender.send(Buffer.alloc(60_000));
    await handled(stays.sender);
    expect(stays.held.readyState).toBe(WebSocket.OPEN);
    expect(lines.filter((line) => line.startsWith('full'))).toEqual([]);
  });

  it('passes a 4 MiB body, and other namespaces join, with the 64 MiB filled by slow readers (T-12090)', async () => {
    const origin = await start();
    const slow = [];
    for (let i = 0; i < 72; i += 1) {
      const options = { ip: `198.51.100.${i % 2}` };
      slow.push(await joinPair(origin, 'braintrust', roomName(i), options));
    }
    for (const pair of slow) await fill(pair, 0.9 * MiB);
    const open = slow.filter(({ held }) => held.readyState === WebSocket.OPEN).length;
    expect(open).toBeGreaterThan(60);
    expect(open).toBeLessThan(72);

    const { sender, peer } = await joinPair(origin, 'braintrust');
    let got = 0;
    peer.on('message', (data) => (got += data.length));
    // Four frames unread at most, as the sync's credit window allows.
    for (let sent = 0; sent < 4 * MiB; sent += 4 * 65_000) {
      for (let i = 0; i < 4; i += 1) sender.send(Buffer.alloc(65_000));
      await until(() => got === sent + 4 * 65_000);
    }
    expect(got).toBeGreaterThanOrEqual(4 * MiB);
    await expectOthersOpen(origin);
  }, 60_000);

  it('cuts a peer that never reads 1-byte frames before the heap grows 10 MiB (T-12090)', async () => {
    v8.setFlagsFromString('--expose_gc');
    const gc = vm.runInNewContext('gc');
    const origin = await start();
    const pair = await joinPair(origin, 'braintrust');
    await fill(pair, 0);
    // Raw masked frames with a zero mask, so many reach the relay in one read.
    const batch = Buffer.concat(Array(8_000).fill(Buffer.from([0x82, 0x81, 0, 0, 0, 0, 120])));
    gc();
    const before = process.memoryUsage().heapUsed;
    let most = 0;
    for (let i = 0; i < 1_000 && most < 10 * MiB; i += 1) {
      await new Promise((resolve) => pair.sender._socket.write(batch, () => resolve()));
      await new Promise((resolve) => setImmediate(resolve));
      if (pair.held.readyState !== WebSocket.OPEN) break;
      gc();
      most = Math.max(most, process.memoryUsage().heapUsed - before);
    }
    expect(most).toBeLessThan(10 * MiB);
    expect(pair.held.readyState).not.toBe(WebSocket.OPEN);
    expect(pair.sender.readyState).toBe(WebSocket.OPEN);
  }, 60_000);

  it('cuts a peer none of whose unsent frames goes out for stallMs, not one that drains (T-12090)', async () => {
    const lines = [];
    const origin = await start({ stallMs: 600, log: (line) => lines.push(line) });
    const stalled = await joinPair(origin, 'braintrust', roomName(1));
    const drains = await joinPair(origin, 'braintrust', roomName(2));
    const phone = await joinPair(origin, 'phone');
    await fill(phone, 0);
    await fill(drains, 0);
    await fill(stalled, 0);
    await wait(200);
    expect(stalled.held.readyState).toBe(WebSocket.OPEN);
    drains.peer.resume();
    await until(() => stalled.held.readyState !== WebSocket.OPEN, 200);
    expect(stalled.held.readyState).not.toBe(WebSocket.OPEN);
    await wait(700);
    expect(stalled.sender.readyState).toBe(WebSocket.OPEN);
    expect(phone.held.readyState).toBe(WebSocket.OPEN);
    expect(drains.held.bufferedAmount).toBe(0);
    await expectPasses(drains);
    const cuts = lines.filter((line) => line.startsWith('stall'));
    expect(cuts).toEqual([`stall room=${roomName(1).slice(0, 6)}… role=client ns=braintrust`]);
    expect(STALL_MS).toBe(60_000);
  });

  it('starts stallMs again at each frame that goes out while others wait (T-12090)', async () => {
    const origin = await start({ stallMs: 600 });
    const { sender, held } = await joinPair(origin, 'braintrust');
    const waiting = holdFrames(held);
    for (let i = 0; i < 4; i += 1) sender.send('x');
    await handled(sender);
    for (let i = 0; i < 3; i += 1) {
      await wait(400);
      waiting.shift()();
    }
    expect(held.readyState).toBe(WebSocket.OPEN);
    await until(() => held.readyState !== WebSocket.OPEN, 200);
    expect(held.readyState).not.toBe(WebSocket.OPEN);
  });

  it('gives a waiting frame 60 s by default (T-12090)', async () => {
    const origin = await start();
    const { sender, held } = await joinPair(origin, 'braintrust');
    holdFrames(held);
    const timers = vi.spyOn(globalThis, 'setTimeout');
    try {
      sender.send('x');
      await handled(sender);
      expect(timers.mock.calls.map(([, ms]) => ms)).toEqual([60_000]);
    } finally {
      timers.mockRestore();
    }
  });

  it('terminates a socket with the last ping unanswered at the next, here alone (T-12090)', async () => {
    const origin = await start({ pingMs: 150 });
    const mute = { autoPong: false };
    const phone = await join(origin, 'phone', 'phone', ROOM, mute);
    const server = await join(origin, 'braintrust', 'server');
    const client = await join(origin, 'braintrust', 'client', ROOM, mute);
    let pings = 0;
    client.on('ping', () => (pings += 1));
    expect(await closed(client)).toBe(1006);
    expect(pings).toBe(1);
    await wait(400);
    expect(server.readyState).toBe(WebSocket.OPEN);
    expect(phone.readyState).toBe(WebSocket.OPEN);
  });

  it("past a quarter of the day's bytes closes that address 4429 until 00:00 UTC (T-12090)", async () => {
    let clock = Date.UTC(2026, 0, 1, 23, 0);
    const lines = [];
    const origin = await start({
      now: () => clock,
      log: (line) => lines.push(line),
      maxBraintrustBytesDay: 4_000,
    });
    const heavy = { ip: '198.51.100.7' };
    const server = await join(origin, 'braintrust', 'server');
    const client = await join(origin, 'braintrust', 'client', ROOM, heavy);
    const second = await join(origin, 'braintrust', 'client', OTHER, heavy);
    // A frame with no peer goes nowhere, so it is not charged.
    second.send(Buffer.alloc(3_000));
    await handled(second);
    // 996 bytes and their 4-byte frame header: the whole quarter.
    const got = nextMessage(server);
    client.send(Buffer.alloc(996, 'z'));
    expect(await got).toBe('z'.repeat(996));
    await handled(client);
    expect(client.readyState).toBe(WebSocket.OPEN);

    const over = [];
    server.on('message', (data) => over.push(data));
    const shut = Promise.all([closed(client), closed(second)]);
    client.send('');
    expect(await shut).toEqual([4429, 4429]);
    expect(await refusedJoin(origin, asJoin('client'), heavy)).toBe(4429);
    expect(over).toEqual([]);
    await expectPasses({ sender: server, peer: await join(origin, 'braintrust', 'client') });
    await expectOthersOpen(origin);
    expect(lines.filter((line) => line.startsWith('spent'))).toEqual([
      'spent day=address ns=braintrust',
    ]);
    expect(lines.join('\n')).not.toMatch(/zzz|198\.51|7c1d3e5/);

    clock += 60 * 60 * 1000;
    const back = await join(origin, 'braintrust', 'client', ROOM, heavy);
    await expectPasses({ sender: server, peer: back });
  });

  it("past the day's bytes closes every socket here 1013 until 00:00 UTC (T-12090)", async () => {
    let clock = Date.UTC(2026, 0, 1, 23, 0);
    const origin = await start({ now: () => clock, maxBraintrustBytesDay: 4_000 });
    const server = await join(origin, 'braintrust', 'server');
    let got = 0;
    server.on('message', (data) => (got += data.length));
    let client;
    for (let i = 1; i <= 4; i += 1) {
      client = await join(origin, 'braintrust', 'client', ROOM, { ip: `198.51.100.${i}` });
      client.send(Buffer.alloc(996));
      await until(() => got === i * 996);
    }
    expect(got).toBe(4 * 996);
    expect([server.readyState, client.readyState]).toEqual([WebSocket.OPEN, WebSocket.OPEN]);

    const shut = Promise.all([closed(server), closed(client)]);
    server.send('x');
    expect(await shut).toEqual([1013, 1013]);
    const fresh = { ip: '198.51.100.9' };
    expect(await refusedJoin(origin, asJoin('client'), fresh)).toBe(1013);
    await expectOthersOpen(origin);

    clock += 60 * 60 * 1000;
    await expectPasses(await joinPair(origin, 'braintrust', ROOM, fresh));
  });

  it('reads its three settings from the environment (T-12090)', async () => {
    const line = await startUp({
      RELAY_MAX_BRAINTRUST_PER_IP: '65',
      RELAY_MAX_BRAINTRUST_ROOMS: '1001',
      RELAY_MAX_BRAINTRUST_BYTES_DAY: '100000000',
    });
    expect(line).toContain('maxBraintrustPerIp=65');
    expect(line).toContain('maxBraintrustRooms=1001');
    expect(line).toContain('maxBraintrustBytesDay=100000000');
  });

  const LIMITS = [
    'RELAY_MAX_BRAINTRUST_PER_IP',
    'RELAY_MAX_BRAINTRUST_ROOMS',
    'RELAY_MAX_BRAINTRUST_BYTES_DAY',
  ];

  it.each(LIMITS.flatMap((name) => ['100MB', '-1', 'Infinity'].map((value) => [name, value])))(
    'refuses to start with %s=%s, naming the setting (T-12090)',
    async (name, value) => {
      const said = await startUp({ [name]: value });
      expect(said).toMatch(/^exit 1: /);
      expect(said).toContain(`${name} must be a number, 0 or more, not "${value}"`);
    },
  );

  it.each([undefined, ''])('starts on the defaults when all are %j (T-12090)', async (value) => {
    const line = await startUp(Object.fromEntries(LIMITS.map((name) => [name, value])));
    expect(line).toMatch(/^relay listening/);
    expect(line).not.toContain('maxBraintrust');
  });

  it.each([
    ...LIMITS,
    'RELAY_MAX_PER_IP',
    'RELAY_MAX_CLUSTER_PER_IP',
    'RELAY_MAX_FEDERATION_PER_IP',
    'RELAY_MAX_ROOMS',
    'RELAY_MAX_BUFFERED',
    'RELAY_TRUSTED_HOPS',
    'RELAY_PING_MS',
  ])('reads %s of only spaces as unset, not 0 (T-12102)', async (name) => {
    const [unset, blank] = await Promise.all([startUp({ [name]: '' }), startUp({ [name]: '  ' })]);
    const settings = (line) => line.slice(line.indexOf('('));
    expect(unset).toMatch(/^relay listening/);
    expect(settings(blank)).toBe(settings(unset));
  });

  // Where 8080 is taken, the refusal names it, which shows the same.
  it.each(['', '  '])('listens on 8080 when PORT is %j (T-12108)', async (value) => {
    expect(await startUp({ PORT: value })).toMatch(/127\.0\.0\.1:8080\b/);
  });
});
