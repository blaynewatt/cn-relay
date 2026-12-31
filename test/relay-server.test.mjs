/**
 * The phone relay (`server.mjs`): joining a room by a first clear-text frame, forwarding both
 * ways, replacing a stale socket of the same kind, refusing oversize frames, bad or missing joins,
 * a peer that stops reading, too many sockets per IP and too many rooms, dropping idle rooms on a
 * fake clock, and logging no frame contents. Real sockets on an ephemeral port.
 */
import net from 'node:net';
import v8 from 'node:v8';
import vm from 'node:vm';
import { afterEach, describe, expect, it } from 'vitest';
import WebSocket from 'ws';
import { createRelay, MAX_CHUNKS, MAX_FRAGMENTS, MAX_FRAME, IDLE_MS, PING_MS } from '../server.mjs';

const ROOM = '3f9c0d2a7b1e4c6f8a0b2d4e6f8a1c3e';
const OTHER = '0123456789abcdef0123456789abcdef';
const SECRET = 'sealed-frame-7f3a';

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

function connect(origin, headers = {}) {
  const socket = new WebSocket(origin, { headers });
  sockets.push(socket);
  return new Promise((resolve, reject) => {
    socket.once('open', () => resolve(socket));
    socket.once('error', reject);
  });
}

/** Connects and joins, resolving once the relay holds the socket in its room. */
async function join(origin, role, room = ROOM, headers = {}) {
  const before = relay.rooms.get(room)?.[role];
  const socket = await connect(origin, headers);
  socket.send(JSON.stringify({ type: 'join', room, role }));
  await until(() => {
    const held = relay.rooms.get(room)?.[role];
    return held !== undefined && held !== before;
  });
  return socket;
}

function nextMessage(socket) {
  return new Promise((resolve) => socket.once('message', (data) => resolve(String(data))));
}

function closed(socket) {
  return new Promise((resolve) => socket.once('close', (code) => resolve(code)));
}

async function until(check) {
  for (let i = 0; i < 100 && !check(); i += 1) await new Promise((r) => setTimeout(r, 10));
}

describe('phone relay', () => {
  it('forwards frames both ways between the dashboard and the phone in one room', async () => {
    const origin = await start();
    const dashboard = await join(origin, 'dashboard');
    const phone = await join(origin, 'phone');
    const other = await join(origin, 'phone', OTHER);
    let leaked = false;
    other.on('message', () => (leaked = true));

    const atPhone = nextMessage(phone);
    dashboard.send(Buffer.from('to-phone'));
    expect(await atPhone).toBe('to-phone');
    const atDashboard = nextMessage(dashboard);
    phone.send(Buffer.from('to-dashboard'));
    expect(await atDashboard).toBe('to-dashboard');
    expect(leaked).toBe(false);
  });

  it('replaces a stale socket of the same kind and forwards to the new one', async () => {
    const origin = await start();
    const dashboard = await join(origin, 'dashboard');
    const stale = await join(origin, 'phone');
    const staleClosed = closed(stale);
    const fresh = await join(origin, 'phone');
    expect(await staleClosed).toBe(4000);

    const atFresh = nextMessage(fresh);
    dashboard.send(Buffer.from('hello'));
    expect(await atFresh).toBe('hello');
  });

  it('refuses a frame over 65,535 bytes', async () => {
    const origin = await start();
    const dashboard = await join(origin, 'dashboard');
    await join(origin, 'phone');
    const shut = closed(dashboard);
    dashboard.send(Buffer.alloc(MAX_FRAME + 1));
    expect(await shut).toBe(1009);
  });

  it('closes a socket whose first frame is not a valid join, or that sends none in time', async () => {
    const origin = await start({ joinMs: 50 });
    const bad = [
      JSON.stringify({ type: 'join', room: ROOM, role: 'tablet' }),
      JSON.stringify({ type: 'join', room: 'Q3VX9KLM2PZ8RTYW4NBCDA', role: 'phone' }),
      JSON.stringify({ type: 'hello', room: ROOM, role: 'phone' }),
      'not json',
    ];
    for (const frame of bad) {
      const socket = await connect(origin);
      const shut = closed(socket);
      socket.send(frame);
      expect(await shut).toBe(1008);
    }
    const binary = await connect(origin);
    const binaryShut = closed(binary);
    binary.send(Buffer.from(JSON.stringify({ type: 'join', room: ROOM, role: 'phone' })));
    expect(await binaryShut).toBe(1008);
    const silent = await connect(origin);
    expect(await closed(silent)).toBe(1008);
    expect(relay.rooms.size).toBe(0);
  });

  it('survives an unparseable upgrade URL and keeps serving', async () => {
    const origin = await start();
    const { port } = new URL(origin);
    const reply = await new Promise((resolve) => {
      const raw = net.connect(Number(port), '127.0.0.1', () => {
        raw.write(
          'GET http://[ HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
            'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n',
        );
      });
      raw.once('data', (chunk) => {
        resolve(String(chunk));
        raw.destroy();
      });
      raw.on('error', () => resolve(''));
    });
    expect(reply).toMatch(/^HTTP\/1\.1 \d{3}/);
    await join(origin, 'dashboard');
  });

  it('closes a peer that stops reading once its send buffer passes the cap', async () => {
    const origin = await start({ maxBuffered: 256 * 1024 });
    const dashboard = await join(origin, 'dashboard');
    const phone = await join(origin, 'phone');
    phone.pause();
    const frame = Buffer.alloc(MAX_FRAME - 1024);
    for (let i = 0; i < 2000 && relay.rooms.get(ROOM)?.phone; i += 1) {
      await new Promise((resolve) => dashboard.send(frame, () => resolve()));
    }
    await until(() => !relay.rooms.get(ROOM)?.phone);
    expect(relay.rooms.get(ROOM)?.phone).toBeUndefined();
    expect(dashboard.readyState).toBe(WebSocket.OPEN);
  });

  it('caps open sockets per IP on the socket address, ignoring a spoofed x-forwarded-for', async () => {
    const origin = await start({ maxPerIp: 2 });
    const spoof = (i) => ({ 'x-forwarded-for': `10.0.0.${i}, 127.0.0.1` });
    await join(origin, 'dashboard', ROOM, spoof(1));
    await join(origin, 'phone', ROOM, spoof(2));
    await expect(connect(origin, spoof(3))).rejects.toThrow(/429/);
  });

  it('with trusted hops, caps per IP on the entry the outermost trusted proxy appended', async () => {
    const origin = await start({ maxPerIp: 2, trustedHops: 1 });
    const behind = (ip) => ({ 'x-forwarded-for': `10.0.0.9, ${ip}` });
    await join(origin, 'dashboard', ROOM, behind('203.0.113.5'));
    await join(origin, 'phone', ROOM, behind('203.0.113.5'));
    await expect(connect(origin, behind('203.0.113.5'))).rejects.toThrow(/429/);
    await join(origin, 'phone', OTHER, behind('203.0.113.6'));
  });

  it('with clientIpHeader, caps per IP on that header, before trusted hops, else the socket', async () => {
    const origin = await start({ maxPerIp: 2, trustedHops: 1, clientIpHeader: 'CF-Connecting-IP' });
    const tunnel = (ip) => ({ 'cf-connecting-ip': ip, 'x-forwarded-for': `10.0.0.${ip.length}` });
    await join(origin, 'dashboard', ROOM, tunnel('203.0.113.5'));
    await join(origin, 'phone', ROOM, tunnel('203.0.113.5'));
    await expect(connect(origin, tunnel('203.0.113.5'))).rejects.toThrow(/429/);
    await join(origin, 'phone', OTHER, tunnel('203.0.113.6'));
    await relay.close();

    // Header missing: the socket's address, not X-Forwarded-For, so a hop count cannot be forged in.
    const bare = await start({ maxPerIp: 1, trustedHops: 1, clientIpHeader: 'cf-connecting-ip' });
    await join(bare, 'dashboard', ROOM, { 'x-forwarded-for': '203.0.113.7' });
    await expect(connect(bare, { 'x-forwarded-for': '203.0.113.8' })).rejects.toThrow(/429/);
  });

  it('with logHeaders, logs the forwarding headers and chosen IP, and nothing when off', async () => {
    /** @type {string[]} */
    const lines = [];
    const forged = { 'x-forwarded-for': '6.6.6.6, 203.0.113.5' };
    let origin = await start({
      log: (line) => lines.push(line),
      logHeaders: true,
      trustedHops: 1,
    });
    await join(origin, 'dashboard', ROOM, forged);
    const logged = lines.filter((line) => line.startsWith('headers '));
    expect(logged).toHaveLength(1);
    expect(logged[0]).toContain('x-forwarded-for="6.6.6.6, 203.0.113.5"');
    expect(logged[0]).toContain('x-real-ip=null');
    expect(logged[0]).toMatch(/ socket="[^"]*127\.0\.0\.1" ip="203\.0\.113\.5"$/);
    expect(logged[0]).not.toContain(ROOM.slice(0, 6));
    await relay.close();

    /** @type {string[]} */
    const off = [];
    origin = await start({ log: (line) => off.push(line) });
    await join(origin, 'dashboard', ROOM, forged);
    expect(off).toEqual([`join room=${ROOM.slice(0, 6)}… role=dashboard`]);
  });

  it('refuses a new room once the room cap is reached', async () => {
    const origin = await start({ maxRooms: 1 });
    await join(origin, 'dashboard');
    const extra = await connect(origin);
    const shut = closed(extra);
    extra.send(JSON.stringify({ type: 'join', room: OTHER, role: 'dashboard' }));
    expect(await shut).toBe(1013);
    await join(origin, 'phone');
  });

  it('drops a room idle past 24 hours and the room when both sockets leave', async () => {
    let clock = 1_000_000;
    const origin = await start({ now: () => clock });
    const dashboard = await join(origin, 'dashboard');
    const phone = await join(origin, 'phone');
    expect(relay.rooms.size).toBe(1);

    clock += IDLE_MS - 1;
    relay.sweep();
    expect(relay.rooms.size).toBe(1);
    const shut = Promise.all([closed(dashboard), closed(phone)]);
    clock += 2;
    relay.sweep();
    expect(relay.rooms.size).toBe(0);
    await shut;

    const again = await join(origin, 'dashboard');
    expect(relay.rooms.size).toBe(1);
    again.close();
    await until(() => relay.rooms.size === 0);
    expect(relay.rooms.size).toBe(0);
  });

  it('logs no frame contents', async () => {
    /** @type {string[]} */
    const lines = [];
    const origin = await start({ log: (line) => lines.push(line) });
    const dashboard = await join(origin, 'dashboard');
    const phone = await join(origin, 'phone');
    const atPhone = nextMessage(phone);
    dashboard.send(Buffer.from(SECRET));
    await atPhone;
    phone.close();
    await until(() => lines.some((line) => line.includes('leave')));
    expect(lines.length).toBeGreaterThan(0);
    expect(lines.join('\n')).not.toContain(SECRET);
  });
});

/** Connects on `/cluster` and joins, resolving once the relay holds the socket in its room. */
async function clusterJoin(origin, role, room = ROOM, headers = {}) {
  const before = relay.clusterRooms.get(room)?.[role];
  const socket = await connect(`${origin}/cluster`, headers);
  socket.send(JSON.stringify({ type: 'join', room, role }));
  await until(() => {
    const held = relay.clusterRooms.get(room)?.[role];
    return held !== undefined && held !== before;
  });
  return socket;
}

describe('cluster namespace (T-9009)', () => {
  it('forwards frames both ways between a server and a system, logging ns=cluster (T-9009)', async () => {
    /** @type {string[]} */
    const lines = [];
    const origin = await start({ log: (line) => lines.push(line) });
    const server = await clusterJoin(origin, 'server');
    const system = await clusterJoin(origin, 'system');

    const atSystem = nextMessage(system);
    server.send(Buffer.from('to-system'));
    expect(await atSystem).toBe('to-system');
    const atServer = nextMessage(server);
    system.send(Buffer.from('to-server'));
    expect(await atServer).toBe('to-server');
    expect(relay.rooms.size).toBe(0);
    expect(lines).toContain(`join room=${ROOM.slice(0, 6)}… role=system ns=cluster`);
  });

  it('closes 1008 on a role from the other namespace (T-9009)', async () => {
    const origin = await start();
    const cases = [
      [`${origin}/cluster`, 'phone'],
      [`${origin}/cluster?x=1`, 'dashboard'],
      [origin, 'server'],
      [`${origin}/other`, 'system'],
    ];
    for (const [url, role] of cases) {
      const socket = await connect(url);
      const shut = closed(socket);
      socket.send(JSON.stringify({ type: 'join', room: ROOM, role }));
      expect(await shut).toBe(1008);
    }
    expect(relay.rooms.size + relay.clusterRooms.size).toBe(0);
  });

  it('counts sockets per IP in a separate pool for each namespace (T-9009)', async () => {
    const origin = await start({ maxPerIp: 1, maxClusterPerIp: 2 });
    await join(origin, 'dashboard');
    await expect(connect(origin)).rejects.toThrow(/429/);
    await clusterJoin(origin, 'server');
    await clusterJoin(origin, 'system');
    await expect(connect(`${origin}/cluster`)).rejects.toThrow(/429/);
  });

  it('treats /cluster/ with a trailing slash as the phone namespace (T-9009)', async () => {
    const origin = await start();
    const phone = await connect(`${origin}/cluster/`);
    phone.send(JSON.stringify({ type: 'join', room: ROOM, role: 'phone' }));
    await until(() => relay.rooms.get(ROOM)?.phone !== undefined);
    expect(relay.rooms.get(ROOM)?.phone).toBeDefined();
    const system = await connect(`${origin}/cluster/`);
    const shut = closed(system);
    system.send(JSON.stringify({ type: 'join', room: ROOM, role: 'system' }));
    expect(await shut).toBe(1008);
    expect(relay.clusterRooms.size).toBe(0);
  });

  it('frees a cluster per-IP slot when its socket closes (T-9009)', async () => {
    const origin = await start({ maxClusterPerIp: 1 });
    const server = await clusterJoin(origin, 'server');
    await expect(connect(`${origin}/cluster`)).rejects.toThrow(/429/);
    server.close();
    await until(() => !relay.clusterRooms.get(ROOM)?.server);
    await clusterJoin(origin, 'server');
    expect(relay.clusterRooms.get(ROOM)?.server).toBeDefined();
  });

  it('keeps a same-name room in each namespace apart, and sweeps both (T-9009)', async () => {
    let clock = 1_000_000;
    const origin = await start({ now: () => clock });
    const dashboard = await join(origin, 'dashboard');
    const phone = await join(origin, 'phone');
    const server = await clusterJoin(origin, 'server');
    const system = await clusterJoin(origin, 'system');

    expect(relay.rooms.has(ROOM) && relay.clusterRooms.has(ROOM)).toBe(true);

    const all = [dashboard, phone, server, system];
    const counts = all.map(() => 0);
    all.forEach((socket, i) => socket.on('message', () => (counts[i] += 1)));
    const atPhone = nextMessage(phone);
    dashboard.send(Buffer.from('phone-only'));
    expect(await atPhone).toBe('phone-only');
    const atServer = nextMessage(server);
    system.send(Buffer.from('cluster-only'));
    expect(await atServer).toBe('cluster-only');
    expect(counts).toEqual([0, 1, 1, 0]);

    const shut = Promise.all(all.map(closed));
    clock += IDLE_MS + 1;
    relay.sweep();
    expect(relay.rooms.size + relay.clusterRooms.size).toBe(0);
    expect(await shut).toEqual([1001, 1001, 1001, 1001]);
  });
});

/** Collects garbage, so `heapUsed` reads what is really held. */
const gc = (() => {
  v8.setFlagsFromString('--expose_gc');
  return vm.runInNewContext('gc');
})();

/** `arrayBuffers` once collected; Node takes freed buffers off that figure only a moment after. */
async function heldArrayBuffers() {
  gc();
  await new Promise((resolve) => setTimeout(resolve, 50));
  return process.memoryUsage().arrayBuffers;
}

/** One client frame as raw bytes: a zero mask leaves the data as it is. `data` under 126 bytes. */
function rawFrame(data, { opcode = 2, fin = true } = {}) {
  const head = Buffer.from([(fin ? 0x80 : 0) | opcode, 0x80 | data.length, 0, 0, 0, 0]);
  return Buffer.concat([head, data]);
}

/** Writes raw frames past the client's own framing, so many reach the relay in one read. */
function writeRaw(socket, bytes) {
  return new Promise((resolve) => socket._socket.write(bytes, () => resolve()));
}

const MiB = 1024 * 1024;
const SPACES = [
  ['phone', '', 'rooms', 'dashboard', 'phone'],
  ['cluster', '/cluster', 'clusterRooms', 'server', 'system'],
  ['federation', '/federation', 'federationRooms', 'inviter', 'joiner'],
];

async function joinPair(origin, [, path, rooms, senderRole, peerRole]) {
  const pair = [];
  for (const role of [senderRole, peerRole]) {
    const socket = await connect(`${origin}${path}`);
    socket.send(JSON.stringify({ type: 'join', room: ROOM, role }));
    await until(() => relay[rooms].get(ROOM)?.[role]);
    pair.push(socket);
  }
  return { sender: pair[0], peer: pair[1], held: relay[rooms].get(ROOM)[peerRole] };
}

/** Resolves once the relay has handled all `socket` sent: it answers a ping in turn. */
function handled(socket) {
  socket.ping();
  return new Promise((resolve) => socket.once('pong', () => resolve()));
}

/** Sends large frames until one waits in the relay for `held`; resolves with how many it sent. */
async function fillKernel(sender, held) {
  let sent = 0;
  for (; held.bufferedAmount === 0; sent += 1) {
    sender.send(Buffer.alloc(60_000));
    await handled(sender);
  }
  return sent;
}

/** Sends `batch` until the relay cuts `held`; resolves with the most heap it grew meanwhile. */
async function heapUntilCut(sender, held, batch) {
  await fillKernel(sender, held);
  gc();
  const before = process.memoryUsage().heapUsed;
  let most = 0;
  for (let sent = 0; sent < 64 * MiB && most < 10 * MiB; sent += batch.length) {
    await writeRaw(sender, batch);
    await new Promise((resolve) => setImmediate(resolve));
    if (held.readyState !== WebSocket.OPEN) break;
    gc();
    most = Math.max(most, process.memoryUsage().heapUsed - before);
  }
  return most;
}

describe('unsent frames are counted by the memory they hold (T-12078)', () => {
  it.each(SPACES)(
    'cuts a %s peer that never reads 1-byte frames before the heap grows 10 MiB (T-12078)',
    async (...space) => {
      const lines = [];
      const origin = await start({ log: (line) => lines.push(line) });
      const { sender, peer, held } = await joinPair(origin, space);
      peer.pause();
      const batch = Buffer.concat(Array(8_000).fill(rawFrame(Buffer.from('x'))));
      expect(await heapUntilCut(sender, held, batch)).toBeLessThan(10 * MiB);
      expect(held.readyState).not.toBe(WebSocket.OPEN);
      expect(sender.readyState).toBe(WebSocket.OPEN);
      const ns = space[0] === 'phone' ? '' : ` ns=${space[0]}`;
      const slow = lines.filter((line) => line.startsWith('slow'));
      expect(slow).toHaveLength(1);
      const prefix = `slow room=${ROOM.slice(0, 6)}… role=${space[4]}${ns} `;
      expect(slow[0].startsWith(prefix)).toBe(true);
      const [, frames, bytes] = slow[0].slice(prefix.length).match(/^frames=(\d+) bytes=(\d+)$/);
      // The large frame that filled the kernel, then 1-byte ones: past the cap by one frame.
      expect(Number(bytes)).toBe(60_000 + Number(frames) - 1);
      expect(Number(bytes) + 512 * Number(frames)).toBeGreaterThan(MiB);
      expect(Number(bytes) + 512 * (Number(frames) - 1)).toBeLessThanOrEqual(MiB);
    },
    60_000,
  );

  it('cuts a peer that never reads empty frames as early (T-12078)', async () => {
    const origin = await start({ log: () => {} });
    const { sender, peer, held } = await joinPair(origin, SPACES[0]);
    peer.pause();
    const batch = Buffer.concat(Array(8_000).fill(rawFrame(Buffer.alloc(0))));
    expect(await heapUntilCut(sender, held, batch)).toBeLessThan(10 * MiB);
    expect(held.readyState).not.toBe(WebSocket.OPEN);
  }, 60_000);

  it('holds no whole read for a tiny frame that waits (T-12078)', async () => {
    const origin = await start({ log: () => {} });
    const { sender, peer, held } = await joinPair(origin, SPACES[0]);
    peer.pause();
    await fillKernel(sender, held);
    // One 1-byte frame in each 64 KiB read; the relay drops the unasked-for pongs around it.
    const pong = rawFrame(Buffer.alloc(125), { opcode: 10 });
    const batch = Buffer.concat([rawFrame(Buffer.from('x')), ...Array(499).fill(pong)]);
    const before = await heldArrayBuffers();
    for (let i = 0; i < 500; i += 1) {
      await writeRaw(sender, batch);
      await new Promise((resolve) => setImmediate(resolve));
    }
    expect((await heldArrayBuffers()) - before).toBeLessThan(10 * MiB);
    expect(held.readyState).toBe(WebSocket.OPEN);
  }, 30_000);

  it('holds no shared pool slab for the header of a tiny frame that waits (T-12078)', async () => {
    const origin = await start({ log: () => {} });
    const { sender, peer, held } = await joinPair(origin, SPACES[0]);
    const other = await join(origin, 'dashboard', OTHER);
    other._socket.setNoDelay(true);
    peer.pause();
    await fillKernel(sender, held);
    // Another room's frames, each split over two reads: `ws` joins the halves in a buffer that Node
    // would cut from its shared 64 KiB pool, so two of them put the next header in a new slab.
    const split = Buffer.alloc(8 + 30_000);
    split.set([0x82, 0xfe, 30_000 >> 8, 30_000 & 255]);
    const before = await heldArrayBuffers();
    for (let i = 0; i < 400; i += 1) {
      for (const half of [0, 1, 0, 1]) {
        await writeRaw(other, split.subarray(half * 15_000, half ? undefined : 15_000));
        await new Promise((resolve) => setImmediate(resolve));
      }
      await writeRaw(sender, rawFrame(Buffer.from('x')));
      await new Promise((resolve) => setImmediate(resolve));
    }
    expect((await heldArrayBuffers()) - before).toBeLessThan(5 * MiB);
    expect(held.readyState).toBe(WebSocket.OPEN);
  }, 30_000);

  it('keeps a peer that stalls and drains again and again, losing nothing (T-12078)', async () => {
    const origin = await start({ log: () => {} });
    const { sender, peer, held } = await joinPair(origin, SPACES[0]);
    const got = [];
    peer.on('message', (data, isBinary) => got.push(`${isBinary} ${data}`));
    // Each round's waiting frames count about half of maxBuffered, so a count that kept them after
    // they drained would cut the peer by the third.
    for (let round = 0; round < 5; round += 1) {
      got.length = 0;
      peer.pause();
      const filled = await fillKernel(sender, held);
      const small = Array.from({ length: 900 }, (_, i) => [`${round}:${i}`, i % 2 === 0]);
      for (const [text, binary] of small) sender.send(text, { binary });
      await handled(sender);
      peer.resume();
      await until(() => got.length === filled + 900 && held.bufferedAmount === 0);
      expect(held.readyState).toBe(WebSocket.OPEN);
      expect(got.slice(filled)).toEqual(small.map(([text, binary]) => `${binary} ${text}`));
    }
  }, 30_000);

  it('still cuts a slow peer of large frames near maxBuffered (T-12078)', async () => {
    let unsentAtCut = 0;
    let held;
    const log = (line) => {
      if (line.startsWith('slow')) unsentAtCut = held.bufferedAmount;
    };
    const origin = await start({ log });
    const pair = await joinPair(origin, SPACES[0]);
    held = pair.held;
    pair.peer.pause();
    const frame = Buffer.alloc(60_000);
    for (let i = 0; i < 2000 && held.readyState === WebSocket.OPEN; i += 1) {
      await new Promise((resolve) => pair.sender.send(frame, () => resolve()));
    }
    await until(() => unsentAtCut > 0);
    expect(unsentAtCut).toBeGreaterThan(0.95 * MiB);
    expect(unsentAtCut).toBeLessThan(MiB + 2 * MAX_FRAME);
  });

  it('never cuts a reading peer, however many tiny frames arrive at once (T-12078)', async () => {
    const origin = await start({ log: () => {} });
    const { sender, peer, held } = await joinPair(origin, SPACES[0]);
    let got = 0;
    peer.on('message', () => (got += 1));
    // Each batch alone would count past maxBuffered if frames already sent on were counted.
    const batch = Buffer.concat(Array(9_000).fill(rawFrame(Buffer.from('x'))));
    for (let i = 1; i <= 10 && held.readyState === WebSocket.OPEN; i += 1) {
      await writeRaw(sender, batch);
      await until(() => got === i * 9_000);
    }
    expect(got).toBe(90_000);
    expect(held.readyState).toBe(WebSocket.OPEN);
  }, 30_000);

  it.each([
    ['closes', (socket) => socket.terminate()],
    ['errors', (socket) => socket._socket.resetAndDestroy()],
  ])(
    'starts a rejoined peer from zero after one %s with frames unsent (T-12078)',
    async (_, end) => {
      const origin = await start({ log: () => {} });
      const dashboard = await join(origin, 'dashboard');
      const frame = Buffer.alloc(16_000);
      for (let round = 0; round < 3; round += 1) {
        const phone = await join(origin, 'phone');
        const held = relay.rooms.get(ROOM).phone;
        phone.pause();
        for (let i = 0; i < 4000 && held.bufferedAmount < 0.6 * MiB; i += 1) {
          await new Promise((resolve) => dashboard.send(frame, () => resolve()));
        }
        expect(held.bufferedAmount).toBeGreaterThan(0.6 * MiB);
        expect(held.readyState).toBe(WebSocket.OPEN);
        end(phone);
        await until(() => !relay.rooms.get(ROOM)?.phone);
      }
    },
  );

  it('forwards binary and text unchanged, each as its own kind (T-12078)', async () => {
    const origin = await start({ log: () => {} });
    const { sender, peer } = await joinPair(origin, SPACES[0]);
    const got = [];
    peer.on('message', (data, isBinary) => got.push([data.toString('hex'), isBinary]));
    const bytes = Buffer.from([0, 255, 128, 10]);
    sender.send(bytes);
    sender.send('héllo');
    sender.send(Buffer.alloc(0));
    await until(() => got.length === 3);
    expect(got).toEqual([
      [bytes.toString('hex'), true],
      [Buffer.from('héllo').toString('hex'), false],
      ['', true],
    ]);
  });
});

describe('receive limits (T-12078)', () => {
  const fragments = (count) =>
    Buffer.concat(
      Array.from({ length: count }, (_, i) =>
        rawFrame(Buffer.from('x'), { opcode: i === 0 ? 2 : 0, fin: i === count - 1 }),
      ),
    );

  it('forwards a message of MAX_FRAGMENTS fragments, and closes only the sender of one more (T-12078)', async () => {
    const origin = await start({ log: () => {} });
    const { sender, peer } = await joinPair(origin, SPACES[0]);
    const whole = nextMessage(peer);
    await writeRaw(sender, fragments(MAX_FRAGMENTS));
    expect(await whole).toBe('x'.repeat(MAX_FRAGMENTS));
    const shut = closed(sender);
    await writeRaw(sender, fragments(MAX_FRAGMENTS + 1));
    expect(await shut).toBe(1008);
    expect(peer.readyState).toBe(WebSocket.OPEN);
  });

  it('closes only the sender of one frame dribbled in over MAX_CHUNKS reads (T-12078)', async () => {
    const origin = await start({ log: () => {} });
    const { sender, peer } = await joinPair(origin, SPACES[0]);
    let code;
    sender.once('close', (seen) => (code = seen));
    sender._socket.setNoDelay(true);
    // A 60,000-byte frame's header, then its bytes one at a time.
    await writeRaw(sender, Buffer.from([0x82, 0xfe, 60_000 >> 8, 60_000 & 255, 0, 0, 0, 0]));
    for (let i = 0; i < 10 * MAX_CHUNKS && code === undefined; i += 1) {
      if (sender._socket?.writable) sender._socket.write('x');
      await new Promise((resolve) => setImmediate(resolve));
    }
    expect(code).toBe(1008);
    expect(peer.readyState).toBe(WebSocket.OPEN);
  }, 30_000);
});

describe('keepalive ping (T-9125)', () => {
  it('pings every joined socket each pingMs, and a ping leaves the room idle clock alone', async () => {
    let clock = 1_000;
    const origin = await start({ pingMs: 40, now: () => clock, log: () => {} });
    const dashboard = await join(origin, 'dashboard');
    const phone = await join(origin, 'phone');
    const last = relay.rooms.get(ROOM).last;
    const pinged = (socket) => new Promise((resolve) => socket.once('ping', resolve));
    await Promise.all([pinged(dashboard), pinged(phone)]);
    clock += 5_000;
    await Promise.all([pinged(dashboard), pinged(phone)]);
    expect(relay.rooms.get(ROOM).last).toBe(last);
  });

  it('defaults to a ping each 60 s, inside the 900 s proxy idle cut', () => {
    expect(PING_MS).toBe(60_000);
  });
});
