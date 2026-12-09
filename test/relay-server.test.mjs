/**
 * The phone relay (`server.mjs`): joining a room by a first clear-text frame, forwarding both
 * ways, replacing a stale socket of the same kind, refusing oversize frames, bad or missing joins,
 * a peer that stops reading, too many sockets per IP and too many rooms, dropping idle rooms on a
 * fake clock, and logging no frame contents. Real sockets on an ephemeral port.
 */
import net from 'node:net';
import { afterEach, describe, expect, it } from 'vitest';
import WebSocket from 'ws';
import { createRelay, MAX_FRAME, IDLE_MS, PING_MS } from '../server.mjs';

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
