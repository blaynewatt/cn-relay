#!/usr/bin/env node
// The phone relay: a dumb pipe between a dashboard and a phone. Each socket's first frame is a
// clear-text join, `{"type":"join","room":"<32 hex>","role":"dashboard"|"phone"}`; a room holds
// one socket of each role, and every later frame one sends goes to the other unchanged. Frames are
// sealed end to end, so the relay never decrypts, parses or logs them. Nothing is stored: the room
// map lives in memory. On path `/cluster` the same pipe pairs a task server and a System instead,
// with roles `server` and `system`, in rooms and a per-IP pool of its own; on `/federation` it pairs
// two clusters' task servers, roles `inviter` and `joiner`, likewise apart; on `/braintrust` a Brain
// Trust server and one of its devices, roles `server` and `client`, under limits all its own.
//
// Usage: PORT=8080 node server.mjs   (PORT defaults to 8080; tuning and deploying: README.md)

import http from 'node:http';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { WebSocketServer } from 'ws';

// `ws` puts each frame's 2-4 byte header in a slice of Node's shared 64 KiB buffer pool, so one
// waiting header would hold a whole slab. Read at every allocation: imports may run first (T-12078).
Buffer.poolSize = 0;

export const MAX_FRAME = 65_535;
// The most fragments in one message, and the most socket reads one unfinished frame may span. The
// clients send each message as one fragment; at these limits a full-size one could still come in
// 512-byte fragments, or 64-byte reads. Past either, `ws` closes the sender with 1008.
export const MAX_FRAGMENTS = 128;
export const MAX_CHUNKS = 1024;
// What an unsent frame holds beyond its own bytes: the objects `ws` and Node keep for it (T-12078).
const FRAME_COST = 512;
export const IDLE_MS = 24 * 60 * 60 * 1000;
// A WebSocket ping to every socket this often keeps a proxy's idle cut from closing a quiet one
// (Cloudflare closes proxied sockets idle for 900 s, T-9125); clients' `ws`/OkHttp answer it.
export const PING_MS = 60_000;
// A `/braintrust` peer with frames unsent, none of which goes out for this long, is cut.
export const STALL_MS = 60_000;
const DAY_MS = 24 * 60 * 60 * 1000;
// The upgrade path picks the namespace before the join is read: `/cluster` (query ignored) holds
// the task server and a System, `/federation` two clusters' task servers, `/braintrust` a Brain
// Trust server and a device, every other path the phone and dashboard. Each namespace keeps its own
// rooms and per-IP pool, so a name in one is not the same room in another.
const CLUSTER_PATH = '/cluster';
const FEDERATION_PATH = '/federation';
const BRAINTRUST_PATH = '/braintrust';
const PHONE_ROLES = ['dashboard', 'phone'];
const CLUSTER_ROLES = ['server', 'system'];
const FEDERATION_ROLES = ['inviter', 'joiner'];
const BRAINTRUST_ROLES = ['server', 'client'];
// The dashboard picks 128 random bits; the relay only matches the name, never checks how random.
const ROOM_NAME = /^[0-9a-f]{32}$/;
// Close codes: a replaced socket sees 4000, so a client can tell "another socket took over" from a
// drop; a bad or missing join sees 1008; a full relay 1013; an address past its own share of
// `/braintrust` 4429.
const REPLACED = 4000;
const OVER_SHARE = 4429;
const BAD_JOIN = 1008;
const FULL = 1013;

// A room name is the only key to a room, so a log shows enough of it to follow one room, no more.
const logTag = (name) => `${name.slice(0, 6)}…`;

// Behind proxies every socket comes from a proxy, and the client writes whatever X-Forwarded-For it
// likes; only the entries trusted proxies append, at the right, can be believed. With `trustedHops`
// N the client is the entry N from the right, the one the outermost trusted proxy appended; with 0,
// or a list too short, it is the socket's own address. Behind a Cloudflare Tunnel every socket
// comes from cloudflared, which sets `cf-connecting-ip` itself, overwriting a client's: with
// `clientIpHeader` named, that header alone picks the IP, else the socket's address (never
// X-Forwarded-For, which a client could then forge). Only safe when the relay is reachable through
// that proxy alone (RELAY_HOST=127.0.0.1).
function clientIp(req, trustedHops, clientIpHeader) {
  if (clientIpHeader) {
    const named = String(req.headers[clientIpHeader.toLowerCase()] ?? '')
      .split(',')[0]
      .trim();
    return named || req.socket.remoteAddress;
  }
  const hops = String(req.headers['x-forwarded-for'] ?? '')
    .split(',')
    .map((entry) => entry.trim());
  const entry =
    trustedHops > 0 && hops.length >= trustedHops ? hops[hops.length - trustedHops] : '';
  return entry || req.socket.remoteAddress;
}

// The headers a proxy may set to name the client; logged on request to count a host's hops.
const FORWARDING_HEADERS = ['x-forwarded-for', 'cf-connecting-ip', 'true-client-ip', 'x-real-ip'];

function parseJoin(data, isBinary, roles) {
  if (isBinary) return undefined;
  try {
    const join = JSON.parse(String(data));
    return join?.type === 'join' && ROOM_NAME.test(join.room) && roles.includes(join.role)
      ? join
      : undefined;
  } catch {
    return undefined;
  }
}

/** Counts one more under `key`; returns what takes it off again, once however often it is called. */
function take(counts, key) {
  counts.set(key, (counts.get(key) ?? 0) + 1);
  let held = true;
  return () => {
    if (!held) return;
    held = false;
    const left = counts.get(key) - 1;
    if (left > 0) counts.set(key, left);
    else counts.delete(key);
  };
}

/**
 * The limits `/braintrust` alone keeps on its joined sockets, so that a stranger filling it costs
 * no other namespace: `maxPerRole` sockets per address and role, `maxUnsent` waiting in all its
 * rooms together, `stallMs` without a waiting frame going out, one ping unanswered, and
 * `maxBytesDay` sent on in a UTC day (0: no limit), a quarter of it from any one address.
 */
function createLimits({ now, log, ns, maxPerRole, maxUnsent, stallMs, maxBytesDay }) {
  /** @type {Map<import('ws').WebSocket, { ip: string, label: string, unsent: number, pinged: boolean, stall?: NodeJS.Timeout }>} */
  const links = new Map();
  /** @type {Map<string, number>} Joined sockets not yet closed, by role and address. */
  const joined = new Map();
  let unsent = 0;
  let day = 0;
  let sentDay = 0;
  /** @type {Map<string, number>} The day's bytes by the address that sent them. */
  const sentByIp = new Map();

  const dayOver = () => maxBytesDay > 0 && sentDay > maxBytesDay;
  const shareOver = (ip) => maxBytesDay > 0 && (sentByIp.get(ip) ?? 0) > maxBytesDay / 4;

  function startDay() {
    const today = Math.floor(now() / DAY_MS);
    if (today === day) return;
    day = today;
    sentDay = 0;
    sentByIp.clear();
  }

  function forget(ws) {
    const link = links.get(ws);
    if (!link) return;
    clearTimeout(link.stall);
    unsent -= link.unsent;
    links.delete(ws);
  }

  function cut(ws, why) {
    log(`${why} ${links.get(ws).label}`);
    forget(ws);
    ws.terminate();
  }

  function cutLargest() {
    let [largest] = links.keys();
    for (const [ws, link] of links) if (link.unsent > links.get(largest).unsent) largest = ws;
    cut(largest, 'full');
  }

  return {
    /** The close code and reason that refuse a join from `ip` as `role`, if any do. */
    refusal(ip, role) {
      startDay();
      if (dayOver()) return [FULL, 'day spent'];
      if (shareOver(ip)) return [OVER_SHARE, 'day share spent'];
      if ((joined.get(`${role} ${ip}`) ?? 0) >= maxPerRole) return [OVER_SHARE, 'too many sockets'];
      return undefined;
    },

    /** Starts holding a joined socket to the limits; `label` names it in the log. */
    add(ws, ip, role, label) {
      const link = { ip, label, unsent: 0, pinged: false, stall: undefined };
      links.set(ws, link);
      const release = take(joined, `${role} ${ip}`);
      ws.on('pong', () => (link.pinged = false));
      ws.on('close', () => {
        forget(ws);
        release();
      });
    },

    /** Adds `cost` to what waits for `ws`, or with a negative one takes a frame that went out off. */
    count(ws, cost) {
      const link = links.get(ws);
      if (!link) return;
      link.unsent += cost;
      unsent += cost;
      if (link.unsent === 0) {
        clearTimeout(link.stall);
        link.stall = undefined;
      } else if (cost < 0) link.stall.refresh();
      else link.stall ??= setTimeout(() => cut(ws, 'stall'), stallMs);
      while (unsent > maxUnsent) cutLargest();
    },

    /**
     * Charges a frame of `length` bytes to `ip`, its 2 or 4 byte header with it so that empty ones
     * are not free. False when that passes a day's limit: the frame must not be sent on.
     */
    spend(ip, length) {
      if (!maxBytesDay) return true;
      startDay();
      if (dayOver() || shareOver(ip)) return false;
      const bytes = length + (length < 126 ? 2 : 4);
      sentByIp.set(ip, (sentByIp.get(ip) ?? 0) + bytes);
      if (shareOver(ip)) {
        log(`spent day=address${ns}`);
        for (const [ws, link] of links) if (link.ip === ip) ws.close(OVER_SHARE, 'day share spent');
        return false;
      }
      sentDay += bytes;
      if (!dayOver()) return true;
      log(`spent day=all${ns}`);
      for (const ws of links.keys()) ws.close(FULL, 'day spent');
      return false;
    },

    /** Called before each ping: true when `ws` left the last one unanswered, and is now cut. */
    cutMute(ws) {
      const link = links.get(ws);
      if (!link) return false;
      if (link.pinged) {
        cut(ws, 'mute');
        return true;
      }
      link.pinged = true;
      return false;
    },
  };
}

/**
 * The relay's HTTP server, unstarted: the caller listens. `now` and `sweep` let a test age rooms
 * without waiting a day; `log` receives one line per join, leave, replace and drop, and with
 * `logHeaders` one per upgrade naming its forwarding headers and chosen IP. A peer whose
 * unsent frames, each counted as its bytes plus `FRAME_COST`, pass `maxBuffered` has stopped
 * reading, and is closed rather than buffered for.
 * `maxPerIp` caps the phone namespace's sockets per IP, `maxClusterPerIp` the cluster's,
 * `maxFederationPerIp` the federation's; `maxRooms` counts those three namespaces' rooms together.
 * The `maxBraintrust…` limits and `stallMs` are `/braintrust`'s own (`createLimits`): there the
 * per-IP cap is `maxBraintrustUnjoined` before the join and `maxBraintrustPerIp` a role after it.
 */
export function createRelay({
  now = Date.now,
  log = console.log,
  sweepMs = 60 * 60 * 1000,
  joinMs = 10_000,
  maxBuffered = 1024 * 1024,
  maxPerIp = 16,
  maxClusterPerIp = 8,
  maxFederationPerIp = 4,
  maxRooms = 10_000,
  maxBraintrustUnjoined = 16,
  maxBraintrustPerIp = 64,
  maxBraintrustRooms = 1_000,
  maxBraintrustUnsent = 64 * 1024 * 1024,
  maxBraintrustBytesDay = 0,
  stallMs = STALL_MS,
  trustedHops = 0,
  clientIpHeader = '',
  logHeaders = false,
  pingMs = PING_MS,
} = {}) {
  /** @type {Map<string, { dashboard?: import('ws').WebSocket, phone?: import('ws').WebSocket, last: number }>} */
  const rooms = new Map();
  /** @type {Map<string, { server?: import('ws').WebSocket, system?: import('ws').WebSocket, last: number }>} */
  const clusterRooms = new Map();
  // `perIp` is each namespace's open sockets per client IP; `ns` is appended to its log lines.
  const phone = { roles: PHONE_ROLES, rooms, perIp: new Map(), maxPerIp, ns: '' };
  const cluster = {
    roles: CLUSTER_ROLES,
    rooms: clusterRooms,
    perIp: new Map(),
    maxPerIp: maxClusterPerIp,
    ns: ' ns=cluster',
  };
  /** @type {Map<string, { inviter?: import('ws').WebSocket, joiner?: import('ws').WebSocket, last: number }>} */
  const federationRooms = new Map();
  const federation = {
    roles: FEDERATION_ROLES,
    rooms: federationRooms,
    perIp: new Map(),
    maxPerIp: maxFederationPerIp,
    ns: ' ns=federation',
  };
  /** @type {Map<string, { server?: import('ws').WebSocket, client?: import('ws').WebSocket, last: number }>} */
  const braintrustRooms = new Map();
  // Here `perIp` counts only sockets not yet joined; `limits` counts the joined.
  const braintrust = {
    roles: BRAINTRUST_ROLES,
    rooms: braintrustRooms,
    perIp: new Map(),
    maxPerIp: maxBraintrustUnjoined,
    ns: ' ns=braintrust',
    limits: createLimits({
      now,
      log,
      ns: ' ns=braintrust',
      maxPerRole: maxBraintrustPerIp,
      maxUnsent: maxBraintrustUnsent,
      stallMs,
      maxBytesDay: maxBraintrustBytesDay,
    }),
  };
  const spaces = new Map([
    [CLUSTER_PATH, cluster],
    [FEDERATION_PATH, federation],
    [BRAINTRUST_PATH, braintrust],
  ]);
  const roomsFull = (space) =>
    space === braintrust
      ? braintrustRooms.size >= maxBraintrustRooms
      : rooms.size + clusterRooms.size + federationRooms.size >= maxRooms;
  /** @type {WeakMap<import('ws').WebSocket, { frames: number, bytes: number }>} Each socket's frames not yet sent on. */
  const unsent = new WeakMap();
  const wss = new WebSocketServer({
    noServer: true,
    maxPayload: MAX_FRAME,
    maxFragments: MAX_FRAGMENTS,
    maxBufferedChunks: MAX_CHUNKS,
  });

  const server = http.createServer((_req, res) => {
    res.writeHead(200, { 'content-type': 'text/plain' }).end('relay ok\n');
  });

  server.on('upgrade', (req, socket, head) => {
    socket.on('error', () => {});
    const ip = clientIp(req, trustedHops, clientIpHeader);
    // `req.url` is the raw request target, so an unparseable one is simply not a named path.
    const space = spaces.get(String(req.url ?? '').split('?')[0]) ?? phone;
    if (logHeaders) {
      const seen = FORWARDING_HEADERS.map(
        (name) => `${name}=${JSON.stringify(req.headers[name] ?? null)}`,
      );
      log(
        `headers ${seen.join(' ')} socket=${JSON.stringify(req.socket.remoteAddress)} ip=${JSON.stringify(ip)}${space.ns}`,
      );
    }
    const { perIp } = space;
    if ((perIp.get(ip) ?? 0) >= space.maxPerIp) {
      socket.end('HTTP/1.1 429 Too Many Requests\r\nConnection: close\r\n\r\n');
      return;
    }
    const release = take(perIp, ip);
    socket.once('close', release);
    wss.handleUpgrade(req, socket, head, (ws) => awaitJoin(ws, space, ip, release));
  });

  function awaitJoin(ws, space, ip, release) {
    // An oversize frame makes `ws` close with 1009; the error itself needs no handling here.
    ws.on('error', () => {});
    const timer = setTimeout(() => ws.close(BAD_JOIN, 'no join'), joinMs);
    ws.once('message', (data, isBinary) => {
      clearTimeout(timer);
      const join = parseJoin(data, isBinary, space.roles);
      if (!join) {
        ws.close(BAD_JOIN, 'bad join');
        return;
      }
      const { room, role } = join;
      const refusal = space.limits?.refusal(ip, role);
      if (refusal) ws.close(...refusal);
      else if (!space.rooms.has(room) && roomsFull(space)) ws.close(FULL, 'relay full');
      else {
        if (space.limits) {
          release();
          space.limits.add(ws, ip, role, `room=${logTag(room)} role=${role}${space.ns}`);
        }
        attach(ws, space, room, role, ip);
      }
    });
    ws.once('close', () => clearTimeout(timer));
  }

  /** Sends one frame on, counted in `unsent` until its bytes leave or the socket fails. */
  function forward(peer, data, isBinary, limits) {
    // `data` is a view of the whole read it came in, up to 64 KiB; waiting, it would hold all of it.
    if (peer.bufferedAmount > 0 && data.length * 2 < data.buffer.byteLength) {
      const own = Buffer.allocUnsafeSlow(data.length);
      data.copy(own);
      data = own;
    }
    const { length } = data;
    const queue = unsent.get(peer);
    const count = (frames) => {
      queue.frames += frames;
      queue.bytes += frames * length;
      limits?.count(peer, frames * (length + FRAME_COST));
    };
    let waiting = false;
    peer.send(data, { binary: isBinary }, () => {
      if (waiting) count(-1);
    });
    // A frame the kernel took at once is not held, though its callback runs only after every other
    // frame of the same read: counting it would cut a healthy peer sent thousands of tiny ones.
    waiting = peer.bufferedAmount > 0;
    if (waiting) count(1);
  }

  function attach(ws, space, name, role, ip) {
    const { rooms: held, roles, ns, limits } = space;
    const tag = logTag(name);
    const room = held.get(name) ?? { last: now() };
    held.set(name, room);
    const stale = room[role];
    if (stale) {
      log(`replace room=${tag} role=${role}${ns}`);
      stale.close(REPLACED, 'replaced');
    } else {
      log(`join room=${tag} role=${role}${ns}`);
    }
    room[role] = ws;
    unsent.set(ws, { frames: 0, bytes: 0 });
    room.last = now();
    const peerRole = role === roles[0] ? roles[1] : roles[0];

    ws.on('message', (data, isBinary) => {
      room.last = now();
      const peer = room[peerRole];
      if (!peer || peer.readyState !== peer.OPEN) return;
      const { frames, bytes } = unsent.get(peer);
      if (bytes + frames * FRAME_COST > maxBuffered) {
        log(`slow room=${tag} role=${peerRole}${ns} frames=${frames} bytes=${bytes}`);
        peer.terminate();
        return;
      }
      if (limits && !limits.spend(ip, data.length)) return;
      forward(peer, data, isBinary, limits);
    });
    ws.on('close', () => {
      if (room[role] !== ws) return;
      delete room[role];
      log(`leave room=${tag} role=${role}${ns}`);
      if (!room[roles[0]] && !room[roles[1]] && held.get(name) === room) held.delete(name);
    });
  }

  /** Closes every socket of each room, in any namespace, idle past `IDLE_MS`; forgets the room. */
  function sweep() {
    for (const { rooms: held, roles, ns } of [phone, cluster, federation, braintrust]) {
      for (const [name, room] of held) {
        if (now() - room.last <= IDLE_MS) continue;
        held.delete(name);
        log(`idle room=${logTag(name)}${ns}`);
        for (const role of roles) room[role]?.close(1001, 'idle');
      }
    }
  }
  const timer = setInterval(sweep, sweepMs);
  timer.unref();
  // Pings are control frames: they leave rooms' `last` alone, so the idle sweep still ages rooms.
  const pinger = setInterval(() => {
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && !braintrust.limits.cutMute(ws)) ws.ping();
    }
  }, pingMs);
  pinger.unref();

  function close() {
    clearInterval(timer);
    clearInterval(pinger);
    for (const ws of wss.clients) ws.terminate();
    return new Promise((resolve) => server.close(() => resolve()));
  }

  return { server, rooms, clusterRooms, federationRooms, braintrustRooms, sweep, close };
}

if (process.argv[1] && pathToFileURL(path.resolve(process.argv[1])).href === import.meta.url) {
  const port = Number(process.env.PORT ?? 8080);
  // `Number` reads a value of only spaces as 0, so blank counts as unset.
  const tuned = (name) => (process.env[name]?.trim() ? Number(process.env[name]) : undefined);
  // `NaN` would silently mean no limit. The older settings go unchecked, so that no relay already
  // running with a mistyped one stops starting.
  const limit = (name) => {
    const value = tuned(name);
    if (value !== undefined && !(Number.isFinite(value) && value >= 0)) {
      throw new Error(`${name} must be a number, 0 or more, not "${process.env[name]}"`);
    }
    return value;
  };
  const settings = {
    maxPerIp: tuned('RELAY_MAX_PER_IP'),
    maxClusterPerIp: tuned('RELAY_MAX_CLUSTER_PER_IP'),
    maxFederationPerIp: tuned('RELAY_MAX_FEDERATION_PER_IP'),
    maxRooms: tuned('RELAY_MAX_ROOMS'),
    maxBraintrustPerIp: limit('RELAY_MAX_BRAINTRUST_PER_IP'),
    maxBraintrustRooms: limit('RELAY_MAX_BRAINTRUST_ROOMS'),
    maxBraintrustBytesDay: limit('RELAY_MAX_BRAINTRUST_BYTES_DAY'),
    maxBuffered: tuned('RELAY_MAX_BUFFERED'),
    trustedHops: tuned('RELAY_TRUSTED_HOPS'),
    clientIpHeader: process.env.RELAY_CLIENT_IP_HEADER || undefined,
    logHeaders: tuned('RELAY_LOG_HEADERS') === 1,
    pingMs: tuned('RELAY_PING_MS'),
  };
  // Names the settings it read, so a missing or misspelt variable shows at start-up.
  const shown = Object.entries(settings)
    .filter(([, value]) => value !== undefined)
    .map(([key, value]) => `${key}=${value}`)
    .join(' ');
  // RELAY_HOST binds one interface (127.0.0.1 behind a tunnel); unset listens on every interface.
  const host = process.env.RELAY_HOST || undefined;
  createRelay(settings).server.listen(port, host, () =>
    console.log(`relay listening on ${host ?? '*'}:${port} (${shown})`),
  );
}
