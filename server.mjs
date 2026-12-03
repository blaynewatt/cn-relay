#!/usr/bin/env node
// The phone relay: a dumb pipe between a dashboard and a phone. Each socket's first frame is a
// clear-text join, `{"type":"join","room":"<32 hex>","role":"dashboard"|"phone"}`; a room holds
// one socket of each role, and every later frame one sends goes to the other unchanged. Frames are
// sealed end to end, so the relay never decrypts, parses or logs them. Nothing is stored: the room
// map lives in memory.
//
// Usage: PORT=8080 node server.mjs   (PORT defaults to 8080; tuning and deploying: README.md)

import http from 'node:http';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { WebSocketServer } from 'ws';

export const MAX_FRAME = 65_535;
export const IDLE_MS = 24 * 60 * 60 * 1000;
const ROLES = new Set(['dashboard', 'phone']);
// The dashboard picks 128 random bits; the relay only matches the name, never checks how random.
const ROOM_NAME = /^[0-9a-f]{32}$/;
// Close codes: a replaced socket sees 4000, so a client can tell "another socket took over" from a
// drop; a bad or missing join sees 1008; a full relay 1013.
const REPLACED = 4000;
const BAD_JOIN = 1008;
const FULL = 1013;

// A room name is the only key to a room, so a log shows enough of it to follow one room, no more.
const logTag = (name) => `${name.slice(0, 6)}…`;

// Behind proxies every socket comes from a proxy, and the client writes whatever X-Forwarded-For it
// likes; only the entries trusted proxies append, at the right, can be believed. With `trustedHops`
// N the client is the entry N from the right, the one the outermost trusted proxy appended; with 0,
// or a list too short, it is the socket's own address.
function clientIp(req, trustedHops) {
  const hops = String(req.headers['x-forwarded-for'] ?? '')
    .split(',')
    .map((entry) => entry.trim());
  const entry =
    trustedHops > 0 && hops.length >= trustedHops ? hops[hops.length - trustedHops] : '';
  return entry || req.socket.remoteAddress;
}

// The headers a proxy may set to name the client; logged on request to count a host's hops.
const FORWARDING_HEADERS = ['x-forwarded-for', 'cf-connecting-ip', 'true-client-ip', 'x-real-ip'];

function parseJoin(data, isBinary) {
  if (isBinary) return undefined;
  try {
    const join = JSON.parse(String(data));
    return join?.type === 'join' && ROOM_NAME.test(join.room) && ROLES.has(join.role)
      ? join
      : undefined;
  } catch {
    return undefined;
  }
}

/**
 * The relay's HTTP server, unstarted: the caller listens. `now` and `sweep` let a test age rooms
 * without waiting a day; `log` receives one line per join, leave, replace and drop, and with
 * `logHeaders` one per upgrade naming its forwarding headers and chosen IP. A peer whose
 * unsent bytes pass `maxBuffered` has stopped reading, and is closed rather than buffered for.
 */
export function createRelay({
  now = Date.now,
  log = console.log,
  sweepMs = 60 * 60 * 1000,
  joinMs = 10_000,
  maxBuffered = 1024 * 1024,
  maxPerIp = 16,
  maxRooms = 10_000,
  trustedHops = 0,
  logHeaders = false,
} = {}) {
  /** @type {Map<string, { dashboard?: import('ws').WebSocket, phone?: import('ws').WebSocket, last: number }>} */
  const rooms = new Map();
  /** @type {Map<string | undefined, number>} open sockets per client IP */
  const perIp = new Map();
  const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_FRAME });

  const server = http.createServer((_req, res) => {
    res.writeHead(200, { 'content-type': 'text/plain' }).end('relay ok\n');
  });

  server.on('upgrade', (req, socket, head) => {
    socket.on('error', () => {});
    const ip = clientIp(req, trustedHops);
    if (logHeaders) {
      const seen = FORWARDING_HEADERS.map(
        (name) => `${name}=${JSON.stringify(req.headers[name] ?? null)}`,
      );
      log(
        `headers ${seen.join(' ')} socket=${JSON.stringify(req.socket.remoteAddress)} ip=${JSON.stringify(ip)}`,
      );
    }
    const open = perIp.get(ip) ?? 0;
    if (open >= maxPerIp) {
      socket.end('HTTP/1.1 429 Too Many Requests\r\nConnection: close\r\n\r\n');
      return;
    }
    perIp.set(ip, open + 1);
    socket.once('close', () => {
      const left = (perIp.get(ip) ?? 1) - 1;
      if (left > 0) perIp.set(ip, left);
      else perIp.delete(ip);
    });
    wss.handleUpgrade(req, socket, head, awaitJoin);
  });

  function awaitJoin(ws) {
    // An oversize frame makes `ws` close with 1009; the error itself needs no handling here.
    ws.on('error', () => {});
    const timer = setTimeout(() => ws.close(BAD_JOIN, 'no join'), joinMs);
    ws.once('message', (data, isBinary) => {
      clearTimeout(timer);
      const join = parseJoin(data, isBinary);
      if (!join) ws.close(BAD_JOIN, 'bad join');
      else if (!rooms.has(join.room) && rooms.size >= maxRooms) ws.close(FULL, 'relay full');
      else attach(ws, join.room, join.role);
    });
    ws.once('close', () => clearTimeout(timer));
  }

  function attach(ws, name, role) {
    const tag = logTag(name);
    const room = rooms.get(name) ?? { last: now() };
    rooms.set(name, room);
    const stale = room[role];
    if (stale) {
      log(`replace room=${tag} role=${role}`);
      stale.close(REPLACED, 'replaced');
    } else {
      log(`join room=${tag} role=${role}`);
    }
    room[role] = ws;
    room.last = now();
    const peerRole = role === 'dashboard' ? 'phone' : 'dashboard';

    ws.on('message', (data, isBinary) => {
      room.last = now();
      const peer = room[peerRole];
      if (!peer || peer.readyState !== peer.OPEN) return;
      if (peer.bufferedAmount > maxBuffered) {
        log(`slow room=${tag} role=${peerRole}`);
        peer.terminate();
        return;
      }
      peer.send(data, { binary: isBinary });
    });
    ws.on('close', () => {
      if (room[role] !== ws) return;
      delete room[role];
      log(`leave room=${tag} role=${role}`);
      if (!room.dashboard && !room.phone && rooms.get(name) === room) rooms.delete(name);
    });
  }

  /** Closes every socket of each room idle longer than `IDLE_MS`, and forgets the room. */
  function sweep() {
    for (const [name, room] of rooms) {
      if (now() - room.last <= IDLE_MS) continue;
      rooms.delete(name);
      log(`idle room=${logTag(name)}`);
      room.dashboard?.close(1001, 'idle');
      room.phone?.close(1001, 'idle');
    }
  }
  const timer = setInterval(sweep, sweepMs);
  timer.unref();

  function close() {
    clearInterval(timer);
    for (const ws of wss.clients) ws.terminate();
    return new Promise((resolve) => server.close(() => resolve()));
  }

  return { server, rooms, sweep, close };
}

if (process.argv[1] && pathToFileURL(path.resolve(process.argv[1])).href === import.meta.url) {
  const port = Number(process.env.PORT ?? 8080);
  const tuned = (name) => (process.env[name] ? Number(process.env[name]) : undefined);
  const settings = {
    maxPerIp: tuned('RELAY_MAX_PER_IP'),
    maxRooms: tuned('RELAY_MAX_ROOMS'),
    maxBuffered: tuned('RELAY_MAX_BUFFERED'),
    trustedHops: tuned('RELAY_TRUSTED_HOPS'),
    logHeaders: tuned('RELAY_LOG_HEADERS') === 1,
  };
  // Names the settings it read, so a missing or misspelt variable shows at start-up.
  const shown = Object.entries(settings)
    .filter(([, value]) => value !== undefined)
    .map(([key, value]) => `${key}=${value}`)
    .join(' ');
  createRelay(settings).server.listen(port, () =>
    console.log(`relay listening on ${port} (${shown})`),
  );
}
