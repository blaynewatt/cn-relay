# cn-relay

A dumb-pipe WebSocket relay between a dashboard and a phone, for when neither can reach the other
directly. `server.mjs` is the whole relay; `package.json` names its only runtime dependency, `ws`.
The two ends seal every frame end to end after the join, so the relay sees only the clear-text join
described below.

## Protocol

- Connect to `wss://<host>/` (any path; the URL carries nothing, so access logs record no room).
- The first frame is a text frame, `{"type":"join","room":"<32 lowercase hex>","role":"phone"}`,
  or `"role":"dashboard"`. The room is 128 random bits chosen by the dashboard; the relay only
  matches names, it never makes one.
- A room holds one socket per role. A second socket of the same role replaces the first, which is
  closed with code `4000`, so a stale half-open socket never locks the real end out.
- Every later frame goes to the other socket in the room unchanged, text or binary. A frame with no
  peer connected is dropped, not queued.
- A peer that stops reading is closed, not buffered for: once more than 1 MB waits unsent to it,
  each frame counted as its bytes plus 512 for the memory it holds, the next frame for it
  terminates it (the sender stays connected). Dropping frames instead would
  break the sealed stream, whose nonces count every frame; a closed socket reconnects and the phone
  starts a new handshake.

### Cluster namespace

The same pipe also pairs a Constellation task server with one remote System. Connect to
`wss://<host>/cluster` (any query is ignored) and send the same join with `"role":"server"` or
`"role":"system"`. The path picks the namespace before the join is read:

| Namespace  | Upgrade path   | Roles                | Per-IP cap                                |
| ---------- | -------------- | -------------------- | ----------------------------------------- |
| phone      | any other path | `dashboard`, `phone` | `RELAY_MAX_PER_IP` (16)                   |
| cluster    | `/cluster`     | `server`, `system`   | `RELAY_MAX_CLUSTER_PER_IP` (8)            |
| federation | `/federation`  | `inviter`, `joiner`  | `RELAY_MAX_FEDERATION_PER_IP` (4)         |
| braintrust | `/braintrust`  | `server`, `client`   | `RELAY_MAX_BRAINTRUST_PER_IP` (64 a role) |

Each namespace keeps its own rooms and per-IP count, so the same room name in each is a separate
room, and a role joined on another namespace's path closes `1008`. `RELAY_MAX_ROOMS` counts the
phone, cluster and federation rooms together; braintrust has a room cap of its own. Every rule above
and below applies to each; log lines of all but the phone's end with the namespace, ` ns=cluster`.

### Federation namespace

The same pipe also links two separate clusters' task servers, so they can exchange federation
messages when neither can open an inbound listener. Connect to `wss://<host>/federation` (any query
is ignored) and send the same join with `"role":"inviter"` (the cluster that made the invite) or
`"role":"joiner"` (the one that pasted it). The room comes from the invite. The relay forwards the
two ends' frames as opaque bytes like any other room: pairing, keys and the contact token are
checked end to end by the task servers, never here, so a socket that knows the room reaches the
other end but cannot pass its handshake.

### Brain Trust namespace

The same pipe also links a Brain Trust server and its devices, one room per device. Connect to
`wss://<host>/braintrust` (any query is ignored) and send the same join with `"role":"server"` or
`"role":"client"`. None of its limits is shared, so filling it refuses only `/braintrust`:

| Limit                                    | Value                                         | Past it                                           |
| ---------------------------------------- | --------------------------------------------- | ------------------------------------------------- |
| Sockets not yet joined, per IP           | 16                                            | HTTP `429` on the upgrade                         |
| Joined sockets, per IP and role          | `RELAY_MAX_BRAINTRUST_PER_IP` (64)            | close `4429`                                      |
| Rooms                                    | `RELAY_MAX_BRAINTRUST_ROOMS` (1,000)          | a new room closes `1013`                          |
| Unsent in all rooms, bytes + 512 a frame | 64 MiB                                        | the peer holding the most is cut, until under     |
| Frames unsent, none going out            | 60 seconds                                    | the peer is cut                                   |
| Pings left unanswered                    | 1                                             | cut at the next ping                              |
| Bytes sent on in a UTC day               | `RELAY_MAX_BRAINTRUST_BYTES_DAY` (off)        | every socket and join closes `1013` that day      |
| The same, from one IP                    | a quarter of `RELAY_MAX_BRAINTRUST_BYTES_DAY` | that IP's sockets and joins close `4429` that day |

A day's bytes are each frame's data and its 2 or 4 byte header, charged to the IP that sent it; TLS
and TCP are not counted. A cut peer sees its connection drop, with no close code, and is logged as
`full`, `stall` or `mute`; a day's limit reached is logged as `spent`, without the IP.

### Refusals

In every namespace:

| What                                    | How                                |
| --------------------------------------- | ---------------------------------- |
| First frame not a valid join, or binary | close `1008`                       |
| A role from another namespace           | close `1008`                       |
| No join within 10 seconds               | close `1008`                       |
| A frame over 65,535 bytes               | close `1009`                       |
| A message in over 128 fragments         | close `1008`                       |
| One frame spread over 1,024 reads       | close `1008`                       |
| A new room past the room cap            | close `1013`                       |
| A socket past the per-IP cap            | HTTP `429` on the upgrade          |
| A room idle 24 hours (no join or frame) | room dropped, sockets close `1001` |

Plain `GET /` answers `200 relay ok`, for a host's health check.

The relay never decrypts, parses or logs forwarded frames: they are sealed end to end before they
reach it. Logs name only the role and the first six characters of the room, plus, with
`RELAY_LOG_HEADERS=1`, each upgrade's IP headers and socket address. Nothing is stored;
restarting the relay forgets every room, and both ends simply reconnect.

## Tuning

| Variable                         | Default   | Meaning                                                  |
| -------------------------------- | --------- | -------------------------------------------------------- |
| `PORT`                           | `8080`    | Port to listen on                                        |
| `RELAY_HOST`                     | unset     | Interface to bind, e.g. `127.0.0.1` behind a tunnel      |
| `RELAY_MAX_PER_IP`               | `16`      | Open phone-path sockets per client IP                    |
| `RELAY_MAX_CLUSTER_PER_IP`       | `8`       | Open `/cluster` sockets per client IP                    |
| `RELAY_MAX_FEDERATION_PER_IP`    | `4`       | Open `/federation` sockets per client IP                 |
| `RELAY_MAX_ROOMS`                | `10000`   | Rooms held at once, all but `/braintrust` ones           |
| `RELAY_MAX_BRAINTRUST_PER_IP`    | `64`      | Joined `/braintrust` sockets per client IP and role      |
| `RELAY_MAX_BRAINTRUST_ROOMS`     | `1000`    | `/braintrust` rooms held at once                         |
| `RELAY_MAX_BRAINTRUST_BYTES_DAY` | unset     | Bytes `/braintrust` sends on in a UTC day; unset, no cap |
| `RELAY_MAX_BUFFERED`             | `1048576` | Unsent to one peer, bytes + 512 a frame, before a close  |
| `RELAY_TRUSTED_HOPS`             | `0`       | Proxies in front that append `X-Forwarded-For`           |
| `RELAY_CLIENT_IP_HEADER`         | unset     | Header naming the client IP, e.g. `cf-connecting-ip`     |
| `RELAY_LOG_HEADERS`              | unset     | `1` logs each upgrade's forwarding headers and chosen IP |
| `RELAY_PING_MS`                  | `60000`   | WebSocket ping to every socket, under proxy idle cuts    |

Set `RELAY_MAX_BRAINTRUST_BYTES_DAY` on a host that bills bytes. The count is in memory, so a restart
starts the day again.

A `RELAY_MAX_BRAINTRUST_…` value that is not a number, 0 or more, such as `100MB`, stops the relay
from starting; empty or only spaces is the same as unset. `0` means no cap for the day's bytes, but lets
nobody join `/braintrust` for the other two.

A client writes whatever `X-Forwarded-For` it likes, so only the entries trusted proxies append, at
the right of the list, count. With `RELAY_TRUSTED_HOPS=0` the header is ignored and the client IP
is the socket's address; with `N` it is the entry `N` from the right, the one the outermost trusted
proxy appended, or the socket's address when the list is shorter. Set it to the number of proxies
in front of the relay; more than that lets a client pick its own IP and slip the per-IP cap.

Behind a Cloudflare Tunnel every socket comes from `cloudflared`, so set
`RELAY_CLIENT_IP_HEADER=cf-connecting-ip` (Cloudflare sets it, overwriting a client's) with
`RELAY_HOST=127.0.0.1`. A named header wins over `RELAY_TRUSTED_HOPS`; when it is missing the
client IP is the socket's address. Never name a header on a relay a client can reach directly: it
could then pick its own IP.

## Run locally

```sh
npm install
PORT=8080 node server.mjs
```

## Run the tests

```sh
npm install
npm test
```

The tests run real sockets against the relay on an ephemeral port on `127.0.0.1`.

## Deploy to Render

Create a **Web Service** from this repository:

| Setting       | Value             |
| ------------- | ----------------- |
| Runtime       | Node              |
| Build Command | `npm install`     |
| Start Command | `node server.mjs` |
| Health Check  | `/`               |

**Measured on Render, 2026-12-03: `RELAY_TRUSTED_HOPS=1`.** Render's edge (Cloudflare) replaces
`X-Forwarded-For` with the one client IP rather than appending to it: a plain upgrade and one
forging `X-Forwarded-For: 203.0.113.9` both arrived as a single entry, the client's real IP (equal
to `cf-connecting-ip`), with the socket address `::1`. A forged header therefore cannot pick the IP.

Render's docs do not say how many proxies append `X-Forwarded-For`, so on another host, or if
Render changes, measure `RELAY_TRUSTED_HOPS` with `RELAY_LOG_HEADERS=1`, then turn it off:

1. Deploy with `RELAY_LOG_HEADERS=1` and `RELAY_TRUSTED_HOPS` unset.
2. Connect once plainly, e.g. `npx wscat -c wss://<service>.onrender.com/`.
3. Connect once with a forged header:
   `npx wscat -c wss://<service>.onrender.com/ -H "X-Forwarded-For: 6.6.6.6"`.
4. In the service log, read each `headers` line's `x-forwarded-for`: the plain connection's entry
   count is the hop count, its first entry your own public IP; the forged line should show
   `6.6.6.6` followed by that many entries. (The relay closes both sockets after 10 s without a
   join; the line is logged on connect.)
5. Set `RELAY_TRUSTED_HOPS` to that count and remove `RELAY_LOG_HEADERS`.

Render sets `PORT` and terminates TLS, so the ends connect to `wss://<service>.onrender.com/`. On
the free plan a service sleeps when idle and its first connection waits for it to wake; rooms do not survive that,
which the protocol already allows for.

## Deploy anywhere else

Any host that runs Node 22.18 or later and passes WebSocket upgrades through works: copy
`server.mjs` and `package.json`, run `npm install` and `node server.mjs` with `PORT` set, and put
TLS in front (a reverse proxy, or the platform's own), so the ends use `wss://`. A proxy must
forward the `Upgrade` and `Connection` headers, set `X-Forwarded-For`, and allow idle connections
to stay open for as long as the phone stays paired.
