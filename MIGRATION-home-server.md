# Migrating cn-relay from Render to a home Ubuntu server

**Status: a plan, not done.** The relay stays on Render until the user starts this. Nothing here
changes code. Where a code change would help, it is listed under "Later code tasks" at the end and the
step here uses the interim workaround.

Reader: an agent (Cassie) running these steps over SSH on the server. Every step is a command or file
content, then a check with its expected result. If a check does not match, stop and report the step
number and the output; do not improvise.

Claims cite source ids `[S1]` to `[S21]` from the Constellation research handoffs
`.claude/handoffs/T-9020-relay-hosts.md` (sources list) and `T-9020-relay-hosts-2.md`. A step marked
"(unsourced)" is standard practice the research did not check. `<ANGLE>` values are placeholders to
fill in; never commit a real tunnel token, key or password to this repository.

## 0. Facts the steps rely on

- Port: `PORT`, default `8080` (README.md, "Tuning"). Health check: `GET /` answers `200 relay ok` (README.md, "Refusals").
- `server.mjs` listens on `RELAY_HOST` when set (T-9124), else on every interface.
- Runtime needs Node 22.18 or later (`package.json` engines). The relay writes nothing to disk and
  forgets every room on restart (README.md, "Refusals").
- Env names, all optional: `PORT`, `RELAY_MAX_PER_IP`, `RELAY_MAX_CLUSTER_PER_IP`,
  `RELAY_MAX_FEDERATION_PER_IP`, `RELAY_MAX_ROOMS`, `RELAY_MAX_BRAINTRUST_PER_IP`,
  `RELAY_MAX_BRAINTRUST_ROOMS`, `RELAY_MAX_BRAINTRUST_BYTES_DAY`, `RELAY_MAX_BUFFERED`,
  `RELAY_TRUSTED_HOPS`, `RELAY_LOG_HEADERS`, `RELAY_HOST`, `RELAY_CLIENT_IP_HEADER` (README.md, "Tuning"). With
  `RELAY_HOST=127.0.0.1`, `RELAY_CLIENT_IP_HEADER=cf-connecting-ip` is an alternative to measuring
  `RELAY_TRUSTED_HOPS` in section 6: it reads the header cloudflared sets and wins over the hop count.
- The home server needs only outbound internet. No router port-forward is needed or wanted [S15].

## 1. Remote access: SSH with a key, never telnet

Telnet sends the login and every command in plaintext, so anyone on the path can read or alter the
session; SSH encrypts it and a key removes the guessable password.

1.1 Check SSH is installed and running.

```sh
systemctl is-active ssh
```

Expect `active`. If `inactive`: `sudo apt-get install -y openssh-server`, then `sudo systemctl enable --now ssh`.

1.2 From the machine you connect from, put your public key on the server (the user runs this once, or
already has a key installed).

```sh
ssh-copy-id <USER>@<SERVER_LAN_IP>
```

Check: `ssh <USER>@<SERVER_LAN_IP> true` logs in with no password prompt and exits 0.

1.3 Turn off password logins (unsourced). Keep the current session open until 1.4 passes.

File `/etc/ssh/sshd_config.d/10-keys-only.conf`:

```
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin no
```

```sh
sudo sshd -t
sudo systemctl reload ssh
```

Check: `sshd -t` prints nothing. Then `sudo sshd -T | grep -E '^(passwordauthentication|permitrootlogin)'`
shows `passwordauthentication no` and `permitrootlogin no`.

1.4 In a second terminal, open a new SSH session with the key. Only when it works, close the first.

## 2. Firewall and automatic updates

Do this before the relay runs, so port 8080 is never exposed. Order matters: allow SSH first, or
`ufw enable` locks you out.

2.1 Find where you are connecting from and the LAN range.

```sh
echo $SSH_CLIENT
ip -4 route show scope link
```

Expect `SSH_CLIENT` to start with your client's IP, and a route like `192.168.1.0/24`. Call that
range `<LAN_CIDR>`. If the client is not inside it (for example a VPN), allow that client's range instead.

2.2 Install UFW if absent and set the policy (unsourced).

```sh
sudo apt-get install -y ufw
sudo ufw default deny incoming
sudo ufw default allow outgoing
sudo ufw allow from <LAN_CIDR> to any port 22 proto tcp
sudo ufw enable
```

Check: `sudo ufw status verbose` shows `Status: active`, `Default: deny (incoming), allow (outgoing)`,
and one rule, `22/tcp ALLOW IN <LAN_CIDR>`. Your SSH session stays up. Nothing else is open, and
cloudflared needs no inbound rule because its connections are outbound only [S15].

2.3 Automatic security updates [S18].

```sh
sudo apt-get install -y unattended-upgrades
sudo dpkg-reconfigure -f noninteractive unattended-upgrades
```

Check: `systemctl is-enabled apt-daily-upgrade.timer` prints `enabled`, and
`apt-config dump APT::Periodic::Unattended-Upgrade` prints `"1"`.

2.4 Unattended reboot after kernel updates [S18]. File
`/etc/apt/apt.conf.d/52cn-relay-reboot`:

```
Unattended-Upgrade::Automatic-Reboot "true";
Unattended-Upgrade::Automatic-Reboot-Time "04:00";
```

Check: `sudo unattended-upgrade --dry-run --debug 2>&1 | tail -3` ends without an error line. A reboot
drops every socket; section 7 covers what the clients then do. Cloudflared's own updates are not
covered by this (not checked in the research).

## 3. Install Node and cn-relay under an unprivileged user

3.1 Node LTS from NodeSource (unsourced). Download the script, read it, then run it.

```sh
curl -fsSL https://deb.nodesource.com/setup_lts.x -o /tmp/nodesource_setup.sh
less /tmp/nodesource_setup.sh
sudo bash /tmp/nodesource_setup.sh
sudo apt-get install -y nodejs git
```

Check: `node --version` prints `v22.18.0` or higher (`package.json` needs `>=22.18`), and
`command -v node` prints `/usr/bin/node`. If the version is lower, stop and report.

3.2 The service user: a system account with no login shell and no home.

```sh
sudo useradd --system --no-create-home --shell /usr/sbin/nologin cnrelay
```

Check: `getent passwd cnrelay` shows `/usr/sbin/nologin`.

3.3 Install the code owned by root, so the service user cannot rewrite its own code.

```sh
sudo git clone https://github.com/blaynewatt/cn-relay /opt/cn-relay
sudo npm --prefix /opt/cn-relay install --omit=dev --ignore-scripts
```

Check: `ls /opt/cn-relay/node_modules/ws/package.json` exists. If the clone asks for credentials, stop
and ask the user; do not paste a token into a URL.

3.4 Settings file. File `/etc/cn-relay.env`:

```
PORT=8080
RELAY_TRUSTED_HOPS=0
RELAY_LOG_HEADERS=1
```

`RELAY_TRUSTED_HOPS=0` and `RELAY_LOG_HEADERS=1` are the measuring values for section 6; they change
there. Permissions:

```sh
sudo chown root:cnrelay /etc/cn-relay.env
sudo chmod 640 /etc/cn-relay.env
```

3.5 The systemd unit. File `/etc/systemd/system/cn-relay.service`:

```
[Unit]
Description=cn-relay WebSocket relay
After=network-online.target
Wants=network-online.target

[Service]
User=cnrelay
Group=cnrelay
WorkingDirectory=/opt/cn-relay
EnvironmentFile=/etc/cn-relay.env
ExecStart=/usr/bin/node server.mjs
Restart=always
RestartSec=2

# Sandboxing [S17]
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
PrivateDevices=yes
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectControlGroups=yes
LockPersonality=yes
RestrictAddressFamilies=AF_INET AF_INET6 AF_UNIX
CapabilityBoundingSet=
SystemCallFilter=@system-service
# No ReadWritePaths: the relay writes nothing (README.md, "Refusals"). Add one only if a later version stores state.
# Do NOT add MemoryDenyWriteExecute=yes: Node is a JIT runtime and it breaks [S17].

[Install]
WantedBy=multi-user.target
```

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now cn-relay
```

Checks:

```sh
systemctl is-active cn-relay
journalctl -u cn-relay -n 5 --no-pager
curl -s http://127.0.0.1:8080/
systemd-analyze security cn-relay | tail -1
```

Expect `active`; a log line `relay listening on *:8080 (trustedHops=0 logHeaders=...)` (the exact
`shown` text comes from the end of `server.mjs`); `relay ok`; and an overall exposure score (lower is better; just record it).
If the unit fails with a syscall or permission error, read `journalctl -u cn-relay` and report which
directive; do not remove sandbox lines without asking.

## 4. Bind to 127.0.0.1

`RELAY_HOST` (T-9124, `server.mjs` main block) names the interface `listen` binds; unset, the relay
listens on all interfaces, which Render needs, so loopback is not the default. Set
`RELAY_HOST=127.0.0.1` in `/etc/cn-relay.env`, restart, and expect `ss` to show `127.0.0.1:8080`
and the start-up line `relay listening on 127.0.0.1:8080`.

Keep the UFW policy of section 2 as a second layer: it drops inbound 8080 from the LAN and beyond.
Before setting `RELAY_HOST`, verify it:

```sh
sudo ss -ltnp | grep 8080
```

Expect a listener on `*:8080` (all interfaces, which is the known gap). Then, from another machine on
the LAN: `curl -m 5 http://<SERVER_LAN_IP>:8080/` must time out. If it answers `relay ok`, UFW is
not active; stop and fix section 2. Then set `RELAY_HOST` as above.

Do not rely on Docker's published ports to bypass this; the relay runs under systemd here, not Docker.

## 5. cloudflared tunnel as a service

Prerequisites from the user: a Cloudflare account with a domain on it, and the hostname to use,
`<HOSTNAME>` (for example `relay.<domain>`). The tunnel itself is created in the Cloudflare dashboard
(Zero Trust, Networks, Tunnels, create a Cloudflared tunnel). The dashboard then shows an install
command containing a **token**. Treat the token as a password: Cassie gets it from the user in the
session, runs it, and never writes it to a file in this repository or a log.

5.1 Install cloudflared from Cloudflare's apt repository (unsourced; follow the dashboard's own
install snippet if it differs).

```sh
sudo mkdir -p --mode=0755 /usr/share/keyrings
curl -fsSL https://pkg.cloudflare.com/cloudflare-main.gpg | sudo tee /usr/share/keyrings/cloudflare-main.gpg >/dev/null
echo 'deb [signed-by=/usr/share/keyrings/cloudflare-main.gpg] https://pkg.cloudflare.com/cloudflared any main' | sudo tee /etc/apt/sources.list.d/cloudflared.list
sudo apt-get update
sudo apt-get install -y cloudflared
```

Check: `cloudflared --version` prints a version.

5.2 In the dashboard, add a public hostname to the tunnel: hostname `<HOSTNAME>`, service type `HTTP`,
URL `127.0.0.1:8080` (use the loopback address, not `localhost`, which can resolve to `::1`). Websocket
upgrades pass on every plan [S11].

5.3 Install the service with the token [S16].

```sh
sudo cloudflared service install <TUNNEL_TOKEN>
```

The doc notes that under sudo `$HOME` is `/root`, so a locally managed config must be given with
`--config` [S16]; the token form needs no config file. The service runs with elevated rights and the
docs do not describe an unprivileged user for it (not found [S16]); leave it as installed.

Checks:

```sh
systemctl is-active cloudflared
systemctl is-enabled cloudflared
journalctl -u cloudflared -n 10 --no-pager | grep -i "registered tunnel connection"
curl -s https://<HOSTNAME>/
```

Expect `active`, `enabled`, up to four "Registered tunnel connection" lines (cloudflared opens four
connections to at least two data centres [S15]), and `relay ok` from the public hostname.

## 6. Client IP and `RELAY_TRUSTED_HOPS`

What each header holds [S13]:

- `CF-Connecting-IP` is the visitor's IP, set by Cloudflare. The relay reads it only when
  `RELAY_CLIENT_IP_HEADER` names it; else it reads `X-Forwarded-For` or the socket address (`clientIp` in `server.mjs`).
- `X-Forwarded-For`: Cloudflare sets it to the visitor's IP when the request had none, and **appends**
  to it when the client already sent one [S13]. Render's edge was measured to replace it (README.md, "Deploy to Render"),
  so this differs from Render.
- The socket address is cloudflared on loopback, never the visitor.

Expected right value: `RELAY_TRUSTED_HOPS=1`. With a forged `X-Forwarded-For: 6.6.6.6` Cloudflare
produces `6.6.6.6, <real IP>`, and entry 1 from the right is the real IP (`clientIp` in `server.mjs`). This
is an inference from [S13]; measure it, because a value of 2 or more lets a client choose its IP and slip
the per-IP caps (README.md, "Tuning").

6.1 Measure (the procedure in README.md, "Deploy to Render", against the tunnel). `/etc/cn-relay.env` already has
`RELAY_LOG_HEADERS=1` and `RELAY_TRUSTED_HOPS=0`. From any machine with Node:

```sh
npx wscat -c wss://<HOSTNAME>/
npx wscat -c wss://<HOSTNAME>/ -H "X-Forwarded-For: 6.6.6.6"
```

Each closes after 10 s without a join. On the server:

```sh
journalctl -u cn-relay -n 10 --no-pager | grep -i headers
```

Check: the plain connection shows `x-forwarded-for` with exactly one entry, your public IP, equal to
`cf-connecting-ip`; the forged one shows `6.6.6.6, <your public IP>`. If both match, the value is 1.
If the plain line has a different count, use that count and note it here in the commit that records it.

6.2 Set the value and stop logging headers. Edit `/etc/cn-relay.env` to:

```
PORT=8080
RELAY_TRUSTED_HOPS=1
```

```sh
sudo systemctl restart cn-relay
journalctl -u cn-relay -n 3 --no-pager
```

Expect the start line to name `trustedHops=1`.

A forge-proof alternative that needs no counting is to have the relay read `CF-Connecting-IP`; that
is a later code task (item 3). Direct hits on the LAN address do not exist once section 4 is done.

## 7. Cloudflare free plan: rate limiting and service tokens

Rate limiting [S21]: the Free plan gets **1 rule**, counted **by IP only**, with a **10 s** period
and a **10 s** mitigation timeout. It sees HTTP requests, so a WebSocket upgrade counts once per
connect, not per frame. The relay's own per-IP socket caps (`RELAY_MAX_PER_IP` and its siblings) stay
as the second layer.

7.1 Dashboard, `<domain>`, Security, WAF, Rate limiting rules, create the rule:

- Match: Hostname equals `<HOSTNAME>`
- Characteristic: IP; period 10 s; requests: start at 50 (a suggestion, not measured); action Block;
  duration 10 s.

Check: `for i in $(seq 1 80); do curl -s -o /dev/null -w '%{http_code}\n' https://<HOSTNAME>/; done | sort | uniq -c`
shows some `429` lines after the threshold. (Run it from one machine only; it blocks your own IP for 10 s.)
Raise the threshold if a normal reconnect storm trips it, for example after a server reboot when every client redials at once.

Service tokens (Cloudflare Access) [S19]: a token is sent as `CF-Access-Client-Id` and
`CF-Access-Client-Secret` request headers. Access mTLS is **not on the Free plan** [S20]. The page does
not mention WebSocket, and today's clients send neither header, so putting Access in front of the
hostname would reject every client. **Default: do not enable Access.** The relay's design already
rests on the unguessable 128-bit room (README.md, "Protocol") and the end-to-end seal (top of
README.md). If Access is wanted later, the clients must first send the two headers on the upgrade request (later code task, item 4);
test a header on the WebSocket upgrade before relying on it.

## 8. Reboot and tunnel-drop behaviour

- **Server reboot.** Both services are `enabled` and the unit has `Restart=always`, so both return
  on boot (the Linux doc does not say this outright [S16]; check it, below). The relay forgets every
  room (README.md, "Refusals") and all sockets close; both ends reconnect on their own and the phone starts a
  new handshake (README.md, "Protocol").
- **Tunnel drop** (home internet, or Cloudflare restarting an edge): live sockets close, and a new
  connect fails until the tunnel is back [S11]. The client-facing error is not confirmed by the
  research (guess: Cloudflare 530 / error 1033). The relay process keeps running. A second cloudflared
  replica on another machine would keep the hostname reachable [S15], but rooms live in one process,
  so a second relay would split rooms: do not run two relays.
- **900 s idle timeout.** Cloudflare closes a proxied connection with no data for 900 seconds on every
  plan [S12]. Since T-9125 the relay pings every socket each 60 s (`PING_MS`, `RELAY_PING_MS`), so
  a quiet client stays inside the limit with no heartbeat of its own; Constellation's own legs also
  ping each 30 s (`src/server/relay/dial.ts` `KEEPALIVE_MS`). Render's edge is Cloudflare too
  (README.md, "Deploy to Render"), so the same limit applies there.

Check the reboot (do it once, in a quiet moment; it drops the SSH session):

```sh
sudo reboot
```

After 1 to 2 minutes, reconnect over SSH:

```sh
systemctl is-active cn-relay cloudflared
curl -s https://<HOSTNAME>/
```

Expect two `active` lines and `relay ok`.

## 9. Cutover and rollback

Rooms are per relay process, so both ends of a pair must use the same relay. Move all ends in one
sitting. The dashboard, the cluster task servers and any phone each read the relay URL.

9.1 Pre-flight. `curl -s https://<HOSTNAME>/` returns `relay ok`; the reboot test in section 8
passed; section 6 set `RELAY_TRUSTED_HOPS`; the heartbeat question in section 8 is answered.

9.2 Cutover. The user (or the agent they name) sets, on every System that dials the relay:

```
CN_RELAY_URL=wss://<HOSTNAME>/
```

then restarts that System's dashboard (the variable is read at start: Constellation
`docs/operations.md` §8, "Configuration"; the cluster side is `docs/design-cluster-relay.md` Part 12, step 5). Re-pair the phone if
it stores the relay URL (not verified here).

9.3 Check. On the home server, `journalctl -u cn-relay -f` shows `join` lines for the dashboard's
room (the log names only the role and the first six characters of the room, README.md, "Refusals"). The
Constellation phone settings page shows the link up.

9.4 Keep the Render service running, unchanged, for at least 7 days (suggestion). Do not delete it.

**Rollback to Render.** On every System set `CN_RELAY_URL` back to
`wss://cn-relay.onrender.com/` (`docs/design-cluster-relay.md` Part 6) and restart the dashboard. Render
free sleeps when idle, so the first connect waits for it to wake (README.md, "Deploy to Render"). Optionally stop
the home side: `sudo systemctl stop cloudflared cn-relay`. Nothing on the home server holds state, so
no data needs saving.

## Later code tasks (none done here)

| # | Change                                                                | Where                 |
| - | --------------------------------------------------------------------- | --------------------- |
| 1 | Done (T-9124): bind host from `RELAY_HOST` (unset = all interfaces)   | server.mjs main block |
| 2 | Done (T-9125): server-side WebSocket ping every 60 s                  | server.mjs `PING_MS`  |
| 3 | Done (T-9363): optional `RELAY_CLIENT_IP_HEADER=cf-connecting-ip`     | server.mjs `clientIp` |
| 4 | Clients send `CF-Access-Client-*` headers (only if Access is adopted) | Constellation clients |
| 5 | Client heartbeat under 15 min (only if 2 is not done)                 | Constellation clients |

When items 1 to 3 land, update sections 4 and 6 here and the README.md Tuning table.

## Sources

Ids refer to the lists in Constellation `.claude/handoffs/T-9020-relay-hosts.md`; all accessed 2026-12-06.

- S11 https://developers.cloudflare.com/network/websockets/
- S12 https://developers.cloudflare.com/fundamentals/reference/connection-limits/
- S13 https://developers.cloudflare.com/fundamentals/reference/http-headers/
- S15 https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/configure-tunnels/tunnel-availability/
- S16 https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/do-more-with-tunnels/local-management/as-a-service/linux/
- S17 https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html
- S18 https://ubuntu.com/server/docs/how-to/software/automatic-updates/
- S19 https://developers.cloudflare.com/cloudflare-one/access-controls/service-credentials/service-tokens/
- S20 https://developers.cloudflare.com/cloudflare-one/access-controls/service-credentials/mutual-tls-authentication/
- S21 https://developers.cloudflare.com/waf/rate-limiting-rules/
