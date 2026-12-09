'use strict';
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 10000);
const MAX_PLAYERS = 8;
const TRACK_COUNT = 12;
const LAP_OPTIONS = [1, 2, 3, 5, 10];
const AI_PACE = [0.92, 1, 1.04];
const DEFAULT_LV = [0xd9161c, 0x1a1c22, 0xf4f4f4];

const LOAD_TIMEOUT_MS = 8000;   // max wait for slow devices before lights-out is scheduled anyway
const COUNTDOWN_MS = 3000;      // lead time between "go" and lights-out (covers network latency)

// Chat limits (server side is the authority).
const CHAT_MAX_LEN = 120;
const CHAT_MIN_GAP_MS = 450;
const CHAT_BURST = 6;
const CHAT_WINDOW_MS = 6000;
const CHAT_HISTORY = 40;

// Server-side collision authority for human vs human contacts.
const HIT_RADIUS = 2.6;
const HIT_CLOSING = 3;          // m/s of closing speed needed to count as a hit
const HIT_COOLDOWN_MS = 500;    // same pair cannot hit twice inside this window
const PHYS_TICK_MS = 60;
const START_GRACE_MS = 2500;    // no contact events right after lights-out

// Back-to-the-track reset: the car is a ghost (no car-to-car contact) for a
// moment after the reset, on every screen.
const RESPAWN_GHOST_MS = 3000;
const RESPAWN_COOLDOWN_MS = 4000;

const rooms = new Map();

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
    return res.end(JSON.stringify({ ok: true, service: 'Apex GP multiplayer', rooms: rooms.size }));
  }
  if (req.url === '/rooms') {
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
    return res.end(JSON.stringify({ rooms: publicRooms() }));
  }
  res.writeHead(404); res.end('Not found');
});

const wss = new WebSocketServer({ server, maxPayload: 16 * 1024, perMessageDeflate: false });
const send = (ws, data) => { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data)); };
const code = () => {
  const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let s;
  do { s = Array.from({ length: 6 }, () => alphabet[Math.random() * alphabet.length | 0]).join(''); } while (rooms.has(s));
  return s;
};

function cleanLv(lv) {
  if (!Array.isArray(lv) || lv.length !== 3) return DEFAULT_LV.slice();
  return lv.map((n, i) => { n = Number(n); return Number.isFinite(n) ? Math.max(0, Math.min(0xffffff, n | 0)) : DEFAULT_LV[i]; });
}
function cleanText(v, max) {
  if (typeof v !== 'string') return '';
  return v.replace(/[\u0000-\u001f\u007f-\u009f]/g, ' ').replace(/\s+/g, ' ').trim().slice(0, max);
}
function roster(room) {
  return [...room.players.values()].map(p => ({ slot: p.slot, name: p.name, ready: p.ready, lv: p.lv }));
}
function rosterMsg(room) { return { type: 'roster', players: roster(room), collisions: room.collisions, hostSlot: room.hostSlot }; }
function broadcast(room, data, except = null) {
  const st = Date.now();
  data.st = st;
  for (const p of room.players.values()) if (p.ws !== except) send(p.ws, data);
}
function error(ws, message) { send(ws, { type: 'error', message }); }
// A client timestamp (in server time) is trusted only if it is plausible; otherwise use "now".
function stamp(t) {
  const now = Date.now(), n = Number(t);
  return Number.isFinite(n) && n > now - 3000 && n < now + 1000 ? n : now;
}

/* ---- Server browser ----------------------------------------------------
   Every public room is advertised with live data. Nothing here is stored:
   the list is built from the rooms that exist right now. */
function summary(room) {
  const host = room.players.get(room.hostSlot);
  const full = room.players.size >= MAX_PLAYERS;
  return {
    code: room.code,
    name: room.config.name || (host ? host.name + "'s race" : 'Race'),
    host: host ? host.name : '',
    players: room.players.size,
    max: MAX_PLAYERS,
    trackIndex: room.config.trackIndex,
    laps: room.config.laps,
    status: room.started ? 'racing' : full ? 'full' : 'waiting',
    joinable: !room.started && !full,
  };
}
function publicRooms() {
  const out = [];
  for (const room of rooms.values()) if (room.config.public) out.push(summary(room));
  out.sort((a, b) => (b.joinable - a.joinable) || (b.players - a.players) || a.code.localeCompare(b.code));
  return out;
}
let roomsDirty = false;
function scheduleRooms() {
  if (roomsDirty) return;
  roomsDirty = true;
  setTimeout(() => { roomsDirty = false; pushRooms(); }, 120);
}
function pushRooms() {
  const list = publicRooms();
  for (const ws of wss.clients) if (ws.browsing) send(ws, { type: 'rooms', rooms: list });
}

function defaultConfig(m) {
  return {
    trackIndex: Number.isInteger(m.trackIndex) && m.trackIndex >= 0 && m.trackIndex < TRACK_COUNT ? m.trackIndex : 0,
    laps: LAP_OPTIONS.includes(Number(m.laps)) ? Number(m.laps) : 3,
    df: AI_PACE.includes(Number(m.df)) ? Number(m.df) : 1,
    name: cleanText(m.serverName, 28),
    public: m.public !== false,
  };
}

/* ---- Synchronised starts ------------------------------------------------
   Every (re)start is a round. The server announces the round, waits until every
   driver reports "loaded" (track built, first frame rendered) and then sends a
   single lights-out time in server clock. Clients convert that to local time using
   their ping/pong clock offset, so everybody runs the same countdown. */
function beginRound(room, type) {
  room.round++;
  room.phase = 'loading';
  room.loaded = new Set();
  room.pendingRestarts.clear();
  room.paused = false; room.pauseReason = null;
  room.snap.clear(); room.hits.clear();
  room.goAt = 0;
  clearTimeout(room.goTimer);
  room.goTimer = setTimeout(() => launch(room), LOAD_TIMEOUT_MS);
  const base = { type, round: room.round, collisions: room.collisions };
  if (type === 'start') {
    for (const p of room.players.values()) {
      send(p.ws, { ...base, host: p.slot === room.hostSlot, slot: p.slot, players: roster(room), ...room.config });
    }
  } else broadcast(room, base);
  scheduleRooms();
}
function launch(room) {
  if (room.phase !== 'loading') return;
  clearTimeout(room.goTimer);
  room.phase = 'racing';
  room.goAt = Date.now() + COUNTDOWN_MS;
  broadcast(room, { type: 'go', round: room.round, goAt: room.goAt });
}
function maybeLaunch(room) {
  if (room.phase !== 'loading') return;
  for (const p of room.players.values()) if (!room.loaded.has(p.slot)) return;
  launch(room);
}

/* ---- Server-side collision authority -----------------------------------
   The server keeps the newest state of each human car and decides when two
   human cars touch. Both clients receive the same event and apply the same
   impulse, so the outcome is the same on every screen. Duplicate or old
   events are dropped by the client using the event id. */
function worldVel(s) {
  const th = s.th || 0, v = s.v || 0, vl = s.vl || 0;
  return { x: Math.sin(th) * v + Math.cos(th) * vl, z: Math.cos(th) * v - Math.sin(th) * vl };
}
function physicsTick() {
  const now = Date.now();
  for (const room of rooms.values()) {
    if (!room.started || room.phase !== 'racing' || !room.collisions || room.paused) continue;
    if (!room.goAt || now < room.goAt + START_GRACE_MS) continue;
    const list = [...room.snap.entries()];
    // A car that just reset is a ghost: no contact events for it.
    const ghosted = new Set();
    for (const [slot, p] of room.players) if (p.ghostUntil && now < p.ghostUntil) ghosted.add(slot);
    for (let i = 0; i < list.length; i++) {
      const [sa, a] = list[i];
      if (now - a.t > 400 || ghosted.has(sa)) continue;
      for (let k = i + 1; k < list.length; k++) {
        const [sb, b] = list[k];
        if (now - b.t > 400 || ghosted.has(sb)) continue;
        const dx = b.x - a.x, dz = b.z - a.z, d = Math.hypot(dx, dz);
        if (d >= HIT_RADIUS || d < 1e-3) continue;
        const nx = dx / d, nz = dz / d, av = worldVel(a), bv = worldVel(b);
        const closing = (bv.x - av.x) * nx + (bv.z - av.z) * nz;
        if (closing > -HIT_CLOSING) continue;
        const key = sa + '-' + sb, last = room.hits.get(key) || 0;
        if (now - last < HIT_COOLDOWN_MS) continue;
        room.hits.set(key, now);
        room.hitSeq++;
        // A solid push, matched to the client impulse, so both cars really move apart.
        const j = Math.min(20, Math.abs(closing) * 0.9);
        broadcast(room, {
          type: 'hit', id: room.round + '-' + room.hitSeq,
          a: sa, b: sb, nx: +nx.toFixed(3), nz: +nz.toFixed(3), j: +j.toFixed(2),
        });
      }
    }
  }
}
setInterval(physicsTick, PHYS_TICK_MS);
setInterval(() => {
  const now = Date.now();
  for (const room of rooms.values()) {
    for (const [key, at] of room.hits) if (now - at > 5000) room.hits.delete(key);
  }
}, 5000).unref();

function detach(ws) {
  const room = ws.room; if (!room) return;
  const slot = ws.slot;
  const player = room.players.get(slot);
  const name = player ? player.name : 'A driver';
  if (player) room.players.delete(slot);
  room.snap.delete(slot);
  ws.room = null; ws.slot = null;
  // An empty room has nothing left to keep.
  if (!room.players.size) { clearTimeout(room.goTimer); rooms.delete(room.code); scheduleRooms(); return; }

  // The host left: the longest-standing driver takes the room over, so the race
  // and the chat carry on. The host role is a slot number, never a fixed 0.
  let newHost = null;
  if (room.hostSlot === slot) {
    newHost = [...room.players.values()].sort((a, b) => a.slot - b.slot)[0];
    room.hostSlot = newHost.slot;
    newHost.ready = true;
    if (room.paused && room.pauseReason === 'host_hidden') {
      room.paused = false; room.pauseReason = null;
      broadcast(room, { type: 'pause_state', paused: false, reason: null });
    }
  }
  broadcast(room, { type: 'chat_sys', text: name + ' left the lobby', ts: Date.now() });
  // The new host hears about it first, so it can take over the leaving car as a
  // local AI car before the 'player_left' message turns that car into an AI one.
  if (newHost) {
    send(newHost.ws, {
      type: 'host', slot: newHost.slot, hostSlot: newHost.slot, round: room.round,
      paused: room.paused, players: roster(room),
    });
    broadcast(room, { type: 'chat_sys', text: newHost.name + ' is now the host', ts: Date.now() });
  }
  broadcast(room, { type: 'player_left', slot, players: roster(room), hostSlot: room.hostSlot });
  broadcast(room, rosterMsg(room));
  maybeLaunch(room);
  scheduleRooms();
}

function chatAllowed(player) {
  const now = Date.now();
  const times = player.chatTimes || (player.chatTimes = []);
  while (times.length && now - times[0] > CHAT_WINDOW_MS) times.shift();
  if (times.length >= CHAT_BURST) return 'Too many messages. Wait a moment.';
  if (times.length && now - times[times.length - 1] < CHAT_MIN_GAP_MS) return 'Slow down a little.';
  times.push(now);
  return null;
}

wss.on('connection', ws => {
  ws.isAlive = true;
  ws.browsing = false;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw.toString()); } catch { return error(ws, 'Invalid message.'); }
    if (!m || typeof m.type !== 'string') return error(ws, 'Invalid message type.');

    // Clock sync / latency probe: usable at any time, even outside a room.
    if (m.type === 'ping') return send(ws, { type: 'pong', c: m.c, s: Date.now() });

    // Tab identity. The id survives a reload, so a stale connection from the same tab
    // is dropped here. The player can then rejoin at once instead of being told they
    // are already in a room, and no ghost player is left in the roster.
    if (m.type === 'hello') {
      const cid = cleanText(m.cid, 40);
      if (!cid) return;
      ws.cid = cid;
      for (const other of [...wss.clients]) {
        if (other === ws || other.cid !== cid) continue;
        if (other.room) detach(other);
        try { other.close(); } catch (e) {}
      }
      return;
    }

    // Server browser: live list, pushed on change and on demand.
    if (m.type === 'browse') {
      ws.browsing = m.on !== false;
      if (ws.browsing) send(ws, { type: 'rooms', rooms: publicRooms() });
      return;
    }
    if (m.type === 'list') return send(ws, { type: 'rooms', rooms: publicRooms() });

    if (m.type === 'create') {
      if (ws.room) return error(ws, 'Leave your current room first.');
      const roomCode = code();
      const room = {
        code: roomCode, hostSlot: 0, players: new Map(), started: false, config: defaultConfig(m),
        paused: false, pauseReason: null, pendingRestarts: new Map(), restartSeq: 0,
        collisions: true, round: 0, phase: 'lobby', loaded: new Set(), goTimer: null, goAt: 0,
        snap: new Map(), hits: new Map(), hitSeq: 0, chat: [],
      };
      const hostName = cleanText(m.name, 16) || 'Driver';
      if (!room.config.name) room.config.name = hostName + "'s race";
      const player = { ws, slot: 0, name: hostName, ready: true, lastRestartRequest: 0, lv: cleanLv(m.lv), chatTimes: [] };
      room.players.set(0, player);
      rooms.set(roomCode, room); ws.room = room; ws.slot = 0;
      scheduleRooms();
      return send(ws, {
        type: 'created', code: roomCode, slot: 0, host: true, hostSlot: 0, ready: true, collisions: room.collisions,
        players: roster(room), config: room.config, chat: [],
      });
    }

    if (m.type === 'join') {
      if (ws.room) return error(ws, 'Leave your current room first.');
      const room = rooms.get(String(m.code || '').toUpperCase());
      if (!room) return error(ws, 'Server not found. It may have closed.');
      if (room.started) return error(ws, 'That race has already started.');
      if (room.players.size >= MAX_PLAYERS) return error(ws, 'That server is full (8/8).');
      let slot = 0; while (room.players.has(slot) && slot < MAX_PLAYERS) slot++;
      const player = {
        ws, slot, name: cleanText(m.name, 16) || 'Driver', ready: false,
        lastRestartRequest: 0, lv: cleanLv(m.lv), chatTimes: [],
      };
      room.players.set(slot, player); ws.room = room; ws.slot = slot;
      send(ws, {
        type: 'joined', code: room.code, slot, host: false, hostSlot: room.hostSlot, ready: false, collisions: room.collisions,
        players: roster(room), config: room.config, chat: room.chat.slice(),
      });
      broadcast(room, rosterMsg(room), ws);
      broadcast(room, { type: 'chat_sys', text: player.name + ' joined the lobby', ts: Date.now() }, ws);
      scheduleRooms();
      return;
    }

    const room = ws.room; if (!room) return error(ws, 'Create or join a server first.');
    const player = room.players.get(ws.slot); if (!player) return error(ws, 'Room membership expired.');

    if (m.type === 'ready') {
      if (room.started) return;
      player.ready = !!m.ready;
      if (m.lv) player.lv = cleanLv(m.lv);
      return broadcast(room, rosterMsg(room));
    }
    if (m.type === 'set_collisions') {
      if (ws.slot !== room.hostSlot) return error(ws, 'Only the host can change collisions.');
      room.collisions = !!m.on;
      return broadcast(room, { type: 'collisions', on: room.collisions });
    }
    // Host-only race settings. Locked as soon as the race starts.
    if (m.type === 'set_config') {
      if (ws.slot !== room.hostSlot) return error(ws, 'Only the host can change race settings.');
      if (room.started) return error(ws, 'Settings are locked after the start.');
      const c = room.config;
      if (Number.isInteger(m.trackIndex) && m.trackIndex >= 0 && m.trackIndex < TRACK_COUNT) c.trackIndex = m.trackIndex;
      if (LAP_OPTIONS.includes(Number(m.laps))) c.laps = Number(m.laps);
      if (AI_PACE.includes(Number(m.df))) c.df = Number(m.df);
      if (typeof m.serverName === 'string') c.name = cleanText(m.serverName, 28) || c.name;
      if (typeof m.public === 'boolean') c.public = m.public;
      broadcast(room, { type: 'config', config: c });
      scheduleRooms();
      return;
    }
    if (m.type === 'chat') {
      if (room.started) return error(ws, 'Chat is closed once the race starts.');
      const text = cleanText(m.text, CHAT_MAX_LEN);
      if (!text) return;
      const wait = chatAllowed(player);
      if (wait) return error(ws, wait);
      // cid lets the sender match the echo with the line it already shows.
      const cid = cleanText(m.cid, 24);
      const msg = { type: 'chat', id: Date.now() + '-' + ws.slot, cid, slot: ws.slot, name: player.name, text, ts: Date.now() };
      room.chat.push(msg);
      if (room.chat.length > CHAT_HISTORY) room.chat.shift();
      return broadcast(room, msg);
    }
    if (m.type === 'start') {
      if (ws.slot !== room.hostSlot) return error(ws, 'Only the host can start the race.');
      if (room.started) return error(ws, 'Race already started.');
      if ([...room.players.values()].some(p => !p.ready)) return error(ws, 'Everyone must be ready first.');
      // Race settings always come from the server's copy, never from the start message.
      room.started = true;
      return beginRound(room, 'start');
    }
    if (m.type === 'loaded') {
      if (Number(m.round) !== room.round) return;
      room.loaded.add(ws.slot); return maybeLaunch(room);
    }
    // Back to the middle of the track with full health. The client moves its own car;
    // the server records the ghost window so nobody can hit it and relays that to all.
    if (m.type === 'respawn') {
      if (!room.started) return error(ws, 'The race has not started yet.');
      const now = Date.now();
      if (now - (player.lastRespawn || 0) < RESPAWN_COOLDOWN_MS) return error(ws, 'Wait a moment before the next reset.');
      player.lastRespawn = now;
      player.ghostUntil = now + RESPAWN_GHOST_MS;
      return broadcast(room, { type: 'respawned', slot: ws.slot, round: room.round, until: player.ghostUntil });
    }
    if (m.type === 'pause') {
      if (!room.started) return error(ws, 'The race has not started yet.');
      if (ws.slot !== room.hostSlot) return error(ws, 'Only the host can pause the online race.');
      room.paused = !!m.paused;
      room.pauseReason = room.paused ? 'manual' : null;
      return broadcast(room, { type: 'pause_state', paused: room.paused, reason: room.pauseReason });
    }
    if (m.type === 'host_visibility') {
      if (!room.started || ws.slot !== room.hostSlot) return;
      if (m.hidden === true && !room.paused) {
        room.paused = true; room.pauseReason = 'host_hidden';
        return broadcast(room, { type: 'pause_state', paused: true, reason: 'host_hidden' });
      }
      if (m.hidden === false && room.pauseReason === 'host_hidden') {
        room.paused = false; room.pauseReason = null;
        return broadcast(room, { type: 'pause_state', paused: false, reason: null });
      }
      return;
    }
    if (m.type === 'request_restart') {
      if (!room.started) return error(ws, 'The race has not started yet.');
      if (ws.slot === room.hostSlot) return error(ws, 'The host can restart the race directly.');
      const now = Date.now();
      if (now - (player.lastRestartRequest || 0) < 4000) return error(ws, 'Please wait before requesting another restart.');
      player.lastRestartRequest = now;
      const host = room.players.get(room.hostSlot);
      if (!host) return error(ws, 'The host is no longer in the room.');
      const requestId = `${player.slot}-${now}-${++room.restartSeq}`;
      room.pendingRestarts.set(requestId, { slot: player.slot, at: now });
      send(host.ws, { type: 'restart_request', requestId, slot: player.slot, name: player.name });
      send(ws, { type: 'restart_pending' });
      return;
    }
    if (m.type === 'restart_room') {
      if (ws.slot !== room.hostSlot) return error(ws, 'Only the host can restart the race for everyone.');
      if (!room.started) return error(ws, 'The race has not started yet.');
      return beginRound(room, 'restart');
    }
    if (m.type === 'restart_decision') {
      if (ws.slot !== room.hostSlot) return error(ws, 'Only the host can approve restart requests.');
      if (!room.started) return error(ws, 'The race has not started yet.');
      const requestId = String(m.requestId || '');
      const request = room.pendingRestarts.get(requestId);
      if (!request) return error(ws, 'That restart request has expired. Ask the player to request again.');
      room.pendingRestarts.delete(requestId);
      if (m.accept === true) return beginRound(room, 'restart');
      const requester = room.players.get(request.slot);
      if (requester) send(requester.ws, { type: 'restart_denied' });
      return;
    }
    // Guests send their own car. It is relayed straight to the host AND every other guest
    // (one hop, no detour through the host). Snapshots from an old round are dropped.
    if (m.type === 'state') {
      if (room.started && ws.slot !== room.hostSlot && Number(m.r) === room.round && m.car && typeof m.car === 'object') {
        const car = sanitizeCar(m.car);
        car.t = stamp(m.t);
        room.snap.set(ws.slot, { x: car.x, z: car.z, th: car.th, v: car.v, vl: car.vl, t: car.t });
        return broadcast(room, { type: 'state', slot: ws.slot, r: room.round, sq: Number(m.sq) | 0, car }, ws);
      }
      return;
    }
    // The host sends only the cars it simulates itself (its own car + AI). Human guests are excluded:
    // they are already relayed directly by 'state'.
    if (m.type === 'world') {
      if (room.started && ws.slot === room.hostSlot && Number(m.r) === room.round && Array.isArray(m.cars)) {
        const cars = m.cars.slice(0, MAX_PLAYERS).map(c => ({ slot: Number(c && c.slot), ...sanitizeCar(c || {}) }))
          .filter(c => Number.isInteger(c.slot) && c.slot >= 0 && c.slot < MAX_PLAYERS && (c.slot === room.hostSlot || !room.players.has(c.slot)));
        const t = stamp(m.t);
        const own = cars.find(c => c.slot === room.hostSlot);
        if (own) room.snap.set(room.hostSlot, { x: own.x, z: own.z, th: own.th, v: own.v, vl: own.vl, t });
        return broadcast(room, { type: 'world', r: room.round, t, sq: Number(m.sq) | 0, cars }, ws);
      }
      return;
    }
    if (m.type === 'leave') { detach(ws); send(ws, { type: 'left' }); return; }
  });
  ws.on('close', () => detach(ws));
  ws.on('error', () => detach(ws));
});

function sanitizeCar(c) {
  const out = {};
  for (const k of ['x', 'y', 'z', 'th', 'v', 'vl', 'w', 'prog', 's', 'lat', 'ft', 'sm']) {
    if (Number.isFinite(Number(c[k]))) out[k] = Math.max(-100000, Math.min(100000, Number(c[k])));
  }
  for (const k of ['i', 'cl']) if (Number.isFinite(Number(c[k]))) out[k] = Math.max(-100000, Math.min(100000, Number(c[k]) | 0));
  out.fin = !!c.fin;
  return out;
}

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false; ws.ping();
  }
}, 10000);   // a dead tab is dropped within ~20 s even if it closed without a goodbye
wss.on('close', () => clearInterval(heartbeat));
server.listen(PORT, '0.0.0.0', () => console.log(`Apex GP multiplayer listening on ${PORT}`));
