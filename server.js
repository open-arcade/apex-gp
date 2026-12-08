'use strict';
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');
const PORT = Number(process.env.PORT || 10000);
const MAX_PLAYERS = 8;
const LOAD_TIMEOUT_MS = 8000;   // max time to wait for slow devices before lights-out is scheduled anyway
const COUNTDOWN_MS = 3500;      // lead time between "go" message and lights-out (covers network latency)
const DEFAULT_LV = [0xd9161c, 0x1a1c22, 0xf4f4f4];
const rooms = new Map();
const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
    return res.end(JSON.stringify({ ok: true, service: 'Apex GP multiplayer', rooms: rooms.size }));
  }
  res.writeHead(404); res.end('Not found');
});
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024, perMessageDeflate: false });
const send = (ws, data) => { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data)); };
const code = () => { const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; let s; do { s = Array.from({length:6},()=>alphabet[Math.random()*alphabet.length|0]).join(''); } while (rooms.has(s)); return s; };
function cleanLv(lv) {
  if (!Array.isArray(lv) || lv.length !== 3) return DEFAULT_LV.slice();
  return lv.map((n, i) => { n = Number(n); return Number.isFinite(n) ? Math.max(0, Math.min(0xffffff, n | 0)) : DEFAULT_LV[i]; });
}
function roster(room) { return [...room.players.values()].map(p => ({ slot:p.slot, name:p.name, ready:p.ready, lv:p.lv })); }
function rosterMsg(room) { return { type:'roster', players:roster(room), collisions:room.collisions }; }
function broadcast(room, data, except=null) { for (const p of room.players.values()) if (p.ws !== except) send(p.ws, data); }
function error(ws, message) { send(ws, { type:'error', message }); }
// A client timestamp (in server time) is trusted only if it is plausible; otherwise use "now".
function stamp(t) { const now = Date.now(), n = Number(t); return Number.isFinite(n) && n > now - 3000 && n < now + 1000 ? n : now; }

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
  clearTimeout(room.goTimer);
  room.goTimer = setTimeout(() => launch(room), LOAD_TIMEOUT_MS);
  const base = { type, round:room.round, collisions:room.collisions };
  if (type === 'start') {
    for (const p of room.players.values()) send(p.ws, { ...base, host:p.slot === room.hostSlot, slot:p.slot, players:roster(room), ...room.config });
  } else broadcast(room, base);
}
function launch(room) {
  if (room.phase !== 'loading') return;
  clearTimeout(room.goTimer);
  room.phase = 'racing';
  broadcast(room, { type:'go', round:room.round, goAt:Date.now() + COUNTDOWN_MS });
}
function maybeLaunch(room) {
  if (room.phase !== 'loading') return;
  for (const p of room.players.values()) if (!room.loaded.has(p.slot)) return;
  launch(room);
}

function detach(ws) {
  const room = ws.room; if (!room) return;
  const player = room.players.get(ws.slot);
  if (player) room.players.delete(ws.slot);
  ws.room = null; ws.slot = null;
  if (room.hostSlot === player?.slot) {
    clearTimeout(room.goTimer);
    for (const p of room.players.values()) send(p.ws, { type:'left', reason:'host_left' });
    rooms.delete(room.code); return;
  }
  if (room.players.size) { broadcast(room, { type:'player_left', slot:player?.slot, players:roster(room) }); maybeLaunch(room); }
  else { clearTimeout(room.goTimer); rooms.delete(room.code); }
}
wss.on('connection', ws => {
  ws.isAlive = true; ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw.toString()); } catch { return error(ws, 'Invalid message.'); }
    if (!m || typeof m.type !== 'string') return error(ws, 'Invalid message type.');
    // Clock sync / latency probe: usable at any time, even outside a room.
    if (m.type === 'ping') return send(ws, { type:'pong', c:m.c, s:Date.now() });
    if (m.type === 'create') {
      if (ws.room) return error(ws, 'Leave your current room first.');
      const roomCode = code();
      const room = { code:roomCode, hostSlot:0, players:new Map(), started:false, config:null, paused:false, pauseReason:null, pendingRestarts:new Map(), restartSeq:0, collisions:true, round:0, phase:'lobby', loaded:new Set(), goTimer:null };
      const player = { ws, slot:0, name:String(m.name||'Driver').slice(0,16), ready:true, lastRestartRequest:0, lv:cleanLv(m.lv) };
      room.players.set(0, player); rooms.set(roomCode, room); ws.room=room; ws.slot=0;
      return send(ws, { type:'created', code:roomCode, slot:0, host:true, ready:true, collisions:room.collisions, players:roster(room) });
    }
    if (m.type === 'join') {
      if (ws.room) return error(ws, 'Leave your current room first.');
      const room = rooms.get(String(m.code||'').toUpperCase());
      if (!room) return error(ws, 'Room not found. Check the invitation code.');
      if (room.started) return error(ws, 'That race has already started.');
      if (room.players.size >= MAX_PLAYERS) return error(ws, 'This room is full (8/8).');
      let slot=0; while (room.players.has(slot) && slot<MAX_PLAYERS) slot++;
      const player={ws,slot,name:String(m.name||'Driver').slice(0,16),ready:false,lastRestartRequest:0,lv:cleanLv(m.lv)};
      room.players.set(slot,player); ws.room=room; ws.slot=slot;
      send(ws,{type:'joined',code:room.code,slot,host:false,ready:false,collisions:room.collisions,players:roster(room)});
      broadcast(room,rosterMsg(room),ws); return;
    }
    const room=ws.room; if (!room) return error(ws,'Create or join a room first.');
    const player=room.players.get(ws.slot); if (!player) return error(ws,'Room membership expired.');
    if (m.type === 'ready') {
      if (room.started) return;
      player.ready=!!m.ready; if (m.lv) player.lv=cleanLv(m.lv);
      return broadcast(room,rosterMsg(room));
    }
    if (m.type === 'set_collisions') {
      if (ws.slot !== room.hostSlot) return error(ws,'Only the host can change collisions.');
      room.collisions = !!m.on;
      return broadcast(room,{type:'collisions',on:room.collisions});
    }
    if (m.type === 'start') {
      if (ws.slot !== room.hostSlot) return error(ws,'Only the host can start the race.');
      if (room.started) return error(ws,'Race already started.');
      if ([...room.players.values()].some(p=>!p.ready)) return error(ws,'Everyone must be ready first.');
      if (m.lv) player.lv=cleanLv(m.lv);
      const trackIndex=Number.isInteger(m.trackIndex)&&m.trackIndex>=0&&m.trackIndex<12?m.trackIndex:0;
      const laps=[1,2,3,5,10].includes(Number(m.laps))?Number(m.laps):3;
      const df=[.92,1,1.04].includes(Number(m.df))?Number(m.df):1;
      room.started=true; room.config={trackIndex,laps,df};
      return beginRound(room,'start');
    }
    if (m.type === 'loaded') {
      if (Number(m.round) !== room.round) return;
      room.loaded.add(ws.slot); return maybeLaunch(room);
    }
    if (m.type === 'pause') {
      if (!room.started) return error(ws, 'The race has not started yet.');
      if (ws.slot !== room.hostSlot) return error(ws, 'Only the host can pause the online race.');
      room.paused = !!m.paused;
      room.pauseReason = room.paused ? 'manual' : null;
      return broadcast(room, { type:'pause_state', paused:room.paused, reason:room.pauseReason });
    }
    if (m.type === 'host_visibility') {
      if (!room.started || ws.slot !== room.hostSlot) return;
      if (m.hidden === true && !room.paused) {
        room.paused = true; room.pauseReason = 'host_hidden';
        return broadcast(room, { type:'pause_state', paused:true, reason:'host_hidden' });
      }
      if (m.hidden === false && room.pauseReason === 'host_hidden') {
        room.paused = false; room.pauseReason = null;
        return broadcast(room, { type:'pause_state', paused:false, reason:null });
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
      room.pendingRestarts.set(requestId, { slot:player.slot, at:now });
      send(host.ws, { type:'restart_request', requestId, slot:player.slot, name:player.name });
      send(ws, { type:'restart_pending' });
      return;
    }
    if (m.type === 'restart_room') {
      if (ws.slot !== room.hostSlot) return error(ws, 'Only the host can restart the race for everyone.');
      if (!room.started) return error(ws, 'The race has not started yet.');
      return beginRound(room,'restart');
    }
    if (m.type === 'restart_decision') {
      if (ws.slot !== room.hostSlot) return error(ws, 'Only the host can approve restart requests.');
      if (!room.started) return error(ws, 'The race has not started yet.');
      const requestId = String(m.requestId || '');
      const request = room.pendingRestarts.get(requestId);
      if (!request) return error(ws, 'That restart request has expired. Ask the player to request again.');
      room.pendingRestarts.delete(requestId);
      if (m.accept === true) return beginRound(room,'restart');
      const requester = room.players.get(request.slot);
      if (requester) send(requester.ws, { type:'restart_denied' });
      return;
    }
    // Guests send their own car. It is relayed straight to the host AND every other guest
    // (one hop, no detour through the host). Snapshots from an old round are dropped.
    if (m.type === 'state') {
      if (room.started && ws.slot!==room.hostSlot && Number(m.r)===room.round && m.car && typeof m.car==='object') {
        const car=sanitizeCar(m.car); car.t=stamp(m.t);
        return broadcast(room,{type:'state',slot:ws.slot,r:room.round,car},ws);
      }
      return;
    }
    // The host sends only the cars it simulates itself (its own car + AI). Human guests are excluded:
    // they are already relayed directly by 'state'.
    if (m.type === 'world') {
      if (room.started && ws.slot===room.hostSlot && Number(m.r)===room.round && Array.isArray(m.cars)) {
        const cars=m.cars.slice(0,MAX_PLAYERS).map(c=>({slot:Number(c&&c.slot),...sanitizeCar(c||{})}))
          .filter(c=>Number.isInteger(c.slot)&&c.slot>=0&&c.slot<MAX_PLAYERS&&(c.slot===room.hostSlot||!room.players.has(c.slot)));
        return broadcast(room,{type:'world',r:room.round,t:stamp(m.t),cars},ws);
      }
      return;
    }
    if (m.type === 'leave') { detach(ws); send(ws,{type:'left'}); return; }
  });
  ws.on('close',()=>detach(ws)); ws.on('error',()=>detach(ws));
});
function sanitizeCar(c) {
  const out={};
  for (const k of ['x','y','z','th','v','vl','w','prog','s','lat','ft','sm']) if (Number.isFinite(Number(c[k]))) out[k]=Math.max(-100000,Math.min(100000,Number(c[k])));
  for (const k of ['i','cl']) if (Number.isFinite(Number(c[k]))) out[k]=Math.max(-100000,Math.min(100000,Number(c[k])|0));
  out.fin=!!c.fin; return out;
}
const heartbeat=setInterval(()=>{ for (const ws of wss.clients) { if (!ws.isAlive) { ws.terminate(); continue; } ws.isAlive=false; ws.ping(); } },30000);
wss.on('close',()=>clearInterval(heartbeat));
server.listen(PORT,'0.0.0.0',()=>console.log(`Apex GP multiplayer listening on ${PORT}`));
