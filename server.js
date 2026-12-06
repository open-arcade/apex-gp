'use strict';
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');
const PORT = Number(process.env.PORT || 10000);
const MAX_PLAYERS = 8;
const rooms = new Map();
const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
    return res.end(JSON.stringify({ ok: true, service: 'Apex GP multiplayer', rooms: rooms.size }));
  }
  res.writeHead(404); res.end('Not found');
});
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });
const send = (ws, data) => { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data)); };
const code = () => { const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; let s; do { s = Array.from({length:6},()=>alphabet[Math.random()*alphabet.length|0]).join(''); } while (rooms.has(s)); return s; };
function roster(room) { return [...room.players.values()].map(p => ({ slot:p.slot, name:p.name, ready:p.ready })); }
function broadcast(room, data, except=null) { for (const p of room.players.values()) if (p.ws !== except) send(p.ws, data); }
function error(ws, message) { send(ws, { type:'error', message }); }
function detach(ws) {
  const room = ws.room; if (!room) return;
  const player = room.players.get(ws.slot);
  if (player) room.players.delete(ws.slot);
  ws.room = null; ws.slot = null;
  if (room.hostSlot === player?.slot) {
    for (const p of room.players.values()) send(p.ws, { type:'left', reason:'host_left' });
    rooms.delete(room.code); return;
  }
  if (room.players.size) broadcast(room, { type:'player_left', slot:player?.slot, players:roster(room) });
  else rooms.delete(room.code);
}
wss.on('connection', ws => {
  ws.isAlive = true; ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw.toString()); } catch { return error(ws, 'Invalid message.'); }
    if (!m || typeof m.type !== 'string') return error(ws, 'Invalid message type.');
    if (m.type === 'create') {
      if (ws.room) return error(ws, 'Leave your current room first.');
      const roomCode = code(); const room = { code:roomCode, hostSlot:0, players:new Map(), started:false, config:null, paused:false, pauseReason:null, pendingRestarts:new Map(), restartSeq:0 };
      const player = { ws, slot:0, name:String(m.name||'Driver').slice(0,16), ready:true, lastRestartRequest:0 };
      room.players.set(0, player); rooms.set(roomCode, room); ws.room=room; ws.slot=0;
      return send(ws, { type:'created', code:roomCode, slot:0, host:true, ready:true, players:roster(room) });
    }
    if (m.type === 'join') {
      if (ws.room) return error(ws, 'Leave your current room first.');
      const room = rooms.get(String(m.code||'').toUpperCase());
      if (!room) return error(ws, 'Room not found. Check the invitation code.');
      if (room.started) return error(ws, 'That race has already started.');
      if (room.players.size >= MAX_PLAYERS) return error(ws, 'This room is full (8/8).');
      let slot=0; while (room.players.has(slot) && slot<MAX_PLAYERS) slot++;
      const player={ws,slot,name:String(m.name||'Driver').slice(0,16),ready:false,lastRestartRequest:0};
      room.players.set(slot,player); ws.room=room; ws.slot=slot;
      send(ws,{type:'joined',code:room.code,slot,host:false,ready:false,players:roster(room)});
      broadcast(room,{type:'roster',players:roster(room)},ws); return;
    }
    const room=ws.room; if (!room) return error(ws,'Create or join a room first.');
    const player=room.players.get(ws.slot); if (!player) return error(ws,'Room membership expired.');
    if (m.type === 'ready') {
      if (room.started) return;
      player.ready=!!m.ready; return broadcast(room,{type:'roster',players:roster(room)});
    }
    if (m.type === 'start') {
      if (ws.slot !== room.hostSlot) return error(ws,'Only the host can start the race.');
      if (room.started) return error(ws,'Race already started.');
      if ([...room.players.values()].some(p=>!p.ready)) return error(ws,'Everyone must be ready first.');
      const trackIndex=Number.isInteger(m.trackIndex)&&m.trackIndex>=0&&m.trackIndex<12?m.trackIndex:0;
      const laps=[1,2,3,5,10].includes(Number(m.laps))?Number(m.laps):3;
      const df=[.92,1,1.04].includes(Number(m.df))?Number(m.df):1;
      room.started=true; room.paused=false; room.pauseReason=null; room.pendingRestarts.clear(); room.config={trackIndex,laps,df};
      for (const p of room.players.values()) send(p.ws,{type:'start',host:p.slot===room.hostSlot,slot:p.slot,players:roster(room),trackIndex,laps,df});
      return;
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
      room.pendingRestarts.clear(); room.paused=false; room.pauseReason=null;
      return broadcast(room, { type:'restart' });
    }
    if (m.type === 'restart_decision') {
      if (ws.slot !== room.hostSlot) return error(ws, 'Only the host can approve restart requests.');
      if (!room.started) return error(ws, 'The race has not started yet.');
      const requestId = String(m.requestId || '');
      const request = room.pendingRestarts.get(requestId);
      if (!request) return error(ws, 'That restart request has expired. Ask the player to request again.');
      room.pendingRestarts.delete(requestId);
      if (m.accept === true) {
        room.pendingRestarts.clear(); room.paused=false; room.pauseReason=null;
        return broadcast(room, { type:'restart' });
      }
      const requester = room.players.get(request.slot);
      if (requester) send(requester.ws, { type:'restart_denied' });
      return;
    }
    if (m.type === 'state') {
      if (room.started && ws.slot!==room.hostSlot && m.car && typeof m.car==='object') {
        return broadcast(room,{type:'state',slot:ws.slot,car:sanitizeCar(m.car)},ws);
      }
      return;
    }
    if (m.type === 'world') {
      if (room.started && ws.slot===room.hostSlot && Array.isArray(m.cars)) {
        const cars=m.cars.slice(0,MAX_PLAYERS).map(c=>({slot:Number(c.slot),...sanitizeCar(c)}));
        return broadcast(room,{type:'world',cars},ws);
      }
      return;
    }
    if (m.type === 'leave') { detach(ws); send(ws,{type:'left'}); return; }
  });
  ws.on('close',()=>detach(ws)); ws.on('error',()=>detach(ws));
});
function sanitizeCar(c) {
  const out={};
  for (const k of ['x','y','z','th','v','vl','w','prog','s','lat','ft']) if (Number.isFinite(Number(c[k]))) out[k]=Math.max(-100000,Math.min(100000,Number(c[k])));
  for (const k of ['i','cl']) if (Number.isFinite(Number(c[k]))) out[k]=Math.max(-100000,Math.min(100000,Number(c[k])|0));
  out.fin=!!c.fin; return out;
}
const heartbeat=setInterval(()=>{ for (const ws of wss.clients) { if (!ws.isAlive) { ws.terminate(); continue; } ws.isAlive=false; ws.ping(); } },30000);
wss.on('close',()=>clearInterval(heartbeat));
server.listen(PORT,'0.0.0.0',()=>console.log(`Apex GP multiplayer listening on ${PORT}`));
