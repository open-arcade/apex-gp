'use strict';
// Integration test against the real server: browser list, host settings, chat, start, relay, hits, cleanup.
const { WebSocket } = require('ws');
const URL = 'ws://127.0.0.1:10099';
const sleep = ms => new Promise(r => setTimeout(r, ms));
let failures = 0;
function ok(cond, name, extra) {
  console.log((cond ? 'PASS  ' : 'FAIL  ') + name + (extra !== undefined ? '  -> ' + JSON.stringify(extra) : ''));
  if (!cond) failures++;
}
function client(tag) {
  const ws = new WebSocket(URL);
  const inbox = [];
  ws.on('message', d => { try { inbox.push(JSON.parse(d.toString())); } catch (e) {} });
  const waitOpen = new Promise(r => ws.on('open', r));
  return {
    ws, tag, inbox,
    send: o => ws.send(JSON.stringify(o)),
    async take(type, ms = 2000) {
      const end = Date.now() + ms;
      while (Date.now() < end) {
        const i = inbox.findIndex(m => m.type === type);
        if (i >= 0) return inbox.splice(i, 1)[0];
        await sleep(20);
      }
      return null;
    },
    async drain(ms = 300) { await sleep(ms); const all = inbox.splice(0); return all; },
    close: () => ws.close(),
  };
}

(async () => {
  const A = client('A'), B = client('B');
  await Promise.all([A.ws.readyState === 1 ? Promise.resolve() : new Promise(r => A.ws.on('open', r)), B.ws.readyState === 1 ? Promise.resolve() : new Promise(r => B.ws.on('open', r))]);

  // 1. create
  A.send({ type: 'create', name: 'Rossi', lv: [1, 2, 3], serverName: 'Test GP', trackIndex: 3, laps: 5, public: true });
  const created = await A.take('created');
  ok(!!created && created.code && created.config.trackIndex === 3 && created.config.laps === 5, 'create returns room + config', created && created.config);
  const code = created.code;

  // 2. server browser lists live data
  B.send({ type: 'browse', on: true });
  const rooms = await B.take('rooms');
  const entry = rooms && rooms.rooms.find(r => r.code === code);
  ok(!!entry, 'browser lists the new room');
  ok(entry.host === 'Rossi' && entry.name === 'Test GP' && entry.players === 1 && entry.max === 8 && entry.laps === 5 && entry.trackIndex === 3 && entry.status === 'waiting' && entry.joinable === true,
    'browser entry has live host/players/circuit/laps/status', entry);

  // 3. join
  B.send({ type: 'join', code, name: 'Meyer', lv: [4, 5, 6] });
  const joined = await B.take('joined');
  ok(!!joined && joined.slot === 1 && joined.config.trackIndex === 3, 'guest joins and gets the host config', joined && joined.config);
  const rosterA = await A.take('roster');
  ok(!!rosterA && rosterA.players.length === 2, 'host sees the new roster');
  B.send({ type: 'ping', c: 1 });
  const pong = await B.take('pong');
  ok(!!pong && Number.isFinite(pong.s), 'clock sync pong');

  // 4. only host may change settings
  B.send({ type: 'set_config', laps: 1, trackIndex: 0 });
  const cfgErr = await B.take('error');
  ok(!!cfgErr, 'guest cannot change settings', cfgErr && cfgErr.message);

  // 5. host changes track + laps, everybody sees it
  A.send({ type: 'set_config', trackIndex: 7, laps: 10 });
  const cfgA = await A.take('config'), cfgB = await B.take('config');
  ok(!!cfgA && cfgA.config.trackIndex === 7 && cfgA.config.laps === 10, 'host config broadcast (host)');
  ok(!!cfgB && cfgB.config.trackIndex === 7 && cfgB.config.laps === 10, 'host config broadcast (guest)');

  // 6. chat
  B.send({ type: 'chat', text: '  hello   <b>world</b>  ', cid: 'c7' });
  const chatB = await B.take('chat'), chatA = await A.take('chat');
  ok(!!chatB && chatB.text === 'hello <b>world</b>' && chatB.name === 'Meyer' && Number.isFinite(chatB.ts), 'chat reaches the sender', chatB && chatB.text);
  ok(!!chatB && chatB.cid === 'c7', 'chat echo carries the sender id', chatB && chatB.cid);
  ok(!!chatA && chatA.slot === 1 && chatA.name === 'Meyer', 'chat reaches the other player');
  B.send({ type: 'chat', text: 'spam' });
  const spamErr = await B.take('error');
  ok(!!spamErr, 'chat rate limit', spamErr && spamErr.message);
  const D = client('D');
  await new Promise(r => D.ws.on('open', r));
  D.send({ type: 'join', code, name: 'Late' });
  const joinedD = await D.take('joined');
  ok(!!joinedD && Array.isArray(joinedD.chat) && joinedD.chat.some(m => m.text === 'hello <b>world</b>'), 'chat history for a late joiner');
  const sysD = await B.take('chat_sys');
  ok(!!sysD && /joined/.test(sysD.text), 'join notice in chat', sysD && sysD.text);
  D.close();

  // 7. start needs everyone ready; settings come from the server, not the client
  A.send({ type: 'start', trackIndex: 0, laps: 1 });
  const startErr = await A.take('error');
  ok(!!startErr, 'start blocked while a driver is not ready', startErr && startErr.message);
  B.send({ type: 'ready', ready: true });
  await sleep(120);
  A.send({ type: 'start', trackIndex: 0, laps: 1 });
  const startA = await A.take('start'), startB = await B.take('start');
  ok(!!startA && startA.laps === 10 && startA.trackIndex === 7, 'start uses the host server settings (host)', startA && { laps: startA.laps, trackIndex: startA.trackIndex });
  ok(!!startB && startB.laps === 10 && startB.trackIndex === 7 && startB.host === false, 'start settings match for the guest');
  ok(!!startA && startA.round === startB.round, 'same round for everyone');

  // 8. chat closed once racing
  B.send({ type: 'chat', text: 'still there?' });
  const chatClosed = await B.take('error');
  ok(!!chatClosed, 'chat rejected after the start', chatClosed && chatClosed.message);

  // 9. loaded handshake -> go
  A.send({ type: 'loaded', round: startA.round });
  B.send({ type: 'loaded', round: startA.round });
  const goA = await A.take('go'), goB = await B.take('go');
  ok(!!goA && goA.goAt > Date.now() && goA.goAt === goB.goAt, 'shared lights-out time', goA && goA.goAt);

  // 10. snapshot relay, one hop
  const t = Date.now();
  B.send({ type: 'state', r: startA.round, sq: 5, t, car: { x: 100, y: 1, z: 100, th: 0, v: 10, vl: 0, w: 0, i: 4, prog: 4, cl: 0, s: 10, lat: 0 } });
  const stA = await A.take('state');
  ok(!!stA && stA.slot === 1 && stA.car.x === 100 && stA.car.t > 0, 'guest snapshot relayed to the host', stA && stA.car);
  A.send({ type: 'world', r: startA.round, sq: 6, t, cars: [{ slot: 0, x: 0, y: 1, z: 0, th: 0, v: 20, vl: 0, i: 0, prog: 0, cl: 0, s: 0, lat: 0 }, { slot: 5, x: 50, y: 1, z: 50, th: 0, v: 5, vl: 0, i: 0, prog: 0, cl: 0, s: 0, lat: 0 }] });
  const wB = await B.take('world');
  ok(!!wB && wB.cars.length === 2 && wB.cars[0].slot === 0 && wB.cars[1].slot === 5, 'host world relayed to the guest');

  // 11. authoritative human contact: overlapping, closing cars get one shared hit event
  await sleep(6200); // wait out the start grace window (lights-out lead + 2.5 s)
  const t2 = Date.now();
  for (let cycle = 0; cycle < 6; cycle++) {
    B.send({ type: 'state', r: startA.round, sq: 10 + cycle, t: Date.now(), car: { x: 0, y: 1, z: 2, th: 0, v: 0, vl: 0, w: 0, i: 0, prog: 0, cl: 0, s: 0, lat: 0 } });
    A.send({ type: 'world', r: startA.round, sq: 10 + cycle, t: Date.now(), cars: [{ slot: 0, x: 0, y: 1, z: 0, th: 0, v: 25, vl: 0, i: 0, prog: 0, cl: 0, s: 0, lat: 0 }] });
    await sleep(80);
  }
  const hitA = await A.take('hit', 1500), hitB = await B.take('hit', 1500);
  const pair = hitA && [hitA.a, hitA.b].sort().join(',') === '0,1';
  ok(!!hitA && pair && hitA.j > 0 && Math.abs(Math.abs(hitA.nz) - 1) < 1e-6, 'server emits an authoritative hit', hitA);
  ok(!!hitA && !!hitB && hitA.id === hitB.id, 'both clients get the same collision event');

  // 11b. reset to the track: the ghost window is set by the server
  const rsT = Date.now();
  B.send({ type: 'respawn' });
  const rs = await B.take('respawned', 1500);
  ok(!!rs && rs.slot === 1 && rs.until - rsT > 2000 && rs.until - rsT < 3600, 'server grants a ghost window after a reset', rs && rs.until - rsT);
  B.send({ type: 'respawn' });
  const rsErr = await B.take('error', 1500);
  ok(!!rsErr && /Wait a moment/.test(rsErr.message), 'reset is rate limited', rsErr);

  // 12. the host leaves: the guest takes over, so the room and the race carry on
  const playersBefore = (await (async () => { B.send({ type: 'list' }); const r = await B.take('rooms'); return r && r.rooms.find(x => x.code === code)?.players; })());
  ok(playersBefore === 2, 'both drivers are still in the room before the host leaves', playersBefore);
  A.close();
  const hostB = await B.take('host', 3000);
  ok(!!hostB && hostB.slot === 1 && hostB.hostSlot === 1, 'the guest is told it is the new host', hostB);
  let leftB = null;
  for (let i = 0; i < 40 && !leftB; i++) { const m = await B.take('player_left', 100); if (m && m.slot === 0) leftB = m; }
  ok(!!leftB && leftB.hostSlot === 1, 'the leaving host car becomes an AI car', leftB);
  await B.drain(300); // drop roster/rooms messages pushed before the host left
  B.send({ type: 'list' });
  const after = await B.take('rooms');
  const kept = after && after.rooms.find(r => r.code === code);
  ok(!!kept && kept.host === 'Meyer' && kept.players === 1, 'room stays listed with the new host', kept);
  B.send({ type: 'pause', paused: true });
  const pausedB = await B.take('pause_state', 1500);
  ok(!!pausedB && pausedB.paused === true, 'the new host can control the room', pausedB);
  B.close();
  await sleep(400);

  // 13. A reloaded tab drops its old connection, so it can join again at once.
  const open = c => (c.ws.readyState === 1 ? Promise.resolve() : new Promise(r => c.ws.on('open', r)));
  const R1 = client('R1'), R2 = client('R2');
  await Promise.all([open(R1), open(R2)]);
  R1.send({ type: 'hello', cid: 'tab-A' });
  R1.send({ type: 'create', name: 'Reloader', serverName: 'Reload room' });
  const firstRoom = await R1.take('created');
  ok(!!firstRoom, 'first session creates a room');
  const oldClosed = new Promise(r => R1.ws.on('close', () => r(true)));
  R2.send({ type: 'hello', cid: 'tab-A' });
  const kicked = await Promise.race([oldClosed, sleep(2500).then(() => false)]);
  ok(kicked === true, 'the old connection is dropped when the same tab reconnects');
  await sleep(300);
  R2.send({ type: 'create', name: 'Reloader', serverName: 'Reload room' });
  const secondRoom = await R2.take('created');
  ok(!!secondRoom, 'the reloaded tab can create again straight away', secondRoom && secondRoom.code);
  const roomsNow = (await (async () => { R2.send({ type: 'list' }); return R2.take('rooms'); })());
  ok(!!roomsNow && roomsNow.rooms.length === 1 && roomsNow.rooms[0].players === 1, 'no ghost player left in the browser', roomsNow && roomsNow.rooms);
  R2.close();
  await sleep(200);
  console.log(failures ? '\n' + failures + ' CHECK(S) FAILED' : '\nALL CHECKS PASSED');
  process.exit(failures ? 1 : 0);
})().catch(e => { console.error('TEST CRASH', e); process.exit(2); });
