'use strict';
/* =====================================================================
   LIGHT WARS WEB - server
   Express + Socket.io. Rooms live in memory with lastActivity timestamps,
   grace-period reconnects keyed by a persistent playerKey, and an ACK flow
   (checkRoom / createRoom / joinRoom) that reports exactly why a join failed.
   ===================================================================== */

const express = require('express');
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const BOOT_ID = crypto.randomBytes(4).toString('hex');
const INDEX_FILE = path.join(__dirname, 'index.html');

/* ------------------------------ tuning ------------------------------ */
const GRACE_LOBBY_MS = 60 * 1000;          // offline in lobby: keep seat this long
const GRACE_PLAY_MS = 120 * 1000;          // offline mid-match: keep seat this long
const ROOM_EMPTY_TTL_MS = 5 * 60 * 1000;   // nobody connected: delete after
const ROOM_IDLE_TTL_MS = 30 * 60 * 1000;   // lobby / results idle: delete after
const START_COUNTDOWN_MS = 4000;
const OVERHEAT_MS = 1800;
const OVERHEAT_RESET = 30;
const SPAWN_SHIELD_MS = 2000;
const MAX_HP = 100;
const FIRE_SLACK_MS = 160;                 // network jitter allowance on fire rate
const TACTICAL_GAP_MS = 800;
const FLASH_GAP_MS = 4000;
const FLASH_TARGET_MS = 3600;
const FLASH_ALL_MS = 1600;
const TEAM_SIZE_MAX = 3;

const MODES = {
  ffa:   { label: 'Free-for-All', max: 4, duration: 300, lives: 3, respawn: 4000 },
  teams: { label: 'Teams 3v3',    max: 6, duration: 300, lives: 0, respawn: 4000, tagLimit: 25 },
};

/* Keep in sync with the client table. */
const WEAPONS = {
  pulse:   { dmg: 12, delay: 120,  heat: 6,  cool: 24 },
  photon:  { dmg: 22, delay: 260,  heat: 10, cool: 26 },
  scatter: { dmg: 34, delay: 750,  heat: 30, cool: 20 },
  rail:    { dmg: 55, delay: 1100, heat: 45, cool: 18 },
};
const TIER = { dmg: [1, 1.2, 1.4], heat: [1, 0.9, 0.8], delay: [1, 0.95, 0.9] };
const UP_COST = [0, 200, 400];

function wStats(id, tier) {
  const w = WEAPONS[id];
  return {
    dmg: Math.round(w.dmg * TIER.dmg[tier]),
    heat: w.heat * TIER.heat[tier],
    delay: w.delay * TIER.delay[tier],
    cool: w.cool,
  };
}

/* ------------------------------ web server ------------------------------ */
const rooms = new Map();

const app = express();
app.disable('x-powered-by');
app.set('trust proxy', 1);

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: true, methods: ['GET', 'POST'] },
  transports: ['polling', 'websocket'],
  pingInterval: 20000,
  pingTimeout: 30000,
  connectTimeout: 45000,
  maxHttpBufferSize: 1e5,
});

app.get('/health', (req, res) => {
  res.set('Cache-Control', 'no-store');
  let players = 0;
  rooms.forEach((r) => r.players.forEach((p) => { if (p.connected) players++; }));
  res.json({
    ok: true,
    bootId: BOOT_ID,
    uptime: Math.round(process.uptime()),
    rooms: rooms.size,
    players,
    sockets: io.engine ? io.engine.clientsCount : 0,
    time: Date.now(),
  });
});

function sendIndex(req, res) {
  res.set('Cache-Control', 'no-cache');
  res.sendFile(INDEX_FILE);
}
app.get(['/', '/index.html'], sendIndex);
app.get('/favicon.ico', (req, res) => res.status(204).end());
app.use((req, res) => res.status(404).type('text/plain').send('Not found'));

/* ------------------------------ helpers ------------------------------ */
const fail = (reason, msg) => ({ ok: false, reason, msg: msg || reason, bootId: BOOT_ID });

function normCode(c) {
  return String(c == null ? '' : c).toUpperCase().replace(/[^A-Z]/g, '');
}
function normKey(k) {
  k = String(k == null ? '' : k).trim();
  return /^[A-Za-z0-9_-]{8,40}$/.test(k) ? k : '';
}
function genKey() {
  return 'p' + crypto.randomBytes(8).toString('hex');
}
function genCode() {
  const L = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ';
  for (let n = 0; n < 300; n++) {
    let c = '';
    for (let i = 0; i < 4; i++) c += L[crypto.randomInt(26)];
    if (!rooms.has(c)) return c;
  }
  return null;
}
function cleanName(n) {
  let s = String(n == null ? '' : n).replace(/[^\p{L}\p{N} _.\-]/gu, '').replace(/\s+/g, ' ').trim().slice(0, 14);
  if (!s) s = 'Player' + (100 + crypto.randomInt(900));
  return s;
}
function uniqueName(room, name) {
  const taken = new Set([...room.players.values()].map((p) => p.name.toLowerCase()));
  if (!taken.has(name.toLowerCase())) return name;
  for (let i = 2; i < 20; i++) {
    const cand = name.slice(0, 12) + ' ' + i;
    if (!taken.has(cand.toLowerCase())) return cand;
  }
  return name + crypto.randomInt(100);
}
function cleanLoadout(l) {
  const a = Array.isArray(l) && WEAPONS[l[0]] ? l[0] : 'pulse';
  let b = Array.isArray(l) && WEAPONS[l[1]] ? l[1] : 'scatter';
  if (a === b) b = Object.keys(WEAPONS).find((k) => k !== a);
  return [a, b];
}
function touch(room) { room.lastActivity = Date.now(); }

function makeRoom(code, mode, rules) {
  return {
    code, mode, rules,
    state: 'lobby',               // lobby | playing | ended
    hostKey: null,
    players: new Map(),           // playerKey -> player
    createdAt: Date.now(),
    lastActivity: Date.now(),
    match: null,
    results: null,
    lastTick: 0,
  };
}
function assignTeam(room) {
  let r = 0, b = 0;
  room.players.forEach((p) => { if (p.team === 'red') r++; else if (p.team === 'blue') b++; });
  return r <= b ? 'red' : 'blue';
}
function addPlayer(room, key, name, socket, loadout) {
  const p = {
    key, name: uniqueName(room, name), socketId: socket.id,
    connected: true, disconnectedAt: 0, graceTimer: null,
    team: room.mode === 'teams' ? assignTeam(room) : null,
    loadout: cleanLoadout(loadout),
    hp: MAX_HP, lives: 0, alive: true, eliminated: false, left: false,
    respawnAt: 0, shieldUntil: 0, elimAt: 0,
    tags: 0, deaths: 0, credits: 0, tiers: [0, 0],
    heat: [0, 0], heatAt: [0, 0], overheatUntil: [0, 0], nextOk: [0, 0],
    slot: 0, swapUntil: 0, cool: 3, flash: 2, lastTactical: 0, lastFlash: 0,
  };
  room.players.set(key, p);
  return p;
}
function attach(socket, room, p) {
  if (p.graceTimer) { clearTimeout(p.graceTimer); p.graceTimer = null; }
  p.socketId = socket.id;
  p.connected = true;
  p.disconnectedAt = 0;
  socket.join(room.code);
  socket.data.code = room.code;
  socket.data.key = p.key;
  touch(room);
}
function getCtx(socket) {
  const d = socket.data || {};
  if (!d.code) return null;
  const room = rooms.get(d.code);
  if (!room) return null;
  const player = room.players.get(d.key);
  if (!player || player.socketId !== socket.id) return null;
  return { room, player };
}
function isEnemy(room, a, b) {
  if (a === b) return false;
  return room.mode === 'ffa' ? true : a.team !== b.team;
}
function teamScores(room) {
  const s = { red: 0, blue: 0 };
  room.players.forEach((p) => { if (p.team === 'red') s.red += p.tags; else if (p.team === 'blue') s.blue += p.tags; });
  return s;
}
function heatNow(p, slot, now) {
  if (now < p.overheatUntil[slot]) return 100;
  let h = p.heat[slot];
  let t = p.heatAt[slot];
  if (p.overheatUntil[slot] && t < p.overheatUntil[slot]) { h = OVERHEAT_RESET; t = p.overheatUntil[slot]; }
  return Math.max(0, h - WEAPONS[p.loadout[slot]].cool * (now - t) / 1000);
}

/* ------------------------------ public state ------------------------------ */
function publicPlayer(p) {
  return {
    key: p.key, name: p.name, team: p.team, connected: p.connected, left: p.left,
    loadout: p.loadout, hp: p.hp, lives: p.lives, alive: p.alive, eliminated: p.eliminated,
    tags: p.tags, deaths: p.deaths, credits: p.credits, tiers: p.tiers,
    cool: p.cool, flash: p.flash, respawnAt: p.respawnAt, shieldUntil: p.shieldUntil,
  };
}
function publicRoom(room) {
  const cfg = MODES[room.mode];
  return {
    code: room.code, mode: room.mode, modeLabel: cfg.label, max: cfg.max, rules: room.rules,
    state: room.state, hostKey: room.hostKey,
    players: [...room.players.values()].map(publicPlayer),
    teamScores: teamScores(room),
    match: room.match ? { startAt: room.match.startAt, endsAt: room.match.endsAt, tagLimit: room.match.tagLimit } : null,
    results: room.state === 'ended' ? room.results : null,
    serverTime: Date.now(), bootId: BOOT_ID,
  };
}
function emitRoom(room) {
  io.to(room.code).emit('roomState', publicRoom(room));
}
function emitSocket(socketId, ev, payload) {
  const s = io.sockets.sockets.get(socketId);
  if (s) s.emit(ev, payload);
  return !!s;
}

/* ------------------------------ roster ------------------------------ */
function migrateHost(room) {
  const host = room.players.get(room.hostKey);
  if (host && !host.left) return;
  const list = [...room.players.values()];
  const next = list.find((x) => !x.left && x.connected) || list.find((x) => !x.left);
  room.hostKey = next ? next.key : null;
}
function closeRoom(room, reason) {
  room.players.forEach((p) => { if (p.graceTimer) { clearTimeout(p.graceTimer); p.graceTimer = null; } });
  io.to(room.code).emit('roomClosed', { reason });
  io.in(room.code).socketsLeave(room.code);
  rooms.delete(room.code);
}
function afterRoster(room) {
  const list = [...room.players.values()];
  if (list.length === 0 || list.every((x) => x.left)) { closeRoom(room, 'empty'); return; }
  migrateHost(room);
  emitRoom(room);
}
function dropPlayer(room, p) {
  if (p.graceTimer) { clearTimeout(p.graceTimer); p.graceTimer = null; }
  if (room.state === 'playing') {
    p.left = true; p.connected = false; p.alive = false; p.eliminated = true; p.lives = 0; p.elimAt = Date.now();
    if (checkMatchEnd(room)) {         // endMatch already emitted the final state
      migrateHost(room);
      emitRoom(room);
      return;
    }
  } else {
    room.players.delete(p.key);
  }
  afterRoster(room);
}
function purgeKey(key, exceptCode) {
  for (const room of [...rooms.values()]) {
    if (room.code === exceptCode) continue;
    const p = room.players.get(key);
    if (p) dropPlayer(room, p);
  }
}
function leaveCurrent(socket) {
  const ctx = getCtx(socket);
  const code = socket.data && socket.data.code;
  if (code) socket.leave(code);
  socket.data.code = null;
  socket.data.key = null;
  if (ctx) dropPlayer(ctx.room, ctx.player);
}
function purgeAbsent(room) {
  [...room.players.values()].forEach((p) => {
    if (p.left || !p.connected) {
      if (p.graceTimer) { clearTimeout(p.graceTimer); p.graceTimer = null; }
      room.players.delete(p.key);
    }
  });
  migrateHost(room);
}
function graceExpired(code, key) {
  const room = rooms.get(code);
  if (!room) return;
  const p = room.players.get(key);
  if (!p || p.connected) return;
  p.graceTimer = null;
  dropPlayer(room, p);
}

/* ------------------------------ match flow ------------------------------ */
function resetForMatch(room, p, startAt) {
  const cfg = MODES[room.mode];
  p.hp = MAX_HP; p.alive = true; p.eliminated = false; p.left = false;
  p.lives = cfg.lives; p.respawnAt = 0; p.elimAt = 0;
  p.shieldUntil = startAt + SPAWN_SHIELD_MS;
  p.tags = 0; p.deaths = 0; p.credits = 0; p.tiers = [0, 0];
  p.heat = [0, 0]; p.heatAt = [0, 0]; p.overheatUntil = [0, 0]; p.nextOk = [0, 0];
  p.slot = 0; p.swapUntil = 0; p.cool = 3; p.flash = 2; p.lastTactical = 0; p.lastFlash = 0;
  if (room.mode === 'teams' && !p.team) p.team = assignTeam(room);
}
function beginMatch(room) {
  const cfg = MODES[room.mode];
  const now = Date.now();
  const startAt = now + START_COUNTDOWN_MS;
  room.state = 'playing';
  room.match = { startAt, endsAt: startAt + cfg.duration * 1000, tagLimit: cfg.tagLimit || 0 };
  room.results = null;
  room.lastTick = 0;
  room.players.forEach((p) => resetForMatch(room, p, startAt));
  touch(room);
  emitRoom(room);
}
function buildResults(room, reason) {
  const ts = teamScores(room);
  const arr = [...room.players.values()].map((p) => ({
    key: p.key, name: p.name, team: p.team, tags: p.tags, deaths: p.deaths, credits: p.credits,
    alive: !p.eliminated && !p.left, left: p.left, elimAt: p.elimAt || 0,
  }));
  let winner = null;
  if (room.mode === 'teams') {
    winner = ts.red > ts.blue ? 'red' : ts.blue > ts.red ? 'blue' : 'draw';
    arr.sort((a, b) => b.tags - a.tags || a.deaths - b.deaths);
  } else {
    arr.sort((a, b) => (Number(b.alive) - Number(a.alive)) || b.tags - a.tags || a.deaths - b.deaths || b.elimAt - a.elimAt);
    winner = arr.length ? arr[0].key : null;
    if (arr.length > 1) {
      const a = arr[0], b = arr[1];
      if (a.alive === b.alive && a.tags === b.tags && a.deaths === b.deaths) winner = 'draw';
    }
  }
  arr.forEach((r, i) => { r.rank = i + 1; });
  return { reason, mode: room.mode, winner, ranking: arr, teamScores: ts, endedAt: Date.now() };
}
function endMatch(room, reason) {
  if (room.state !== 'playing') return;
  room.state = 'ended';
  room.results = buildResults(room, reason);
  touch(room);
  io.to(room.code).emit('matchEnd', room.results);
  emitRoom(room);
}
function checkMatchEnd(room) {
  if (room.state !== 'playing') return false;
  const list = [...room.players.values()];
  if (room.mode === 'ffa') {
    const contenders = list.filter((p) => !p.left && !p.eliminated);
    if (contenders.length <= 1) { endMatch(room, 'last_standing'); return true; }
  } else {
    const ts = teamScores(room);
    if (ts.red >= room.match.tagLimit || ts.blue >= room.match.tagLimit) { endMatch(room, 'tag_limit'); return true; }
    const redIn = list.some((p) => p.team === 'red' && !p.left);
    const blueIn = list.some((p) => p.team === 'blue' && !p.left);
    if (!redIn || !blueIn) { endMatch(room, 'forfeit'); return true; }
  }
  return false;
}
function respawn(room, p, now) {
  p.hp = MAX_HP; p.alive = true; p.respawnAt = 0;
  p.heat = [0, 0]; p.heatAt = [now, now]; p.overheatUntil = [0, 0];
  p.shieldUntil = now + SPAWN_SHIELD_MS;
  emitSocket(p.socketId, 'respawned', { hp: p.hp, shieldUntil: p.shieldUntil, serverTime: now });
}
function applyHit(room, shooter, target, st, wid, now) {
  const cfg = MODES[room.mode];
  const dmg = st.dmg;
  target.hp = Math.max(0, target.hp - dmg);
  shooter.credits += 20;
  let killed = false;
  if (target.hp <= 0) {
    killed = true;
    target.alive = false;
    target.deaths += 1;
    shooter.tags += 1;
    shooter.credits += 100;
    if (room.mode === 'ffa') {
      target.lives = Math.max(0, target.lives - 1);
      if (target.lives <= 0) { target.eliminated = true; target.elimAt = now; target.respawnAt = 0; }
      else target.respawnAt = now + cfg.respawn;
    } else {
      target.respawnAt = now + cfg.respawn;
    }
  }
  emitSocket(target.socketId, 'playerHit', {
    from: shooter.key, name: shooter.name, dmg, hp: target.hp, killed,
    eliminated: target.eliminated, respawnAt: target.respawnAt, lives: target.lives, serverTime: now,
  });
  if (killed) {
    io.to(room.code).emit('feed', {
      a: shooter.key, an: shooter.name, at: shooter.team,
      b: target.key, bn: target.name, bt: target.team, w: wid, elim: target.eliminated,
    });
    if (!checkMatchEnd(room)) emitRoom(room);
  }
  return { ok: true, dmg, killed, hp: target.hp, name: target.name };
}

/* ------------------------------ socket handlers ------------------------------ */
function handle(socket, event, fn) {
  socket.on(event, (payload, ack) => {
    if (typeof payload === 'function') { ack = payload; payload = {}; }
    const reply = typeof ack === 'function' ? ack : () => {};
    try {
      const d = socket.data;
      const now = Date.now();
      if (!d.rlT || now - d.rlT > 1000) { d.rlT = now; d.rlN = 0; }
      if (++d.rlN > 80) return reply(fail('flood', 'Slow down.'));
      fn(payload && typeof payload === 'object' ? payload : {}, reply);
    } catch (e) {
      console.error('[' + event + ']', e);
      reply(fail('server_error', 'Server hiccup, try again.'));
    }
  });
}

io.on('connection', (socket) => {
  socket.data = socket.data || {};
  socket.emit('hello', { bootId: BOOT_ID, serverTime: Date.now() });

  /* Is this room joinable? Never mutates anything. */
  handle(socket, 'checkRoom', (p, reply) => {
    const code = normCode(p.code);
    if (code.length !== 4) return reply(fail('invalid_code', 'Room codes are exactly 4 letters.'));
    const room = rooms.get(code);
    if (!room) return reply(fail('not_found', 'No room with that code.'));
    const cfg = MODES[room.mode];
    const key = normKey(p.playerKey);
    const mem = key ? room.players.get(key) : null;
    const base = { bootId: BOOT_ID, mode: room.mode, modeLabel: cfg.label, players: room.players.size, max: cfg.max, status: room.state };
    if (mem && !mem.left) return reply(Object.assign({ ok: true, rejoin: true }, base));
    if (mem && mem.left) return reply(fail('removed', 'You were removed from that match after being offline too long.'));
    if (room.state !== 'lobby') return reply(Object.assign(fail('started', 'That match has already started.'), { status: room.state }));
    if (room.players.size >= cfg.max) return reply(Object.assign(fail('full', 'That room is full.'), { players: room.players.size, max: cfg.max }));
    reply(Object.assign({ ok: true, rejoin: false }, base));
  });

  handle(socket, 'createRoom', (p, reply) => {
    const mode = MODES[p.mode] ? p.mode : 'ffa';
    const rules = p.rules === 'base' ? 'base' : 'armory';
    const key = normKey(p.playerKey) || genKey();
    leaveCurrent(socket);
    purgeKey(key, null);
    const code = genCode();
    if (!code) return reply(fail('busy', 'Server is busy, try again.'));
    const room = makeRoom(code, mode, rules);
    rooms.set(code, room);
    const player = addPlayer(room, key, cleanName(p.name), socket, p.loadout);
    room.hostKey = key;
    attach(socket, room, player);
    reply({ ok: true, created: true, you: key, room: publicRoom(room), bootId: BOOT_ID });
    emitRoom(room);
  });

  handle(socket, 'joinRoom', (p, reply) => {
    const code = normCode(p.code);
    if (code.length !== 4) return reply(fail('invalid_code', 'Room codes are exactly 4 letters.'));
    const room = rooms.get(code);
    if (!room) return reply(fail('not_found', 'No room with that code.'));
    const cfg = MODES[room.mode];
    const key = normKey(p.playerKey) || genKey();
    let player = room.players.get(key);

    if (player) {
      if (player.left) return reply(fail('removed', 'You were removed from that match after being offline too long.'));
      /* Re-join: same playerKey. Take over from any older socket. */
      if (player.connected && player.socketId !== socket.id) {
        const old = io.sockets.sockets.get(player.socketId);
        if (old) {
          old.data.code = null; old.data.key = null;
          old.leave(room.code);
          old.emit('kicked', { msg: 'Opened in another tab or device.' });
        }
      }
      if (socket.data.code && socket.data.code !== room.code) leaveCurrent(socket);
      attach(socket, room, player);
      reply({ ok: true, rejoined: true, you: key, room: publicRoom(room), bootId: BOOT_ID });
      emitRoom(room);
      return;
    }

    if (room.state !== 'lobby') return reply(Object.assign(fail('started', 'That match has already started.'), { status: room.state }));
    if (room.players.size >= cfg.max) return reply(fail('full', 'That room is full.'));
    leaveCurrent(socket);
    purgeKey(key, room.code);
    player = addPlayer(room, key, cleanName(p.name), socket, p.loadout);
    attach(socket, room, player);
    reply({ ok: true, rejoined: false, you: key, room: publicRoom(room), bootId: BOOT_ID });
    emitRoom(room);
  });

  handle(socket, 'leaveRoom', (p, reply) => {
    leaveCurrent(socket);
    reply({ ok: true });
  });

  handle(socket, 'setTeam', (p, reply) => {
    const ctx = getCtx(socket); if (!ctx) return reply(fail('no_room'));
    const { room, player } = ctx;
    if (room.state !== 'lobby' || room.mode !== 'teams') return reply(fail('bad_state'));
    const team = p.team === 'blue' ? 'blue' : 'red';
    let n = 0;
    room.players.forEach((x) => { if (x !== player && x.team === team) n++; });
    if (n >= TEAM_SIZE_MAX) return reply(fail('team_full', 'That team is full.'));
    player.team = team;
    touch(room);
    reply({ ok: true });
    emitRoom(room);
  });

  handle(socket, 'setLoadout', (p, reply) => {
    const ctx = getCtx(socket); if (!ctx) return reply(fail('no_room'));
    const { room, player } = ctx;
    if (room.state === 'playing') return reply(fail('bad_state'));
    player.loadout = cleanLoadout(p.loadout);
    touch(room);
    reply({ ok: true });
    emitRoom(room);
  });

  handle(socket, 'setRules', (p, reply) => {
    const ctx = getCtx(socket); if (!ctx) return reply(fail('no_room'));
    const { room, player } = ctx;
    if (room.hostKey !== player.key) return reply(fail('not_host', 'Only the host can change rules.'));
    if (room.state !== 'lobby') return reply(fail('bad_state'));
    room.rules = p.rules === 'base' ? 'base' : 'armory';
    touch(room);
    reply({ ok: true });
    emitRoom(room);
  });

  handle(socket, 'startMatch', (p, reply) => {
    const ctx = getCtx(socket); if (!ctx) return reply(fail('no_room'));
    const { room, player } = ctx;
    if (room.hostKey !== player.key) return reply(fail('not_host', 'Only the host can start.'));
    if (room.state !== 'lobby') return reply(fail('bad_state'));
    purgeAbsent(room);
    const list = [...room.players.values()];
    if (list.length < 2) return reply(fail('need_players', 'Need at least 2 players.'));
    if (room.mode === 'teams') {
      const r = list.filter((x) => x.team === 'red').length;
      const b = list.filter((x) => x.team === 'blue').length;
      if (!r || !b) return reply(fail('need_teams', 'Both teams need at least one player.'));
    }
    beginMatch(room);
    reply({ ok: true });
  });

  handle(socket, 'rematch', (p, reply) => {
    const ctx = getCtx(socket); if (!ctx) return reply(fail('no_room'));
    const { room, player } = ctx;
    if (room.hostKey !== player.key) return reply(fail('not_host', 'Only the host can start a rematch.'));
    if (room.state !== 'ended') return reply(fail('bad_state'));
    purgeAbsent(room);
    const list = [...room.players.values()];
    if (list.length < 2) return reply(fail('need_players', 'Not enough players still here for a rematch.'));
    if (room.mode === 'teams') {
      const r = list.filter((x) => x.team === 'red').length;
      const b = list.filter((x) => x.team === 'blue').length;
      if (!r || !b) return reply(fail('need_teams', 'Both teams need at least one player.'));
    }
    beginMatch(room);
    reply({ ok: true });
  });

  handle(socket, 'toLobby', (p, reply) => {
    const ctx = getCtx(socket); if (!ctx) return reply(fail('no_room'));
    const { room, player } = ctx;
    if (room.hostKey !== player.key) return reply(fail('not_host', 'Only the host can do that.'));
    if (room.state !== 'ended') return reply(fail('bad_state'));
    purgeAbsent(room);
    room.state = 'lobby'; room.match = null; room.results = null;
    touch(room);
    reply({ ok: true });
    emitRoom(room);
  });

  handle(socket, 'swap', (p, reply) => {
    const ctx = getCtx(socket); if (!ctx) return reply(fail('no_room'));
    const { player } = ctx;
    const slot = p.slot === 1 ? 1 : 0;
    if (slot !== player.slot) { player.slot = slot; player.swapUntil = Date.now() + 350; }
    reply({ ok: true });
  });

  handle(socket, 'fire', (p, reply) => {
    const ctx = getCtx(socket); if (!ctx) return reply(fail('no_room'));
    const { room, player } = ctx;
    const now = Date.now();
    if (room.state !== 'playing' || !room.match || now < room.match.startAt - 100) return reply(fail('not_active'));
    if (!player.alive || player.left || player.eliminated) return reply(fail('dead'));
    const slot = p.slot === 1 ? 1 : 0;
    if (slot !== player.slot) player.slot = slot;   // a swap message was lost: adopt quietly
    if (now < player.swapUntil - FIRE_SLACK_MS) return reply(fail('swap'));
    const wid = player.loadout[slot];
    const st = wStats(wid, room.rules === 'armory' ? player.tiers[slot] : 0);
    if (now < player.overheatUntil[slot]) return reply({ ok: false, reason: 'overheat', heat: 100 });
    if (now < player.nextOk[slot] - FIRE_SLACK_MS) {
      return reply({ ok: false, reason: 'rate', heat: Math.round(heatNow(player, slot, now)) });
    }
    player.nextOk[slot] = Math.max(player.nextOk[slot], now - FIRE_SLACK_MS) + st.delay;
    let h = heatNow(player, slot, now) + st.heat;
    let overheat = false;
    if (h >= 100) { h = 100; overheat = true; player.overheatUntil[slot] = now + OVERHEAT_MS; }
    player.heat[slot] = h;
    player.heatAt[slot] = now;
    touch(room);

    const res = { ok: true, heat: Math.round(h), overheat, hit: null, credits: player.credits, tags: player.tags };
    const tk = typeof p.targetKey === 'string' ? p.targetKey : null;
    if (tk) {
      const t = room.players.get(tk);
      if (t && isEnemy(room, player, t) && t.alive && t.connected && !t.left && !t.eliminated) {
        if (now < t.shieldUntil) res.hit = { ok: false, reason: 'shield' };
        else {
          res.hit = applyHit(room, player, t, st, wid, now);
          res.credits = player.credits;
          res.tags = player.tags;
        }
      } else {
        res.hit = { ok: false, reason: 'invalid' };
      }
    }
    reply(res);
  });

  handle(socket, 'tactical', (p, reply) => {
    const ctx = getCtx(socket); if (!ctx) return reply(fail('no_room'));
    const { room, player } = ctx;
    const now = Date.now();
    if (room.state !== 'playing' || !room.match || now < room.match.startAt) return reply(fail('not_active'));
    if (!player.alive || player.left || player.eliminated) return reply(fail('dead'));
    const state = () => ({ cool: player.cool, flash: player.flash });
    if (now - player.lastTactical < TACTICAL_GAP_MS) return reply(Object.assign({ ok: false, reason: 'busy' }, state()));

    if (p.type === 'cooldown') {
      if (player.cool <= 0) return reply(Object.assign({ ok: false, reason: 'none' }, state()));
      player.cool -= 1;
      player.lastTactical = now;
      player.heat = [0, 0]; player.heatAt = [now, now]; player.overheatUntil = [0, 0];
      touch(room);
      return reply(Object.assign({ ok: true }, state()));
    }
    if (p.type === 'flash') {
      if (player.flash <= 0) return reply(Object.assign({ ok: false, reason: 'none' }, state()));
      if (now - player.lastFlash < FLASH_GAP_MS) return reply(Object.assign({ ok: false, reason: 'busy' }, state()));
      player.flash -= 1;
      player.lastFlash = now;
      player.lastTactical = now;
      touch(room);
      const tk = typeof p.targetKey === 'string' ? p.targetKey : null;
      const tgt = tk ? room.players.get(tk) : null;
      let targets;
      if (tgt && isEnemy(room, player, tgt)) targets = [[tgt, FLASH_TARGET_MS]];
      else targets = [...room.players.values()].filter((x) => isEnemy(room, player, x)).map((x) => [x, FLASH_ALL_MS]);
      let affected = 0;
      targets.forEach(([t, ms]) => {
        if (!t.alive || !t.connected || t.left || t.eliminated) return;
        if (emitSocket(t.socketId, 'flashed', { from: player.key, name: player.name, ms })) affected++;
      });
      return reply(Object.assign({ ok: true, affected }, state()));
    }
    reply(fail('bad_type'));
  });

  handle(socket, 'upgrade', (p, reply) => {
    const ctx = getCtx(socket); if (!ctx) return reply(fail('no_room'));
    const { room, player } = ctx;
    if (room.rules !== 'armory') return reply(fail('base_rules', 'Upgrades are off in Base Stats.'));
    if (room.state !== 'playing') return reply(fail('not_active'));
    const slot = p.slot === 1 ? 1 : 0;
    const tier = player.tiers[slot];
    if (tier >= 2) return reply(fail('max', 'Already max tier.'));
    const cost = UP_COST[tier + 1];
    if (player.credits < cost) return reply(fail('credits', 'Not enough credits.'));
    player.credits -= cost;
    player.tiers[slot] = tier + 1;
    touch(room);
    reply({ ok: true, tiers: player.tiers.slice(), credits: player.credits });
  });

  /* Fire-and-forget: tell an enemy they are being locked on. */
  socket.on('lockOn', (p) => {
    try {
      const ctx = getCtx(socket);
      if (!ctx || !p || typeof p.targetKey !== 'string') return;
      const { room, player } = ctx;
      if (room.state !== 'playing' || !player.alive) return;
      const t = room.players.get(p.targetKey);
      if (t && isEnemy(room, player, t) && t.connected) emitSocket(t.socketId, 'lockedOn', { from: player.key, name: player.name });
    } catch (e) { /* ignore */ }
  });

  socket.on('disconnect', () => {
    const d = socket.data || {};
    if (!d.code) return;
    const room = rooms.get(d.code);
    if (!room) return;
    const p = room.players.get(d.key);
    if (!p || p.socketId !== socket.id) return;
    p.connected = false;
    p.disconnectedAt = Date.now();
    touch(room);
    if (p.graceTimer) clearTimeout(p.graceTimer);
    const code = room.code;
    const key = p.key;
    p.graceTimer = setTimeout(() => graceExpired(code, key), room.state === 'playing' ? GRACE_PLAY_MS : GRACE_LOBBY_MS);
    emitRoom(room);
  });
});

/* ------------------------------ background loops ------------------------------ */
setInterval(() => {
  const now = Date.now();
  rooms.forEach((room) => {
    if (room.state !== 'playing' || !room.match) return;
    room.players.forEach((p) => {
      if (!p.alive && !p.eliminated && !p.left && p.respawnAt && now >= p.respawnAt) respawn(room, p, now);
    });
    if (now >= room.match.endsAt) { endMatch(room, 'time'); return; }
    if (now - room.lastTick >= 1000) {
      room.lastTick = now;
      io.to(room.code).emit('tick', {
        t: now, endsAt: room.match.endsAt, teamScores: teamScores(room),
        players: [...room.players.values()].map((p) => ({
          key: p.key, hp: p.hp, alive: p.alive, lives: p.lives, tags: p.tags, deaths: p.deaths,
          credits: p.credits, tiers: p.tiers, cool: p.cool, flash: p.flash,
          eliminated: p.eliminated, left: p.left, connected: p.connected,
          respawnAt: p.respawnAt, shieldUntil: p.shieldUntil,
        })),
      });
    }
  });
}, 250);

setInterval(() => {
  const now = Date.now();
  [...rooms.values()].forEach((room) => {
    let connected = 0;
    room.players.forEach((p) => { if (p.connected) connected++; });
    const idle = now - room.lastActivity;
    if (connected === 0 && idle > ROOM_EMPTY_TTL_MS) { closeRoom(room, 'expired'); return; }
    if (room.state !== 'playing' && idle > ROOM_IDLE_TTL_MS) { closeRoom(room, 'idle'); return; }
    if (room.state === 'playing' && room.match && now > room.match.endsAt + 60000) { endMatch(room, 'time'); }
  });
}, 30000);

/* Render free instances sleep after ~15 min without inbound HTTP. While anyone
   is connected, ping our own public URL so the room is not lost mid-match. */
const SELF_URL = process.env.RENDER_EXTERNAL_URL;
if (SELF_URL && typeof fetch === 'function') {
  setInterval(() => {
    if (io.engine && io.engine.clientsCount > 0) fetch(SELF_URL.replace(/\/$/, '') + '/health').catch(() => {});
  }, 10 * 60 * 1000);
}

/* ------------------------------ lifecycle ------------------------------ */
function shutdown(sig) {
  console.log('[light-wars] ' + sig + ' received, shutting down');
  try { io.emit('serverShutdown', {}); } catch (e) { /* ignore */ }
  io.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 4000).unref();
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('uncaughtException', (e) => console.error('[uncaught]', e));
process.on('unhandledRejection', (e) => console.error('[unhandled]', e));

server.listen(PORT, () => {
  console.log('[light-wars] listening on ' + PORT + ' (boot ' + BOOT_ID + ')');
});
