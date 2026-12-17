'use strict';
const express = require('express');
const http = require('http');
const path = require('path');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const app = express();
const server = http.createServer(app);
const io = new Server(server, { pingInterval: 10000, pingTimeout: 25000 });

app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'index.html')));
app.get('/health', (req, res) => res.type('text').send('ok'));

/* ------------------------------ constants ------------------------------ */
const MAX_PLAYERS = 8;
const TICK_MS = 200;
const SHRINK_EVERY = 45;              // seconds between zone shrinks
const WARN_AT = 10;                   // warn this many seconds before a shrink
const ZONE_STAGES = [180, 130, 90, 60, 38, 22, 12]; // safe-arc half-widths (degrees)
const RUN_SPEED = 28;                 // degrees per second
const PICKUP_RANGE = 14;              // degrees
const GLOO_DUR = 5000;
const GLOO_CD = 7000;
const HEAL_MS = 2000;
const HEAL_TOTAL = 60;
const RARITY_DMG = [1, 1.15, 1.3, 1.5];
const WEAPONS = {
  rifle:   { name: 'Assault Rifle', dmg: 14, rate: 140,  range: 130, cone: 6,   pellets: 1 },
  smg:     { name: 'SMG',           dmg: 9,  rate: 85,   range: 75,  cone: 8,   pellets: 1 },
  shotgun: { name: 'Shotgun',       dmg: 12, rate: 850,  range: 55,  cone: 14,  pellets: 8 },
  sniper:  { name: 'Sniper',        dmg: 70, rate: 1400, range: 180, cone: 3.5, pellets: 1 }
};

const rooms = new Map();

/* ------------------------------- helpers ------------------------------- */
function norm(a) { return ((a % 360) + 360) % 360; }
function signedDiff(a, b) { return ((b - a + 540) % 360) - 180; }
function angDiff(a, b) { return Math.abs(signedDiff(a, b)); }
function round1(n) { return Math.round(n * 10) / 10; }
function rnd(a, b) { return a + Math.random() * (b - a); }
function pick(arr) { return arr[Math.floor(Math.random() * arr.length)]; }
function shuffle(arr) {
  for (let i = arr.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    const t = arr[i]; arr[i] = arr[j]; arr[j] = t;
  }
  return arr;
}
function rollRarity() {
  const r = Math.random();
  if (r < 0.50) return 0;
  if (r < 0.78) return 1;
  if (r < 0.94) return 2;
  return 3;
}
function cleanName(n) {
  n = String(n || '').replace(/[^\w \-]/g, '').trim().slice(0, 12);
  return n || ('Player' + Math.floor(100 + Math.random() * 900));
}
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
function genCode() {
  for (let t = 0; t < 300; t++) {
    let c = '';
    for (let i = 0; i < 4; i++) c += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
    if (!rooms.has(c)) return c;
  }
  return null;
}

function makeLoot() {
  const types = shuffle(['gun', 'gun', 'gun', 'gun', 'gun', 'gun', 'medkit', 'medkit', 'medkit', 'armor', 'armor', 'armor']);
  return types.map((type, i) => {
    const item = { id: i, type: type, angle: round1(norm(i * 30 + Math.random() * 30)) };
    if (type === 'gun') { item.weapon = pick(Object.keys(WEAPONS)); item.rarity = rollRarity(); }
    if (type === 'armor') item.amount = 50;
    return item;
  });
}

function newPlayer(id, name) {
  return {
    id: id, name: name, hp: 100, armor: 0, weapon: 'smg', rarity: 0,
    compassAngle: 0, alive: true, kills: 0, glooWallActive: false,
    medkits: 1, gloo: 3, glooReadyAt: 0, lastShot: 0, runTarget: null,
    healing: false, healTimers: [], glooTimer: null
  };
}
function resetPlayer(p, bearing) {
  clearPlayerTimers(p);
  p.hp = 100; p.armor = 0; p.weapon = 'smg'; p.rarity = 0;
  p.compassAngle = round1(norm(bearing)); p.alive = true; p.kills = 0;
  p.glooWallActive = false; p.medkits = 1; p.gloo = 3; p.glooReadyAt = 0;
  p.lastShot = 0; p.runTarget = null; p.healing = false;
}
function clearPlayerTimers(p) {
  p.healTimers.forEach(clearTimeout);
  p.healTimers = [];
  p.healing = false;
  if (p.glooTimer) { clearTimeout(p.glooTimer); p.glooTimer = null; }
}
function pub(p) {
  return {
    id: p.id, name: p.name, hp: Math.max(0, Math.ceil(p.hp)), armor: Math.max(0, Math.ceil(p.armor)),
    weapon: p.weapon, rarity: p.rarity, compassAngle: round1(p.compassAngle), alive: p.alive,
    kills: p.kills, glooWallActive: p.glooWallActive, medkits: p.medkits, gloo: p.gloo,
    glooCd: Math.max(0, Math.ceil((p.glooReadyAt - Date.now()) / 1000))
  };
}

/* -------------------------------- rooms -------------------------------- */
function newRoom(code) {
  return {
    code: code, hostId: null, players: new Map(), phase: 'lobby', loot: [],
    zone: { center: 0, halfWidth: ZONE_STAGES[0], stage: 0 }, nextZone: null,
    countdown: SHRINK_EVERY, acc: 0, loop: null, startCount: 0
  };
}
function sendLobby(room) {
  io.to(room.code).emit('lobby', {
    code: room.code, hostId: room.hostId, phase: room.phase, max: MAX_PLAYERS,
    players: Array.from(room.players.values()).map(p => ({ id: p.id, name: p.name }))
  });
}
function addPlayer(room, socket, name) {
  socket.join(room.code);
  socket.data.code = room.code;
  room.players.set(socket.id, newPlayer(socket.id, cleanName(name)));
}
function computeNext(room) {
  const stage = room.zone.stage + 1;
  if (stage >= ZONE_STAGES.length) return null;
  const hw = ZONE_STAGES[stage];
  const old = room.zone;
  const center = old.halfWidth >= 180 ? rnd(0, 360) : norm(old.center + rnd(-1, 1) * (old.halfWidth - hw));
  return { center: round1(center), halfWidth: hw, stage: stage };
}

function startGame(room) {
  const list = Array.from(room.players.values());
  const n = list.length;
  const base = rnd(0, 360);
  list.forEach((p, i) => resetPlayer(p, base + (i * 360) / n + rnd(-10, 10)));
  room.loot = makeLoot();
  room.zone = { center: round1(rnd(0, 360)), halfWidth: ZONE_STAGES[0], stage: 0 };
  room.nextZone = computeNext(room);
  room.countdown = SHRINK_EVERY;
  room.acc = 0;
  room.startCount = n;
  room.phase = 'playing';
  list.forEach(p => {
    io.to(p.id).emit('gameStart', {
      you: p.id, players: list.map(pub), loot: room.loot, zone: room.zone, countdown: room.countdown
    });
  });
  if (room.loop) clearInterval(room.loop);
  room.loop = setInterval(() => tick(room), TICK_MS);
}

function endGame(room, winner) {
  if (room.phase !== 'playing') return;
  room.phase = 'ended';
  clearInterval(room.loop);
  room.loop = null;
  const standings = Array.from(room.players.values())
    .sort((a, b) => (b.kills - a.kills) || ((b.alive ? 1 : 0) - (a.alive ? 1 : 0)))
    .map(p => ({ id: p.id, name: p.name, kills: p.kills, alive: p.alive }));
  room.players.forEach(clearPlayerTimers);
  io.to(room.code).emit('gameOver', {
    winnerId: winner ? winner.id : null, winnerName: winner ? winner.name : 'Nobody', standings: standings
  });
}
function checkWin(room) {
  if (room.phase !== 'playing') return;
  const alive = Array.from(room.players.values()).filter(p => p.alive);
  if (alive.length === 0) return endGame(room, null);
  if (room.startCount > 1 && alive.length <= 1) endGame(room, alive[0]);
}

function damage(room, target, amount, attacker, weaponName, ignoreArmor) {
  if (!target || !target.alive || room.phase !== 'playing') return;
  if (!ignoreArmor && target.armor > 0) {
    const absorbed = Math.min(target.armor, amount * 0.6);
    target.armor -= absorbed;
    amount -= absorbed;
  }
  target.hp -= amount;
  io.to(room.code).emit('hit', {
    attacker: attacker ? attacker.id : null, target: target.id, damage: Math.round(amount),
    hp: Math.max(0, Math.ceil(target.hp)), armor: Math.max(0, Math.ceil(target.armor))
  });
  if (target.hp <= 0) {
    target.hp = 0;
    target.alive = false;
    target.glooWallActive = false;
    target.runTarget = null;
    clearPlayerTimers(target);
    if (attacker) attacker.kills++;
    io.to(room.code).emit('kill', {
      killer: attacker ? attacker.id : null, killerName: attacker ? attacker.name : 'ZONE',
      victim: target.id, victimName: target.name, weapon: weaponName
    });
    checkWin(room);
  }
}

function secondTick(room) {
  if (room.countdown > 0) room.countdown -= 1;
  if (room.nextZone) {
    if (room.countdown === WARN_AT) {
      io.to(room.code).emit('zoneWarning', { seconds: WARN_AT, next: room.nextZone });
    }
    if (room.countdown <= 0) {
      room.zone = room.nextZone;
      room.nextZone = computeNext(room);
      room.countdown = SHRINK_EVERY;
      io.to(room.code).emit('zoneShrink', { zone: room.zone, next: null });
    }
  }
  const dmg = Math.ceil(1 + room.zone.stage * 1.5);
  Array.from(room.players.values()).forEach(p => {
    if (p.alive && angDiff(p.compassAngle, room.zone.center) > room.zone.halfWidth) {
      damage(room, p, dmg, null, 'Zone', true);
    }
  });
}

function tick(room) {
  if (room.phase !== 'playing') return;
  const step = RUN_SPEED * (TICK_MS / 1000);
  room.players.forEach(p => {
    if (!p.alive || p.runTarget === null) return;
    const d = signedDiff(p.compassAngle, p.runTarget);
    if (Math.abs(d) <= step) { p.compassAngle = p.runTarget; p.runTarget = null; }
    else p.compassAngle = norm(p.compassAngle + Math.sign(d) * step);
  });
  room.acc += TICK_MS;
  if (room.acc >= 1000) { room.acc -= 1000; secondTick(room); }
  if (room.phase !== 'playing') return;
  io.to(room.code).emit('state', {
    zone: room.zone, countdown: room.countdown, final: !room.nextZone,
    players: Array.from(room.players.values()).map(pub)
  });
}

function leave(socket) {
  const code = socket.data.code;
  if (!code) return;
  socket.data.code = null;
  socket.leave(code);
  const room = rooms.get(code);
  if (!room) return;
  const p = room.players.get(socket.id);
  if (p) { clearPlayerTimers(p); room.players.delete(socket.id); }
  if (room.players.size === 0) {
    if (room.loop) clearInterval(room.loop);
    rooms.delete(code);
    return;
  }
  if (room.hostId === socket.id) room.hostId = room.players.keys().next().value;
  io.to(code).emit('playerLeft', { id: socket.id, name: p ? p.name : '' });
  if (room.phase === 'playing') checkWin(room);
  else sendLobby(room);
}

function ctxOf(socket) {
  const room = rooms.get(socket.data.code);
  if (!room || room.phase !== 'playing') return null;
  const p = room.players.get(socket.id);
  if (!p || !p.alive) return null;
  return { room: room, p: p };
}

/* ------------------------------- sockets ------------------------------- */
io.on('connection', socket => {
  socket.data.code = null;

  socket.on('createRoom', (data, cb) => {
    cb = typeof cb === 'function' ? cb : function () {};
    leave(socket);
    const code = genCode();
    if (!code) return cb({ ok: false, error: 'Server busy, try again.' });
    const room = newRoom(code);
    rooms.set(code, room);
    addPlayer(room, socket, data && data.name);
    room.hostId = socket.id;
    cb({ ok: true, code: code });
    sendLobby(room);
  });

  socket.on('joinRoom', (data, cb) => {
    cb = typeof cb === 'function' ? cb : function () {};
    const code = String((data && data.code) || '').toUpperCase().replace(/[^A-Z]/g, '').slice(0, 4);
    const room = rooms.get(code);
    if (code.length !== 4 || !room) return cb({ ok: false, error: 'Room not found.' });
    if (room.phase !== 'lobby') return cb({ ok: false, error: 'Match already in progress.' });
    if (room.players.size >= MAX_PLAYERS) return cb({ ok: false, error: 'Room is full (8/8).' });
    leave(socket);
    addPlayer(room, socket, data && data.name);
    cb({ ok: true, code: code });
    sendLobby(room);
  });

  socket.on('startGame', () => {
    const room = rooms.get(socket.data.code);
    if (!room) return;
    if (room.hostId !== socket.id) return socket.emit('errorMsg', { message: 'Only the host can start.' });
    if (room.phase !== 'lobby' && room.phase !== 'ended') return;
    startGame(room);
  });

  socket.on('leaveRoom', () => leave(socket));

  socket.on('run', data => {
    const c = ctxOf(socket); if (!c) return;
    const a = data ? Number(data.angle) : NaN;
    c.p.runTarget = (data && data.angle !== null && isFinite(a)) ? norm(a) : null;
  });

  socket.on('fire', data => {
    const c = ctxOf(socket); if (!c) return;
    const room = c.room, p = c.p;
    const w = WEAPONS[p.weapon];
    const now = Date.now();
    if (now - p.lastShot < w.rate * 0.8) return;
    let aim = Number(data && data.aim);
    if (!isFinite(aim)) return;
    p.lastShot = now;
    aim = norm(aim);
    io.to(room.code).emit('shot', { id: p.id, weapon: p.weapon, aim: aim });

    const mult = RARITY_DMG[p.rarity] || 1;
    const others = Array.from(room.players.values()).filter(o => o.alive && o.id !== p.id);
    const dealt = new Map();
    const blocked = new Set();
    for (let i = 0; i < w.pellets; i++) {
      let angle = aim, tol = w.cone;
      if (w.pellets > 1) { angle = norm(aim + rnd(-1, 1) * w.cone); tol = 4; }
      let best = null, bestDist = Infinity;
      others.forEach(o => {
        const dist = angDiff(p.compassAngle, o.compassAngle);
        if (dist > w.range) return;
        if (angDiff(angle, o.compassAngle) > tol) return;
        if (dist < bestDist) { bestDist = dist; best = o; }
      });
      if (!best) continue;
      if (best.glooWallActive) { blocked.add(best.id); continue; }
      const falloff = 1 - 0.4 * (bestDist / w.range);
      dealt.set(best.id, (dealt.get(best.id) || 0) + w.dmg * mult * falloff);
    }
    blocked.forEach(id => io.to(room.code).emit('blocked', { target: id, attacker: p.id }));
    dealt.forEach((amt, id) => damage(room, room.players.get(id), amt, p, w.name, false));
  });

  socket.on('pickup', data => {
    const c = ctxOf(socket); if (!c) return;
    const room = c.room, p = c.p;
    const idx = room.loot.findIndex(l => l.id === (data && data.id));
    if (idx < 0) return;
    const l = room.loot[idx];
    if (angDiff(p.compassAngle, l.angle) > PICKUP_RANGE) return;
    if (l.type === 'gun') { p.weapon = l.weapon; p.rarity = l.rarity; }
    else if (l.type === 'medkit') p.medkits = Math.min(4, p.medkits + 1);
    else if (l.type === 'armor') p.armor = Math.min(100, p.armor + (l.amount || 50));
    room.loot.splice(idx, 1);
    io.to(room.code).emit('lootTaken', { id: l.id, by: p.id, type: l.type, weapon: l.weapon, rarity: l.rarity });
  });

  socket.on('gloo', () => {
    const c = ctxOf(socket); if (!c) return;
    const p = c.p, now = Date.now();
    if (p.gloo <= 0 || p.glooWallActive || now < p.glooReadyAt) return;
    p.gloo--;
    p.glooWallActive = true;
    p.glooReadyAt = now + GLOO_CD;
    if (p.glooTimer) clearTimeout(p.glooTimer);
    p.glooTimer = setTimeout(() => { p.glooWallActive = false; p.glooTimer = null; }, GLOO_DUR);
    io.to(c.room.code).emit('gloo', { id: p.id });
  });

  socket.on('medkit', () => {
    const c = ctxOf(socket); if (!c) return;
    const p = c.p;
    if (p.medkits <= 0 || p.healing || p.hp >= 100) return;
    p.medkits--;
    p.healing = true;
    io.to(p.id).emit('healStart', { id: p.id, duration: HEAL_MS });
    const ticks = 4;
    for (let i = 1; i <= ticks; i++) {
      p.healTimers.push(setTimeout(() => {
        if (!p.alive) return;
        p.hp = Math.min(100, p.hp + HEAL_TOTAL / ticks);
        if (i === ticks) { p.healing = false; p.healTimers = []; }
      }, (HEAL_MS * i) / ticks));
    }
  });

  socket.on('disconnect', () => leave(socket));
});

server.listen(PORT, () => console.log('LIGHT ROYALE listening on port ' + PORT));
