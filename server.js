// GOLDA CLICK — онлайн-сервер: рейтинг, топ, чат, клик-дуэли и мог-дуэли 1 на 1.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const DB = path.join(process.env.DATA_DIR || __dirname, 'data.json');
let db = { users: {} };
try { db = JSON.parse(fs.readFileSync(DB, 'utf8')); } catch (e) {}
let dirty = false;
setInterval(() => { if (dirty) { dirty = false; try { fs.writeFileSync(DB, JSON.stringify(db)); } catch (e) {} } }, 10000);

const srv = http.createServer((req, res) => {
  if (req.url === '/health') { res.end('ok'); return; }
  fs.readFile(path.join(__dirname, 'index.html'), (e, b) => {
    if (e) { res.writeHead(404); res.end('Golda server online'); return; }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); res.end(b);
  });
});
const wss = new WebSocketServer({ server: srv, maxPayload: 2048 });
const clients = new Set(), queue = { click: [], mog: [] }, hist = [];
const BEATS = { flow: 'punch', punch: 'power', power: 'flow' };
const BOTN = ['ТрапёрБот', 'БаняБро', 'НоуЛак', 'Кач_Бот', 'ГолдаКинг'];
const send = (c, o) => { if (c.ws && c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); };
const getU = id => db.users[id] || (db.users[id] = { n: '?', e: 0, r: 1000, w: 0, l: 0 });
const clean = s => String(s || '').replace(/[<>]/g, '').trim().slice(0, 16) || 'Игрок';
const rnd = (a, b) => a + Math.random() * (b - a);

setInterval(() => { const o = { t: 'on', n: clients.size }; clients.forEach(c => send(c, o)); }, 5000);
setInterval(() => { // бот, если соперника нет 8 сек
  ['click', 'mog'].forEach(m => { const q = queue[m]; if (q.length && Date.now() - q[0].at > 8000) { const c = q.shift().c; start(m, c, null); } });
}, 2000);

wss.on('connection', ws => {
  const c = { ws, id: null, name: 'Игрок', match: null, room: null, fp: null, lastChat: 0, taps: [], msgs: 0 };
  clients.add(c);
  const iv = setInterval(() => { c.msgs = 0; }, 1000);
  ws.on('message', raw => { if (++c.msgs > 40) return; let d; try { d = JSON.parse(raw); } catch (e) { return; } handle(c, d); });
  ws.on('close', () => { clearInterval(iv); clients.delete(c); leave(c); });
  ws.on('error', () => {});
});

function leave(c) {
  leaveFps(c);
  ['click', 'mog'].forEach(m => { queue[m] = queue[m].filter(x => x.c !== c); });
  if (c.match) finish(c.match, c.match.p.indexOf(c));
}

function handle(c, d) {
  switch (d.t) {
    case 'hi': {
      if (typeof d.id !== 'string' || d.id.length < 8 || d.id.length > 64) return;
      c.id = d.id; c.name = clean(d.name);
      const u = getU(c.id); u.n = c.name; u.e = Math.max(u.e || 0, Math.min(1e30, +d.e || 0)); dirty = true;
      send(c, { t: 'hi', online: clients.size, rating: u.r, w: u.w, l: u.l });
      send(c, { t: 'hist', l: hist }); break;
    }
    case 'sync': if (c.id) { const u = getU(c.id); u.e = Math.max(u.e || 0, Math.min(1e30, +d.e || 0)); dirty = true; } break;
    case 'top': {
      const a = Object.values(db.users);
      const e = a.slice().sort((x, y) => y.e - x.e).slice(0, 20).map(u => ({ n: u.n, v: u.e }));
      const r = a.slice().sort((x, y) => y.r - x.r).slice(0, 20).map(u => ({ n: u.n, v: u.r }));
      send(c, { t: 'top', e, r }); break;
    }
    case 'chat': {
      if (!c.id || Date.now() - c.lastChat < 1500) return; c.lastChat = Date.now();
      const m = String(d.m || '').replace(/[<>]/g, '').trim().slice(0, 140); if (!m) return;
      const o = { t: 'chat', n: c.name, m }; hist.push(o); if (hist.length > 30) hist.shift();
      clients.forEach(x => send(x, o)); break;
    }
    case 'q': {
      if (!c.id || c.match || c.room) return;
      if (d.mode === 'fps') { joinFps(c); break; }
      if (d.mode !== 'click' && d.mode !== 'mog') return;
      leave(c); queue[d.mode].push({ c, at: Date.now() }); send(c, { t: 'q', mode: d.mode });
      if (queue[d.mode].length >= 2) { const a = queue[d.mode].shift().c, b = queue[d.mode].shift().c; start(d.mode, a, b); } break;
    }
    case 'fp': {
      const P = c.fp; if (!P || P.hp <= 0) return; const x = +d.x, y = +d.y, a = +d.a;
      if (!isFinite(x) || !isFinite(y) || !isFinite(a) || Math.hypot(x - P.x, y - P.y) > 1.2 || fwall(x, y)) return;
      P.x = x; P.y = y; P.a = a; break;
    }
    case 'fs': {
      const P = c.fp, R = c.room; if (!P || P.hp <= 0 || R.done) return;
      const n = Date.now(); if (n - P.lf < 100) return; P.lf = n; if (typeof d.a === 'number' && isFinite(d.a)) P.a = d.a;
      bc(R, { t: 'fe', id: P.id }); let best = null, bd = 99;
      R.ps.forEach(v => {
        if (v === P || v.hp <= 0) return;
        const dx = v.x - P.x, dy = v.y - P.y, dist = Math.hypot(dx, dy), df = Math.atan2(dy, dx) - P.a;
        if (Math.cos(df) <= 0 || dist > 20) return;
        if (Math.abs(Math.sin(df)) * dist < .34 && dist < bd && !fblock(P.x, P.y, v.x, v.y)) { best = v; bd = dist; }
      });
      if (best) dmg(R, P, best, 20); break;
    }
    case 'fq': leaveFps(c); break;
    case 'qc': leave(c); send(c, { t: 'q', mode: null }); break;
    case 'tap': {
      const M = c.match; if (!M || M.mode !== 'click' || !M.live) return;
      const n = Date.now(); c.taps = c.taps.filter(x => n - x < 1000); if (c.taps.length >= 13) return; c.taps.push(n);
      M.taps[M.p.indexOf(c)]++; break;
    }
    case 'pick': {
      const M = c.match; if (!M || M.mode !== 'mog' || !M.open || !BEATS[d.c]) return;
      const i = M.p.indexOf(c); if (M.pick[i]) return; M.pick[i] = d.c; if (M.pick[0] && M.pick[1]) round(M); break;
    }
  }
}

function start(mode, a, b) {
  const bot = !b;
  if (bot) { const ua = getU(a.id); b = { bot: true, name: BOTN[Math.floor(Math.random() * BOTN.length)], r: Math.max(0, ua.r + Math.round(rnd(-60, 60))) }; }
  const M = { mode, p: [a, b], taps: [0, 0], wins: [0, 0], pick: [null, null], r: 0, live: false, open: false, done: false };
  a.match = M; if (!bot) b.match = M;
  M.p.forEach((c, i) => { if (c.bot) return; const o = M.p[1 - i]; send(c, { t: 'm', mode, opp: o.name, orat: o.bot ? o.r : getU(o.id).r }); });
  setTimeout(() => {
    if (M.done) return;
    if (mode === 'click') {
      M.live = true; M.t0 = Date.now(); const br = rnd(5, 9);
      M.iv = setInterval(() => {
        const left = Math.max(0, 10 - (Date.now() - M.t0) / 1000);
        if (M.p[1].bot) M.taps[1] += Math.round(br * .25 * rnd(.6, 1.4));
        M.p.forEach((c, i) => send(c, { t: 'cs', a: M.taps[i], b: M.taps[1 - i], left }));
        if (left <= 0) finish(M);
      }, 250);
    } else round(M, true);
  }, 3000);
}

function round(M, first) { // mog: открыть раунд или посчитать
  if (M.done) return;
  if (first || !M.open) { openRound(M); return; }
  clearTimeout(M.tm); M.open = false;
  const ra = BEATS ? M.pick.map(x => x || ['flow', 'punch', 'power'][Math.floor(Math.random() * 3)]) : [];
  const res = ra[0] === ra[1] ? 0 : BEATS[ra[0]] === ra[1] ? 1 : -1;
  if (res === 1) M.wins[0]++; else if (res === -1) M.wins[1]++;
  M.p.forEach((c, i) => send(c, { t: 'mr', round: M.r, mine: ra[i], theirs: ra[1 - i], res: i ? -res : res, sw: [M.wins[i], M.wins[1 - i]] }));
  if (M.r >= 3 || M.wins[0] === 2 || M.wins[1] === 2) setTimeout(() => finish(M), 2200);
  else setTimeout(() => openRound(M), 2200);
}
function openRound(M) {
  if (M.done) return; M.r++; M.open = true; M.pick = [null, null];
  M.p.forEach(c => send(c, { t: 'rs', round: M.r, time: 8 }));
  if (M.p[1].bot) setTimeout(() => { if (M.open && !M.pick[1]) { M.pick[1] = ['flow', 'punch', 'power'][Math.floor(Math.random() * 3)]; if (M.pick[0]) round(M); } }, rnd(1200, 3500));
  M.tm = setTimeout(() => round(M), 8500);
}

function finish(M, ff) {
  if (M.done) return; M.done = true; clearInterval(M.iv); clearTimeout(M.tm);
  const v = M.mode === 'click' ? M.taps : M.wins; let s0;
  if (ff != null && ff >= 0) s0 = ff === 0 ? 0 : 1; else s0 = v[0] > v[1] ? 1 : v[0] < v[1] ? 0 : .5;
  M.p.forEach((c, i) => {
    if (c.bot) return; const s = i ? 1 - s0 : s0, o = M.p[1 - i], u = getU(c.id), ro = o.bot ? o.r : getU(o.id).r;
    const dr = Math.round(24 * (s - 1 / (1 + Math.pow(10, (ro - u.r) / 400))) * (o.bot ? .5 : 1));
    u.r = Math.max(0, u.r + dr); if (s === 1) u.w++; else if (s === 0) u.l++; dirty = true; c.match = null;
    send(c, { t: 'end', mode: M.mode, win: s === 1, draw: s === .5, me: v[i], opp: v[1 - i], dr, rating: u.r, on: o.name, ff: ff != null && ff >= 0 });
  });
}


// ===== КАЛАШ-АРЕНА 3D: комнаты до 6 игроков, раунд 2 мин, боты добивают состав до 4 =====
const FM = ['1111111111111111','1000000000000001','1022000000033001','1020000110000001','1000000110002001','1000300000002001','1000000000000001','1110011001100111','1110011001100111','1000000000000001','1002000000300001','1000000110000001','1033000110000201','1000000000000221','1000000000000001','1111111111111111'];
const FSP = [[1.5,1.5],[14.5,1.5],[1.5,14.5],[14.5,14.5],[5.5,4.5],[10.5,6.5],[4.5,9.5],[12.5,9.5]];
const fwall = (x, y) => { const i = Math.floor(x), j = Math.floor(y); return i < 0 || j < 0 || i > 15 || j > 15 || FM[j][i] !== '0'; };
const fblock = (x1, y1, x2, y2) => { const L = Math.hypot(x2 - x1, y2 - y1), n = Math.ceil(L / .1); for (let i = 1; i < n; i++) if (fwall(x1 + (x2 - x1) * i / n, y1 + (y2 - y1) * i / n)) return true; return false; };
const rooms = new Set();
const bc = (R, o) => R.ps.forEach(p => p.c && send(p.c, o));
function spawn(P, R) {
  let best = FSP[0], bd = -1;
  for (let k = 0; k < 4; k++) { const s = FSP[Math.floor(Math.random() * FSP.length)]; let m = 99; R.ps.forEach(o => { if (o !== P && o.hp > 0) m = Math.min(m, Math.hypot(o.x - s[0], o.y - s[1])); }); if (m > bd) { bd = m; best = s; } }
  P.x = best[0]; P.y = best[1]; P.a = Math.random() * 6.28; P.hp = 100; P.dead = 0; P.sp++;
}
function mkP(id, name, bot, R) { const P = { id, name, bot, x: 1.5, y: 1.5, a: 0, hp: 100, k: 0, d: 0, sp: 0, dead: 0, lf: 0 }; spawn(P, R); return P; }
function fixBots(R) {
  const hum = [...R.ps.values()].filter(p => !p.bot).length, bots = [...R.ps.values()].filter(p => p.bot), want = Math.max(0, 4 - hum);
  while (bots.length > want) R.ps.delete(bots.pop().id);
  for (let i = bots.length; i < want; i++) { const id = 'b' + (++R.bn); R.ps.set(id, mkP(id, BOTN[R.bn % BOTN.length], true, R)); }
}
function joinFps(c) {
  let R = [...rooms].find(r => !r.done && [...r.ps.values()].filter(p => !p.bot).length < 6);
  if (!R) { R = { ps: new Map(), t0: Date.now(), done: false, bn: 0 }; R.iv = setInterval(() => tick(R), 66); rooms.add(R); }
  const P = mkP(c.id, c.name, false, R); P.c = c; R.ps.set(c.id, P); c.room = R; c.fp = P; fixBots(R);
  send(c, { t: 'fj', you: c.id });
}
function leaveFps(c) {
  const R = c.room; if (!R) return; R.ps.delete(c.id); c.room = null; c.fp = null;
  if (![...R.ps.values()].some(p => !p.bot)) { clearInterval(R.iv); rooms.delete(R); R.done = true; } else fixBots(R);
}
function dmg(R, s, v, n) {
  if (v.hp <= 0) return; v.hp -= n; if (v.c) send(v.c, { t: 'fd' });
  if (s.c) send(s.c, { t: 'fh', kill: v.hp <= 0 });
  if (v.hp <= 0) { v.hp = 0; v.dead = Date.now() + 3000; v.d++; s.k++; bc(R, { t: 'fk', k: s.name, v: v.name }); }
}
function tick(R) {
  if (R.done) return; const now = Date.now(), dt = .066, left = 120 - (now - R.t0) / 1000;
  R.ps.forEach(P => {
    if (P.hp <= 0) { if (now > P.dead) spawn(P, R); return; }
    if (!P.bot) return;
    let tg = null, td = 99; R.ps.forEach(o => { if (o !== P && o.hp > 0) { const dd = Math.hypot(o.x - P.x, o.y - P.y); if (dd < td) { td = dd; tg = o; } } });
    if (!tg) return;
    let df = Math.atan2(tg.y - P.y, tg.x - P.x) - P.a; df = Math.atan2(Math.sin(df), Math.cos(df));
    P.a += Math.max(-3 * dt, Math.min(3 * dt, df));
    if (td > 2.5) { const nx = P.x + Math.cos(P.a) * 1.8 * dt, ny = P.y + Math.sin(P.a) * 1.8 * dt; if (!fwall(nx + Math.cos(P.a) * .3, ny + Math.sin(P.a) * .3)) { P.x = nx; P.y = ny; } else P.a += (Math.random() > .5 ? 1 : -1) * 1.1; }
    if (td < 14 && Math.abs(df) < .3 && now - P.lf > 450 && !fblock(P.x, P.y, tg.x, tg.y)) { P.lf = now; bc(R, { t: 'fe', id: P.id }); if (Math.random() < .3) dmg(R, P, tg, 15); }
  });
  const p = [...R.ps.values()].map(q => [q.id, +q.x.toFixed(2), +q.y.toFixed(2), +q.a.toFixed(2), q.hp, q.k, q.d, q.name, q.sp, q.bot ? 1 : 0]);
  bc(R, { t: 'fw', l: Math.max(0, Math.ceil(left)), p });
  if (left <= 0) {
    R.done = true; clearInterval(R.iv); rooms.delete(R);
    const rows = [...R.ps.values()].sort((a, b) => b.k - a.k || a.d - b.d), tab = rows.map(q => [q.name, q.k, q.d]);
    rows.forEach((q, i) => { if (q.c) { send(q.c, { t: 'fend', rank: i + 1, k: q.k, d: q.d, tab }); q.c.room = null; q.c.fp = null; } });
  }
}

srv.listen(PORT, () => console.log('GOLDA server on :' + PORT));
