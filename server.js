// GOLDA CLICK — сервер v2: аккаунты, друзья, пати, админка, дуэли, Калаш-арена 3D.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000, DIR = process.env.DATA_DIR || __dirname;
const UP = process.env.UPSTASH_REDIS_REST_URL, UT = process.env.UPSTASH_REDIS_REST_TOKEN;
const ADMIN = (process.env.ADMIN_NICK || '').trim().toLowerCase();
const fkey = k => path.join(DIR, k.replace(/[^\w.-]/g, '_') + '.json');
async function kvGet(k) { // null = ключа нет, throw = ошибка хранилища
  if (UP) { const r = await fetch(UP, { method: 'POST', headers: { Authorization: 'Bearer ' + UT }, body: JSON.stringify(['GET', k]) }); if (!r.ok) throw new Error('kv ' + r.status); const j = await r.json(); return j.result == null ? null : j.result; }
  try { return fs.readFileSync(fkey(k), 'utf8'); } catch (e) { if (e.code === 'ENOENT') return null; throw e; }
}
async function kvSet(k, v) {
  try { if (UP) { const r = await fetch(UP, { method: 'POST', headers: { Authorization: 'Bearer ' + UT }, body: JSON.stringify(['SET', k, v]) }); return r.ok; } fs.writeFileSync(fkey(k), v); return true; } catch (e) { return false; }
}
let db = { users: {}, sess: {}, dm: {} }, dirty = false;
const saveDb = async () => { if (dirty) { dirty = false; if (!(await kvSet('golda-db', JSON.stringify(db)))) dirty = true; } };
setInterval(saveDb, 8000);
process.on('SIGTERM', async () => { dirty = true; await saveDb(); process.exit(0); });

const srv = http.createServer((req, res) => {
  if (req.url === '/health') { res.end('ok'); return; }
  fs.readFile(path.join(__dirname, 'index.html'), (e, b) => {
    if (e) { res.writeHead(404); res.end('Golda server online'); return; }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' }); res.end(b);
  });
});
const wss = new WebSocketServer({ server: srv, maxPayload: 600000 });
const clients = new Set(), byId = new Map(), parties = new Map(), queue = { click: [], mog: [] }, hist = [];
let pn = 0;
const BEATS = { flow: 'punch', punch: 'power', power: 'flow' };
const BOTN = ['ТрапёрБот', 'БаняБро', 'НоуЛак', 'Кач_Бот', 'ГолдаКинг', 'СнайперБот'];
const AVS = ['😎','🤠','🦊','🐺','🐯','🦁','🐼','🐸','🐵','👽','🤖','💀','🔥','⚡','👑','🥷','🧙','🦍','🐲','🦄','🎯','💎','🍀','🌟'];
const WP = { ak: { d: 20, cd: 100 }, awp: { d: 100, cd: 1100 } };
const send = (c, o) => { if (c && c.ws && c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); };
const err = (c, m, x) => send(c, Object.assign({ t: 'err', m }, x));
const rnd = (a, b) => a + Math.random() * (b - a);
const rm = (a, v) => { const i = a.indexOf(v); if (i >= 0) a.splice(i, 1); };
const cleanMsg = s => String(s || '').replace(/[<>]/g, '').trim().slice(0, 140);
const hashPw = (p, s) => crypto.scryptSync(p, s, 32).toString('hex');
const okPw = (u, p) => { try { return crypto.timingSafeEqual(Buffer.from(hashPw(String(p), u.salt), 'hex'), Buffer.from(u.ph, 'hex')); } catch (e) { return false; } };
const byNick = n => { n = String(n || '').trim().toLowerCase(); return n ? Object.values(db.users).find(u => u.nl === n || u.em === n) : null; };
const isAdm = u => !!ADMIN && u.nl === ADMIN;
const pub = u => ({ id: u.id, n: u.n, av: u.av, em: u.em, r: u.r, w: u.w, l: u.l, admin: isAdm(u) });
const acc = c => (c.id && db.users[c.id]) || null;
const newTok = id => { const t = crypto.randomBytes(24).toString('hex'); db.sess[t] = id; return t; };
const EMRE = /^[^@\s]{1,40}@[^@\s]{1,30}\.[^@\s]{2,10}$/;

setInterval(() => { const o = { t: 'on', n: clients.size }; clients.forEach(c => send(c, o)); }, 5000);
setInterval(() => { ['click', 'mog'].forEach(m => { const q = queue[m]; if (q.length && Date.now() - q[0].at > 8000) start(m, q.shift().c, null); }); }, 2000);

// ---------- друзья / пати ----------
function frList(id) {
  const u = db.users[id], one = x => ({ id: x.id, n: x.n, av: x.av });
  return {
    friends: u.fr.map(i => db.users[i]).filter(Boolean).map(x => { const c = byId.get(x.id); return Object.assign(one(x), { on: !!c, st: c ? (c.room ? 'в арене' : c.match ? 'в дуэли' : c.party ? 'в пати' : 'в сети') : '' }); }),
    in: u.rin.map(i => db.users[i]).filter(Boolean).map(one), out: u.rout.map(i => db.users[i]).filter(Boolean).map(one)
  };
}
const pushFr = id => { const c = byId.get(id); if (c && db.users[id]) send(c, Object.assign({ t: 'frl' }, frList(id))); };
function makeFr(a, b) { [a, b].forEach((x, i) => { const y = i ? a : b; rm(x.rin, y.id); rm(x.rout, y.id); if (!x.fr.includes(y.id)) x.fr.push(y.id); }); }
const pstate = P => ({ id: P.id, leader: P.leader, m: [...P.mem].map(i => ({ id: i, n: db.users[i].n, av: db.users[i].av })) });
const pbc = P => { const s = pstate(P); P.mem.forEach(i => send(byId.get(i), { t: 'party', p: s })); };
function pleave(c) {
  const P = c.party; if (!P) return; P.mem.delete(c.id); c.party = null; send(c, { t: 'party', p: null });
  if (!P.mem.size) parties.delete(P.id); else { if (P.leader === c.id) P.leader = [...P.mem][0]; pbc(P); }
}
function sendGifts(id) { const u = db.users[id], c = byId.get(id); if (u && c && u.inbox.length) send(c, { t: 'gifts', l: u.inbox }); }

function login(c, u, mode) {
  if (u.ban) return err(c, 'Аккаунт заблокирован');
  const old = byId.get(u.id); if (old && old !== c) { send(old, { t: 'kick' }); try { old.ws.close(); } catch (e) {} }
  c.id = u.id; c.name = u.n; c.av = u.av; byId.set(u.id, c); u.last = Date.now(); dirty = true;
  if (mode !== 'tok') c.tok = newTok(u.id);
  send(c, { t: 'auth', mode, token: c.tok, acc: pub(u), sv: u.sv || 0 });
  pushFr(u.id); sendGifts(u.id); u.fr.forEach(pushFr);
}
function logout(c) {
  if (c.tok) delete db.sess[c.tok]; const id = c.id; leave(c); pleave(c);
  if (id && byId.get(id) === c) byId.delete(id); c.id = null; c.tok = null; dirty = true;
  if (id && db.users[id]) db.users[id].fr.forEach(pushFr); send(c, { t: 'out' });
}
const throttle = c => { const n = Date.now(); c.fl = (c.fl || []).filter(x => n - x < 60000); if (c.fl.length >= 8) { err(c, 'Слишком много попыток, подожди минуту'); return true; } c.fl.push(n); return false; };

wss.on('connection', ws => {
  const c = { ws, id: null, tok: null, name: 'Игрок', av: '😎', match: null, room: null, fp: null, party: null, lastChat: 0, taps: [], msgs: 0 };
  clients.add(c);
  const iv = setInterval(() => { c.msgs = 0; }, 1000);
  ws.on('message', raw => { if (++c.msgs > 40) return; let d; try { d = JSON.parse(raw); } catch (e) { return; } if (d && typeof d.t === 'string') Promise.resolve(handle(c, d)).catch(() => {}); });
  ws.on('close', () => {
    clearInterval(iv); clients.delete(c); leave(c); pleave(c);
    if (c.id && byId.get(c.id) === c) { byId.delete(c.id); const u = db.users[c.id]; if (u) { u.last = Date.now(); dirty = true; u.fr.forEach(pushFr); } }
  });
  ws.on('error', () => {});
});

function leave(c) {
  ['click', 'mog'].forEach(m => { queue[m] = queue[m].filter(x => x.c !== c); });
  leaveFps(c); if (c.match) finish(c.match, c.match.p.indexOf(c));
}

async function handle(c, d) {
  const u = acc(c);
  switch (d.t) {
    case 'reg': {
      if (throttle(c)) return;
      const nick = String(d.nick || '').trim(), pw = String(d.pass || ''), em = String(d.email || '').trim().toLowerCase();
      if (!/^[\wА-Яа-яЁё.-]{3,16}$/.test(nick)) return err(c, 'Ник: 3–16 символов (буквы, цифры, _ . -)');
      if (pw.length < 6 || pw.length > 64) return err(c, 'Пароль: от 6 до 64 символов');
      if (!EMRE.test(em)) return err(c, 'Неверная почта');
      if (byNick(nick) || byNick(em)) return err(c, 'Ник или почта уже заняты');
      const id = crypto.randomBytes(8).toString('hex'), salt = crypto.randomBytes(16).toString('hex');
      db.users[id] = { id, n: nick, nl: nick.toLowerCase(), em, salt, ph: hashPw(pw, salt), av: '😎', e: 0, r: 1000, w: 0, l: 0, fr: [], rin: [], rout: [], inbox: [], created: Date.now(), last: Date.now() };
      dirty = true; return login(c, db.users[id], 'reg');
    }
    case 'login': {
      if (throttle(c)) return;
      const t = byNick(d.nick); if (!t || !okPw(t, d.pass || '')) return err(c, 'Неверный ник или пароль');
      return login(c, t, 'login');
    }
    case 'tok': { const id = db.sess[String(d.token)], t = id && db.users[id]; if (!t) return err(c, 'Сессия устарела, войди снова', { tokbad: 1 }); c.tok = String(d.token); return login(c, t, 'tok'); }
    case 'logout': return logout(c);
    case 'prof': {
      if (!u) return;
      if (d.av) { if (!AVS.includes(d.av)) return; u.av = d.av; c.av = d.av; }
      if (d.em != null) { const em = String(d.em).trim().toLowerCase(); if (!EMRE.test(em)) return err(c, 'Неверная почта'); const o = byNick(em); if (o && o !== u) return err(c, 'Почта занята'); u.em = em; }
      if (d.np != null) { if (!okPw(u, d.op || '')) return err(c, 'Старый пароль неверный'); const np = String(d.np); if (np.length < 6 || np.length > 64) return err(c, 'Пароль: от 6 до 64 символов'); u.salt = crypto.randomBytes(16).toString('hex'); u.ph = hashPw(np, u.salt); }
      dirty = true; send(c, { t: 'auth', mode: 'prof', acc: pub(u) }); u.fr.forEach(pushFr); return;
    }
    case 'savep': { if (!u || typeof d.d !== 'string' || d.d.length > 450000 || d.d[0] !== '{') return; if (await kvSet('save:' + u.id, d.d)) { u.sv = Date.now(); dirty = true; send(c, { t: 'saved', ts: u.sv }); } else err(c, 'Не удалось сохранить прогресс'); return; }
    case 'getsave': { if (!u) return; const v = await kvGet('save:' + u.id).catch(() => null); if (v) send(c, { t: 'save', d: v }); return; }
    case 'sync': if (u) { u.e = Math.max(u.e || 0, Math.min(1e30, +d.e || 0)); dirty = true; } return;
    case 'top': {
      const a = Object.values(db.users).filter(x => !x.ban);
      send(c, { t: 'top',
        e: a.slice().sort((x, y) => y.e - x.e).slice(0, 20).map(x => ({ n: x.n, v: x.e, av: x.av })),
        r: a.slice().sort((x, y) => y.r - x.r).slice(0, 20).map(x => ({ n: x.n, v: x.r, av: x.av })) }); return;
    }
    case 'chat': {
      if (!u || Date.now() - c.lastChat < 1500) return; c.lastChat = Date.now();
      const m = cleanMsg(d.m); if (!m) return;
      const o = { t: 'chat', n: u.n, av: u.av, m }; hist.push(o); if (hist.length > 30) hist.shift(); clients.forEach(x => send(x, o)); return;
    }
    case 'chist': return send(c, { t: 'hist', l: hist });
    case 'frl': return u && pushFr(u.id);
    case 'fr': {
      if (!u) return; const t = db.users[d.id] || byNick(d.nick);
      if (d.a === 'add') {
        if (!t || t === u) return err(c, 'Игрок не найден'); if (u.fr.includes(t.id)) return err(c, 'Уже в друзьях'); if (u.rout.includes(t.id)) return err(c, 'Заявка уже отправлена');
        if (u.rin.includes(t.id)) makeFr(u, t); else { u.rout.push(t.id); t.rin.push(u.id); }
      } else if (d.a === 'acc') { if (!t || !u.rin.includes(t.id)) return; makeFr(u, t); }
      else if (d.a === 'dec') { if (!t) return; rm(u.rin, t.id); rm(t.rout, u.id); }
      else if (d.a === 'del') { if (!t) return; rm(u.fr, t.id); rm(t.fr, u.id); }
      else return;
      dirty = true; pushFr(u.id); if (t) pushFr(t.id); return;
    }
    case 'dm': {
      const t = db.users[d.to]; if (!u || !t || !u.fr.includes(t.id)) return; const m = cleanMsg(d.m); if (!m) return;
      const k = [u.id, t.id].sort().join(':'), h = db.dm[k] || (db.dm[k] = []); h.push({ f: u.id, m, t: Date.now() }); if (h.length > 40) h.shift(); dirty = true;
      send(byId.get(t.id), { t: 'dm', from: u.id, n: u.n, av: u.av, m }); return send(c, { t: 'dm', from: t.id, mine: 1, m });
    }
    case 'dmh': { const t = db.users[d.w]; if (!u || !t || !u.fr.includes(t.id)) return; const h = db.dm[[u.id, t.id].sort().join(':')] || []; return send(c, { t: 'dmh', w: t.id, l: h.map(x => ({ me: x.f === u.id ? 1 : 0, m: x.m })) }); }
    case 'pinv': {
      const t = db.users[d.to], tc = byId.get(d.to); if (!u || !t || !tc || !u.fr.includes(t.id)) return err(c, 'Друг не в сети');
      if (tc.party) return err(c, 'Он уже в пати'); let P = c.party;
      if (!P) { P = { id: ++pn, leader: u.id, mem: new Set([u.id]) }; parties.set(P.id, P); c.party = P; }
      if (P.leader !== u.id) return err(c, 'Приглашает лидер пати'); if (P.mem.size >= 4) return err(c, 'Пати заполнена');
      pbc(P); return send(tc, { t: 'pinv', pid: P.id, from: u.id, n: u.n, av: u.av });
    }
    case 'pacc': { const P = parties.get(d.pid); if (!u || !P || c.party || P.mem.size >= 4) return err(c, 'Приглашение устарело'); P.mem.add(u.id); c.party = P; pbc(P); return; }
    case 'plv': return pleave(c);
    case 'gack': { if (u && Array.isArray(d.ids)) { u.inbox = u.inbox.filter(g => !d.ids.includes(g.i)); dirty = true; } return; }
    case 'adm': {
      if (!u || !isAdm(u)) return;
      if (d.a === 'find') {
        const q = String(d.q || '').toLowerCase();
        return send(c, { t: 'adm', a: 'find', l: Object.values(db.users).filter(x => !q || x.nl.includes(q) || x.em.includes(q)).sort((a, b) => (b.last || 0) - (a.last || 0)).slice(0, 25).map(x => ({ id: x.id, n: x.n, av: x.av, em: x.em, r: x.r, e: x.e, last: x.last, ban: !!x.ban, on: byId.has(x.id), fr: u.fr.includes(x.id) })) });
      }
      if (d.a === 'bc') { const m = cleanMsg(d.m); if (m) clients.forEach(x => send(x, { t: 'ann', m })); return send(c, { t: 'adm', a: 'ok', m: 'Объявление отправлено' }); }
      const t = db.users[d.id]; if (!t) return; let msg = 'Готово';
      if (d.a === 'gift') { const n = +d.n; if (!isFinite(n) || n <= 0 || (d.type !== 'gold' && d.type !== 'coins')) return err(c, 'Неверное количество'); t.inbox.push({ i: crypto.randomBytes(4).toString('hex'), type: d.type, n }); sendGifts(t.id); msg = 'Подарок отправлен (придёт, когда игрок будет в сети)'; }
      else if (d.a === 'ban') { t.ban = !!d.v; msg = t.ban ? 'Заблокирован' : 'Разблокирован'; if (t.ban) { const tc = byId.get(t.id); if (tc) { send(tc, { t: 'kick', m: 'Ты заблокирован' }); try { tc.ws.close(); } catch (e) {} } } }
      else if (d.a === 'pw') { const p = String(d.p || ''); if (p.length < 6) return err(c, 'Пароль от 6 символов'); t.salt = crypto.randomBytes(16).toString('hex'); t.ph = hashPw(p, t.salt); for (const k in db.sess) if (db.sess[k] === t.id) delete db.sess[k]; msg = 'Пароль изменён'; }
      else if (d.a === 'friend') { makeFr(u, t); pushFr(u.id); pushFr(t.id); msg = 'Добавлен в друзья'; }
      else return;
      dirty = true; return send(c, { t: 'adm', a: 'ok', m: msg });
    }
    // ---------- дуэли ----------
    case 'q': {
      if (!u) return err(c, 'Сначала войди в аккаунт'); if (c.match || c.room) return;
      if (d.mode === 'fps') {
        const P = c.party; if (P && P.leader !== c.id) return err(c, 'Бой начинает лидер пати');
        return joinFps(P ? [...P.mem].map(i => byId.get(i)).filter(x => x && !x.room && !x.match) : [c]);
      }
      if (d.mode !== 'click' && d.mode !== 'mog') return;
      leave(c); queue[d.mode].push({ c, at: Date.now() }); send(c, { t: 'q', mode: d.mode });
      if (queue[d.mode].length >= 2) { const a = queue[d.mode].shift().c, b = queue[d.mode].shift().c; start(d.mode, a, b); } return;
    }
    case 'qc': leave(c); return send(c, { t: 'q', mode: null });
    case 'tap': {
      const M = c.match; if (!M || M.mode !== 'click' || !M.live) return;
      const n = Date.now(); c.taps = c.taps.filter(x => n - x < 1000); if (c.taps.length >= 13) return; c.taps.push(n); M.taps[M.p.indexOf(c)]++; return;
    }
    case 'pick': { const M = c.match; if (!M || M.mode !== 'mog' || !M.open || !BEATS[d.c]) return; const i = M.p.indexOf(c); if (M.pick[i]) return; M.pick[i] = d.c; if (M.pick[0] && M.pick[1]) round(M); return; }
    // ---------- арена ----------
    case 'fp': {
      const P = c.fp; if (!P || P.hp <= 0) return; const x = +d.x, y = +d.y, a = +d.a;
      if (!isFinite(x) || !isFinite(y) || !isFinite(a) || Math.hypot(x - P.x, y - P.y) > 1.2 || fwall(x, y)) return; P.x = x; P.y = y; P.a = a; return;
    }
    case 'fsw': if (c.fp && WP[d.w]) c.fp.w = d.w; return;
    case 'fs': {
      const P = c.fp, R = c.room; if (!P || P.hp <= 0 || R.done) return; const W = WP[P.w] || WP.ak;
      const n = Date.now(); if (n - P.lf < W.cd * .9) return; P.lf = n; if (typeof d.a === 'number' && isFinite(d.a)) P.a = d.a;
      bc(R, { t: 'fe', id: P.id, w: P.w }); let best = null, bd = 99;
      R.ps.forEach(v => {
        if (v === P || v.hp <= 0 || (v.pt && v.pt === P.pt)) return;
        const dx = v.x - P.x, dy = v.y - P.y, dist = Math.hypot(dx, dy), df = Math.atan2(dy, dx) - P.a;
        if (Math.cos(df) <= 0 || dist > 40) return;
        if (Math.abs(Math.sin(df)) * dist < .34 && dist < bd && !fblock(P.x, P.y, v.x, v.y)) { best = v; bd = dist; }
      });
      if (best) dmg(R, P, best, W.d); return;
    }
    case 'fq': return leaveFps(c);
  }
}

// ---------- дуэли: клик и мог ----------
function start(mode, a, b) {
  const bot = !b;
  if (bot) b = { bot: true, name: BOTN[Math.floor(Math.random() * BOTN.length)], r: Math.max(0, db.users[a.id].r + Math.round(rnd(-60, 60))) };
  const M = { mode, p: [a, b], taps: [0, 0], wins: [0, 0], pick: [null, null], r: 0, live: false, open: false, done: false };
  a.match = M; if (!bot) b.match = M;
  M.p.forEach((c, i) => { if (c.bot) return; const o = M.p[1 - i]; send(c, { t: 'm', mode, opp: o.bot ? o.name : db.users[o.id].n, orat: o.bot ? o.r : db.users[o.id].r }); });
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
function round(M, first) {
  if (M.done) return; if (first || !M.open) { openRound(M); return; }
  clearTimeout(M.tm); M.open = false;
  const ra = M.pick.map(x => x || ['flow', 'punch', 'power'][Math.floor(Math.random() * 3)]);
  const res = ra[0] === ra[1] ? 0 : BEATS[ra[0]] === ra[1] ? 1 : -1;
  if (res === 1) M.wins[0]++; else if (res === -1) M.wins[1]++;
  M.p.forEach((c, i) => send(c, { t: 'mr', round: M.r, mine: ra[i], theirs: ra[1 - i], res: i ? -res : res, sw: [M.wins[i], M.wins[1 - i]] }));
  if (M.r >= 3 || M.wins[0] === 2 || M.wins[1] === 2) setTimeout(() => finish(M), 2200); else setTimeout(() => openRound(M), 2200);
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
    if (c.bot) return; const s = i ? 1 - s0 : s0, o = M.p[1 - i], me = db.users[c.id], ro = o.bot ? o.r : db.users[o.id].r;
    const dr = Math.round(24 * (s - 1 / (1 + Math.pow(10, (ro - me.r) / 400))) * (o.bot ? .5 : 1));
    me.r = Math.max(0, me.r + dr); if (s === 1) me.w++; else if (s === 0) me.l++; dirty = true; c.match = null;
    send(c, { t: 'end', mode: M.mode, win: s === 1, draw: s === .5, me: v[i], opp: v[1 - i], dr, rating: me.r, on: o.bot ? o.name : db.users[o.id].n, ff: ff != null && ff >= 0 });
  });
}

// ---------- КАЛАШ-АРЕНА 3D ----------
function makeMap() {
  const N = 32, M = [];
  for (let y = 0; y < N; y++) {
    let r = '';
    for (let x = 0; x < N; x++) {
      let c = '0';
      if (x === 0 || y === 0 || x === N - 1 || y === N - 1) c = '1';
      else if (x % 8 === 0 || y % 8 === 0) { const g = (x % 8 === 0 ? y : x) % 8; c = (g >= 3 && g <= 5) ? '0' : ((x * 7 + y * 13) % 5 === 0 ? '2' : '1'); }
      else if (x % 4 === 2 && y % 4 === 2 && (x + y) % 8 !== 4) c = '3';
      r += c;
    }
    M.push(r);
  }
  return M;
}
const FM = makeMap(), FN = 32, FSP = [];
for (const x of [4, 12, 20, 28]) for (const y of [4, 12, 20, 28]) FSP.push([x + .5, y + .5]);
const fwall = (x, y) => { const i = Math.floor(x), j = Math.floor(y); return i < 0 || j < 0 || i >= FN || j >= FN || FM[j][i] !== '0'; };
const fblock = (x1, y1, x2, y2) => { const L = Math.hypot(x2 - x1, y2 - y1), n = Math.ceil(L / .1); for (let i = 1; i < n; i++) if (fwall(x1 + (x2 - x1) * i / n, y1 + (y2 - y1) * i / n)) return true; return false; };
const rooms = new Set();
const bc = (R, o) => R.ps.forEach(p => p.c && send(p.c, o));
function spawn(P, R) {
  let best = FSP[0], bd = -1;
  for (let k = 0; k < 5; k++) { const s = FSP[Math.floor(Math.random() * FSP.length)]; let m = 99; R.ps.forEach(o => { if (o !== P && o.hp > 0) m = Math.min(m, Math.hypot(o.x - s[0], o.y - s[1])); }); if (m > bd) { bd = m; best = s; } }
  P.x = best[0]; P.y = best[1]; P.a = Math.random() * 6.28; P.hp = 100; P.dead = 0; P.sp++;
}
function mkP(id, name, bot, R) { const P = { id, name, bot, x: 4.5, y: 4.5, a: 0, hp: 100, k: 0, d: 0, sp: 0, dead: 0, lf: 0, w: 'ak', pt: 0 }; spawn(P, R); return P; }
function fixBots(R) {
  const hum = [...R.ps.values()].filter(p => !p.bot).length, bots = [...R.ps.values()].filter(p => p.bot), want = Math.max(0, 5 - hum);
  while (bots.length > want) R.ps.delete(bots.pop().id);
  for (let i = bots.length; i < want; i++) { const id = 'b' + (++R.bn); R.ps.set(id, mkP(id, BOTN[R.bn % BOTN.length], true, R)); }
}
function joinFps(g) {
  g = g.filter(Boolean); if (!g.length) return;
  let R = [...rooms].find(r => !r.done && [...r.ps.values()].filter(p => !p.bot).length + g.length <= 8);
  if (!R) { R = { ps: new Map(), t0: Date.now(), done: false, bn: 0 }; R.iv = setInterval(() => tick(R), 66); rooms.add(R); }
  g.forEach(c => { const P = mkP(c.id, c.name, false, R); P.c = c; P.pt = c.party && g.length > 1 ? c.party.id : 0; R.ps.set(c.id, P); c.room = R; c.fp = P; });
  fixBots(R); g.forEach(c => send(c, { t: 'fj', you: c.id }));
}
function leaveFps(c) {
  const R = c.room; if (!R) return; R.ps.delete(c.id); c.room = null; c.fp = null;
  if (![...R.ps.values()].some(p => !p.bot)) { clearInterval(R.iv); rooms.delete(R); R.done = true; } else fixBots(R);
}
function dmg(R, s, v, n) {
  if (v.hp <= 0) return; v.hp -= n; if (v.c) send(v.c, { t: 'fd' }); if (s.c) send(s.c, { t: 'fh', kill: v.hp <= 0 });
  if (v.hp <= 0) { v.hp = 0; v.dead = Date.now() + 3000; v.d++; s.k++; bc(R, { t: 'fk', k: s.name, v: v.name, w: s.w }); }
}
function tick(R) {
  if (R.done) return; const now = Date.now(), dt = .066, left = 150 - (now - R.t0) / 1000;
  R.ps.forEach(P => {
    if (P.hp <= 0) { if (now > P.dead) spawn(P, R); return; }
    if (!P.bot) return;
    let tg = null, td = 99; R.ps.forEach(o => { if (o !== P && o.hp > 0) { const dd = Math.hypot(o.x - P.x, o.y - P.y); if (dd < td) { td = dd; tg = o; } } });
    if (!tg) return;
    let df = Math.atan2(tg.y - P.y, tg.x - P.x) - P.a; df = Math.atan2(Math.sin(df), Math.cos(df));
    P.a += Math.max(-3 * dt, Math.min(3 * dt, df));
    if (td > 2.5) {
      const nx = P.x + Math.cos(P.a) * 1.9 * dt, ny = P.y + Math.sin(P.a) * 1.9 * dt;
      if (!fwall(nx + Math.cos(P.a) * .3, ny + Math.sin(P.a) * .3)) { P.x = nx; P.y = ny; P.st = 0; } else { P.st = (P.st || 0) + 1; P.a += (Math.random() > .5 ? 1 : -1) * (P.st > 6 ? 1.6 : .6); }
    }
    if (td < 14 && Math.abs(df) < .3 && now - P.lf > 450 && !fblock(P.x, P.y, tg.x, tg.y)) { P.lf = now; bc(R, { t: 'fe', id: P.id, w: 'ak' }); if (Math.random() < .3) dmg(R, P, tg, 15); }
  });
  bc(R, { t: 'fw', l: Math.max(0, Math.ceil(left)), p: [...R.ps.values()].map(q => [q.id, +q.x.toFixed(2), +q.y.toFixed(2), +q.a.toFixed(2), q.hp, q.k, q.d, q.name, q.sp, q.bot ? 1 : 0, q.pt, q.w]) });
  if (left <= 0) {
    R.done = true; clearInterval(R.iv); rooms.delete(R);
    const rows = [...R.ps.values()].sort((a, b) => b.k - a.k || a.d - b.d), tab = rows.map(q => [q.name, q.k, q.d]);
    rows.forEach((q, i) => { if (q.c) { send(q.c, { t: 'fend', rank: i + 1, k: q.k, d: q.d, tab }); q.c.room = null; q.c.fp = null; } });
  }
}

// ---------- старт ----------
(async () => {
  let raw = null;
  for (let i = 0; i < 4; i++) { try { raw = await kvGet('golda-db'); break; } catch (e) { if (i === 3) { console.error('Хранилище недоступно, выхожу', e.message); process.exit(1); } await new Promise(r => setTimeout(r, 1500)); } }
  if (raw) { try { db = JSON.parse(raw); } catch (e) { console.error('db повреждена'); process.exit(1); } }
  db.users = db.users || {}; db.sess = db.sess || {}; db.dm = db.dm || {};
  for (const k in db.users) { const u = db.users[k]; if (!u.ph) delete db.users[k]; else { u.fr = u.fr || []; u.rin = u.rin || []; u.rout = u.rout || []; u.inbox = u.inbox || []; u.em = u.em || ''; } }
  srv.listen(PORT, () => console.log('GOLDA server on :' + PORT + (UP ? ' (Upstash)' : ' (файлы)')));
})();
