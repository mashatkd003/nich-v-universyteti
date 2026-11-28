'use strict';
/* «Ніч в університеті»: сервер без залежностей. Тримає стан гри в пам'яті,
   сам міняє капелюхи за часом сервера й розсилає зміни всім через SSE. */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const HOST_KEY = process.env.HOST_KEY || crypto.randomBytes(5).toString('hex');
const SCALE = Number(process.env.SEC_SCALE) || 1; /* лише для тестів: 0.05 пришвидшує гру */
const SEC = [30, 60, 45, 60, 60, 75, 90].map(s => s * SCALE);
const N = SEC.length, LAST = N - 1;
const MAX_NOTES = 300, MAX_PER_CLIENT = 30, MAX_VOTERS = 3000;

const rnd = () => crypto.randomBytes(5).toString('hex');
const zeros = () => SEC.map(() => 0);
const emptyOff = () => ({ v0: { film: 0, quest: 0 }, v1: { film: 0, quest: 0 } });
function fresh() { return { gid: rnd(), phase: 'lobby', stage: 0, el: zeros(), runAt: null, auto: true, off: emptyOff(), result: null }; }

let G = fresh();
let votes = new Map();   /* cid -> {v0, v1} */
let notes = [];          /* {id, cid, name, s, t} */
let nextNote = 1;
const clients = new Set();

function tally(kind) {
  let film = G.off[kind].film, quest = G.off[kind].quest;
  votes.forEach(v => { if (v[kind] === 1) film++; else if (v[kind] === 2) quest++; });
  return { film, quest };
}
function voted(kind) { let n = 0; votes.forEach(v => { if (v[kind]) n++; }); return n; }
function snapshot() {
  return {
    now: Date.now(), sec: SEC,
    st: { gid: G.gid, phase: G.phase, stage: G.stage, el: G.el, runAt: G.runAt, auto: G.auto },
    t: { v0: tally('v0'), v1: tally('v1') }, off: G.off,
    counts: { v0: voted('v0'), v1: voted('v1'), notes: notes.length },
    notes: notes.map(n => ({ id: n.id, name: n.name, s: n.s, t: n.t })),
    online: clients.size, result: G.result
  };
}
let pending = null;
function broadcast(now) {
  if (!now) { if (pending) return; pending = setTimeout(() => { pending = null; broadcast(true); }, 60); return; }
  if (pending) { clearTimeout(pending); pending = null; }
  const msg = 'data: ' + JSON.stringify(snapshot()) + '\n\n';
  clients.forEach(res => { try { res.write(msg); } catch (e) {} });
}

function fold() { if (G.runAt) { G.el[G.stage] += Math.max(0, Date.now() - G.runAt); G.runAt = null; } }
function settle() {
  let changed = false;
  while (G.runAt && G.auto && G.phase === 'play' && G.stage < LAST) {
    const d = SEC[G.stage] * 1000, t = G.el[G.stage] + Math.max(0, Date.now() - G.runAt);
    if (t < d) break;
    G.runAt += d - G.el[G.stage]; G.el[G.stage] = d; G.stage++; changed = true;
  }
  return changed;
}
setInterval(() => { if (settle()) broadcast(true); }, 200);

function finish() {
  fold();
  G.result = {
    tot: G.el.reduce((a, b) => a + b, 0), el: G.el.slice(), v0: tally('v0'), v1: tally('v1'),
    n: Math.max(clients.size, votes.size),
    notes: notes.map(n => ({ s: n.s, t: n.t, name: n.name }))
  };
  G.phase = 'done';
}
function move(to) {
  settle();
  const running = !!G.runAt;
  fold();
  G.stage = Math.max(0, Math.min(LAST, to));
  if (running) G.runAt = Date.now();
}
function hostAction(b) {
  settle();
  switch (b.action) {
    case 'ping': return true;
    case 'start': G.phase = 'play'; G.stage = 0; G.el = zeros(); G.runAt = null; return true;
    case 'toggle':
      if (G.phase !== 'play') return false;
      if (G.runAt) fold(); else G.runAt = Date.now();
      return true;
    case 'reset': fold(); G.el[G.stage] = 0; return true;
    case 'next': if (G.stage === LAST) finish(); else move(G.stage + 1); return true;
    case 'prev': move(G.stage - 1); return true;
    case 'goto': move(parseInt(b.i, 10) || 0); return true;
    case 'auto': G.auto = !G.auto; return true;
    case 'delnote': notes = notes.filter(n => n.id !== (parseInt(b.id, 10) || -1)); return true;
    case 'restart': G = fresh(); votes = new Map(); notes = []; return true;
    case 'offvote': {
      const o = G.off[b.v === 1 ? 'v1' : 'v0'], k = b.k === 'quest' ? 'quest' : 'film';
      o[k] = Math.max(0, o[k] + (parseInt(b.d, 10) < 0 ? -1 : 1)); return true;
    }
  }
  return false;
}
const cleanText = (t, n) => String(t == null ? '' : t).replace(/[\u0000-\u001f\u007f]/g, ' ').trim().slice(0, n);
const okCid = c => typeof c === 'string' && /^[a-z0-9]{6,40}$/.test(c);
const sameKey = k => { const a = Buffer.from(String(k || '')), b = Buffer.from(HOST_KEY); return a.length === b.length && crypto.timingSafeEqual(a, b); };

function api(p, b) {
  if (p === '/api/host') { if (!sameKey(b.key)) return [403, { ok: false }]; const ok = hostAction(b); broadcast(true); return [ok ? 200 : 400, { ok }]; }
  if (!okCid(b.cid)) return [400, { ok: false }];
  if (p === '/api/vote') {
    const kind = b.k === 'v1' ? 'v1' : 'v0', val = [0, 1, 2].includes(b.val) ? b.val : 0;
    const open = G.phase === 'play' && (kind === 'v0' ? G.stage <= 2 : G.stage === LAST);
    if (!open) return [409, { ok: false }];
    if (!votes.has(b.cid) && votes.size >= MAX_VOTERS) return [429, { ok: false }];
    const v = votes.get(b.cid) || { v0: 0, v1: 0 }; v[kind] = val; votes.set(b.cid, v);
    broadcast(); return [200, { ok: true }];
  }
  if (p === '/api/note') {
    const t = cleanText(b.t, 100), s = Math.max(0, Math.min(LAST, parseInt(b.s, 10) || 0));
    if (!t || G.phase !== 'play') return [400, { ok: false }];
    if (notes.length >= MAX_NOTES || notes.filter(n => n.cid === b.cid).length >= MAX_PER_CLIENT) return [429, { ok: false }];
    const n = { id: nextNote++, cid: b.cid, name: cleanText(b.name, 30) || 'Учасник', s, t }; notes.push(n);
    broadcast(); return [200, { ok: true, id: n.id }];
  }
  if (p === '/api/delnote') {
    const before = notes.length; notes = notes.filter(n => !(n.id === b.id && n.cid === b.cid));
    if (notes.length !== before) broadcast(); return [200, { ok: true }];
  }
  return [404, { ok: false }];
}

const INDEX = path.join(__dirname, 'public', 'index.html');
http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (req.method === 'GET' && url === '/events') {
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache, no-transform', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
    res.write('retry: 2000\n\n'); clients.add(res);
    res.write('data: ' + JSON.stringify(snapshot()) + '\n\n'); broadcast();
    const ka = setInterval(() => { try { res.write(': ka\n\n'); } catch (e) {} }, 15000);
    req.on('close', () => { clearInterval(ka); clients.delete(res); broadcast(); });
    return;
  }
  if (req.method === 'GET' && (url === '/' || url === '/index.html')) {
    fs.readFile(INDEX, (e, d) => { if (e) { res.writeHead(500); return res.end('index.html не знайдено'); } res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' }); res.end(d); });
    return;
  }
  if (req.method === 'GET' && url === '/healthz') { res.writeHead(200); return res.end('ok'); }
  if (req.method === 'POST' && url.startsWith('/api/')) {
    let data = '', big = false;
    req.on('data', c => { data += c; if (data.length > 8192) { big = true; req.destroy(); } });
    req.on('end', () => {
      if (big) return;
      let b = {}; try { b = JSON.parse(data || '{}'); } catch (e) {}
      const r = api(url, b && typeof b === 'object' ? b : {});
      res.writeHead(r[0], { 'Content-Type': 'application/json' }); res.end(JSON.stringify(r[1]));
    });
    return;
  }
  res.writeHead(404); res.end('Not found');
}).listen(PORT, () => {
  console.log('Гра запущена на порту ' + PORT);
  console.log('Ключ ведучого: ' + HOST_KEY + (process.env.HOST_KEY ? '' : '  (згенеровано; задайте HOST_KEY, щоб він не змінювався)'));
  console.log('Посилання ведучого:  http://localhost:' + PORT + '/?host=' + HOST_KEY);
  console.log('Посилання учасників: http://localhost:' + PORT + '/');
});
