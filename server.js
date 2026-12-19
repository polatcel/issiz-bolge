// Issız Bölge – online oda sunucusu (bağımlılıksız Node.js, WebSocket + oyun sayfası)
'use strict';
const http = require('http'), crypto = require('crypto'), fs = require('fs'), path = require('path'), zlib = require('zlib');
const PORT = process.env.PORT || 8080, MAX = 10;
const PAGE = path.join(__dirname, 'public', 'index.html');

const srv = http.createServer((req, res) => {
  const u = (req.url || '/').split('?')[0];
  if (u === '/stats') { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify({ txBytes: TXB, rooms: rooms.size, clients: clients.size })); return; }
  if (u === '/health') { res.writeHead(200, { 'content-type': 'text/plain' }); res.end('ok'); return; }
  if (u === '/' || u === '/index.html') {
    // sayfa bellekte tutulur, sıkıştırılmış gönderilir; tarayıcı değişmemişse yeniden indirmez (304)
    pageCache((err, pc) => {
      if (err) { res.writeHead(500); res.end('index.html bulunamadı'); return; }
      const h = { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache', etag: pc.etag, vary: 'accept-encoding' };
      if (req.headers['if-none-match'] === pc.etag) { res.writeHead(304, h); res.end(); return; }
      const ae = String(req.headers['accept-encoding'] || '');
      if (/\bbr\b/.test(ae)) { h['content-encoding'] = 'br'; res.writeHead(200, h); res.end(pc.br); }
      else if (/gzip/.test(ae)) { h['content-encoding'] = 'gzip'; res.writeHead(200, h); res.end(pc.gz); }
      else { res.writeHead(200, h); res.end(pc.raw); }
    });
    return;
  }
  const sm = /^\/spr\/([a-z0-9_]+\.(webp|png|jpg))$/.exec(u);
  if (sm) {
    fs.readFile(path.join(__dirname, 'public', 'spr', sm[1]), (err, buf) => {
      if (err) { res.writeHead(404); res.end(); return; }
      res.writeHead(200, { 'content-type': 'image/' + (sm[2] === 'jpg' ? 'jpeg' : sm[2]), 'cache-control': 'public, max-age=31536000, immutable', 'access-control-allow-origin': '*' });
      res.end(buf);
    });
    return;
  }
  if (u === '/rooms') { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify(roomList().filter(r => !r.priv))); return; }
  res.writeHead(404); res.end('bulunamadı');
});

let PC = null, PCm = 0, TXB = 0;
function pageCache(cb) {
  fs.stat(PAGE, (e, st) => {
    if (e) return cb(e);
    if (PC && st.mtimeMs === PCm) return cb(null, PC);
    fs.readFile(PAGE, (err, raw) => {
      if (err) return cb(err);
      PC = { raw, gz: zlib.gzipSync(raw, { level: 9 }), br: zlib.brotliCompressSync(raw, { params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 9 } }), etag: '"' + crypto.createHash('sha1').update(raw).digest('hex').slice(0, 16) + '"' };
      PCm = st.mtimeMs; cb(null, PC);
    });
  });
}
// ---------- minimal WebSocket ----------
// permessage-deflate (bağlam tutmadan): büyük mesajlar sıkıştırılarak gönderilir, bant genişliği düşer
const DEFL_MIN = 160;
function deflate(buf) { const d = zlib.deflateRawSync(buf, { level: 6, finishFlush: zlib.constants.Z_SYNC_FLUSH }); return d.subarray(0, d.length - 4); }
srv.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if ((req.headers.upgrade || '').toLowerCase() !== 'websocket' || !key) { sock.destroy(); return; }
  const acc = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  const pmd = !process.env.NO_PMD && /permessage-deflate/i.test(String(req.headers['sec-websocket-extensions'] || ''));
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n' +
    (pmd ? 'Sec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; client_no_context_takeover\r\n' : '') + '\r\n');
  sock.setNoDelay(true);
  const c = new Conn(sock); c.pmd = pmd; onConn(c);
});
class Conn {
  constructor(s) { this.s = s; this.lastRx = Date.now(); this.buf = Buffer.alloc(0); this.open = true; this.frag = null;
    s.on('data', d => this.data(d)); s.on('close', () => this.close()); s.on('error', () => this.close()); }
  data(d) {
    this.lastRx = Date.now();
    this.buf = Buffer.concat([this.buf, d]);
    if (this.buf.length > (1 << 20)) { this.s.destroy(); return; }
    while (this.buf.length >= 2) {
      const b0 = this.buf[0], b1 = this.buf[1], fin = b0 & 0x80, op = b0 & 15, rsv1 = b0 & 0x40;
      let len = b1 & 127, off = 2;
      if (!(b1 & 0x80)) { this.s.destroy(); return; }
      if (len === 126) { if (this.buf.length < 4) return; len = this.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (this.buf.length < 10) return; len = Number(this.buf.readBigUInt64BE(2)); off = 10; }
      if (len > (1 << 20)) { this.s.destroy(); return; }
      if (this.buf.length < off + 4 + len) return;
      const mask = this.buf.subarray(off, off + 4), p = Buffer.from(this.buf.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < p.length; i++) p[i] ^= mask[i & 3];
      this.buf = this.buf.subarray(off + 4 + len);
      if (op === 8) { this.send(null, 8); this.s.end(); return; }
      if (op === 9) { this.send(p, 10); continue; }
      if (op === 10) continue;
      if (op === 0) { if (!this.frag) continue; this.frag.push(p); if (fin) { const m = Buffer.concat(this.frag); const z = this.fragZ; this.frag = null; this.rcv(m, z); } continue; }
      if (op === 1) { if (!fin) { this.frag = [p]; this.fragZ = !!rsv1; continue; } this.rcv(p, !!rsv1); }
    }
  }
  rcv(p, z) {
    if (z) { if (!this.pmd) { this.s.destroy(); return; } try { p = zlib.inflateRawSync(Buffer.concat([p, Buffer.from([0, 0, 255, 255])]), { maxOutputLength: 1 << 20, finishFlush: zlib.constants.Z_SYNC_FLUSH }); } catch (_) { this.s.destroy(); return; } }
    this.onmsg && this.onmsg(p.toString());
  }
  // metin mesajı: büyükse sıkıştırılmış halini gönder (dz önceden hesaplanmış olabilir)
  sendText(str, raw, dz) {
    if (this.pmd) { const b = raw || Buffer.from(str); if (b.length >= DEFL_MIN) { this.send(dz || deflate(b), 1, true); return; } this.send(b); return; }
    this.send(raw || str);
  }
  send(data, op = 1, z) {
    if (!this.open || this.s.destroyed) return;
    const p = data == null ? Buffer.alloc(0) : Buffer.isBuffer(data) ? data : Buffer.from(data);
    let h;
    const b0 = 0x80 | (z ? 0x40 : 0) | op;
    if (p.length < 126) h = Buffer.from([b0, p.length]);
    else if (p.length < 65536) { h = Buffer.alloc(4); h[0] = b0; h[1] = 126; h.writeUInt16BE(p.length, 2); }
    else { h = Buffer.alloc(10); h[0] = b0; h[1] = 127; h.writeBigUInt64BE(BigInt(p.length), 2); }
    TXB += h.length + p.length; try { this.s.write(Buffer.concat([h, p])); } catch (_) {}
  }
  json(o) { this.sendText(JSON.stringify(o)); }
  busy() { return this.s.writableLength > 256 * 1024; }
  close() { if (!this.open) return; this.open = false; try { this.s.destroy(); } catch (_) {} this.onclose && this.onclose(); }
}

// ---------- odalar ----------
let nextId = 1, nextRoom = 1;
const rooms = new Map(), clients = new Map();
const ALLOWED = new Set(['fire', 'wallw', 'walls', 'door', 'box', 'wallm', 'bench', 'tezgah', 'furnace', 'plantb', 'plantt', 'wsilah', 'wgiysi', 'wecza', 'wmuh', 'trap', 'post']);
const SHP = { wsilah: 420, wgiysi: 420, wecza: 420, wmuh: 420, trap: 100, post: 200, tezgah: 420, furnace: 500, plantb: 40, plantt: 60, bench: 450, wallm: 800, fire: 120, wallw: 260, walls: 650, door: 320, box: 160 };
const PLANTS = new Set(['plantb', 'plantt']), SDW = new Map();
const clean = (s, n) => String(s || '').replace(/[<>&"'`\\]/g, '').replace(/\s+/g, ' ').trim().slice(0, n);
const CODE_CH = 'ABCDEFGHJKLMNPRSTUVYZ';
function newCode() { for (;;) { let k = ''; for (let i = 0; i < 4; i++) k += CODE_CH[(Math.random() * CODE_CH.length) | 0]; if (!rooms.has('p' + k)) return k; } }
function newRoom(name, seed, id, priv) {
  if (priv && !id) id = 'p' + newCode();
  if (!id) { let n = 2; while (rooms.has('r' + n)) n++; id = 'r' + n; }
  const r = { id, priv: !!priv || id[0] === 'p', code: id[0] === 'p' ? id.slice(1) : null, last: Date.now(), name: name || ('Sunucu ' + id.slice(1)), seed: seed != null ? (seed | 0) : ((Math.random() * 1e9) | 0), players: new Map(), host: null, structs: new Map(), drops: new Map(), homes: new Map(), hdoors: new Map(), stash: new Map(), cut: new Set(), ninf: new Map(), lakes: new Map(), wz: [], settleT: Date.now(), teams: new Map(), empty: Date.now(), tdat: new Map(), pexp: new Map(), claims: new Map(), rank: new Map() };
  rooms.set(id, r); dirty = true; return r;
}
// ---------- kalıcı kayıt (Upstash Redis varsa orada, yoksa dosyada) ----------
const UP_URL = process.env.UPSTASH_REDIS_REST_URL, UP_TOK = process.env.UPSTASH_REDIS_REST_TOKEN;
const FILE = path.join(__dirname, 'data', 'rooms.json');
let dirty = false, loadFailed = false; // kayıt okunamadıysa üstüne boş veri yazmayalım
async function loadStore() {
  try {
    if (UP_URL && UP_TOK) { const r = await fetch(UP_URL.replace(/\/$/, '') + '/get/issiz_rooms', { headers: { Authorization: 'Bearer ' + UP_TOK }, signal: AbortSignal.timeout(15000) }); if (!r.ok) throw new Error('Upstash HTTP ' + r.status); const j = await r.json(); return j && j.result ? JSON.parse(j.result) : null; }
    if (!fs.existsSync(FILE)) return null;
    return JSON.parse(fs.readFileSync(FILE, 'utf8'));
  } catch (e) { console.log('KAYIT OKUNAMADI (kayıt yazma kapalı):', e.message); loadFailed = true; return null; }
}
const zb = b => zlib.deflateRawSync(b).toString('base64'), ub = s => { try { const b = zlib.inflateRawSync(Buffer.from(s, 'base64')); return b.length === EXPB ? b : Buffer.concat([b, Buffer.alloc(Math.max(0, EXPB - b.length))]).subarray(0, EXPB); } catch (_) { return Buffer.alloc(EXPB); } };
async function saveStore() {
  if (loadFailed || !dirty) return; dirty = false;
  const data = { v: 2, pe: 1, rooms: [...rooms.values()].map(r => ({ id: r.id, name: r.name, seed: r.seed, priv: r.priv, last: r.last, owner: r.owner || null, visits: [...(r.visits || new Map())], structs: [...r.structs.values()], drops: [...r.drops.values()], homes: homesList(r), hdoors: [...r.hdoors.values()], stash: [...r.stash], cut: [...r.cut], ninf: [...r.ninf], lakes: [...r.lakes], wz: r.wz || [], settleT: r.settleT || Date.now(), tdat: [...r.tdat.values()].map(tm => [tm.id, [...tm.m].map(([k, v]) => [k, v.n, v.t]), zb(tm.exp)]), pexp: [...r.pexp].filter(([, b]) => b.some(v => v)).map(([k, b]) => [k, zb(b)]), claims: [...r.claims], rank: [...r.rank] })) };
  const body = JSON.stringify(data);
  try {
    if (UP_URL && UP_TOK) { await fetch(UP_URL.replace(/\/$/, '') + '/set/issiz_rooms', { method: 'POST', headers: { Authorization: 'Bearer ' + UP_TOK }, body, signal: AbortSignal.timeout(20000) }); }
    else { fs.mkdirSync(path.dirname(FILE), { recursive: true }); fs.writeFileSync(FILE, body); }
  } catch (e) { dirty = true; console.log('kayıt yazılamadı:', e.message); }
}
const isOff = r => !r.priv;
function hasHome(r, uid) { if (!uid) return false; for (const v of r.homes.values()) if (v.uid === uid) return true; return false; }
// resmi sunucuların hepsi doluysa yenisini aç
function ensureSpace() { const off = [...rooms.values()].filter(isOff); if (!off.some(r => r.players.size < MAX)) return newRoom(); return null; }
function roomList(uid) {
  ensureSpace();
  const off = [...rooms.values()].filter(isOff).sort((a, b) => (parseInt(a.id.slice(1)) || 0) - (parseInt(b.id.slice(1)) || 0));
  const firstFree = off.find(r => r.players.size < MAX);
  const out = [];
  for (const r of rooms.values()) {
    const home = hasHome(r, uid), mine = !!uid && r.owner === uid, member = home || mine || (!!uid && !!r.visits && r.visits.has(uid));
    const show = r.priv ? member : (r.id === 'r1' || r.players.size > 0 || home || r === firstFree);
    if (show) out.push({ id: r.id, name: r.name, n: r.players.size, max: MAX, home, mine, priv: r.priv, code: r.priv && member ? r.code : null,
      seen: uid && r.visits ? r.visits.get(uid) || null : null, del: r.priv && member });
  }
  return out.sort((a, b) => (b.home - a.home) || (a.priv - b.priv) || (parseInt(a.id.slice(1)) || 0) - (parseInt(b.id.slice(1)) || 0));
}


function bc(r, o, except, lossy) {
  const s = JSON.stringify(o), raw = Buffer.from(s); let dz = null;
  for (const p of r.players.values()) { if (p === except) continue; if (lossy && p.busy()) continue;
    if (p.pmd && raw.length >= DEFL_MIN && !dz) dz = deflate(raw); p.sendText(s, raw, dz); }
}
function onConn(c) {
  c.id = 'p' + (nextId++); c.name = 'Oyuncu'; c.room = null; c.team = null; c.st = null; clients.set(c.id, c);
  c.json({ t: 'welcome', id: c.id, now: Date.now() });
  let cnt = 0, win = Date.now();
  c.onmsg = txt => {
    const now = Date.now(); if (now - win > 1000) { win = now; cnt = 0; } if (++cnt > 90) return;
    let m; try { m = JSON.parse(txt); } catch (_) { return; }
    if (m && typeof m.t === 'string') { try { handle(c, m); } catch (e) { console.error(e); } }
  };
  c.onclose = () => { leaveRoom(c); clients.delete(c.id); };
}
const num = v => { v = +v; return Number.isFinite(v) ? v : 0; };
function sanSt(s) {
  return { x: Math.round(num(s.x)), y: Math.round(num(s.y)), a: +num(s.a).toFixed(2), w: +num(s.w).toFixed(1), mv: s.mv ? 1 : 0, run: s.run ? 1 : 0,
    it: typeof s.it === 'string' ? s.it.replace(/[^a-z0-9_]/g, '').slice(0, 12) : null, sw: s.sw ? 1 : 0, hp: Math.round(num(s.hp)), alive: s.alive ? 1 : 0 };
}
function handle(c, m) {
  const r = c.room;
  switch (m.t) {
    case 'hello': c.name = clean(m.name, 14) || 'Oyuncu'; if (m.uid) c.uid = String(m.uid).replace(/[^a-z0-9]/gi, '').slice(0, 32); break;
    // özel odayı listeden sil: kurucu ya da ev sahibi bırakır; başka ev sahibi varsa oda ona geçer, kimse kalmazsa silinir
    case 'rdel': if (c.uid) { const x = rooms.get(String(m.id || '')); if (!x || !x.priv) return;
      const member = x.owner === c.uid || hasHome(x, c.uid) || (x.visits && x.visits.has(c.uid)); if (!member) return;
      for (const [k, v] of [...x.homes]) if (v.uid === c.uid) x.homes.delete(k);
      if (x.visits) x.visits.delete(c.uid);
      if (x.owner === c.uid) { const f = x.homes.values().next().value; x.owner = f ? f.uid : null; }
      if (!x.owner && !x.homes.size) { for (const p of [...x.players.values()]) { p.json({ t: 'kicked', msg: 'Bu özel oda silindi' }); leaveRoom(p); } rooms.delete(x.id); }
      else bc(x, { t: 'homes', list: homesList(x) });
      dirty = true; c.json({ t: 'rooms', rooms: roomList(c.uid) }); } break;
    case 'list': c.json({ t: 'rooms', rooms: roomList(c.uid) }); break;
    case 'join': {
      if (r) leaveRoom(c);
      let room = null;
      if (m.priv) { if ([...rooms.values()].filter(x => x.priv).length >= 300) { c.json({ t: 'err', msg: 'Şu an yeni özel oda açılamıyor' }); return; } room = newRoom(clean(m.priv, 22) || 'Özel oda', null, null, true); room.owner = c.uid || null; }
      else if (m.code != null) {
        const k = String(m.code).toUpperCase().replace(/[^A-Z]/g, '').slice(0, 4);
        room = rooms.get('p' + k);
        if (!room) { c.json({ t: 'err', msg: 'Bu kodla bir oda yok: ' + (k || '?') }); return; }
        if (room.players.size >= MAX) { c.json({ t: 'err', msg: 'Oda dolu (10/10)' }); return; }
      }
      else if (m.id) {
        room = rooms.get(m.id);
        if (!room && m.seed != null) room = [...rooms.values()].find(x => x.seed === (m.seed | 0)) || newRoom(clean(m.rname, 22) || null, m.seed, /^p[A-Z]{4}$/.test(String(m.id)) ? String(m.id) : null);
        if (!room) { c.json({ t: 'err', msg: 'Oda bulunamadı' }); return; }
        if (room.players.size >= MAX) { c.json({ t: 'err', msg: 'Oda dolu (10/10)' }); return; }
      } else room = [...rooms.values()].filter(x => isOff(x) && x.players.size < MAX).sort((a, b) => b.players.size - a.players.size)[0] || newRoom();
      joinRoom(c, room); break;
    }
    case 'st': if (r && m.s && typeof m.s === 'object') c.st = sanSt(m.s); break;
    case 'z': if (r && r.host === c.id && Array.isArray(m.z)) bc(r, { t: 'z', z: m.z.slice(0, 120) }, c, true); break;
    case 'ninf': if (r) { const i = Math.floor(num(m.i)), n = Math.floor(num(m.n)), mx = Math.max(n, Math.min(100, Math.floor(num(m.mx)) || n)); if (i < 0 || i > 200 || n < 0 || n > 100) return; r.ninf.set(i, [n, mx]); dirty = true; bc(r, { t: 'ninf', i, n }, c); } break;
    // akın zombileri: yönetici her birkaç saniyede listeyi bildirir; yönetici değişince yenisine devredilir
    case 'wz': if (r && r.host === c.id && Array.isArray(m.list)) { r.wz = m.list.slice(0, 80).filter(a => Array.isArray(a) && a.length <= 12).map(a => a.map(v => typeof v === 'number' ? v : String(v).slice(0, 8))); } break;
    case 'lake': if (r) { const i = Math.floor(num(m.i)), t2 = Math.floor(num(m.t2)); if (i < 0 || i > 2000) return; r.lakes.set(i, t2); dirty = true; bc(r, { t: 'lake', i, t2 }, c); } break;
    case 'nz': if (r) { const h = r.players.get(r.host); if (h && h !== c && (!c.nzT || Date.now() - c.nzT > 150)) { c.nzT = Date.now(); h.json({ t: 'nz', x: num(m.x), y: num(m.y), r: Math.min(1000, num(m.r)) }); } } break;
    case 'hitz': if (r) { const h = r.players.get(r.host); if (h && h !== c) h.json({ t: 'hitz', id: num(m.id), dmg: Math.min(200, num(m.dmg)), a: num(m.a), from: c.id }); } break;
    case 'zhit': if (r && r.host === c.id) { const p = r.players.get(m.to); if (!p) return; const now = Date.now();
      if (!p.zw || now - p.zw.t > 1000) p.zw = { t: now, d: 0 }; const dmg = Math.max(0, Math.min(60, num(m.dmg), 60 - p.zw.d)); if (dmg <= 0) return; p.zw.d += dmg;
      p.json({ t: 'zhit', dmg }); } break;
    case 'zkill': if (r && r.host === c.id) { const p = r.players.get(m.to); if (p) p.json({ t: 'zkill', x: num(m.x), y: num(m.y) }); } break;
    case 'build': if (r && m.s && ALLOWED.has(m.s.t) && r.structs.size < 4000) {
      const s = { t: m.s.t, x: Math.round(num(m.s.x)), y: Math.round(num(m.s.y)), op: m.s.op ? 1 : 0, by: c.uid || null }, k = s.t + ':' + s.x + ':' + s.y; if (s.t === 'fire') s.fuelUntil = Date.now() + 1500e3; if (m.s.pt) s.pt = Math.floor(num(m.s.pt));
      if (!r.structs.has(k)) { r.structs.set(k, s); dirty = true; bc(r, { t: 'build', s }, c); } } break;
    case 'unbuild': if (r) { const x = Math.round(num(m.x)), y = Math.round(num(m.y)), k = m.st + ':' + x + ':' + y, s = r.structs.get(k); if (!s) break;
      // sökme yalnız kurana (eski, sahipsiz yapılar ve ekinler serbest); başkasınınki ancak kırılarak (sdmg) yıkılır
      if (!PLANTS.has(s.t) && s.by && s.by !== c.uid) { c.json({ t: 'nodis', st: s.t, x, y }); break; }
      if (m.st === 'box') r.stash.delete('b' + x + '_' + y);
      r.structs.delete(k); dirty = true; bc(r, { t: 'unbuild', st: m.st, x, y }, c); } break;
    case 'sjob': if (r) { const x = Math.round(num(m.x)), y = Math.round(num(m.y)), k = m.st + ':' + x + ':' + y, s = r.structs.get(k); if (!s || (s.t !== 'furnace' && s.t !== 'fire')) break;
      if (s.until && s.jn > 0) break; // bekleyen iş var
      const o = s.t === 'furnace' ? 'iron' : (m.o === 'meat' ? 'meat' : 'coal'); if (s.t === 'fire' && !(s.fuelUntil > Date.now())) break; // sönük ateşte iş olmaz
      const d = Math.max(5, Math.min(150, num(m.d))), n = Math.max(1, Math.min(10, num(m.n) | 0)); s.until = Date.now() + d * 1000; s.jo = o; s.jn = n; dirty = true; bc(r, { t: 'sjob', st: s.t, x, y, d, n, o }, c); } break;
    case 'sfuel': if (r) { const x = Math.round(num(m.x)), y = Math.round(num(m.y)), s = r.structs.get('fire:' + x + ':' + y); if (!s) break; const now = Date.now(), add = Math.max(0, Math.min(1500, num(m.add)));
      s.fuelUntil = Math.min(now + 7200e3, Math.max(now, s.fuelUntil || 0) + add * 1000); dirty = true; bc(r, { t: 'sfuel', x, y, rem: Math.round((s.fuelUntil - now) / 1000) }); } break;
    case 'scol': if (r) { const x = Math.round(num(m.x)), y = Math.round(num(m.y)), k = m.st + ':' + x + ':' + y, s = r.structs.get(k); if (!s || !s.until || !(s.jn > 0) || Date.now() < s.until - 800) { c.json({ t: 'scolno' }); break; }
      const o = s.jo, n = s.jn; delete s.until; delete s.jo; delete s.jn; dirty = true; c.json({ t: 'scolok', o, n }); bc(r, { t: 'sjob', st: s.t, x, y, clr: 1 }); } break;
    case 'sdmg': if (r) { const x = Math.round(num(m.x)), y = Math.round(num(m.y)), k = m.st + ':' + x + ':' + y, s = r.structs.get(k); if (!s) break; const now = Date.now();
      let dw = SDW.get(k); if (!dw || now - dw.t > 1000) SDW.set(k, dw = { t: now, d: 0 }); const cap = r.host === c.id ? 200 : 80, v = Math.max(0, Math.min(num(m.v), cap - dw.d)); if (v <= 0) break; dw.d += v;
      if (s.hp == null) s.hp = SHP[s.t] || 200; s.hp -= v; dirty = true;
      if (s.hp <= 0) { if (s.t === 'box') r.stash.delete('b' + x + '_' + y); r.structs.delete(k); bc(r, { t: 'unbuild', st: s.t, x, y, brk: 1 }); }
      else bc(r, { t: 'shp', st: s.t, x, y, hp: s.hp }, c); } break;
    case 'door': if (r) { const s = r.structs.get('door:' + Math.round(num(m.x)) + ':' + Math.round(num(m.y)));
      if (s) { if (s.lk && s.lk !== c.uid) { c.json({ t: 'door', x: s.x, y: s.y, op: s.op || 0, lk: s.lk, ln: s.ln }); return; }
        if (m.lk && !s.lk && c.uid) { s.lk = c.uid; s.ln = c.name; } s.op = m.op ? 1 : 0; dirty = true; bc(r, { t: 'door', x: s.x, y: s.y, op: s.op, lk: s.lk || null, ln: s.ln || null }, c); } } break;
    case 'invite': if (r) { const p = r.players.get(m.to); if (p && p !== c) p.json({ t: 'invite', from: c.id, name: c.name }); } break;
    case 'accept': if (r) {
      const p = r.players.get(m.from); if (!p || p === c) return;
      let tm = p.team && r.tdat.get(p.team);
      if (!tm) { tm = { id: 't' + Date.now().toString(36) + (nextId++), m: new Map([[ukey(p), { n: p.name, t: Date.now() }]]), exp: Buffer.from(pexpOf(r, ukey(p))) }; r.tdat.set(tm.id, tm); p.team = tm.id; }
      if (tm.m.has(ukey(c)) || tm.m.size >= MAX) return;
      leaveTeam(c); tm.m.set(ukey(c), { n: c.name, t: Date.now() }); c.team = tm.id;
      dirty = true; sendTeam(r, tm); bcClaims(r); } break;
    case 'leave': leaveTeam(c); break;
    // keşif: oyuncu yeni gördüğü hücreleri bildirir; kendi kaydına ve ekibinin kaydına yazılır
    case 'exp': if (r && Array.isArray(m.c)) { const pe = pexpOf(r, ukey(c)); // harita kişiseldir, ekiple paylaşılmaz
      for (const v of m.c.slice(0, 600)) { const i = v | 0; if (i < 0 || i >= EXPB * 8) continue; pe[i >> 3] |= 1 << (i & 7); }
      dirty = true; } break;
    case 'flare': if (r) { const x = Math.round(num(m.x)), y = Math.round(num(m.y)); if (x < 0 || y < 0 || x > 10000 || y > 10000) return; const now = Date.now(); if (now - (c.flT || 0) < 1500) return; c.flT = now;
      for (const p of r.players.values()) if (p !== c) p.json({ t: 'flare', x, y, n: c.name, tm: c.team && p.team === c.team ? 1 : 0 }); } break;
    case 'died': if (r) { c.diedAt = Date.now(); c.bodyDone = false; // tek can: keşif silinir, kilitler düşer, ekipten çıkılır
      const k = ukey(c); r.pexp.delete(k); c.json({ t: 'expall', b: Buffer.alloc(EXPB).toString('base64') });
      if (c.uid) { for (const [i, d] of r.hdoors) if (d[3] === c.uid) { const nd = [i, d[1], d[2]]; r.hdoors.set(i, nd); bc(r, { t: 'hdoor', i, op: nd[1], br: nd[2] }); }
        for (const st of r.structs.values()) if (st.lk === c.uid) { delete st.lk; delete st.ln; bc(r, { t: 'door', x: st.x, y: st.y, op: st.op || 0 }); } }
      for (const [i, cl] of [...r.claims]) if (cl.o === 'u:' + k) dropClaim(r, i, 'dead');
      leaveTeam(c); dirty = true; } break;
    // bölge geri alma: yuvalar %70 temiz + sığınak (atölye, kamp ateşi, 8 çit)
    case 'claim': if (m.h != null) return; // ev sahipliği kaldırıldı
      if (r) { const i = Math.floor(num(m.i)), x = Math.round(num(m.x)), y = Math.round(num(m.y)); if (i < 0 || i > 40) return;
      const o = ownerOf(c), cur = r.claims.get(i);
      if (cur && cur.o === o) return;
      if (cur && shelterOk(r, cur.x, cur.y) && nestRatio(r, i) <= 0.5) { c.json({ t: 'claimno', i, why: 'taken', by: ownerName(r, cur.o) }); return; }
      if (nestRatio(r, i) > 0.3) { c.json({ t: 'claimno', i, why: 'nest' }); return; }
      if (!shelterOk(r, x, y)) { c.json({ t: 'claimno', i, why: 'shelter' }); return; }
      if (cur) dropClaim(r, i, 'taken');
      if (!o.startsWith('t:')) { const x2 = r.rank.get(o) || { h: 0 }; x2.n = c.name; r.rank.set(o, x2); }
      r.claims.set(i, { o, x, y, since: Date.now() }); dirty = true; bc(r, { t: 'claimed', i, o, n: ownerName(r, o) }); bcClaims(r); } break;
    case 'chat': if (r) { const msg = String(m.msg || '').replace(/[\u0000-\u001f]/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 100);
      if (!msg) return; const now = Date.now(); if (now - (c.lastChat || 0) < 700) return; c.lastChat = now;
      bc(r, { t: 'chat', from: c.id, name: c.name, msg }, c); } break;
    case 'wh': if (r) { const h = num(m.h);
      if (r.wh == null || !r.players.has(r.whBy)) { r.wh = h; r.whBy = c.id; }
      else if (h !== r.wh) c.json({ t: 'whbad' }); } break;
    case 'gdrop': if (r) { const items = cleanItems(m.items); if (!items.length || r.drops.size >= 400) return;
      const x = Math.round(num(m.x)), y = Math.round(num(m.y)), kind = m.kind === 'body' ? 'body' : 'bag', now = Date.now();
      if (kind === 'body') { if (!c.diedAt || now - c.diedAt > 15000 || c.bodyDone) return; c.bodyDone = true; } // ceset: ölüm başına bir kez
      else { if (!c.dw || now - c.dw.t > 60000) c.dw = { t: now, st: 0, gun: 0 }; // dakikada en çok 60 yığın, 3 ateşli silah
        const guns = items.filter(o => o.id === 'pistol' || o.id === 'rifle').reduce((a, o) => a + o.n, 0);
        if (c.dw.st + items.length > 60 || c.dw.gun + guns > 3) { c.json({ t: 'gdeny' }); return; } c.dw.st += items.length; c.dw.gun += guns; }
      if (kind === 'bag') { for (const e of r.drops.values()) if (e.kind === 'bag' && Math.hypot(e.x - x, e.y - y) < 40 && e.items.length < 30) {
        for (const it of items) { const s = it.mag == null && e.items.find(o => o.id === it.id && o.mag == null); if (s) s.n += it.n; else e.items.push(it); }
        e.items = e.items.slice(0, 30); e.t = Date.now(); dirty = true; bc(r, { t: 'gset', id: e.id, items: e.items }); return; } }
      const g = { id: 'g' + (nextId++), x, y, kind, items, t: Date.now() };
      r.drops.set(g.id, g); dirty = true; bc(r, { t: 'gdrop', g }); } break;
    case 'gtake': if (r) { const g = r.drops.get(String(m.id)); const fail = [];
      if (!g) { for (const t of cleanItems(m.take)) fail.push(t); c.json({ t: 'gset', id: String(m.id), items: [] }); if (fail.length) c.json({ t: 'cfail', fail }); return; }
      for (const t of cleanItems(m.take)) { let need = t.n;
        for (const o of g.items) { if (need <= 0) break; if (o.id === t.id && o.n > 0) { const q = Math.min(need, o.n); o.n -= q; need -= q; } }
        if (need > 0) fail.push({ id: t.id, n: need }); }
      g.items = g.items.filter(o => o.n > 0); if (!g.items.length) r.drops.delete(g.id); dirty = true;
      bc(r, { t: 'gset', id: g.id, items: g.items }); if (fail.length) c.json({ t: 'cfail', fail }); } break;
    case 'gset': if (r) { const g = r.drops.get(String(m.id)); if (!g) return; g.items = cleanItems(m.items);
      if (!g.items.length) r.drops.delete(g.id); dirty = true; bc(r, { t: 'gset', id: g.id, items: g.items }, c); } break;
    case 'claim': if (r && c.uid) { const h = Math.floor(num(m.h)); if (h < 0 || h > 5000) return; const ow = r.homes.get(h);
      if (ow && ow.uid !== c.uid) { c.json({ t: 'err', msg: 'Bu ev başka bir oyuncuya ait' }); c.json({ t: 'homes', list: homesList(r) }); return; }
      for (const [k, v] of r.homes) if (v.uid === c.uid) r.homes.delete(k); r.homes.set(h, { uid: c.uid, name: c.name }); dirty = true; bc(r, { t: 'homes', list: homesList(r) }); } break;
    case 'hdoor': if (r) { const i = Math.floor(num(m.i)); if (i < 0 || i > 5000) return; const cur = r.hdoors.get(i), br = m.br ? 1 : 0;
      let lk = cur && cur[3] || null, ln = cur && cur[4] || null;
      if (lk && lk !== c.uid && !br) { c.json({ t: 'hdoor', i, op: cur[1], br: cur[2], lk, ln }); return; } // başkasının kilidi
      if (br) lk = ln = null; else if (m.lk && !lk && c.uid) { lk = c.uid; ln = c.name; }
      const e = lk ? [i, m.op ? 1 : 0, br, lk, ln] : [i, m.op ? 1 : 0, br]; r.hdoors.set(i, e); dirty = true; bc(r, { t: 'hdoor', i, op: e[1], br, lk, ln }, c); } break;
    case 'stash': if (r) { const k = String(m.k || ''); if (!/^(\d{1,4}:\d{1,2}|b-?\d{1,5}_-?\d{1,5})$/.test(k)) return; const items = cleanItems(m.items).slice(0, 60);
      if (!r.stash.has(k) && r.stash.size > 40000) return;
      r.stash.set(k, items); dirty = true; bc(r, { t: 'stash', k, items }, c); } break;
    // dolaptan alma: ilk açan içeriği bildirir, sonra sunucu neyin kaldığını tutar; olmayanı alan geri verir
    case 'ctake': if (r) { const k = String(m.k || ''); if (!/^\d{1,4}:\d{1,2}$/.test(k)) return;
      if (!r.stash.has(k) && r.stash.size > 40000) return;
      const cur = r.stash.has(k) ? r.stash.get(k).map(o => ({ ...o })) : cleanItems(m.init);
      const fail = [];
      for (const t of cleanItems(m.take)) { let need = t.n;
        for (const o of cur) { if (need <= 0) break; if (o.id === t.id && o.n > 0) { const g = Math.min(need, o.n); o.n -= g; need -= g; } }
        if (need > 0) fail.push({ id: t.id, n: need }); }
      const items = cur.filter(o => o.n > 0); r.stash.set(k, items); dirty = true;
      bc(r, { t: 'stash', k, items }); if (fail.length) c.json({ t: 'cfail', fail }); } break;
    case 'cut': if (r) { const k = m.k === 'b' ? 'b' : m.k === 'c' ? 'c' : 't', i = Math.floor(num(m.i)); if (i < 0 || i > 100000 || r.cut.size > 60000) return;
      const key = k + i; if (!r.cut.has(key)) { r.cut.add(key); dirty = true; bc(r, { t: 'cut', k, i }, c); } } break;
  }
}
function homesList(r) { return [...r.homes].map(([i, v]) => [i, v.uid, v.name]); }
function cleanItems(a) { return (Array.isArray(a) ? a : []).slice(0, 60).map(it => {
  const o = { id: String(it && it.id || '').replace(/[^a-z0-9_]/g, '').slice(0, 12), n: Math.max(0, Math.min(9999, Math.floor(num(it && it.n)))) };
  if (it && it.mag != null) o.mag = Math.max(0, Math.min(99, Math.floor(num(it.mag)))); if (it && it.q != null) o.q = Math.max(0, Math.min(99, Math.floor(num(it.q)))); if (it && it.dq) o.dq = 1;
  if (it && it.du != null) o.du = Math.max(0, Math.min(1000, Math.floor(num(it.du)))); if (it && it.br) o.br = 1; if (it && it.sp != null && Number.isFinite(+it.sp)) o.sp = Math.round(+it.sp); if (it && it.pw != null) o.pw = Math.max(0, Math.min(3600, Math.round(num(it.pw)))); return o; }).filter(o => o.id && o.n > 0); }
function joinRoom(c, room) {
  // aynı oyuncunun eski (kopmuş ama kapanmamış) bağlantısı odada hayalet olarak kalmasın
  if (c.uid) for (const p of [...room.players.values()]) if (p !== c && p.uid === c.uid) { leaveRoom(p); p.json({ t: 'kicked', msg: 'Bu oyuncuyla başka bir yerden girildi' }); }
  settleCatch(room);
  c.room = room; room.last = Date.now(); dirty = true; if (!room.visits) room.visits = new Map(); if (c.uid) room.visits.set(c.uid, Date.now());
  for (const v of room.homes.values()) if (v.uid === c.uid && c.name) v.name = c.name; room.players.set(c.id, c);
  if (!room.host || !room.players.has(room.host)) room.host = c.id;
  c.json({ t: 'joined', room: { id: room.id, name: room.name, priv: room.priv, code: room.code }, seed: room.seed, host: room.host, now: Date.now(),
    players: [...room.players.values()].filter(p => p !== c).map(p => ({ id: p.id, name: p.name, st: p.st })), structs: [...room.structs.values()], drops: [...room.drops.values()], homes: homesList(room), hdoors: [...room.hdoors.values()], stash: [...room.stash], cut: [...room.cut], ninf: [...room.ninf].map(([i, v]) => [i, Array.isArray(v) ? v[0] : v]), wz: room.host === c.id ? room.wz : [], lakes: [...room.lakes] });
  bc(room, { t: 'pj', id: c.id, name: c.name }, c);
  const tm = teamOfKey(room, ukey(c)); if (tm) { c.team = tm.id; const v = tm.m.get(ukey(c)); if (v && c.name) v.n = c.name; sendTeam(room, tm); }
  sendExpAll(room, c); c.json(claimsMsg(room));
}
// ---------- kalıcı ekipler + keşif haritası ----------
// ekip üyeliği oyuncunun kimliğine (uid) bağlı, bağlantı kopsa da sürer; lider = çevrimiçi en kıdemli üye
const EXPB = 1250; // 100x100 hücre (her biri 100 birim) = 10000 bit
const ukey = c => c.uid || ('c' + c.id);
function pexpOf(r, k) { let b = r.pexp.get(k); if (!b) { b = Buffer.alloc(EXPB); r.pexp.set(k, b); } return b; }
function teamOfKey(r, k) { for (const tm of r.tdat.values()) if (tm.m.has(k)) return tm; return null; }
function tmOnline(r, tm) { const o = []; for (const p of r.players.values()) if (tm.m.has(ukey(p))) o.push(p); return o; }
function tmFounder(tm) { let b = null; for (const [k, v] of tm.m) if (!b || v.t < b.t) b = v; return b; }
function tmName(tm) { const f = tmFounder(tm); return (f ? f.n : '?') + ' ekibi'; }
function sendTeam(r, tm) {
  const on = tmOnline(r, tm), byK = new Map(on.map(p => [ukey(p), p]));
  let lead = null; for (const [k, v] of tm.m) if (byK.has(k) && (!lead || v.t < tm.m.get(lead).t)) lead = k;
  const members = [...tm.m].sort((a, b) => a[1].t - b[1].t).map(([k, v]) => { const p = byK.get(k); return { id: p ? p.id : null, name: p ? p.name : v.n, on: p ? 1 : 0, lead: k === lead ? 1 : 0 }; });
  for (const p of on) p.json({ t: 'team', team: { id: tm.id, name: tmName(tm), members } });
}
function sendExpAll(r, c) { const b = pexpOf(r, ukey(c)); c.json({ t: 'expall', b: b.toString('base64') }); }
function leaveTeam(c, keepRec) {
  const r = c.room; if (!r || !c.team) return;
  const tm = r.tdat.get(c.team); c.team = null; if (!tm) return;
  if (keepRec) { sendTeam(r, tm); return; } // bağlantı koptu: üyelik sürer
  tm.m.delete(ukey(c)); dirty = true;
  if (c.open) { c.json({ t: 'team', team: null }); sendExpAll(r, c); }
  if (tm.m.size <= 1) { for (const p of tmOnline(r, tm)) { p.team = null; p.json({ t: 'team', team: null }); sendExpAll(r, p); } r.tdat.delete(tm.id); }
  else sendTeam(r, tm);
  bcClaims(r);
}
// ---------- bölgeler (kasabalar) ve sığınaklar ----------
const ownerOf = c => c.team ? 't:' + c.team : 'u:' + ukey(c);
function ownerName(r, o) { if (o.startsWith('t:')) { const tm = r.tdat.get(o.slice(2)); if (tm) return tmName(tm); } const x = r.rank.get(o); return x ? x.n : '?'; }
function shelterOk(r, x, y) {
  let bench = 0, fire = 0, fence = 0;
  for (const s of r.structs.values()) { const d = Math.hypot(s.x - x, s.y - y);
    if (s.t === 'bench' && d < 60) bench++; else if (s.t === 'fire' && d < 260) fire++; else if ((s.t === 'wallw' || s.t === 'wallm') && d < 320) fence++; }
  return bench > 0 && fire > 0 && fence >= 8;
}
function nestRatio(r, i) { const v = r.ninf.get(i); if (Array.isArray(v) && v[1] > 0) return v[0] / v[1]; return 1; }
function claimsMsg(r) {
  const now = Date.now(), agg = new Map();
  for (const [o, v] of r.rank) agg.set(o, { n: ownerName(r, o), c: 0, h: v.h || 0 });
  for (const [, cl] of r.claims) { let a = agg.get(cl.o); if (!a) { a = { n: ownerName(r, cl.o), c: 0, h: 0 }; agg.set(cl.o, a); } a.c++; a.h += now - cl.since; }
  const rank = [...agg].filter(([, a]) => a.c || a.h > 60e3).sort((a, b) => b[1].c - a[1].c || b[1].h - a[1].h).slice(0, 10).map(([o, a]) => [o, a.n, a.c, Math.round(a.h / 60e3)]);
  return { t: 'claims', list: [...r.claims].map(([i, cl]) => [i, cl.o, ownerName(r, cl.o), cl.x, cl.y, cl.since]), rank };
}
function bcClaims(r) { bc(r, claimsMsg(r)); }
function dropClaim(r, i, why) { const cl = r.claims.get(i); if (!cl) return; r.claims.delete(i); let x = r.rank.get(cl.o); if (!x) { x = { n: ownerName(r, cl.o), h: 0 }; r.rank.set(cl.o, x); } x.h = (x.h || 0) + (Date.now() - cl.since); dirty = true; bc(r, { t: 'claimlost', i, o: cl.o, why }); bcClaims(r); }
setInterval(() => { for (const r of rooms.values()) for (const [i, cl] of [...r.claims]) {
  if (!shelterOk(r, cl.x, cl.y)) dropClaim(r, i, 'shelter'); else if (nestRatio(r, i) > 0.5) dropClaim(r, i, 'nest'); } }, 20e3);
function leaveRoom(c) {
  const r = c.room; if (!r) return;
  const tid = c.team; c.team = null; r.players.delete(c.id); c.room = null; if (tid && r.tdat.get(tid)) sendTeam(r, r.tdat.get(tid));
  bc(r, { t: 'pl', id: c.id, name: c.name });
  if (r.host === c.id) { r.host = r.players.size ? [...r.players.keys()][0] : null; if (r.host) { bc(r, { t: 'host', id: r.host }); const h = r.players.get(r.host); if (h && r.wz.length) h.json({ t: 'wz', list: r.wz }); } }
  if (!r.players.size) { settleWz(r); r.settleT = Date.now(); dirty = true; }
  r.last = Date.now();
  if (!r.players.size) r.empty = Date.now();
}
// oyuncu konumlarını saniyede 10 kez yay
setInterval(() => {
  for (const r of rooms.values()) { if (!r.players.size) continue; const q = [], full = (r.psN = ((r.psN || 0) + 1) % 20) === 0;
    for (const p of r.players.values()) { const s = p.st; if (!s) continue;
      const e = [p.id, s.x, s.y, Math.round(s.a * 100), Math.round(s.w * 10), s.mv | (s.run << 1) | (s.sw << 2) | (s.alive << 3), s.it || 0, s.hp], k = e.join(',');
      if (!full && k === p.psK) continue; p.psK = k; q.push(e); }
    if (q.length) bc(r, { t: 'ps', q }, null, true); }
}, 100);
// yerdeki eşyalar 60 dakika sonra kaybolur
setInterval(() => { const now = Date.now(); for (const r of rooms.values()) for (const [id, g] of r.drops) if (now - g.t > (g.kind === 'body' ? 48 * 3600e3 : 60 * 60e3)) { r.drops.delete(id); dirty = true; bc(r, { t: 'gset', id, items: [] }); } }, 60e3);
// temizlik: resmi ek sunucu boş + evsizse 30 dk sonra kapanır; özel oda evsizse 7 gün, evliyse 60 gün girilmezse kapanır
const DAYMS = 864e5;
function sweep() { const now = Date.now(); for (const r of [...rooms.values()]) { if (r.players.size || r.id === 'r1') continue;
  const del = r.priv ? (now - r.last > (r.homes.size ? 60 : 7) * DAYMS) : (!r.homes.size && now - r.empty > 30 * 60e3);
  if (del) { rooms.delete(r.id); dirty = true; } } }
setInterval(sweep, 60e3);
// sunucu boşken: yoldaki akın zombileri temizlenmiş bölgelere geri yerleşir; ayrıca her 30 dakikada bir zombi (günlük akının onda biri) gelip boş kalan bölgeye yerleşir
const SETTLE_MS = 1800e3;
function deficit(r) { return [...r.ninf].filter(([i, v]) => Array.isArray(v) && v[0] < v[1]); }
function settleOne(r) { const d = deficit(r); if (!d.length) return false; const [i, v] = d[(Math.random() * d.length) | 0]; v[0]++; r.ninf.set(i, v); dirty = true; return true; }
function settleWz(r) { for (const z of r.wz || []) if (!settleOne(r)) break; r.wz = []; }
function settleCatch(r) { if (r.players.size) { r.settleT = Date.now(); return; } const k = Math.floor((Date.now() - (r.settleT || Date.now())) / SETTLE_MS); if (k <= 0) return; settleWz(r); for (let i = 0; i < k; i++) if (!settleOne(r)) break; r.settleT += k * SETTLE_MS; dirty = true; }
setInterval(() => { for (const r of rooms.values()) settleCatch(r); }, 60e3);
// bağlantıyı canlı tut
setInterval(() => { const now = Date.now(); for (const c of [...clients.values()]) { if (now - (c.lastRx || 0) > 45e3) { c.close(); continue; } c.send(null, 9); } }, 15e3);
setInterval(saveStore, 10e3);
async function shutdown() { try { dirty = true; await saveStore(); } catch (_) {} process.exit(0); }
process.on('SIGTERM', shutdown); process.on('SIGINT', shutdown);
// beklenmeyen bir hata sunucuyu düşürmesin: logla, çalışmaya devam et
process.on('uncaughtException', e => { console.error('YAKALANMAYAN HATA:', e && e.stack || e); });
process.on('unhandledRejection', e => { console.error('YAKALANMAYAN SÖZ HATASI:', e && e.stack || e); });
(async () => {
  const d = await loadStore();
  if (d && Array.isArray(d.rooms)) for (const x of d.rooms) try {
    // eski sürümde oyuncuların açtığı odalar: evi olan özel odaya dönüşür, evsiz olanlar kapanır
    let id = x.id, priv = !!x.priv;
    if (d.v !== 2 && id !== 'r1' && !/^Sunucu \d+$/.test(x.name || '')) { if (!(x.homes || []).length) continue; priv = true; id = 'p' + newCode(); }
    const r = newRoom(x.name, x.seed, id, priv); if (x.last) r.last = x.last; r.owner = x.owner || null; r.visits = new Map(x.visits || []);
    for (const s of x.structs || []) r.structs.set(s.t + ':' + s.x + ':' + s.y, s);
    for (const g of x.drops || []) r.drops.set(g.id, g);
    for (const [i, uid, name] of x.homes || []) r.homes.set(i, { uid, name });
    for (const d of x.hdoors || []) r.hdoors.set(d[0], d);
    for (const [k, v] of x.stash || []) r.stash.set(k, v);
    for (const k of x.cut || []) r.cut.add(k);
    for (const [i, n] of x.ninf || []) r.ninf.set(i, n);
    for (const [id, mem, e] of x.tdat || []) r.tdat.set(id, { id, m: new Map(mem.map(([k, n, t]) => [k, { n, t }])), exp: d.pe ? ub(e) : Buffer.alloc(EXPB) });
    if (d.pe) for (const [k, e] of x.pexp || []) r.pexp.set(k, ub(e)); // pe yoksa: herkesin haritası bir kez sıfırlanır
    for (const [i, cl] of x.claims || []) r.claims.set(i, cl);
    for (const [o, v] of x.rank || []) r.rank.set(o, v);
    for (const [i, t] of x.lakes || []) r.lakes.set(i, t);
    r.wz = Array.isArray(x.wz) ? x.wz.slice(0, 80) : []; r.settleT = x.settleT || Date.now();
    for (const [i, v] of r.ninf) if (!Array.isArray(v)) r.ninf.set(i, [v, v]);
    if (r.priv && !r.owner) { const f = r.homes.values().next().value; r.owner = f ? f.uid : null; }
    const n = r.priv ? 0 : parseInt(String(r.id).slice(1)); if (n >= nextRoom) nextRoom = n + 1;
    for (const g of r.drops.values()) { const k = parseInt(String(g.id).slice(1)); if (k >= nextId) nextId = k + 1; }
  } catch (e) { console.log('ODA YÜKLENEMEDİ (kayıt yazma kapalı):', x && x.id, e.message); loadFailed = true; }
  if (!rooms.has('r1')) newRoom('Sunucu 1', 20261213, 'r1');
  if (nextRoom < 2) nextRoom = 2;
  dirty = !!(d && (d.v !== 2 || !d.pe)); try { sweep(); } catch (e) { console.log('sweep hatası:', e.message); }
  console.log('Odalar yüklendi:', rooms.size, UP_URL ? '(Upstash)' : '(dosya)');
  srv.listen(PORT, () => console.log('Issız Bölge sunucusu çalışıyor, port ' + PORT));
})();
