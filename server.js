// Survival Island 3D - multiplayer server (static files + WebSocket rooms)
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 16;
const FILES = {
  '/': ['index.html', 'text/html; charset=utf-8'],
  '/index.html': ['index.html', 'text/html; charset=utf-8'],
  '/music.mp3': ['music.mp3', 'audio/mpeg']
};

// Same-origin copies of the 3D libraries (fetched once from public CDNs and cached), so phones whose network blocks CDNs can still play
const CDN = 'https://cdn.jsdelivr.net/npm/three@0.128.0/', UNP = 'https://unpkg.com/three@0.128.0/';
const LIBS = { 'three.min.js': ['https://cdnjs.cloudflare.com/ajax/libs/three.js/r128/three.min.js', CDN + 'build/three.min.js', UNP + 'build/three.min.js'] };
for (const [n, p] of [['CopyShader.js', 'shaders/'], ['LuminosityHighPassShader.js', 'shaders/'], ['EffectComposer.js', 'postprocessing/'], ['MaskPass.js', 'postprocessing/'], ['RenderPass.js', 'postprocessing/'], ['ShaderPass.js', 'postprocessing/'], ['UnrealBloomPass.js', 'postprocessing/']]) LIBS[n] = [CDN + 'examples/js/' + p + n, UNP + 'examples/js/' + p + n];
const libCache = new Map();
async function getLib(name) {
  if (libCache.has(name)) return libCache.get(name);
  for (const u of LIBS[name] || []) {
    try { const r = await fetch(u); if (r.ok) { const b = Buffer.from(await r.arrayBuffer()); if (b.length > 500) { libCache.set(name, b); return b; } } } catch (e) {}
  }
  return null;
}

const server = http.createServer((req, res) => {
  const u = req.url.split('?')[0];
  if (u === '/health') { res.writeHead(200); return res.end('ok'); }
  if (u === '/api/rooms') {
    const list = [];
    for (const [name, R] of rooms) list.push({ room: name, count: R.size, max: MAX_PLAYERS });
    list.sort((a, b) => b.count - a.count || a.room.localeCompare(b.room));
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff' });
    return res.end(JSON.stringify({ rooms: list, max: MAX_PLAYERS }));
  }
  if (u.startsWith('/libs/')) {
    const n = u.slice(6);
    if (!LIBS[n]) { res.writeHead(404); return res.end('Not found'); }
    getLib(n).then((b) => {
      if (!b) { res.writeHead(502); return res.end('library unavailable'); }
      res.writeHead(200, { 'Content-Type': 'text/javascript; charset=utf-8', 'Cache-Control': 'public, max-age=604800', 'X-Content-Type-Options': 'nosniff' });
      res.end(b);
    });
    return;
  }
  const f = FILES[u];
  if (!f) { res.writeHead(404); return res.end('Not found'); }
  fs.readFile(path.join(__dirname, f[0]), (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, { 'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'no-referrer', 'Content-Type': f[1], 'Cache-Control': f[1] === 'audio/mpeg' ? 'public, max-age=86400' : 'no-cache' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 4096 });
const rooms = new Map(); // room name -> Map(id -> ws)
const roomChat = new Map(); // room name -> [{ id, n, t, i }]
const roomShelters = new Map(); // room name -> [{ id, x, y, z, ry, by }]
let nextId = 1;
const ipCount = new Map();

function broadcastRoom(room, payload) {
  const R = rooms.get(room);
  if (!R) return;
  const raw = JSON.stringify(payload);
  for (const ws of R.values()) if (ws.readyState === 1) ws.send(raw);
}

const num = (v, lim = 5000) => (typeof v === 'number' && isFinite(v) ? Math.max(-lim, Math.min(lim, v)) : undefined);
function clean(d) {
  const o = {};
  if (!d || typeof d !== 'object') return o;
  if (typeof d.n === 'string') o.n = d.n.slice(0, 12);
  if (typeof d.w === 'string') o.w = d.w.slice(0, 8);
  for (const k of ['x', 'z', 'y', 'r', 'c', 'b']) { const v = num(d[k]); if (v !== undefined) o[k] = v; }
  if (d.a === 0 || d.a === 1) o.a = d.a;
  if (d.ch && typeof d.ch === 'object' && num(d.ch.i, 1e15) !== undefined && typeof d.ch.t === 'string') o.ch = { i: d.ch.i, t: d.ch.t.slice(0, 120) };
  if (d.sh && typeof d.sh === 'object' && num(d.sh.i, 1e15) !== undefined) {
    o.sh = { i: d.sh.i, r: num(d.sh.r) || 0, x: num(d.sh.x) || 0, y: num(d.sh.y) || 0, z: num(d.sh.z) || 0 };
  }
  return o;
}

wss.on('connection', (ws, req) => {
  const url = new URL(req.url, 'http://localhost');
  const room = (url.searchParams.get('room') || 'public').replace(/[^\w-]/g, '').slice(0, 20) || 'public';
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  if ((ipCount.get(ip) || 0) >= 8 || (!rooms.has(room) && rooms.size >= 200)) return ws.close();
  ipCount.set(ip, (ipCount.get(ip) || 0) + 1);
  ws.on('close', () => { const c = (ipCount.get(ip) || 1) - 1; if (c <= 0) ipCount.delete(ip); else ipCount.set(ip, c); });
  if (!rooms.has(room)) rooms.set(room, new Map());
  if (!roomChat.has(room)) roomChat.set(room, []);
  if (!roomShelters.has(room)) roomShelters.set(room, []);
  const R = rooms.get(room);
  const chatHist = roomChat.get(room);
  const shelList = roomShelters.get(room);
  if (R.size >= MAX_PLAYERS) { ws.send(JSON.stringify({ t: 'full', room })); return ws.close(); }

  const id = 'p' + nextId++;
  ws.id = id; ws.room = room; ws.state = {}; ws.alive = true; ws.count = 0; ws.announced = false;
  R.set(id, ws);
  ws.send(JSON.stringify({ t: 'hello', id, room, max: MAX_PLAYERS, count: R.size, chat: chatHist.slice(-12), shelters: shelList }));
  console.log(`+ ${id} joined "${room}" (${R.size} players)`);

  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', (raw) => {
    if (++ws.count > 60) return; // simple flood guard (reset every second)
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m) return;
    if (m.t === 'p') {
      const st = clean(m.d);
      if (st.ch && (!ws.state.ch || st.ch.i !== ws.state.ch.i)) { // chat rate limit: 1 message / 0.8 s
        const now = Date.now();
        if (now - (ws.lastChat || 0) < 800) { if (ws.state.ch) st.ch = ws.state.ch; else delete st.ch; }
        else {
          ws.lastChat = now;
          chatHist.push({ id, n: st.n || ws.state.n || 'Player', t: st.ch.t, i: st.ch.i });
          if (chatHist.length > 20) chatHist.shift();
        }
      }
      if (!ws.announced && st.n) {
        ws.announced = true;
        broadcastRoom(room, { t: 'ev', k: 'join', id, n: st.n });
      }
      ws.state = st;
    } else if (m.t === 'build') {
      const x = num(m.x, 1200), y = num(m.y, 120), z = num(m.z, 1200), ry = num(m.ry, 10);
      if (x === undefined || y === undefined || z === undefined || ry === undefined) return;
      const now = Date.now();
      if (now - (ws.lastBuild || 0) < 1000) return;
      ws.lastBuild = now;
      if (shelList.some(s => Math.hypot(s.x - x, s.z - z) < 2.5)) return;
      const sh = { id: 'sh' + now + '_' + id, x: +x.toFixed(1), y: +y.toFixed(2), z: +z.toFixed(1), ry: +ry.toFixed(3), by: ws.state.n || 'Player' };
      shelList.push(sh);
      if (shelList.length > 40) shelList.shift();
      broadcastRoom(room, { t: 'ev', k: 'build', sh });
    } else if (m.t === 'emote' && typeof m.e === 'string') {
      const now = Date.now();
      if (now - (ws.lastEmote || 0) < 900) return;
      ws.lastEmote = now;
      const allowed = ['Wave', 'Help!', 'Build here', 'Sail!', 'Bermuda!', 'Fish here', 'Loot!', 'Follow me', 'Danger!'];
      const e = allowed.includes(m.e) ? m.e : '';
      if (!e) return;
      broadcastRoom(room, { t: 'ev', k: 'emote', id, n: ws.state.n || 'Player', e });
    } else if (m.t === 'flare') {
      const x = num(m.x, 1200), y = num(m.y, 200), z = num(m.z, 1200);
      if (x === undefined || y === undefined || z === undefined) return;
      const now = Date.now();
      if (now - (ws.lastFlare || 0) < 2500) return;
      ws.lastFlare = now;
      broadcastRoom(room, { t: 'ev', k: 'flare', id, n: ws.state.n || 'Player', x: +x.toFixed(1), y: +y.toFixed(1), z: +z.toFixed(1) });
    }
  });
  ws.on('close', () => {
    R.delete(id);
    if (ws.announced) broadcastRoom(room, { t: 'ev', k: 'leave', id, n: ws.state.n || 'Player' });
    if (!R.size) { rooms.delete(room); roomChat.delete(room); roomShelters.delete(room); }
    console.log(`- ${id} left "${room}"`);
  });
  ws.on('error', () => {});
});

// broadcast snapshots 20x per second
setInterval(() => {
  for (const R of rooms.values()) {
    const peers = [];
    for (const [id, ws] of R) peers.push({ id, p: ws.state });
    const msg = JSON.stringify({ t: 's', peers });
    for (const ws of R.values()) if (ws.readyState === 1) ws.send(msg);
  }
}, 50);
setInterval(() => { for (const R of rooms.values()) for (const ws of R.values()) ws.count = 0; }, 1000);
// drop dead connections
setInterval(() => {
  for (const R of rooms.values()) for (const ws of R.values()) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false; try { ws.ping(); } catch {}
  }
}, 30000);

server.listen(PORT, '0.0.0.0', () => {
  Object.keys(LIBS).forEach((n) => getLib(n));
  console.log(`Survival Island 3D server running: http://0.0.0.0:${PORT}`);
});
