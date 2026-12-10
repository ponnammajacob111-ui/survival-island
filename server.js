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
let nextId = 1;
const ipCount = new Map();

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
  const R = rooms.get(room);
  if (R.size >= MAX_PLAYERS) { ws.send(JSON.stringify({ t: 'full' })); return ws.close(); }

  const id = 'p' + nextId++;
  ws.id = id; ws.room = room; ws.state = {}; ws.alive = true; ws.count = 0;
  R.set(id, ws);
  ws.send(JSON.stringify({ t: 'hello', id }));
  console.log(`+ ${id} joined "${room}" (${R.size} players)`);

  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', (raw) => {
    if (++ws.count > 60) return; // simple flood guard (reset every second)
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m && m.t === 'p') {
      const st = clean(m.d);
      if (st.ch && (!ws.state.ch || st.ch.i !== ws.state.ch.i)) { // chat rate limit: 1 message / 0.8 s
        const now = Date.now();
        if (now - (ws.lastChat || 0) < 800) { if (ws.state.ch) st.ch = ws.state.ch; else delete st.ch; } else ws.lastChat = now;
      }
      ws.state = st;
    }
  });
  ws.on('close', () => {
    R.delete(id);
    if (!R.size) rooms.delete(room);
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

server.listen(PORT, () => {
  Object.keys(LIBS).forEach((n) => getLib(n));
  console.log(`Survival Island 3D server running: http://localhost:${PORT}`);
});
