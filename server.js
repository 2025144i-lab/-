// 対戦用サーバー: index.html の配信と、全員が入るロビー1つの WebSocket 中継
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PEERS = 32;
const html = () => fs.readFileSync(path.join(__dirname, 'index.html'));

const server = http.createServer((req, res) => {
  if (req.url === '/healthz') { res.end('ok'); return; }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(html());
});

const wss = new WebSocketServer({ server, maxPayload: 8192 });
const peers = new Map(); // id -> { ws, presence }
let seq = 0, timer = null;

function broadcast(obj) {
  const s = JSON.stringify(obj);
  for (const p of peers.values()) if (p.ws.readyState === 1) p.ws.send(s);
}
function schedulePeers() { // 変化をまとめて約10回/秒で配信
  if (timer) return;
  timer = setTimeout(() => {
    timer = null;
    broadcast({ t: 'peers', p: [...peers].map(([id, p]) => ({ id, presence: p.presence })) });
  }, 100);
}

wss.on('connection', (ws) => {
  if (peers.size >= MAX_PEERS) { ws.close(); return; }
  const id = 'p' + (++seq).toString(36) + Math.random().toString(36).slice(2, 6);
  peers.set(id, { ws, presence: {} });
  ws.send(JSON.stringify({ t: 'hello', id }));
  schedulePeers();

  let count = 0;
  const reset = setInterval(() => { count = 0; }, 1000);

  ws.on('message', (raw) => {
    if (++count > 80) return; // 簡易レート制限
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (m.t === 'presence' && m.d && typeof m.d === 'object' && !Array.isArray(m.d)) {
      peers.get(id).presence = m.d;
      schedulePeers();
    } else if (m.t === 'emit' && /^[a-z][a-z0-9_.-]{0,47}$/.test(m.topic || '')) {
      broadcast({ t: 'msg', topic: m.topic, data: m.data, from: id });
    }
  });
  ws.on('close', () => { clearInterval(reset); peers.delete(id); schedulePeers(); });
});

server.listen(PORT, () => console.log('listening on ' + PORT));
