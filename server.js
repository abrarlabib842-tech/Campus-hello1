// Campus Hello: anonymous 1-to-1 chat for university students.
// No accounts, no chat history. Only reported chats (last 50 messages) are saved to reports.jsonl.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const SALT = process.env.SALT || 'change-this-secret';       // used to scramble IPs, never stored raw
const ACCESS_CODE = process.env.ACCESS_CODE || '';           // optional shared code your student body gets
const MIN = +process.env.BATCH_MIN || 1, MAX = +process.env.BATCH_MAX || 70;
const REPORTS_FILE = path.join(__dirname, 'reports.jsonl');

// ---------- tiny web server ----------
const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/health') { res.writeHead(200); return res.end('ok'); }
  if (url !== '/') { res.writeHead(404); return res.end('Not found'); }
  fs.readFile(path.join(__dirname, 'index.html'), (e, d) => {
    if (e) { res.writeHead(500); return res.end('Error'); }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
    res.end(d);
  });
});

// ---------- state (in memory) ----------
const wss = new WebSocketServer({ server, maxPayload: 4096 });
const clients = new Set();
let waiting = [];
const bans = new Map();        // ipHash -> until (ms)
const strikes = new Map();     // ipHash -> report timestamps
const pairBlocks = new Map();  // "a|b" -> until (ms)
const authFails = new Map();   // ipHash -> count

const hash = ip => crypto.createHmac('sha256', SALT).update(String(ip)).digest('hex').slice(0, 16);
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const pairKey = (a, b) => [a, b].sort().join('|');
const broadcastOnline = () => clients.forEach(c => send(c, { t: 'online', n: clients.size }));

// Contact details, links and social handles are never delivered.
function risky(text) {
  const digits = text.replace(/[\s.\-()]/g, '');
  return /\d{9,}/.test(digits) || /https?:\/\/|www\.|\.com|\.net|\.xyz/i.test(text) ||
    /@\w{3,}/.test(text) || /(whatsapp|telegram|insta|facebook|snap|messenger)\w*\s*[:@]/i.test(text);
}

function ban(ws, ms, reason) {
  bans.set(ws.h, Date.now() + ms);
  send(ws, { t: 'banned', reason, until: Date.now() + ms });
  ws.close();
}

function compatible(a, b) {
  if (a === b || a.peer || b.peer) return false;
  if ((bans.get(a.h) || 0) > Date.now() || (bans.get(b.h) || 0) > Date.now()) return false;
  if ((pairBlocks.get(pairKey(a.h, b.h)) || 0) > Date.now()) return false;
  if ((a.sb || b.sb) && a.batch !== b.batch) return false;
  return true;
}

function findMatch(ws) {
  let best = null, bestScore = -1;
  for (const o of waiting) {
    if (!compatible(ws, o)) continue;
    const score = o.interests.filter(i => ws.interests.includes(i)).length;
    if (score > bestScore) { best = o; bestScore = score; }
  }
  if (!best) { if (!waiting.includes(ws)) waiting.push(ws); send(ws, { t: 'waiting' }); return; }
  waiting = waiting.filter(x => x !== best && x !== ws);
  const shared = best.interests.filter(i => ws.interests.includes(i));
  const chat = { log: [] };
  ws.peer = best; best.peer = ws; ws.chat = best.chat = chat; ws.side = 'A'; best.side = 'B';
  const ice = Math.floor(Math.random() * 1000);
  send(ws, { t: 'matched', shared, ice });
  send(best, { t: 'matched', shared, ice });
}

function leaveChat(ws, notify = true) {
  waiting = waiting.filter(x => x !== ws);
  const p = ws.peer;
  if (p) { p.peer = null; p.chat = null; if (notify) send(p, { t: 'left' }); }
  ws.peer = null; ws.chat = null;
}

function saveReport(reporter, reason) {
  const rec = {
    at: new Date().toISOString(), reason,
    reporter: reporter.h, reported: reporter.peer.h,
    messages: reporter.chat.log.slice(-50)
  };
  fs.appendFile(REPORTS_FILE, JSON.stringify(rec) + '\n', () => {});
  console.log('REPORT ' + JSON.stringify(rec));   // also visible in your host's Logs page
}

// ---------- connections ----------
wss.on('connection', (ws, req) => {
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  ws.h = hash(ip); ws.authed = false; ws.peer = null; ws.last = 0; ws.warns = 0; ws.alive = true;
  ws.interests = []; ws.sb = false; ws.batch = null;
  if ((bans.get(ws.h) || 0) > Date.now()) {
    send(ws, { t: 'banned', reason: 'Earlier reports', until: bans.get(ws.h) });
    return ws.close();
  }
  clients.add(ws); broadcastOnline();
  send(ws, { t: 'hello', needCode: !!ACCESS_CODE, min: MIN, max: MAX });
  ws.on('pong', () => { ws.alive = true; });

  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m.t !== 'string') return;

    if (m.t === 'auth') {
      const b = parseInt(m.batch, 10);
      if (!(b >= MIN && b <= MAX) || (ACCESS_CODE && m.code !== ACCESS_CODE)) {
        const n = (authFails.get(ws.h) || 0) + 1; authFails.set(ws.h, n);
        send(ws, { t: 'denied', reason: 'Batch number or access code is not valid.' });
        if (n >= 8) ban(ws, 10 * 60e3, 'Too many wrong tries');
        return;
      }
      ws.authed = true; ws.batch = b; return send(ws, { t: 'ready' });
    }
    if (!ws.authed) return;

    if (m.t === 'find') {
      if (ws.peer) return;
      ws.interests = (Array.isArray(m.interests) ? m.interests : []).slice(0, 6).map(x => String(x).slice(0, 20));
      ws.sb = !!m.sameBatch;
      return findMatch(ws);
    }
    if (m.t === 'next' || m.t === 'end') { leaveChat(ws); return send(ws, { t: 'idle' }); }

    if (m.t === 'typing') { if (ws.peer) send(ws.peer, { t: 'typing' }); return; }

    if (m.t === 'msg') {
      if (!ws.peer) return;
      const text = String(m.text || '').trim().slice(0, 500);
      if (!text) return;
      const now = Date.now();
      if (now - ws.last < 400) return send(ws, { t: 'note', text: 'Slow down a little.' });
      ws.last = now;
      if (risky(text)) {
        ws.warns++;
        send(ws, { t: 'blocked', text: 'Not sent: phone numbers, links and contact details are not allowed.' });
        if (ws.warns >= 4) ban(ws, 24 * 3600e3, 'Repeated contact details');
        return;
      }
      ws.chat.log.push({ from: ws.side, text, at: now });
      if (ws.chat.log.length > 50) ws.chat.log.shift();   // memory only, dropped when chat ends
      return send(ws.peer, { t: 'msg', text });
    }

    if (m.t === 'report') {
      if (!ws.peer) return;
      const reason = ['abuse', 'spam', 'underage', 'other'].includes(m.reason) ? m.reason : 'other';
      const target = ws.peer;
      saveReport(ws, reason);
      pairBlocks.set(pairKey(ws.h, target.h), Date.now() + 365 * 24 * 3600e3);
      const list = (strikes.get(target.h) || []).filter(x => x > Date.now() - 24 * 3600e3);
      list.push(Date.now()); strikes.set(target.h, list);
      if (list.length >= 3) ban(target, 24 * 3600e3, 'Several reports from other students');
      leaveChat(ws, false);
      if (target.readyState === 1 && !target.peer) send(target, { t: 'left' });
      return send(ws, { t: 'reported' });
    }
  });

  ws.on('close', () => { leaveChat(ws); clients.delete(ws); broadcastOnline(); });
});

// drop dead connections
setInterval(() => wss.clients.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false; ws.ping();
}), 30000);

// forget old bans and blocks
setInterval(() => {
  const n = Date.now();
  for (const [k, v] of bans) if (v < n) bans.delete(k);
  for (const [k, v] of pairBlocks) if (v < n) pairBlocks.delete(k);
  authFails.clear();
}, 10 * 60e3);

server.listen(PORT, () => console.log('Campus Hello running on port ' + PORT));
