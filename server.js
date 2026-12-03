'use strict';
// Servidor multiplayer de "Sobrenatural: A Caçada"
// WebSocket (RFC 6455) implementado em Node puro: sem dependências, sem npm install.
// Uso: node server.js   (PORT=8080 por padrão)

const http = require('http');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT || '8080', 10);
const MAX_PLAYERS = 4;
const MAX_ROOMS = parseInt(process.env.MAX_ROOMS || '2000', 10);
const MAX_CONN_PER_IP = parseInt(process.env.MAX_CONN_PER_IP || '30', 10);
const MAX_PAYLOAD = 32 * 1024;           // bytes por mensagem
const GRACE_MS = parseInt(process.env.GRACE_MS || '45000', 10);              // tempo para o jogador reconectar e manter a vaga
const IDLE_TIMEOUT_MS = 40 * 1000;       // sem nenhum dado -> derruba o socket
const PING_EVERY_MS = 15 * 1000;
const ROOM_IDLE_MS = 15 * 60 * 1000;
const RATE_BURST = 160;                  // mensagens
const RATE_PER_SEC = 90;                 // reposição
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

// tipos de relay que só o host pode enviar
const HOST_ONLY = new Set(['en', 'gfx', 'kill', 'pk', 'done', 'hurt', 'snd']);
// tipos de relay permitidos para qualquer jogador
const ANY_KIND = new Set(['s', 'f', 'dmg', 'ev']);

const rooms = new Map();
const ipCount = new Map();
let nextConn = 1;

function log(...a) { if (!process.env.QUIET) console.log(new Date().toISOString(), ...a); }

// ------------------------------------------------------------------ WebSocket
function acceptKey(key) { return crypto.createHash('sha1').update(key + GUID).digest('base64'); }

class Conn {
  constructor(socket, ip) {
    this.id = nextConn++;
    this.socket = socket;
    this.ip = ip;
    this.buf = Buffer.alloc(0);
    this.frag = [];
    this.fragLen = 0;
    this.alive = true;
    this.lastRx = Date.now();
    this.tokens = RATE_BURST;
    this.tokT = Date.now();
    this.player = null;  // {room, id}
    this.onmsg = null;
    this.onclose = null;
  }
  feed(chunk) {
    this.lastRx = Date.now();
    this.buf = this.buf.length ? Buffer.concat([this.buf, chunk]) : chunk;
    while (this.alive) {
      const b = this.buf;
      if (b.length < 2) return;
      const fin = (b[0] & 0x80) !== 0;
      const op = b[0] & 0x0f;
      const masked = (b[1] & 0x80) !== 0;
      let len = b[1] & 0x7f;
      let off = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) return; const hi = b.readUInt32BE(2); if (hi) return this.close(1009); len = b.readUInt32BE(6); off = 10; }
      if (!masked) return this.close(1002);       // cliente sempre mascara
      if (len > MAX_PAYLOAD || this.fragLen + len > MAX_PAYLOAD) return this.close(1009);
      if (b.length < off + 4 + len) return;
      const mask = b.subarray(off, off + 4);
      const data = Buffer.allocUnsafe(len);
      for (let i = 0; i < len; i++) data[i] = b[off + 4 + i] ^ mask[i & 3];
      this.buf = b.subarray(off + 4 + len);
      if (op === 0x8) { this.sendFrame(0x8, data.subarray(0, 2)); return this.destroy(); }
      if (op === 0x9) { this.sendFrame(0xA, data); continue; }
      if (op === 0xA) continue;
      if (op === 0x0 || op === 0x1 || op === 0x2) {
        if (op !== 0x0 && this.frag.length) return this.close(1002);
        this.frag.push(data); this.fragLen += len;
        if (fin) {
          const whole = this.frag.length === 1 ? this.frag[0] : Buffer.concat(this.frag);
          this.frag = []; this.fragLen = 0;
          if (op !== 0x2 && this.onmsg) this.onmsg(whole.toString('utf8'));
        }
      } else return this.close(1002);
    }
  }
  allow() {
    const now = Date.now();
    this.tokens = Math.min(RATE_BURST, this.tokens + (now - this.tokT) / 1000 * RATE_PER_SEC);
    this.tokT = now;
    if (this.tokens < 1) return false;
    this.tokens -= 1;
    return true;
  }
  sendFrame(op, payload) {
    if (!this.alive || this.socket.destroyed) return;
    const len = payload.length;
    let head;
    if (len < 126) head = Buffer.from([0x80 | op, len]);
    else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | op; head[1] = 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 127; head.writeUInt32BE(len, 6); }
    // evita acumular buffer em conexões lentas (otimização p/ redes móveis ruins)
    if (op === 0x1 && this.socket.writableLength > 256 * 1024) return;
    this.socket.write(Buffer.concat([head, payload]));
  }
  send(obj) { this.sendFrame(0x1, Buffer.from(typeof obj === 'string' ? obj : JSON.stringify(obj))); }
  close(code = 1000) {
    if (!this.alive) return;
    const p = Buffer.alloc(2); p.writeUInt16BE(code);
    this.sendFrame(0x8, p);
    setTimeout(() => this.destroy(), 200).unref();
  }
  destroy() {
    if (!this.alive) return;
    this.alive = false;
    try { this.socket.destroy(); } catch (_) {}
    if (this.onclose) this.onclose();
  }
}

// ------------------------------------------------------------------ Salas
function genCode() {
  for (let n = 0; n < 50; n++) {
    let c = '';
    for (let i = 0; i < 5; i++) c += CODE_CHARS[crypto.randomInt(CODE_CHARS.length)];
    if (!rooms.has(c)) return c;
  }
  return null;
}
function cleanName(n) {
  n = String(n || '').replace(/[^\p{L}\p{N} _\-]/gu, '').trim().slice(0, 14);
  return n || 'Caçador';
}
function pubPlayers(r) {
  return [...r.players.values()].map(p => ({ id: p.id, name: p.name, on: p.online, sk: p.skin }));
}
function roomInfo(r) {
  return { t: 'pl', code: r.code, host: r.host, playing: r.playing, lv: r.lv, players: pubPlayers(r) };
}
function broadcast(r, obj, exceptId = -1) {
  const s = JSON.stringify(obj);
  for (const p of r.players.values()) if (p.id !== exceptId && p.online && p.conn) p.conn.send(s);
}
function freeId(r) { for (let i = 0; i < MAX_PLAYERS; i++) if (!r.players.has(i)) return i; return -1; }

function removePlayer(r, id, why) {
  const p = r.players.get(id);
  if (!p) return;
  if (p.timer) clearTimeout(p.timer);
  r.players.delete(id);
  if (p.conn) { p.conn.player = null; }
  log('sala', r.code, 'jogador', id, 'saiu', why || '');
  if (r.players.size === 0) { rooms.delete(r.code); log('sala', r.code, 'encerrada'); return; }
  if (r.host === id) {
    // migra o host para o próximo jogador conectado; a partida volta ao lobby
    const nx = [...r.players.values()].find(q => q.online) || [...r.players.values()][0];
    r.host = nx.id; r.playing = false;
    broadcast(r, { t: 'host', host: r.host });
  }
  broadcast(r, roomInfo(r));
}

function attach(r, conn, id) {
  const p = r.players.get(id);
  p.conn = conn; p.online = true;
  if (p.timer) { clearTimeout(p.timer); p.timer = null; }
  conn.player = { room: r, id };
  r.last = Date.now();
}

function handle(conn, raw) {
  if (!conn.allow()) return;
  let m;
  try { m = JSON.parse(raw); } catch (_) { return; }
  if (!m || typeof m.t !== 'string') return;
  const cp = conn.player;
  switch (m.t) {
    case 'p': return conn.send({ t: 'q', c: m.c });
    case 'create': {
      if (cp) return;
      if (rooms.size >= MAX_ROOMS) return conn.send({ t: 'err', m: 'Servidor cheio. Tente mais tarde.' });
      const code = genCode();
      if (!code) return conn.send({ t: 'err', m: 'Não foi possível criar a sala.' });
      const r = { code, players: new Map(), host: 0, playing: false, lv: 0, last: Date.now() };
      rooms.set(code, r);
      const token = crypto.randomBytes(12).toString('hex');
      r.players.set(0, { id: 0, name: cleanName(m.name), skin: (m.sk | 0) & 7, token, conn, online: true, timer: null });
      attach(r, conn, 0);
      log('sala', code, 'criada');
      conn.send({ ...roomInfo(r), t: 'joined', you: 0, token });
      return;
    }
    case 'join': {
      if (cp) return;
      const code = String(m.code || '').toUpperCase().trim();
      const r = rooms.get(code);
      if (!r) return conn.send({ t: 'err', m: 'Sala não encontrada.', c: 'noroom' });
      if (r.playing) return conn.send({ t: 'err', m: 'A partida já começou.', c: 'playing' });
      const id = freeId(r);
      if (id < 0) return conn.send({ t: 'err', m: 'Sala cheia (máx. 4).', c: 'full' });
      const token = crypto.randomBytes(12).toString('hex');
      r.players.set(id, { id, name: cleanName(m.name), skin: (m.sk | 0) & 7, token, conn, online: true, timer: null });
      attach(r, conn, id);
      conn.send({ ...roomInfo(r), t: 'joined', you: id, token });
      broadcast(r, roomInfo(r), id);
      return;
    }
    case 'resume': {
      if (cp) return;
      const r = rooms.get(String(m.code || '').toUpperCase());
      const p = r && r.players.get(m.id | 0);
      if (!p || p.token !== m.token) return conn.send({ t: 'err', m: 'Sessão expirada.', c: 'expired' });
      if (p.conn && p.conn !== conn) { p.conn.player = null; p.conn.destroy(); }   // sessão antiga
      attach(r, conn, p.id);
      // se o host voltou depois de perder o estado do jogo, o cliente pede "lobby" (ver 'end')
      conn.send({ ...roomInfo(r), t: 'joined', you: p.id, token: p.token, resumed: true });
      broadcast(r, roomInfo(r), p.id);
      log('sala', r.code, 'jogador', p.id, 'reconectou');
      return;
    }
    case 'leave': {
      if (!cp) return;
      const { room, id } = cp;
      removePlayer(room, id, 'leave');
      return;
    }
    case 'start': {
      if (!cp || cp.room.host !== cp.id) return;   // pode reiniciar/avançar de fase com a sala já em jogo
      cp.room.playing = true; cp.room.lv = Math.max(0, Math.min(99, m.lv | 0));
      cp.room.seed = (Math.random() * 1e9) | 0;
      broadcast(cp.room, { t: 'start', lv: cp.room.lv, ...{ players: pubPlayers(cp.room) } });
      return;
    }
    case 'end': {
      if (!cp || cp.room.host !== cp.id) return;
      cp.room.playing = false;
      broadcast(cp.room, roomInfo(cp.room));
      return;
    }
    case 'r': {
      if (!cp) return;
      const r = cp.room;
      const k = String(m.k || '');
      const isHost = r.host === cp.id;
      if (HOST_ONLY.has(k) ? !isHost : !ANY_KIND.has(k)) return;
      r.last = Date.now();
      const out = JSON.stringify({ t: 'r', k, f: cp.id, d: m.d });
      if (m.to !== undefined) {
        const tp = r.players.get(m.to | 0);
        if (tp && tp.online && tp.conn) tp.conn.send(out);
      } else {
        for (const p of r.players.values()) if (p.id !== cp.id && p.online && p.conn) p.conn.send(out);
      }
      return;
    }
  }
}

function onClose(conn) {
  const cp = conn.player;
  if (!cp) return;
  const { room, id } = cp;
  const p = room.players.get(id);
  if (!p || p.conn !== conn) return;
  p.online = false; p.conn = null;
  log('sala', room.code, 'jogador', id, 'caiu; aguardando reconexão');
  broadcast(room, roomInfo(room));
  p.timer = setTimeout(() => removePlayer(room, id, 'timeout'), GRACE_MS);
}

// ------------------------------------------------------------------ HTTP
// Qualquer rota HTTP responde 200 (/, /health, /healthz, /ping...). Assim o health check da
// hospedagem nunca falha por causa do caminho configurado (um 404 faz o Render reiniciar o serviço).
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
  if (req.method === 'HEAD') return res.end();
  res.end(JSON.stringify({ ok: true, rooms: rooms.size, uptime: Math.round(process.uptime()) }));
});
// Proxies como o do Render mantêm conexões ociosas por ~60 s; o padrão do Node (5 s) causa quedas/502.
server.keepAliveTimeout = 65 * 1000;
server.headersTimeout = 66 * 1000;
server.on('clientError', (_err, socket) => { try { socket.destroy(); } catch (_) {} });
server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  const ip = (req.headers['x-forwarded-for'] || socket.remoteAddress || '?').toString().split(',')[0].trim();
  if (!key || (req.headers.upgrade || '').toLowerCase() !== 'websocket') { socket.destroy(); return; }
  if ((ipCount.get(ip) || 0) >= MAX_CONN_PER_IP) { socket.end('HTTP/1.1 429 Too Many Requests\r\n\r\n'); return; }
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acceptKey(key) + '\r\n\r\n');
  socket.setNoDelay(true);
  socket.setKeepAlive(true, 20000);
  ipCount.set(ip, (ipCount.get(ip) || 0) + 1);
  const conn = new Conn(socket, ip);
  conn.onmsg = (s) => handle(conn, s);
  conn.onclose = () => {
    ipCount.set(ip, Math.max(0, (ipCount.get(ip) || 1) - 1));
    onClose(conn);
  };
  socket.on('data', (d) => { try { conn.feed(d); } catch (e) { console.error('erro ao processar frame:', e.stack); conn.destroy(); } });
  socket.on('end', () => conn.destroy());     // FIN sem frame de close (app morto, proxy): sockets do http são half-open por padrão
  socket.on('close', () => conn.destroy());
  socket.on('error', () => conn.destroy());
  conn.send({ t: 'hi', v: 1 });
  conns.add(conn);
  socket.on('close', () => conns.delete(conn));
});

const conns = new Set();
setInterval(() => {
  const now = Date.now();
  for (const c of conns) {
    if (now - c.lastRx > IDLE_TIMEOUT_MS) { c.destroy(); continue; }
    c.sendFrame(0x9, Buffer.alloc(0));
  }
  for (const [code, r] of rooms) {
    const anyOn = [...r.players.values()].some(p => p.online);
    if (!anyOn && now - r.last > ROOM_IDLE_MS) { for (const p of r.players.values()) if (p.timer) clearTimeout(p.timer); rooms.delete(code); }
  }
}, PING_EVERY_MS).unref();

if (require.main === module) {
  // Nunca derrubar o processo por um erro isolado de uma conexão.
  process.on('uncaughtException', (e) => console.error('uncaughtException:', e && e.stack || e));
  process.on('unhandledRejection', (e) => console.error('unhandledRejection:', e && e.stack || e));
  server.on('error', (e) => { console.error('Erro no servidor HTTP:', e.message); if (e.code === 'EADDRINUSE') process.exit(1); });
  server.listen(PORT, '0.0.0.0', () => console.log(new Date().toISOString(), 'Servidor Sobrenatural ouvindo em 0.0.0.0:' + PORT, '| node', process.version));
  let bye_ = false;
  const bye = (sig) => {
    if (bye_) return; bye_ = true;
    console.log(new Date().toISOString(), 'Recebi', sig, '(a hospedagem pediu para encerrar); fechando conexões...');
    for (const c of conns) c.close(1001);
    setTimeout(() => process.exit(0), 500);
  };
  process.on('SIGTERM', () => bye('SIGTERM')); process.on('SIGINT', () => bye('SIGINT'));
  // Plano grátis do Render: "dorme" após ~15 min sem tráfego. Um ping periódico na própria URL pública evita isso.
  const ext = process.env.RENDER_EXTERNAL_URL;
  if (ext && process.env.KEEP_AWAKE !== '0') {
    setInterval(() => { fetch(ext + '/health').catch(() => {}); }, 10 * 60 * 1000).unref();
  }
}
module.exports = { server, rooms, GRACE_MS };
