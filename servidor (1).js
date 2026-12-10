// Servidor de matchmaking do TD PvP. Sem dependencias: so Node 18+.
//   node servidor.js            (porta = $PORT ou 8080)
// Pareia dois jogadores que pediram o mesmo numero de vidas e repassa as mensagens entre eles.
const http = require('http');
const crypto = require('crypto');

const PORTA = process.env.PORT || 8080;
const VIDAS_VALIDAS = [20, 40, 60, 120];
const MAX_PAYLOAD = 64 * 1024;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

const filas = {};          // vidas -> [socket]
const salas = {};          // codigo da sala privada -> { sock, vidas }
let online = 0;

const servidor = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
  res.end(JSON.stringify({ ok: true, online: online, esperando: Object.values(filas).reduce((a, f) => a + f.length, 0) }));
});

function enviar(sock, obj) {
  if (!sock || sock.destroyed || !sock.writable) return;
  const dados = Buffer.from(JSON.stringify(obj));
  let cab;
  if (dados.length < 126) cab = Buffer.from([0x81, dados.length]);
  else if (dados.length < 65536) { cab = Buffer.alloc(4); cab[0] = 0x81; cab[1] = 126; cab.writeUInt16BE(dados.length, 2); }
  else { cab = Buffer.alloc(10); cab[0] = 0x81; cab[1] = 127; cab.writeBigUInt64BE(BigInt(dados.length), 2); }
  sock.write(Buffer.concat([cab, dados]));
}

function sairDaFila(sock) {
  if (sock.fila !== undefined) {
    const f = filas[sock.fila] || [];
    const i = f.indexOf(sock);
    if (i > -1) f.splice(i, 1);
    sock.fila = undefined;
  }
}

function sairDaSala(sock) {
  if (sock.sala && salas[sock.sala] && salas[sock.sala].sock === sock) delete salas[sock.sala];
  sock.sala = undefined;
}

function desconectar(sock) {
  if (sock.fechado) return;
  sock.fechado = true;
  online--;
  sairDaFila(sock);
  sairDaSala(sock);
  if (sock.par) {
    enviar(sock.par, { t: 'saiu' });
    sock.par.par = null;
    sock.par = null;
  }
  sock.destroy();
}

function tratar(sock, msg) {
  if (msg.t === 'buscar') {
    if (sock.par) return;
    sairDaFila(sock);
    const vidas = VIDAS_VALIDAS.indexOf(msg.vidas) > -1 ? msg.vidas : 20;
    const f = filas[vidas] = filas[vidas] || [];
    const outro = f.shift();
    if (outro && !outro.fechado) {
      outro.fila = undefined;
      sock.par = outro; outro.par = sock;
      enviar(outro, { t: 'pareado', lado: 'a', vidas: vidas });
      enviar(sock, { t: 'pareado', lado: 'b', vidas: vidas });
    } else {
      sock.fila = vidas;
      f.push(sock);
      enviar(sock, { t: 'espera' });
    }
  } else if (msg.t === 'sala') {
    // sala privada (amigos): quem chega primeiro espera, o segundo com o mesmo codigo entra
    if (sock.par) return;
    const id = String(msg.id || '').toUpperCase();
    if (!/^[A-Z0-9]{4,12}$/.test(id)) return;
    sairDaFila(sock); sairDaSala(sock);
    const sala = salas[id];
    if (sala && !sala.sock.fechado && sala.sock !== sock) {
      delete salas[id];
      const host = sala.sock;
      host.sala = undefined;
      sock.par = host; host.par = sock;
      enviar(host, { t: 'pareado', lado: 'a', vidas: sala.vidas });
      enviar(sock, { t: 'pareado', lado: 'b', vidas: sala.vidas });
    } else {
      const vidas = VIDAS_VALIDAS.indexOf(msg.vidas) > -1 ? msg.vidas : 20;
      salas[id] = { sock: sock, vidas: vidas };
      sock.sala = id;
      enviar(sock, { t: 'espera' });
    }
  } else if (msg.t === 'cancelar') {
    sairDaFila(sock);
    sairDaSala(sock);
  } else if (msg.t === 'msg' && sock.par) {
    enviar(sock.par, { t: 'msg', d: msg.d });
  }
}

servidor.on('upgrade', (req, sock) => {
  const chave = req.headers['sec-websocket-key'];
  if (!chave) { sock.destroy(); return; }
  const aceite = crypto.createHash('sha1').update(chave + GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + aceite + '\r\n\r\n');
  online++;
  sock.setNoDelay(true);
  sock.buf = Buffer.alloc(0);
  sock.on('error', () => desconectar(sock));
  sock.on('close', () => desconectar(sock));
  sock.on('data', (d) => {
    sock.buf = Buffer.concat([sock.buf, d]);
    while (sock.buf.length >= 2) {
      const b = sock.buf;
      const op = b[0] & 0x0f;
      let len = b[1] & 0x7f, pos = 2;
      if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); pos = 4; }
      else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); pos = 10; }
      if (len > MAX_PAYLOAD) { desconectar(sock); return; }
      const mascarado = (b[1] & 0x80) !== 0;
      if (b.length < pos + (mascarado ? 4 : 0) + len) return;
      let payload = b.slice(pos + (mascarado ? 4 : 0), pos + (mascarado ? 4 : 0) + len);
      if (mascarado) {
        const m = b.slice(pos, pos + 4);
        payload = Buffer.from(payload.map((x, i) => x ^ m[i % 4]));
      }
      sock.buf = b.slice(pos + (mascarado ? 4 : 0) + len);
      if (op === 0x8) { desconectar(sock); return; }
      if (op === 0x9) { const pong = Buffer.concat([Buffer.from([0x8a, payload.length]), payload]); if (payload.length < 126) sock.write(pong); continue; }
      if (op === 0x1) {
        try { tratar(sock, JSON.parse(payload.toString('utf8'))); } catch (e) {}
      }
    }
  });
});

servidor.listen(PORTA, () => console.log('Matchmaking TD ouvindo na porta ' + PORTA));
