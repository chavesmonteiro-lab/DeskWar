const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PAGINA = path.join(__dirname, 'index.html');

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url !== '/' && url !== '/index.html') { res.writeHead(404); return res.end('Nao encontrado'); }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  fs.createReadStream(PAGINA).pipe(res);
});

const wss = new WebSocketServer({ server, maxPayload: 4096 });
const fila = new Map();   // vidas -> jogador esperando
const salas = new Map();  // codigo -> jogador esperando

const enviar = (ws, m) => { if (ws.readyState === 1) ws.send(JSON.stringify(m)); };

function sairDaEspera(ws) {
  for (const mapa of [fila, salas])
    for (const [chave, outro] of mapa) if (outro === ws) mapa.delete(chave);
}

function desconectar(ws) {
  sairDaEspera(ws);
  const par = ws.par;
  if (par) { ws.par = null; par.par = null; enviar(par, { t: 'saiu' }); }
}

function parear(a, b, vidas) {
  a.par = b; b.par = a;
  enviar(a, { t: 'pareado', vidas });
  enviar(b, { t: 'pareado', vidas });
}

wss.on('connection', (ws) => {
  ws.vivo = true;
  ws.on('pong', () => { ws.vivo = true; });
  ws.on('error', () => {});
  ws.on('close', () => desconectar(ws));
  ws.on('message', (dados) => {
    let m;
    try { m = JSON.parse(dados); } catch (e) { return; }
    if (!m) return;

    if (m.t === 'msg') { if (ws.par) enviar(ws.par, { t: 'msg', d: m.d }); return; }
    if (m.t === 'cancelar') return sairDaEspera(ws);
    if (ws.par) return;

    const vidas = Number(m.vidas) || 20;
    let mapa, chave;
    if (m.t === 'buscar') { mapa = fila; chave = vidas; }
    else if (m.t === 'sala' && typeof m.id === 'string') { mapa = salas; chave = m.id; }
    else return;

    sairDaEspera(ws);
    const outro = mapa.get(chave);
    if (outro && outro.readyState === 1) {
      mapa.delete(chave);
      parear(outro, ws, outro.vidas);
    } else {
      ws.vidas = vidas;
      mapa.set(chave, ws);
    }
  });
});

// Derruba conexoes mortas
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.vivo) { ws.terminate(); continue; }
    ws.vivo = false;
    ws.ping();
  }
}, 30000);

const porta = process.env.PORT || 3000;
server.listen(porta, () => console.log('DeskWar rodando na porta ' + porta));
