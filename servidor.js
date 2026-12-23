// ZONA FINAL - servidor online dedicado (Node.js, SEM dependencias)
// Sala por codigo (ZF-XXXX), ate 20 por partida (humanos + bots),
// gas/zona, aviao/paraquedas, tiro, gelo, morte e BOOYAH sincronizados.
// Roda em qualquer hospedagem Node: Render, Railway, Fly.io, VPS...
// Porta: variavel de ambiente PORT (a hospedagem define). Local: 10000.
'use strict';
const http = require('http');
const crypto = require('crypto');

const PORT = parseInt(process.env.PORT || '10000', 10);
const WORLD = 5200;
const MAX_PLAYERS = 20;
const BOT_NAMES = ['RAFA','LUCAS','PEDRO','GABI','THIAGO','MARINA','FELIPE','JULIA','BRUNO','CAIO','LARA','OTAVIO','BIA','RENAN','SOFIA','DIEGO','ALINE','VICTOR','HUGO'];
const SKINS = ['soldado','street','neon','sombra','ouro','samurai','raposa'];
const GELOS = ['gelo_padrao','gelo_cristal','gelo_fogo','gelo_neon','gelo_ouro','gelo_galaxia','gelo_dragao'];
const WEAPONS = {
  pistola: { dano: 14, cadencia: 0.28, alcance: 560, pelotas: 1, dispersao: 0.045 },
  rifle:   { dano: 16, cadencia: 0.13, alcance: 760, pelotas: 1, dispersao: 0.028 },
  smg:     { dano: 10, cadencia: 0.075, alcance: 600, pelotas: 1, dispersao: 0.07 },
  escopeta:{ dano: 11, cadencia: 0.85, alcance: 430, pelotas: 6, dispersao: 0.11 },
};
const ZONE_RADII = [2500, 1750, 1200, 800, 500, 300, 150];
// lugares do mapa (mesmos do jogo) pra espalhar os bots
const PLACES = [
  [1950,950],[3220,1050],[1250,3000],[900,900],[2550,4300],[1500,1750],
  [4650,650],[4300,1950],[3900,3900],[2600,4750],
];

let nextId = 1;
const rooms = new Map(); // codigo -> sala

function clamp(v, a, b) { return Math.max(a, Math.min(b, v)); }
function dist(a, b) { return Math.hypot(a.x - b.x, a.y - b.y); }
function segDist(p, a, b) {
  const abx = b.x - a.x, aby = b.y - a.y;
  const t = clamp(((p.x - a.x) * abx + (p.y - a.y) * aby) / Math.max(0.001, abx * abx + aby * aby), 0, 1);
  return Math.hypot(p.x - (a.x + abx * t), p.y - (a.y + aby * t));
}
function genCode() {
  const letras = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
  let cod;
  do {
    cod = 'ZF-';
    for (let i = 0; i < 4; i++) cod += letras[Math.floor(Math.random() * letras.length)];
  } while (rooms.has(cod));
  return cod;
}
function sanitizeNick(n) {
  n = String(n || 'JOGADOR').replace(/[^\w\- ]/g, '').trim().slice(0, 14);
  return n || 'JOGADOR';
}

// ---------------------------------------------------------------- WebSocket
// Implementacao minima do protocolo (texto, ping/pong, close) pra nao
// precisar instalar nada: `node servidor.js` e pronto.
function wsAccept(req, socket) {
  const key = req.headers['sec-websocket-key'];
  if (!key) { socket.destroy(); return null; }
  const accept = crypto.createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\nConnection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  return new Conn(socket);
}

class Conn {
  constructor(socket) {
    this.socket = socket;
    this.buf = Buffer.alloc(0);
    this.frag = [];
    this.alive = true;
    this.player = null; // entidade humana desta conexao
    this.room = null;
    this.lastStateAt = 0;
    socket.on('data', (d) => this.onData(d));
    socket.on('close', () => this.onClose());
    socket.on('error', () => this.onClose());
  }
  onData(d) {
    this.buf = Buffer.concat([this.buf, d]);
    if (this.buf.length > 262144) { this.socket.destroy(); return; }
    for (;;) {
      const frame = this.readFrame();
      if (!frame) break;
      const { fin, op, payload } = frame;
      if (op === 0x8) { this.close(); return; }
      if (op === 0x9) { this.sendFrame(0xA, payload); continue; }
      if (op === 0xA) { this.alive = true; continue; }
      if (op === 0x1 || op === 0x0) {
        this.frag.push(payload);
        if (fin) {
          const msg = Buffer.concat(this.frag).toString('utf8');
          this.frag = [];
          if (msg.length <= 65536) {
            try { onMessage(this, JSON.parse(msg)); } catch (e) { /* ignora lixo */ }
          }
        }
      }
    }
  }
  readFrame() {
    const b = this.buf;
    if (b.length < 2) return null;
    const fin = (b[0] & 0x80) !== 0;
    const op = b[0] & 0x0f;
    const masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f;
    let off = 2;
    if (len === 126) { if (b.length < off + 2) return null; len = b.readUInt16BE(off); off += 2; }
    else if (len === 127) {
      if (b.length < off + 8) return null;
      len = Number(b.readBigUInt64BE(off)); off += 8;
      if (len > 262144) { this.socket.destroy(); return null; }
    }
    let mask = null;
    if (masked) { if (b.length < off + 4) return null; mask = b.slice(off, off + 4); off += 4; }
    if (b.length < off + len) return null;
    let payload = Buffer.from(b.slice(off, off + len));
    if (mask) for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i % 4];
    this.buf = b.slice(off + len);
    return { fin, op, payload };
  }
  sendFrame(op, payload) {
    if (this.socket.destroyed) return;
    const len = payload.length;
    let head;
    if (len < 126) { head = Buffer.from([0x80 | op, len]); }
    else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | op; head[1] = 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
    try { this.socket.write(Buffer.concat([head, payload])); } catch (e) { /* fechou */ }
  }
  send(obj) { this.sendFrame(0x1, Buffer.from(JSON.stringify(obj), 'utf8')); }
  close() {
    if (this.closed) return;
    this.closed = true;
    try { this.sendFrame(0x8, Buffer.alloc(0)); this.socket.end(); } catch (e) {}
    this.onClose();
  }
  onClose() {
    if (this.dead) return;
    this.dead = true;
    leaveRoom(this, true);
  }
}

// ---------------------------------------------------------------- entidades
function makeHuman(conn, msg) {
  return {
    id: nextId++, conn, bot: false,
    nome: sanitizeNick(msg.nick),
    skin: SKINS.includes(msg.skin) ? msg.skin : 'street',
    gelo_skin: GELOS.includes(msg.gelo) ? msg.gelo : 'gelo_padrao',
    x: WORLD / 2, y: WORLD / 2, aim: 0, walk: 0, arma: '',
    hp: 200, hpMax: 200, vivo: true, abates: 0,
    ar: false, alt: 0, para: false, no_aviao: false,
    cool: 0, kits: 0,
  };
}
function makeBot(i, room) {
  const pl = PLACES[i % PLACES.length];
  const ang = Math.random() * Math.PI * 2;
  const d = 130 + Math.random() * 380;
  const tx = clamp(pl[0] + Math.cos(ang) * d, 140, WORLD - 140);
  const ty = clamp(pl[1] + Math.sin(ang) * d, 140, WORLD - 140);
  // fracao da rota em que pula (perto do ponto de pouso)
  const rota = { x: room.plane.bx - room.plane.ax, y: room.plane.by - room.plane.ay };
  const frac = clamp(((tx - room.plane.ax) * rota.x + (ty - room.plane.ay) * rota.y) /
    Math.max(1, rota.x * rota.x + rota.y * rota.y), 0.04, 0.96);
  return {
    id: nextId++, conn: null, bot: true,
    nome: BOT_NAMES[i % BOT_NAMES.length], skin: 'bot',
    gelo_skin: GELOS[i % GELOS.length],
    x: room.plane.ax, y: room.plane.ay, aim: room.plane.ang, walk: Math.random() * 6,
    arma: ['rifle', 'smg', 'escopeta', 'pistola'][i % 4],
    hp: 100, hpMax: 100, vivo: true, abates: 0,
    ar: false, alt: 0, para: false, no_aviao: true,
    cool: 0.5 + Math.random(), kits: 1,
    tx, ty, puloFrac: frac, alvoX: tx, alvoY: ty, think: Math.random() * 0.3,
    strafe: Math.random() < 0.5 ? -1 : 1, velocidade: 228 + Math.random() * 34,
  };
}
function publicEnt(e) {
  return {
    id: e.id, nome: e.nome, skin: e.skin, gelo_skin: e.gelo_skin, bot: e.bot,
    x: Math.round(e.x), y: Math.round(e.y), aim: +e.aim.toFixed(3),
    hp: Math.max(0, Math.round(e.hp)), hpMax: e.hpMax, vivo: e.vivo,
    arma: e.arma, abates: e.abates, walk: +e.walk.toFixed(2),
    ar: e.ar, alt: Math.round(e.alt), para: e.para, no_aviao: e.no_aviao,
  };
}

// ---------------------------------------------------------------- salas
function broadcast(room, obj, exceto) {
  for (const p of room.humans) {
    if (p.conn && p.conn !== exceto) p.conn.send(obj);
  }
}
function roomInfo(room) {
  return {
    t: 'room', code: room.code, state: room.state, hostId: room.hostId,
    players: room.humans.map(p => ({ id: p.id, nome: p.nome, skin: p.skin })),
  };
}
function createRoom(conn, msg) {
  leaveRoom(conn, false);
  const room = {
    code: genCode(), state: 'lobby', hostId: 0,
    humans: [], bots: [], gelos: [], nextGelo: 1,
    zone: null, plane: null, startedAt: 0, tick: null, snapT: 0,
  };
  rooms.set(room.code, room);
  joinRoom(conn, room, msg);
}
function joinRoom(conn, room, msg) {
  if (room.state === 'playing') {
    conn.send({ t: 'error', msg: 'A partida dessa sala ja comecou. Espere terminar ou crie outra sala.' });
    return;
  }
  if (room.humans.length >= MAX_PLAYERS) {
    conn.send({ t: 'error', msg: 'Sala cheia (20 jogadores).' });
    return;
  }
  leaveRoom(conn, false);
  const p = makeHuman(conn, msg);
  conn.player = p;
  conn.room = room;
  room.humans.push(p);
  if (!room.hostId) room.hostId = p.id;
  conn.send({ t: 'welcome', id: p.id, code: room.code });
  broadcast(room, roomInfo(room));
  console.log(`[sala ${room.code}] ${p.nome} entrou (${room.humans.length} humanos)`);
}
function leaveRoom(conn, desconectou) {
  const room = conn.room;
  const p = conn.player;
  conn.room = null;
  conn.player = null;
  if (!room || !p) return;
  room.humans = room.humans.filter(h => h !== p);
  if (room.state === 'playing' && p.vivo) {
    // saiu no meio: conta como eliminado (nao trava o fim da partida)
    p.vivo = false; p.hp = 0;
    room.dead.push(p);
    broadcast(room, { t: 'death', id: p.id, nome: p.nome, byId: 0, byNome: '', saiu: true });
    checkEnd(room);
  }
  if (room.hostId === p.id) room.hostId = room.humans.length ? room.humans[0].id : 0;
  if (room.humans.length === 0) {
    if (room.tick) clearInterval(room.tick);
    rooms.delete(room.code);
    console.log(`[sala ${room.code}] vazia, fechada`);
  } else {
    broadcast(room, roomInfo(room));
  }
}

function startMatch(room) {
  room.state = 'playing';
  room.gelos = [];
  room.dead = [];
  // rota do aviao: atravessa a ilha perto do centro (igual ao offline)
  const ang = Math.random() * Math.PI * 2;
  const dir = { x: Math.cos(ang), y: Math.sin(ang) };
  const perp = { x: -dir.y, y: dir.x };
  const off = (Math.random() * 2 - 1) * 850;
  const cx = WORLD / 2 + perp.x * off, cy = WORLD / 2 + perp.y * off;
  room.plane = {
    ax: cx - dir.x * 3650, ay: cy - dir.y * 3650,
    bx: cx + dir.x * 3650, by: cy + dir.y * 3650,
    ang, dur: 7300 / 300, // ~24,3s, igual ao offline 2.3
  };
  room.startedAt = Date.now();
  room.zone = {
    x: WORLD / 2, y: WORLD / 2, r: 3650,
    tx: WORLD / 2, ty: WORLD / 2, phase: 0, timer: 35, shrinking: false,
  };
  for (const p of room.humans) {
    p.hp = p.hpMax; p.vivo = true; p.abates = 0; p.arma = '';
    p.x = room.plane.ax; p.y = room.plane.ay; p.aim = ang;
    p.no_aviao = true; p.ar = false; p.alt = 0; p.para = false; p.cool = 0; p.kits = 0;
  }
  room.bots = [];
  const faltam = MAX_PLAYERS - room.humans.length;
  for (let i = 0; i < faltam; i++) room.bots.push(makeBot(i, room));
  broadcast(room, {
    t: 'start', code: room.code, hostId: room.hostId,
    plane: room.plane,
    zone: room.zone,
    ents: allEnts(room).map(publicEnt),
  });
  broadcast(room, roomInfo(room));
  if (room.tick) clearInterval(room.tick);
  room.lastTick = Date.now();
  room.tick = setInterval(() => tickRoom(room), 100);
  console.log(`[sala ${room.code}] partida comecou: ${room.humans.length} humanos + ${room.bots.length} bots`);
}
function allEnts(room) { return room.humans.concat(room.bots, room.dead || []); }
function aliveEnts(room) { return allEnts(room).filter(e => e.vivo); }

function checkEnd(room) {
  if (room.state !== 'playing') return;
  const vivos = aliveEnts(room);
  if (vivos.length <= 1) {
    room.state = 'ended';
    const winner = vivos[0] || null;
    broadcast(room, {
      t: 'end',
      winnerId: winner ? winner.id : 0,
      winnerNome: winner ? winner.nome : '',
    });
    broadcast(room, roomInfo(room));
    console.log(`[sala ${room.code}] fim. BOOYAH: ${winner ? winner.nome : 'ninguem'}`);
    // volta pra lobby da sala depois de 8s (dono pode iniciar de novo)
    setTimeout(() => {
      if (rooms.get(room.code) === room && room.state === 'ended') {
        room.state = 'lobby';
        room.bots = []; room.dead = []; room.gelos = [];
        if (room.tick) { clearInterval(room.tick); room.tick = null; }
        broadcast(room, roomInfo(room));
      }
    }, 8000);
  }
}

function damage(room, alvo, dano, atacante) {
  if (!alvo.vivo || alvo.ar || alvo.no_aviao) return;
  alvo.hp -= dano;
  if (alvo.hp <= 0) {
    alvo.hp = 0; alvo.vivo = false;
    if (atacante && atacante !== alvo) atacante.abates++;
    broadcast(room, {
      t: 'death', id: alvo.id, nome: alvo.nome,
      byId: atacante ? atacante.id : 0,
      byNome: atacante && atacante !== alvo ? atacante.nome : '',
      x: Math.round(alvo.x), y: Math.round(alvo.y),
    });
    checkEnd(room);
  }
}

// tiro: servidor confere alcance, gelo na frente e quem acertou
function shoot(room, atirador, aim, armaNome) {
  const w = WEAPONS[armaNome];
  if (!w || !atirador.vivo || atirador.ar || atirador.no_aviao) return;
  const agora = Date.now() / 1000;
  if (atirador.cool > agora) return;
  atirador.cool = agora + w.cadencia * (atirador.bot ? 1.8 : 0.92);
  atirador.aim = aim;
  atirador.arma = armaNome;
  const ox = atirador.x + Math.cos(aim) * 40;
  const oy = atirador.y + Math.sin(aim) * 40;
  let hitId = 0, hitX = ox + Math.cos(aim) * w.alcance, hitY = oy + Math.sin(aim) * w.alcance;
  for (let pellet = 0; pellet < w.pelotas; pellet++) {
    const ang = aim + (Math.random() * 2 - 1) * w.dispersao * (atirador.bot ? 1.6 : 1);
    const dir = { x: Math.cos(ang), y: Math.sin(ang) };
    let fim = w.alcance, acertou = null, geloHit = null;
    for (let d = 20; d < w.alcance; d += 20) {
      const p = { x: ox + dir.x * d, y: oy + dir.y * d };
      for (const outro of allEnts(room)) {
        if (outro === atirador || !outro.vivo || outro.ar || outro.no_aviao) continue;
        if (dist(p, outro) < 30) { acertou = outro; fim = d; break; }
      }
      if (acertou) break;
      for (const g of room.gelos) {
        const a = { x: g.x - Math.cos(g.ang) * 76, y: g.y - Math.sin(g.ang) * 76 };
        const b = { x: g.x + Math.cos(g.ang) * 76, y: g.y + Math.sin(g.ang) * 76 };
        if (segDist(p, a, b) < 13) { geloHit = g; fim = d; break; }
      }
      if (geloHit) break;
    }
    if (pellet === 0) {
      hitX = ox + dir.x * fim; hitY = oy + dir.y * fim;
      if (acertou) hitId = acertou.id;
    }
    if (acertou) {
      const dano = w.dano * clamp(1.15 - fim / w.alcance * 0.55, 0.45, 1.15);
      damage(room, acertou, dano, atirador);
    } else if (geloHit) {
      geloHit.hp -= w.dano * 1.6;
      if (geloHit.hp <= 0) room.gelos = room.gelos.filter(g => g !== geloHit);
    }
  }
  broadcast(room, {
    t: 'shot', id: atirador.id, arma: armaNome,
    x: Math.round(atirador.x), y: Math.round(atirador.y), aim: +aim.toFixed(3),
    hitId, hitX: Math.round(hitX), hitY: Math.round(hitY),
  });
}

function tickRoom(room) {
  const agora = Date.now();
  const dt = Math.min(0.25, (agora - room.lastTick) / 1000);
  room.lastTick = agora;
  if (room.state !== 'playing') return;
  const tPartida = (agora - room.startedAt) / 1000;
  const planeFrac = clamp(tPartida / room.plane.dur, 0, 1);
  const planePos = {
    x: room.plane.ax + (room.plane.bx - room.plane.ax) * planeFrac,
    y: room.plane.ay + (room.plane.by - room.plane.ay) * planeFrac,
  };

  // bots: pular, descer de paraquedas, lutar, fugir do gas
  for (const b of room.bots) {
    if (!b.vivo) continue;
    if (b.no_aviao) {
      b.x = planePos.x; b.y = planePos.y;
      if (planeFrac >= b.puloFrac || planeFrac >= 0.99) {
        b.no_aviao = false; b.ar = true; b.alt = 100; b.para = false;
      }
      continue;
    }
    if (b.ar) {
      if (!b.para && b.alt <= 32) b.para = true;
      b.alt -= (b.para ? 6.5 : 15) * dt;
      const d = Math.hypot(b.tx - b.x, b.ty - b.y);
      if (d > 24) {
        const sp = clamp(d / Math.max(0.6, b.alt / 7), 60, b.para ? 380 : 560);
        b.x += (b.tx - b.x) / d * sp * dt;
        b.y += (b.ty - b.y) / d * sp * dt;
        b.aim = Math.atan2(b.ty - b.y, b.tx - b.x);
      }
      if (b.alt <= 0) { b.alt = 0; b.ar = false; b.para = false; b.alvoX = b.x; b.alvoY = b.y; }
      continue;
    }
    // no chao: gas machuca
    const z = room.zone;
    if (Math.hypot(b.x - z.x, b.y - z.y) > z.r) {
      damage(room, b, (4 + z.phase * 2.2) * dt, b);
      if (!b.vivo) continue;
    }
    b.think -= dt;
    let inimigo = null, melhorD = 560;
    for (const outro of allEnts(room)) {
      if (outro === b || !outro.vivo || outro.ar || outro.no_aviao) continue;
      const d = dist(b, outro);
      if (d < melhorD) { melhorD = d; inimigo = outro; }
    }
    let mx = 0, my = 0;
    if (inimigo) {
      const d = melhorD;
      const dirx = (inimigo.x - b.x) / Math.max(1, d), diry = (inimigo.y - b.y) / Math.max(1, d);
      b.aim = Math.atan2(inimigo.y - b.y, inimigo.x - b.x);
      if (d > 300) { mx = dirx; my = diry; }
      else if (d < 170) { mx = -dirx * 0.7 - diry * b.strafe * 0.7; my = -diry * 0.7 + dirx * b.strafe * 0.7; }
      else { mx = -diry * b.strafe * 0.85; my = dirx * b.strafe * 0.85; }
      if (Math.random() < 0.012) b.strafe *= -1;
      if (d < 640 && tPartida > room.plane.dur * 0.2) {
        shoot(room, b, b.aim + (Math.random() * 2 - 1) * 0.05, b.arma);
      }
      if (b.hp < 42 && Math.random() < 0.02) {
        placeGelo(room, b, b.x + Math.cos(b.aim) * 66, b.y + Math.sin(b.aim) * 66, b.aim + Math.PI / 2, b.gelo_skin);
      }
    } else {
      if (b.think <= 0) {
        b.think = 1.5 + Math.random() * 2;
        const fora = Math.hypot(b.x - z.x, b.y - z.y) > z.r - 130;
        const ang = Math.random() * Math.PI * 2;
        const rr = (fora ? 0.1 + Math.random() * 0.45 : Math.random() * 0.8) * Math.min(z.r, 2500);
        b.alvoX = clamp(z.tx + Math.cos(ang) * rr, 110, WORLD - 110);
        b.alvoY = clamp(z.ty + Math.sin(ang) * rr, 110, WORLD - 110);
      }
      const d = Math.hypot(b.alvoX - b.x, b.alvoY - b.y);
      if (d > 34) {
        mx = (b.alvoX - b.x) / d; my = (b.alvoY - b.y) / d;
        b.aim = Math.atan2(my, mx);
      }
    }
    const ml = Math.hypot(mx, my);
    if (ml > 0.01) {
      b.x = clamp(b.x + mx / Math.max(1, ml) * b.velocidade * dt, 46, WORLD - 46);
      b.y = clamp(b.y + my / Math.max(1, ml) * b.velocidade * dt, 46, WORLD - 46);
      b.walk += dt * 11;
    }
  }

  // humanos no gas (servidor manda na vida)
  const z = room.zone;
  for (const p of room.humans) {
    if (p.vivo && !p.ar && !p.no_aviao && Math.hypot(p.x - z.x, p.y - z.y) > z.r) {
      damage(room, p, (4 + z.phase * 2.2) * dt, p);
    }
  }

  // zona/gas (mesmas fases do offline; comeca depois da queda)
  if (tPartida > 12) {
    z.timer -= dt;
    if (z.shrinking) {
      const alvoR = ZONE_RADII[Math.min(z.phase, ZONE_RADII.length - 1)];
      const passo = 58 * dt;
      z.r += clamp(alvoR - z.r, -passo, passo);
      const dc = Math.hypot(z.tx - z.x, z.ty - z.y);
      if (dc > 1) {
        const s = Math.min(dc, 36 * dt);
        z.x += (z.tx - z.x) / dc * s;
        z.y += (z.ty - z.y) / dc * s;
      }
      if (Math.abs(z.r - alvoR) < 2) { z.shrinking = false; z.phase++; z.timer = 32; }
    } else if (z.phase < ZONE_RADII.length && z.timer <= 0) {
      z.shrinking = true;
      const novoR = ZONE_RADII[z.phase];
      const maxOff = Math.max(0, z.r - novoR) * 0.55;
      const ang = Math.random() * Math.PI * 2;
      const off = Math.random() * maxOff;
      z.tx = clamp(z.x + Math.cos(ang) * off, novoR * 0.6, WORLD - novoR * 0.6);
      z.ty = clamp(z.y + Math.sin(ang) * off, novoR * 0.6, WORLD - novoR * 0.6);
      broadcast(room, { t: 'feed', txt: 'Gas fechando!' });
    }
  }

  // snapshot 10x por segundo
  room.snapT -= dt;
  if (room.snapT <= 0) {
    room.snapT = 0.1;
    broadcast(room, {
      t: 'snap', code: room.code, state: room.state, hostId: room.hostId,
      tPartida: +tPartida.toFixed(2),
      plane: { x: Math.round(planePos.x), y: Math.round(planePos.y), frac: +planeFrac.toFixed(3) },
      zone: {
        x: Math.round(z.x), y: Math.round(z.y), r: Math.round(z.r),
        tx: Math.round(z.tx), ty: Math.round(z.ty),
        phase: z.phase, timer: Math.max(0, Math.round(z.timer)), shrinking: z.shrinking,
      },
      ents: allEnts(room).map(publicEnt),
      gelos: room.gelos.map(g => ({
        id: g.id, x: Math.round(g.x), y: Math.round(g.y),
        ang: +g.ang.toFixed(3), hp: Math.round(g.hp), skin: g.skin,
      })),
    });
  }
}

function placeGelo(room, dono, x, y, ang, skin) {
  if (!dono.vivo || dono.ar || dono.no_aviao) return;
  room.gelos.push({
    id: room.nextGelo++, x: clamp(x, 60, WORLD - 60), y: clamp(y, 60, WORLD - 60),
    ang, hp: 150, skin: GELOS.includes(skin) ? skin : 'gelo_padrao',
  });
  if (room.gelos.length > 40) room.gelos.shift();
}

// ---------------------------------------------------------------- mensagens
function onMessage(conn, msg) {
  const t = msg.t;
  if (t === 'ping') { conn.send({ t: 'pong' }); return; }
  if (t === 'create') { createRoom(conn, msg); return; }
  if (t === 'join') {
    const cod = String(msg.code || '').trim().toUpperCase();
    const room = rooms.get(cod);
    if (!room) {
      conn.send({ t: 'error', msg: 'Sala ' + cod + ' nao encontrada. Confira o codigo e o servidor.' });
      return;
    }
    joinRoom(conn, room, msg);
    return;
  }
  const room = conn.room;
  const p = conn.player;
  if (!room || !p) return;
  if (t === 'leave') { leaveRoom(conn, false); conn.send({ t: 'left' }); return; }
  if (t === 'start') {
    if (room.hostId !== p.id) {
      conn.send({ t: 'error', msg: 'So o dono da sala pode iniciar a partida.' });
      return;
    }
    if (room.state === 'playing') return;
    startMatch(room);
    return;
  }
  if (room.state !== 'playing') return;
  if (t === 'state') {
    const agora = Date.now();
    if (agora - conn.lastStateAt < 40) return; // no maximo 25x/s
    conn.lastStateAt = agora;
    if (!p.vivo) return;
    // posicao vem do cliente (jogo de amigos, sem anti-cheat pesado),
    // mas limitada ao mapa e a velocidade plausivel entre envios
    const nx = clamp(+msg.x || p.x, 46, WORLD - 46);
    const ny = clamp(+msg.y || p.y, 46, WORLD - 46);
    const salto = Math.hypot(nx - p.x, ny - p.y);
    if (salto < 900 || p.no_aviao || p.ar) { p.x = nx; p.y = ny; }
    p.aim = +msg.aim || 0;
    p.walk = +msg.walk || p.walk;
    if (typeof msg.arma === 'string') p.arma = WEAPONS[msg.arma] ? msg.arma : '';
    p.ar = !!msg.ar; p.para = !!msg.para; p.no_aviao = !!msg.no_aviao;
    p.alt = clamp(+msg.alt || 0, 0, 120);
    return;
  }
  if (t === 'shoot') { shoot(room, p, +msg.aim || p.aim, String(msg.arma || p.arma)); return; }
  if (t === 'gelo') {
    placeGelo(room, p, +msg.x || p.x, +msg.y || p.y, +msg.ang || 0, String(msg.skin || p.gelo_skin));
    return;
  }
  if (t === 'kit') {
    if (p.vivo && !p.ar && !p.no_aviao) p.hp = Math.min(p.hpMax, p.hp + 60);
    return;
  }
}

// ---------------------------------------------------------------- HTTP
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(JSON.stringify({
    jogo: 'ZONA FINAL', servidor: 'online', versao: '2.4',
    salas: rooms.size,
    jogadores: [...rooms.values()].reduce((s, r) => s + r.humans.length, 0),
  }));
});
server.on('upgrade', (req, socket) => { wsAccept(req, socket); });

// ping de manutencao: derruba conexao morta
setInterval(() => {
  for (const room of rooms.values()) {
    for (const p of room.humans) {
      if (!p.conn) continue;
      if (!p.conn.alive) { p.conn.close(); continue; }
      p.conn.alive = false;
      p.conn.sendFrame(0x9, Buffer.alloc(0));
    }
  }
}, 30000);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`ZONA FINAL servidor online na porta ${PORT} (WebSocket + pagina de saude)`);
});
