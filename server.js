import express from 'express';
import { createServer } from 'http';
import { Server } from 'socket.io';
import cors from 'cors';
import dotenv from 'dotenv';
import { Chess } from 'chess.js';
import crypto from 'crypto';

dotenv.config();
const app = express();
const httpServer = createServer(app);
const allowedOrigins = process.env.ALLOWED_ORIGINS ? process.env.ALLOWED_ORIGINS.split(',').map(o => o.trim()) : '*';

app.use(cors({ origin: allowedOrigins }));
app.use(express.static('public'));

const io = new Server(httpServer, { cors: { origin: allowedOrigins, methods: ["GET", "POST"] }, maxHttpBufferSize: 1e6 });

const Store = {
  players: new Map(), chatHistory: [], queues: { swipe: [], chess: [], ludo: [], snake: [], word: [], rps: [], brawl: [] },
  rooms: new Map(), leaderboard: { swipe: { today: [], week: [], all: [] }, chess: { today: [], week: [], all: [] } }
};

const sanitizeText = (txt, max) => String(txt || '').replace(/[\u0000-\u001F\u007F-\u009F]/g, "").trim().substring(0, max);
const MAX_AVATAR_LEN = 12000; // ~9 KB of base64 — plenty for a 96px JPEG

// Single shape for every profile that leaves the server.
function normProfile(p, statusOverride) {
  if (!p) return { id: 'unknown', userId: 'unknown', name: 'Player', avatar: '🤖', avatarType: 'emoji', gender: 'none', status: 'offline' };
  const avatar = String(p.avatar || '🤖').substring(0, MAX_AVATAR_LEN);
  const isPhoto = p.avatarType === 'photo' || avatar.startsWith('data:image/');
  return {
    id: p.userId || p.id,
    userId: p.userId || p.id,
    name: p.name || 'Player',
    avatar,
    avatarType: isPhoto ? 'photo' : 'emoji',
    gender: p.gender || 'none',
    status: statusOverride || p.status || 'online'
  };
}
const generateRoomCode = () => { const c = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; return Array.from({length:4}, () => c[Math.floor(Math.random()*c.length)]).join(''); };

const getRoomForSocket = (socketId) => { for (const r of Store.rooms.values()) { if (r.players.some(p => p.socketId === socketId)) return r; } return null; };
function broadcastRoster() {
  const seen = new Set();
  const list = [];
  for (const p of Store.players.values()) {
    const n = normProfile(p);
    if (seen.has(n.userId)) continue;
    seen.add(n.userId);
    const room = getRoomForSocket(p.socketId);
    n.status = (room && room.status === 'playing') ? 'in game' : 'online';
    list.push(n);
  }
  io.emit('players:update', list);
}
// GAME CONSTANTS
const DIRS = ['UP', 'DOWN', 'LEFT', 'RIGHT'];
const LUDO_TOTAL = 25;
const SNAKE_TOTAL = 100;
const LADDERS = { 4: 25, 13: 46, 33: 49, 42: 63, 50: 69, 62: 81, 74: 92 };
const SNAKES  = { 27: 5, 40: 3, 43: 18, 54: 31, 66: 45, 76: 58, 89: 53, 99: 41 };
const WORDS = [
  'algorithm', 'labyrinth', 'phenomenon', 'cryptography', 'equilibrium',
  'silhouette', 'kaleidoscope', 'quarantine', 'synchronization', 'catastrophe',
  'fluorescent', 'bureaucracy', 'juxtapose', 'mnemonic', 'rhythm',
  'zephyr', 'avalanche', 'vortex', 'phantom', 'eclipse',
  'nebula', 'quantum', 'cybernetic', 'paradox', 'velocity',
  'obsidian', 'catalyst', 'spectrum', 'infinity', 'horizon',
  'xylophone', 'metamorphosis', 'architecture', 'psychology', 'atmosphere',
  'electricity', 'camouflage', 'hypothesis', 'millennium', 'renaissance'
];
function bucketKey(range) {
  const d = new Date();
  if (range === 'today') return d.toISOString().slice(0, 10);
  if (range === 'week') {
    const start = new Date(d.getFullYear(), 0, 1);
    return `${d.getFullYear()}-W${Math.ceil((((d - start) / 86400000) + start.getDay() + 1) / 7)}`;
  }
  return 'all';
}

function recordSwipeScore(player, score) {
  if (!score) return;
  for (const range of ['today', 'week', 'all']) {
    const arr = Store.leaderboard.swipe[range];
    const key = bucketKey(range);
    let entry = arr.find(e => e.userId === player.userId && e.key === key);
    if (!entry) {
      entry = { userId: player.userId, name: player.name, avatar: player.avatar, avatarType: player.avatarType, gender: player.gender, score: 0, key };
      arr.push(entry);
    }
    entry.score = Math.max(entry.score, score);
    entry.name = player.name;
    arr.sort((a, b) => b.score - a.score);
    if (arr.length > 100) arr.length = 100;
  }
  io.emit('leaderboard:update', Store.leaderboard);
}
io.on('connection', (socket) => {
  socket.on('hello', (profile) => {
    try {
      let { id, name, avatar, avatarType, gender } = profile || {};
      name = sanitizeText(name, 14); 
      if (name.length < 2) name = "Player";
      const avatarStr = String(avatar || '🤖').substring(0, MAX_AVATAR_LEN);
      const type = avatarType === 'photo' || avatarStr.startsWith('data:image/') ? 'photo' : 'emoji';

      Store.players.set(socket.id, {
        socketId: socket.id,
        userId: String(id),
        name, avatar: avatarStr, avatarType: type,
        gender: gender || 'none',
        status: 'online'
      });
      
      socket.emit('chat:history', Store.chatHistory);
      broadcastRoster();
    } catch (e) {}
  });

  // --- GLOBAL CHAT (Send, 5-Min Edit, React, Reply) ---
  socket.on('chat:send', (payload) => {
    const p = Store.players.get(socket.id);
    if (!p) return;
    const rawText = typeof payload === 'string' ? payload : payload?.text;
    const text = sanitizeText(rawText, 200);
    if (!text) return;

    let replyTo = null;
    if (payload && typeof payload === 'object' && payload.replyToId) {
      const target = Store.chatHistory.find(m => m.id === payload.replyToId);
      if (target) {
        replyTo = {
          id: target.id,
          name: target.user.name,
          text: target.text.substring(0, 60)
        };
      }
    }

    const msg = {
      id: crypto.randomUUID(),
      user: normProfile(p),
      text,
      time: Date.now(),
      edited: false,
      replyTo,
      reactions: {}
    };

    Store.chatHistory.push(msg);
    if (Store.chatHistory.length > 50) Store.chatHistory.shift();
    io.emit('chat:message', msg);
  });

  socket.on('chat:edit', ({ id, text }) => {
    const p = Store.players.get(socket.id);
    if (!p) return;
    const msg = Store.chatHistory.find(m => m.id === id);
    if (!msg || msg.user.id !== p.userId) return;

    if (Date.now() - msg.time > 300000) {
      return socket.emit('error:toast', 'Messages can only be edited within 5 minutes.');
    }

    const clean = sanitizeText(text, 200);
    if (!clean) return;
    msg.text = clean;
    msg.edited = true;
    io.emit('chat:updated', msg);
  });

  socket.on('chat:react', ({ id, emoji }) => {
    const p = Store.players.get(socket.id);
    if (!p || !emoji) return;
    const msg = Store.chatHistory.find(m => m.id === id);
    if (!msg) return;

    const cleanEmoji = String(emoji).substring(0, 4);
    if (!msg.reactions[cleanEmoji]) msg.reactions[cleanEmoji] = [];

    const idx = msg.reactions[cleanEmoji].indexOf(p.userId);
    if (idx === -1) msg.reactions[cleanEmoji].push(p.userId);
    else msg.reactions[cleanEmoji].splice(idx, 1);

    if (msg.reactions[cleanEmoji].length === 0) delete msg.reactions[cleanEmoji];
    io.emit('chat:updated', msg);
  });

  // --- ROOM & MATCHMAKING LOGIC ---
  socket.on('room:enter', ({ gameId, mode, code }) => {
    const p = Store.players.get(socket.id); if(!p || !Store.queues[gameId]) return;

    if (mode === 'random') {
      const q = Store.queues[gameId];
      const oppIdx = q.findIndex(x => x.userId !== p.userId);
      if (oppIdx !== -1) {
        const opp = q.splice(oppIdx, 1)[0];
        const roomCode = generateRoomCode();
        Store.rooms.set(roomCode, { id: roomCode, mode: 'random', gameId, players: [], status: 'waiting', createdAt: Date.now() });
        socket.emit('match:found', { room: roomCode, gameId });
        io.to(opp.socketId).emit('match:found', { room: roomCode, gameId });
      } else { 
        q.push({ socketId: socket.id, userId: p.userId }); 
      }
    } else if (mode === 'code') {
      if (code) {
        const room = Store.rooms.get(code.toUpperCase());
        if(!room || room.gameId !== gameId) return socket.emit('error:toast', "Room not found");
        const maxP = ((room.gameId === 'ludo' || room.gameId === 'snake') && room.mode === 'code') ? 4 : 2;
        if(room.players.length >= maxP) return socket.emit('error:toast', "Room is full");
        socket.emit('match:found', { room: room.id, gameId: room.gameId });
      } else {
        const newCode = generateRoomCode();
        Store.rooms.set(newCode, { id: newCode, mode: 'code', type: 'friend', gameId, players: [], status: 'waiting', createdAt: Date.now() });
        socket.emit('room:created', newCode);
      }
    }
  });

  socket.on('match:cancel', () => { 
    Object.values(Store.queues).forEach(q => { 
      const i = q.findIndex(x => x.socketId === socket.id); 
      if(i!==-1) q.splice(i,1); 
    }); 
  });

  socket.on('invite:send', ({ toUserId, gameId }) => {
    const p1 = Store.players.get(socket.id); 
    const p2 = Array.from(Store.players.values()).find(x => x.userId === toUserId);
    if(p2) io.to(p2.socketId).emit('invite:receive', { from: { id: p1.userId, name: p1.name }, gameId, inviteId: p1.userId });
  });
  
  socket.on('invite:accept', ({ fromUserId, gameId }) => {
    const p1 = Array.from(Store.players.values()).find(x => x.userId === fromUserId); 
    if(!p1) return;
    const code = generateRoomCode();
    Store.rooms.set(code, { id: code, type: 'friend', gameId, players: [], status: 'waiting', createdAt: Date.now() });
    socket.emit('match:found', { room: code, gameId }); 
    io.to(p1.socketId).emit('match:found', { room: code, gameId });
  });
  socket.on('game:ready', ({ roomId }) => {
    const p = Store.players.get(socket.id); 
    const room = Store.rooms.get(roomId);
    if(!p || !room || room.status !== 'waiting') return;
    
    socket.join(roomId);
    const maxP = ((room.gameId === 'ludo' || room.gameId === 'snake') && room.mode === 'code') ? 4 : 2;
    let rp = room.players.find(x => x.userId === p.userId);
    if(!rp) { 
      if(room.players.length >= maxP) return; 
      rp = { socketId: socket.id, userId: p.userId, ready: true, profile: { name: p.name, avatar: p.avatar, gender: p.gender, avatarType: p.avatarType } }; 
      room.players.push(rp); 
    }
    else { rp.socketId = socket.id; rp.ready = true; }

    // Handle Ludo (Random 2P & Custom 2-4P)
    if (room.gameId === 'ludo') {
      if (room.mode === 'random' && room.players.length >= 2 && room.players.every(x => x.ready)) {
        startLudoRoom(room);
      } else if (room.mode === 'code') {
        room.players.forEach((pl, idx) => {
          io.to(pl.socketId).emit('ludo:lobby', { count: room.players.length, isHost: idx === 0 });
        });
        if (room.players.length >= 4 && room.players.every(x => x.ready)) startLudoRoom(room);
      }
      return;
    }
    if (room.gameId === 'snake') {
      if (room.mode === 'random' && room.players.length >= 2 && room.players.every(x => x.ready)) {
        startSnakeRoom(room);
      } else if (room.mode === 'code') {
        room.players.forEach((pl, idx) => {
          io.to(pl.socketId).emit('snake:lobby', { count: room.players.length, isHost: idx === 0 });
        });
        if (room.players.length >= 4 && room.players.every(x => x.ready)) startSnakeRoom(room);
      }
      return;
    }

    if(room.players.length === 2 && room.players.every(x => x.ready)) {
      room.status = 'playing';
      const startAt = Date.now() + 3000;
      const profiles = room.players.map(x => ({ userId: x.userId, profile: x.profile }));
      broadcastRoster();
      
      if (room.gameId === 'chess') {
        if(!room.chess) { 
          room.chess = new Chess(); 
          room.players[0].color = 'w'; 
          room.players[1].color = 'b'; 
        }
        profiles.forEach(pr => pr.color = room.players.find(x=>x.userId===pr.userId).color);
        
        room.clocks = room.clocks || { w: 180000, b: 180000 };
        room.lastMoveTime = startAt;
        room.players.forEach(pr => pr.token = crypto.randomUUID());

        room.players.forEach(pl => {
          io.to(pl.socketId).emit('match:start', { 
            startAt, profiles, serverNow: Date.now(), gameId: 'chess', 
            fen: room.chess.fen(), clocks: room.clocks, history: [], 
            matchId: room.id, token: pl.token 
          });
        });

        room.endTimer = setInterval(() => {
          if(room.status !== 'playing') return clearInterval(room.endTimer);
          const elapsed = Date.now() - room.lastMoveTime; const turn = room.chess.turn();
          if(room.clocks[turn] - elapsed <= 0) { room.clocks[turn]=0; endChess(room, turn==='w'?'b':'w', 'timeout'); }
        }, 1000);

      } else if (room.gameId === 'swipe') {
        room.endTime = startAt + 30000;
        room.players.forEach(pl => { 
          pl.score = 0; pl.combo = 0; pl.bestCombo = 0; pl.hits = 0; pl.misses = 0; 
          pl.reactions = []; pl.target = DIRS[Math.floor(Math.random()*4)]; pl.targetIssuedAt = startAt; pl.lockUntil = 0; 
        });
        io.to(room.id).emit('match:start', { startAt, profiles, serverNow: Date.now(), gameId: 'swipe' });
        room.players.forEach(pl => io.to(pl.socketId).emit('game:target', { dir: pl.target }));
        room.endTimer = setTimeout(() => endSwipeMatch(room), 33500);

      } else if (room.gameId === 'snake') {
        room.turn = room.players[0].userId;
        room.afkMisses = { [room.players[0].userId]: 0, [room.players[1].userId]: 0 };
        room.positions = { [room.players[0].userId]: 0, [room.players[1].userId]: 0 };
        io.to(room.id).emit('match:start', { startAt, profiles, serverNow: Date.now(), gameId: 'snake' });
        startTurnTimer(room);

      } else if (room.gameId === 'word') {
        room.scores = { [room.players[0].userId]: 0, [room.players[1].userId]: 0 };
        room.currentWord = WORDS[Math.floor(Math.random()*WORDS.length)];
        io.to(room.id).emit('match:start', { startAt, profiles, serverNow: Date.now(), gameId: 'word' });
        setTimeout(() => { io.to(room.id).emit('word:next', room.currentWord); }, 3000);
        room.endTimer = setTimeout(() => endWord(room), 63000);

      } else if (room.gameId === 'rps') {
        room.scores = { [room.players[0].userId]: 0, [room.players[1].userId]: 0 };
        room.picks = {};
        io.to(room.id).emit('match:start', { startAt, profiles, serverNow: Date.now(), gameId: 'rps' });
      }
    }
  });

  

  socket.on('game:swipe', ({ dir }) => {
    try {
      const room = getRoomForSocket(socket.id);
      if (!room || room.status !== 'playing' || room.gameId !== 'swipe') return;
      const pState = room.players.find(p => p.socketId === socket.id);
      const now = Date.now();
      if (now < pState.lockUntil || now < pState.targetIssuedAt + 60 || now > room.endTime) return;

      if (dir === pState.target) {
        const rt = now - pState.targetIssuedAt; pState.reactions.push(rt); pState.hits++; pState.combo++; pState.bestCombo = Math.max(pState.bestCombo, pState.combo);
        pState.score += 10 + (Math.min(Math.max(0, pState.combo - 1), 10) * 2) + (rt < 400 ? 4 : rt < 700 ? 2 : 0);
        pState.target = DIRS[Math.floor(Math.random() * 4)]; pState.targetIssuedAt = now;
        io.to(pState.socketId).emit('game:target', { dir: pState.target });
      } else {
        pState.misses++; pState.combo = 0; pState.score = Math.max(0, pState.score - 5); pState.lockUntil = now + 250;
      }
      io.to(room.id).emit('game:state', room.players.map(p => ({ userId: p.userId, score: p.score, combo: p.combo })));
    } catch (e) {}
  });

  function startTurnTimer(room) {
    clearTimeout(room.turnTimer);
    room.turnTimer = setTimeout(() => {
      if (room.status !== 'playing') return;
      room.afkMisses[room.turn]++;
      if (room.afkMisses[room.turn] >= 3) {
        const winner = room.players.find(p => p.userId !== room.turn).userId;
        io.to(room.id).emit(`${room.gameId}:state`, { myPos: 0, oppPos: 0, turn: null, winner });
        room.status = 'ended';
        return;
      }
      handleRoll(room, room.turn);
    }, 15000); 
  }
  function startSnakeRoom(room) {
    const colors = room.players.length === 2 ? [0, 2] : room.players.length === 3 ? [0, 1, 2] : [0, 1, 2, 3];
    room.status = 'playing';
    broadcastRoster();
    room.snake = {
      turnIdx: 0,
      sixStreak: 0,
      players: room.players.map((pl, i) => ({
        userId: pl.userId, name: pl.profile?.name || 'Player', color: colors[i], pos: 0, out: false
      }))
    };
    io.to(room.id).emit('match:start', { players: room.snake.players, gameId: 'snake' });
  }

  socket.on('snake:start_custom', () => {
    const room = getRoomForSocket(socket.id);
    if (!room || room.gameId !== 'snake' || room.status === 'playing' || room.players.length < 2) return;
    startSnakeRoom(room);
  });

  socket.on('snake:roll', () => {
    const room = getRoomForSocket(socket.id);
    const p = Store.players.get(socket.id);
    if (!room || !p || !room.snake || room.status !== 'playing') return;
    const S = room.snake;
    const cur = S.players[S.turnIdx];
    if (cur.userId !== p.userId) return;

    const roll = Math.floor(Math.random() * 6) + 1;
    let skipped = false;
    if (roll === 6) {
      S.sixStreak++;
      if (S.sixStreak === 3) { skipped = true; S.sixStreak = 0; }
    } else {
      S.sixStreak = 0;
    }

    if (!skipped && cur.pos + roll <= SNAKE_TOTAL) {
      cur.pos += roll;
      if (LADDERS[cur.pos]) cur.pos = LADDERS[cur.pos];
      else if (SNAKES[cur.pos]) cur.pos = SNAKES[cur.pos];
    }

    const won = cur.pos === SNAKE_TOTAL;
    if (won) room.status = 'ended';

    const movedIdx = S.turnIdx;
    if (!won && (skipped || roll !== 6)) {
      do { S.turnIdx = (S.turnIdx + 1) % S.players.length; } while (S.players[S.turnIdx].out);
    }
    io.to(room.id).emit('snake:rolled', { playerIdx: movedIdx, roll, skipped, nextTurnIdx: S.turnIdx, winnerName: won ? cur.name : null });
  });

  socket.on('snake:resign', () => {
    const room = getRoomForSocket(socket.id);
    const p = Store.players.get(socket.id);
    if (!room || !p || !room.snake || room.status !== 'playing') return;
    const S = room.snake;
    const pl = S.players.find(x => x.userId === p.userId);
    if (!pl || pl.out) return;
    pl.out = true;
    const alive = S.players.filter(x => !x.out);
    if (alive.length <= 1) {
      room.status = 'ended';
      io.to(room.id).emit('snake:player_out', { userId: p.userId, reason: 'resigned', winnerName: alive[0]?.name || 'Opponent' });
    } else {
      if (S.players[S.turnIdx].userId === p.userId) {
        do { S.turnIdx = (S.turnIdx + 1) % S.players.length; } while (S.players[S.turnIdx].out);
      }
      io.to(room.id).emit('snake:player_out', { userId: p.userId, reason: 'resigned', nextTurnIdx: S.turnIdx });
    }
  });

  
  
  socket.on('rps:pick', ({ move }) => {
    const room = getRoomForSocket(socket.id);
    const p = Store.players.get(socket.id);
    if (!room || !p || room.gameId !== 'rps' || room.status !== 'playing') return;
    if (!['rock', 'paper', 'scissors'].includes(move)) return;

    room.picks[p.userId] = move;
    const [p1, p2] = room.players.map(x => x.userId);
    if (room.picks[p1] && room.picks[p2]) {
      const m1 = room.picks[p1], m2 = room.picks[p2];
      if ((m1 === 'rock' && m2 === 'scissors') || (m1 === 'paper' && m2 === 'rock') || (m1 === 'scissors' && m2 === 'paper')) {
        room.scores[p1]++;
      } else if (m1 !== m2) {
        room.scores[p2]++;
      }

      let winner = null;
      if (room.scores[p1] >= 3) winner = p1;
      else if (room.scores[p2] >= 3) winner = p2;
      if (winner) room.status = 'ended';

      io.to(room.id).emit('rps:result', { moves: { ...room.picks }, scores: { ...room.scores }, winner });
      room.picks = {};
    }
  });
  // --- LUDO ONLINE (Random 2P & Custom 2-4P) ---
  function startLudoRoom(room) {
    const colors = room.players.length === 2 ? [0, 2] : room.players.length === 3 ? [0, 1, 2] : [0, 1, 2, 3];
    room.status = 'playing';
    room.ludo = {
      turnIdx: 0,
      dice: 0,
      sixStreak: 0,
      players: room.players.map((pl, i) => ({
        userId: pl.userId, name: pl.profile?.name || 'Player', color: colors[i], tokens: [-1, -1, -1, -1]
      }))
    };
    io.to(room.id).emit('match:start', { players: room.ludo.players, gameId: 'ludo' });
  }

  socket.on('ludo:start_custom', () => {
    const room = getRoomForSocket(socket.id);
    if (!room || room.gameId !== 'ludo' || room.status === 'playing' || room.players.length < 2) return;
    startLudoRoom(room);
  });

  socket.on('ludo:roll', () => {
    const room = getRoomForSocket(socket.id);
    const p = Store.players.get(socket.id);
    if (!room || !p || !room.ludo || room.status !== 'playing') return;
    const L = room.ludo;
    const cur = L.players[L.turnIdx];
    if (cur.userId !== p.userId || L.dice !== 0) return;

    const roll = Math.floor(Math.random() * 6) + 1;
    const movable = [];
    cur.tokens.forEach((s, i) => { if ((s === -1 && roll === 6) || (s >= 0 && s + roll <= 56)) movable.push(i); });

    if (roll === 6) L.sixStreak++; else L.sixStreak = 0;
    const skipped = (L.sixStreak === 3) || movable.length === 0;

    if (skipped) {
      L.sixStreak = 0;
      L.dice = 0;
      io.to(room.id).emit('ludo:rolled', { turnIdx: L.turnIdx, roll, movable: [], skipped: true });
      L.turnIdx = (L.turnIdx + 1) % L.players.length;
      setTimeout(() => io.to(room.id).emit('ludo:moved', { playerIdx: L.turnIdx, tokenIdx: 0, roll: 0, nextTurnIdx: L.turnIdx }), 800);
    } else {
      L.dice = roll;
      io.to(room.id).emit('ludo:rolled', { turnIdx: L.turnIdx, roll, movable, skipped: false });
    }
  });

  socket.on('ludo:move', ({ tokenIdx }) => {
    const room = getRoomForSocket(socket.id);
    const p = Store.players.get(socket.id);
    if (!room || !p || !room.ludo || room.status !== 'playing') return;
    const L = room.ludo;
    const cur = L.players[L.turnIdx];
    if (cur.userId !== p.userId || L.dice === 0) return;

    const roll = L.dice;
    const step = cur.tokens[tokenIdx];
    if (step === -1 && roll !== 6) return;
    if (step >= 0 && step + roll > 56) return;

    const nextStep = step === -1 ? 0 : step + roll;
    cur.tokens[tokenIdx] = nextStep;
    let bonus = (roll === 6 || nextStep === 56);

    const START = [39, 0, 13, 26];
    const SAFE = new Set([0, 8, 13, 21, 26, 34, 39, 47]);
    if (nextStep <= 50) {
      const gIdx = (START[cur.color] + nextStep) % 52;
      if (!SAFE.has(gIdx)) {
        L.players.forEach(opp => {
          if (opp.color === cur.color) return;
          opp.tokens.forEach((os, oti) => {
            if (os >= 0 && os <= 50 && (START[opp.color] + os) % 52 === gIdx) {
              opp.tokens[oti] = -1;
              bonus = true;
            }
          });
        });
      }
      startLudoTurnTimer(room);
    }

    const won = cur.tokens.every(t => t === 56);
    if (won) room.status = 'ended';

    const movedIdx = L.turnIdx;
    L.dice = 0;
    if (!bonus) { L.turnIdx = (L.turnIdx + 1) % L.players.length; L.sixStreak = 0; }
    io.to(room.id).emit('ludo:moved', { playerIdx: movedIdx, tokenIdx, roll, nextTurnIdx: L.turnIdx, winnerName: won ? cur.name : null });
  });
  function startLudoTurnTimer(room) {
    clearTimeout(room.ludoTimer);
    if (!room.ludo || room.status !== 'playing') return;
    room.ludoTimer = setTimeout(() => {
      if (!room.ludo || room.status !== 'playing') return;
      const L = room.ludo;
      const cur = L.players[L.turnIdx];
      cur.misses = (cur.misses || 0) + 1;
      if (cur.misses >= 3) {
        eliminateLudoPlayer(room, cur.userId, 'timed out (offline)');
      } else {
        L.dice = 0; L.sixStreak = 0;
        do { L.turnIdx = (L.turnIdx + 1) % L.players.length; } while (L.players[L.turnIdx].out);
        io.to(room.id).emit('ludo:moved', { playerIdx: L.turnIdx, tokenIdx: 0, roll: 0, nextTurnIdx: L.turnIdx });
        startLudoTurnTimer(room);
      }
    }, 15000);
  }

  function eliminateLudoPlayer(room, userId, reason) {
    if (!room.ludo || room.status !== 'playing') return;
    const L = room.ludo;
    const pl = L.players.find(x => x.userId === userId);
    if (!pl || pl.out) return;
    pl.out = true;

    const alive = L.players.filter(x => !x.out);
    if (alive.length <= 1) {
      room.status = 'ended';
      clearTimeout(room.ludoTimer);
      io.to(room.id).emit('ludo:player_out', { userId, reason, winnerName: alive[0]?.name || 'Opponent' });
    } else {
      if (L.players[L.turnIdx].userId === userId) {
        L.dice = 0; L.sixStreak = 0;
        do { L.turnIdx = (L.turnIdx + 1) % L.players.length; } while (L.players[L.turnIdx].out);
      }
      io.to(room.id).emit('ludo:player_out', { userId, reason, nextTurnIdx: L.turnIdx });
      startLudoTurnTimer(room);
    }
  }

  socket.on('ludo:resign', () => {
    const room = getRoomForSocket(socket.id);
    const p = Store.players.get(socket.id);
    if (room && p && room.gameId === 'ludo') eliminateLudoPlayer(room, p.userId, 'resigned');
  });
  

  socket.on('chess:move', (move) => {
    const room = getRoomForSocket(socket.id); if(!room || room.status !== 'playing' || room.gameId !== 'chess') return;
    const p = room.players.find(x => x.socketId === socket.id); if(!p || p.color !== room.chess.turn()) return;
    try {
      const res = room.chess.move(move);
      if(res) {
        const now = Date.now(); 
        room.clocks[p.color] = Math.max(0, room.clocks[p.color] - (now - room.lastMoveTime)) + 5000;
        room.lastMoveTime = now;
        
        io.to(room.id).emit('chess:state', { 
          fen: room.chess.fen(), 
          clocks: room.clocks, 
          lastMove: {from: res.from, to: res.to},
          history: room.chess.history(),
          lastMoveTime: now
        });
        
        if(room.chess.in_checkmate()) endChess(room, p.color, 'checkmate');
        else if(room.chess.in_draw()) endChess(room, null, 'draw');
      }
    } catch(e) {}
  });

  socket.on('chess:resign', () => {
    const room = getRoomForSocket(socket.id);
    if (!room || room.status !== 'playing' || room.gameId !== 'chess') return;
    const p = room.players.find(x => x.socketId === socket.id);
    if (!p) return;
    const winnerColor = p.color === 'w' ? 'b' : 'w';
    // FIX: p.profile.name instead of p.name
    endChess(room, winnerColor, `${p.profile?.name || 'Opponent'} resigned`);
  });

  socket.on('match:rematch', () => {
    const room = getRoomForSocket(socket.id);
    if (!room || room.status !== 'ended') return;
    const p = room.players.find(x => x.socketId === socket.id);
    if (!p) return;

    if (!room.rematchVotes) room.rematchVotes = new Set();
    room.rematchVotes.add(p.userId);

    if (room.rematchVotes.size >= 2) {
      room.rematchVotes.clear();
      room.status = 'waiting';
      room.chess = null;
      room.clocks = null;
      if (room.players.length === 2) {
        const c0 = room.players[0].color;
        room.players[0].color = room.players[1].color;
        room.players[1].color = c0;
      }
      room.players.forEach(pl => pl.ready = false);
      io.to(room.id).emit('match:rematch_start');
    } else {
      socket.emit('match:rematch_wait');
      const opp = room.players.find(x => x.userId !== p.userId);
      if (opp) io.to(opp.socketId).emit('error:toast', 'Opponent wants a rematch!');
    }

  });

  function endSwipeMatch(room) {
    if (room.status === 'ended') return;
    room.status = 'ended'; clearTimeout(room.endTimer);

    const results = room.players.map(p => ({
      userId: p.userId, score: p.score, bestCombo: p.bestCombo,
      hits: p.hits, misses: p.misses,
      avgReaction: p.reactions.length ? Math.round(p.reactions.reduce((a, b) => a + b, 0) / p.reactions.length) : 0
    }));

    room.players.forEach((p, i) => {
      const live = Store.players.get(p.socketId);
      recordSwipeScore(normProfile(live || { userId: p.userId, name: p.profile?.name, ...p.profile }), results[i].score);
    });

    let winnerId = null;
    if (results.length === 2 && results[0].score !== results[1].score) {
      winnerId = results[0].score > results[1].score ? results[0].userId : results[1].userId;
    }
    io.to(room.id).emit('match:end', { results, winnerId });
    clearTimeout(room.cleanupTimer);
    room.cleanupTimer = setTimeout(() => {
      if (room.status !== 'ended') return;
      room.players.forEach(p => {
        const s = io.sockets.sockets.get(p.socketId);
        if (s) s.leave(room.id);
      });
      Store.rooms.delete(room.id);
    }, 300000);
  }

  function endChess(room, winColor, reason) {
    room.status = 'ended'; clearInterval(room.endTimer);
    const winner = room.players.find(p => p.color === winColor);
    io.to(room.id).emit('match:end', { winnerId: winner ? winner.userId : null, reason });
    clearTimeout(room.cleanupTimer);
    room.cleanupTimer = setTimeout(() => {
      if (room.status !== 'ended') return;
      room.players.forEach(p => {
        const s = io.sockets.sockets.get(p.socketId);
        if (s) s.leave(room.id);
      });
      Store.rooms.delete(room.id);
    }, 300000);
  }

  function endWord(room) {
    room.status = 'ended';
    const p1 = room.players[0].userId; const p2 = room.players[1].userId;
    let winner = null;
    if (room.scores[p1] > room.scores[p2]) winner = p1;
    else if (room.scores[p2] > room.scores[p1]) winner = p2;
    io.to(room.id).emit('word:state', { myScore: room.scores[p1], oppScore: room.scores[p2], winner });
    setTimeout(() => Store.rooms.delete(room.id), 300000);
    room.players.forEach(p => {
      const s = io.sockets.sockets.get(p.socketId);
      if (s) s.leave(room.id);
    });
  }

  socket.on('game:chat', (payload) => {
    const room = getRoomForSocket(socket.id);
    const p = Store.players.get(socket.id);
    if (!room || !p) return;
    if (!room.chat) room.chat = [];

    const rawText = typeof payload === 'string' ? payload : payload?.text;
    const text = sanitizeText(rawText, 150);
    if (!text) return;

    let replyTo = null;
    if (payload && typeof payload === 'object' && payload.replyToId) {
      const target = room.chat.find(m => m.id === payload.replyToId);
      if (target) replyTo = { id: target.id, name: target.name, text: target.text.substring(0, 50) };
    }

    const msg = { id: crypto.randomUUID(), senderId: p.userId, name: p.name, text, time: Date.now(), edited: false, replyTo, reactions: {} };
    room.chat.push(msg);
    if (room.chat.length > 50) room.chat.shift();
    io.to(room.id).emit('game:chat_receive', msg);
  });

  socket.on('game:chat_edit', ({ id, text }) => {
    const room = getRoomForSocket(socket.id);
    const p = Store.players.get(socket.id);
    if (!room || !p || !room.chat) return;
    const msg = room.chat.find(m => m.id === id);
    if (!msg || msg.senderId !== p.userId) return;
    if (Date.now() - msg.time > 300000) return socket.emit('error:toast', 'Messages can only be edited within 5 minutes.');
    const clean = sanitizeText(text, 150);
    if (!clean) return;
    msg.text = clean; msg.edited = true;
    io.to(room.id).emit('game:chat_updated', msg);
  });

  socket.on('game:chat_react', ({ id, emoji }) => {
    const room = getRoomForSocket(socket.id);
    const p = Store.players.get(socket.id);
    if (!room || !p || !room.chat || !emoji) return;
    const msg = room.chat.find(m => m.id === id);
    if (!msg) return;
    const em = String(emoji).substring(0, 4);
    if (!msg.reactions[em]) msg.reactions[em] = [];
    const idx = msg.reactions[em].indexOf(p.userId);
    if (idx === -1) msg.reactions[em].push(p.userId); else msg.reactions[em].splice(idx, 1);
    if (msg.reactions[em].length === 0) delete msg.reactions[em];
    io.to(room.id).emit('game:chat_updated', msg);
  });

  socket.on('disconnect', () => {
    Object.values(Store.queues).forEach(q => { 
      const i = q.findIndex(x=>x.socketId===socket.id); 
      if(i!==-1) q.splice(i,1); 
    });
    
    const room = getRoomForSocket(socket.id); 
    const p = Store.players.get(socket.id);
    
    if(room && p && room.status === 'playing') {
      const opp = room.players.find(x => x.userId !== p.userId);
      if(opp) {
        io.to(room.id).emit('error:toast', "Opponent disconnected. You win.");
        if (room.gameId === 'chess') endChess(room, opp.color, 'disconnect');
        else if(room.gameId === 'swipe') endSwipeMatch(room);
        else if (room.gameId === 'ludo') eliminateLudoPlayer(room, p.userId, 'disconnected');
        else if(room.gameId === 'word') io.to(room.id).emit('word:state', { myScore: 0, oppScore: 0, winner: opp.userId });
      }
    }
    Store.players.delete(socket.id);
    broadcastRoster();
  });
});

const PORT = process.env.PORT || 3000;
httpServer.listen(PORT, () => console.log(`Server running on ${PORT}`));
