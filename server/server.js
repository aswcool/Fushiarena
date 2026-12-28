#!/usr/bin/env node
'use strict';

/* ============================================================
   푸시 아레나 온라인 서버 (Node.js + Express + ws)
   - 정적 파일: ../public (index.html)
   - 실시간 1:1 WebSocket: /ws  (빠른 매칭 / 4자리 방 코드 / 2~6인 난투)
   - REST API: /api/health, /api/feedback, /api/leaderboard
   - 영속 저장: ./data/feedback.json, ./data/leaderboard.json (원자적 쓰기 큐)
   환경변수:
     PORT          (기본 3000)
     ADMIN_TOKEN   (문의함 조회 GET /api/feedback 보호 — 미설정 시 항상 401)
     DATA_DIR      (기본 ./data)
     STATIC_DIR    (기본 ../public)
============================================================ */

const path = require('path');
const fs = require('fs');
const fsp = require('fs').promises;
const http = require('http');
const crypto = require('crypto');
const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = parseInt(process.env.PORT, 10) || 3000;
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || '';
const DATA_DIR = process.env.DATA_DIR ? path.resolve(process.env.DATA_DIR) : path.join(__dirname, 'data');
const STATIC_DIR = process.env.STATIC_DIR ? path.resolve(process.env.STATIC_DIR) : path.join(__dirname, '..', 'public');
const FEEDBACK_FILE = path.join(DATA_DIR, 'feedback.json');
const LEADERBOARD_FILE = path.join(DATA_DIR, 'leaderboard.json');
const MAX_FEEDBACK = 5000;          // 파일이 무한히 커지지 않도록 상한
const MAX_LEADERBOARD = 50;         // 글로벌 TOP 50
const PROTOCOL = 1;

fs.mkdirSync(DATA_DIR, { recursive: true });

/* ============================================================
   작은 유틸
============================================================ */
function nowIso() { return new Date().toISOString(); }
function cleanStr(v, maxLen) {
  if (typeof v !== 'string') return '';
  // 제어문자 제거 + 앞뒤 공백 정리 + 길이 제한
  return v.replace(/[\u0000-\u001f\u007f]/g, ' ').trim().slice(0, maxLen);
}
function cleanNickname(v) {
  let s = cleanStr(v, 24).replace(/[<>&"'`\\]/g, '');
  // 이모지/한글/영문/숫자/공백/기본 기호 허용, 1~12자
  s = Array.from(s).slice(0, 12).join('').trim();
  return s || '플레이어';
}
function cleanId(v, maxLen) {
  if (typeof v !== 'string') return null;
  const s = v.trim().slice(0, maxLen || 24);
  return /^[A-Za-z0-9_\-]{1,24}$/.test(s) ? s : null;
}
function intIn(v, min, max, def) {
  const n = Number(v);
  if (!isFinite(n)) return def;
  return Math.max(min, Math.min(max, Math.floor(n)));
}

/* ============================================================
   원자적 JSON 저장 (쓰기 큐 직렬화: tmp 파일 → rename)
============================================================ */
function makeJsonStore(file, fallback) {
  let state = fallback;
  let chain = Promise.resolve();
  try {
    if (fs.existsSync(file)) {
      const raw = fs.readFileSync(file, 'utf8');
      if (raw.trim()) state = JSON.parse(raw);
    }
  } catch (e) {
    console.warn('[store] 기존 파일을 읽지 못해 기본값으로 시작합니다:', path.basename(file), e.message);
  }
  function persist() {
    const snapshot = JSON.stringify(state, null, 2);
    chain = chain.then(async () => {
      const tmp = file + '.tmp-' + process.pid + '-' + Date.now();
      await fsp.writeFile(tmp, snapshot, 'utf8');
      await fsp.rename(tmp, file);
    }).catch((e) => { console.error('[store] 저장 실패:', path.basename(file), e.message); });
    return chain;
  }
  return {
    get: () => state,
    set: (next) => { state = next; return persist(); },
    flush: () => chain
  };
}

const feedbackStore = makeJsonStore(FEEDBACK_FILE, { nextId: 1, items: [] });
if (!feedbackStore.get() || !Array.isArray(feedbackStore.get().items)) feedbackStore.set({ nextId: 1, items: [] });
if (!Number.isFinite(feedbackStore.get().nextId) || feedbackStore.get().nextId < 1) {
  const it = feedbackStore.get();
  it.nextId = it.items.reduce((m, x) => Math.max(m, x.id || 0), 0) + 1;
}

const leaderboardStore = makeJsonStore(LEADERBOARD_FILE, { updatedAt: null, items: [] });
if (!leaderboardStore.get() || !Array.isArray(leaderboardStore.get().items)) leaderboardStore.set({ updatedAt: null, items: [] });

/* ============================================================
   랭크(롤 10티어) — 클라이언트 TIERS와 동일한 100 LP 단위
============================================================ */
const TIERS = [
  { id: 'iron',        emoji: '🪨', name: '아이언',       min: 0,    col: '#aab4cc' },
  { id: 'bronze',      emoji: '🥉', name: '브론즈',       min: 100,  col: '#d08a56' },
  { id: 'silver',      emoji: '🥈', name: '실버',         min: 200,  col: '#d5deef' },
  { id: 'gold',        emoji: '🥇', name: '골드',         min: 300,  col: '#ffd23f' },
  { id: 'platinum',    emoji: '🩵', name: '플래티넘',     min: 400,  col: '#7fe6ff' },
  { id: 'emerald',     emoji: '💚', name: '에메랄드',     min: 500,  col: '#4be08a' },
  { id: 'diamond',     emoji: '💎', name: '다이아몬드',   min: 600,  col: '#8fc7ff' },
  { id: 'master',      emoji: '🔮', name: '마스터',       min: 700,  col: '#c08bff' },
  { id: 'grandmaster', emoji: '⚔️', name: '그랜드마스터', min: 850,  col: '#ff8a4d' },
  { id: 'challenger',  emoji: '👑', name: '챌린저',       min: 1000, col: '#fff2a8' }
];
function tierOf(lp) {
  let t = TIERS[0];
  for (const x of TIERS) { if (lp >= x.min) t = x; else break; }
  return { id: t.id, emoji: t.emoji, name: t.name, col: t.col, min: t.min };
}

/* ============================================================
   Express REST API
============================================================ */
const app = express();
app.disable('x-powered-by');
app.set('trust proxy', 1);
app.use(express.json({ limit: '16kb' }));
app.use((req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'no-referrer');
  res.setHeader('X-Frame-Options', 'SAMEORIGIN');
  // 게임 API(문의/랭킹/헬스)는 file://·Capacitor APK 등 다른 출처에서도 호출 가능하도록 CORS 허용
  // (관리자 조회 GET /api/feedback 은 토큰 헤더가 있어야만 200 → CORS로 열지 않음)
  const p = req.path || '';
  if (p === '/api/feedback' || p === '/api/leaderboard' || p === '/api/friends' || p === '/api/health') {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'content-type');
    res.setHeader('Access-Control-Max-Age', '600');
    if (req.method === 'OPTIONS') return res.sendStatus(204);
  }
  next();
});

// 간단한 메모리 레이트 리밋 (IP별)
function makeRateLimiter(cooldownMs, maxPerWindow, windowMs) {
  const map = new Map();
  return function check(ip) {
    const now = Date.now();
    let r = map.get(ip);
    if (!r) { r = { last: 0, hits: [] }; map.set(ip, r); }
    r.hits = r.hits.filter((t) => now - t < windowMs);
    if (now - r.last < cooldownMs) {
      return { ok: false, retryAfter: Math.ceil((cooldownMs - (now - r.last)) / 1000) };
    }
    if (r.hits.length >= maxPerWindow) {
      const oldest = r.hits[0] || now;
      return { ok: false, retryAfter: Math.ceil((windowMs - (now - oldest)) / 1000) };
    }
    r.last = now; r.hits.push(now);
    return { ok: true };
  };
}
const feedbackLimit = makeRateLimiter(15000, 12, 60 * 60 * 1000);   // 15초 쿨다운 · 시간당 12건
// 랭킹은 경기 종료 시점에 두 클라이언트가 거의 동시에 POST 할 수 있으므로 쿨다운 없이 분당 상한만 둔다
const leaderboardLimit = makeRateLimiter(0, 180, 60 * 1000);

// GET /api/health
app.get('/api/health', (req, res) => {
  res.json({
    ok: true,
    onlinePlayers: clients.size,
    waitingQueue: queue.length + brawlPool.length,
    activeRooms: rooms.size,
    uptime: Math.round(process.uptime()),
    time: nowIso()
  });
});

/* ---------- 💬 문의함 (feedback) ---------- */
const FB_CATEGORIES = ['bug', 'balance', 'idea', 'other'];

// POST /api/feedback  { category, message, contact, clientVersion, tier, stage }
app.post('/api/feedback', (req, res) => {
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || 'unknown').toString().split(',')[0].trim();
  const body = req.body && typeof req.body === 'object' ? req.body : {};
  const category = FB_CATEGORIES.indexOf(body.category) >= 0 ? body.category : 'other';
  let message = typeof body.message === 'string' ? body.message.replace(/\r\n/g, '\n').replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, ' ').trim() : '';
  if (!message) return res.status(400).json({ ok: false, error: 'EMPTY_MESSAGE', message: '문의 내용을 입력해 주세요.' });
  if (message.length > 1000) return res.status(400).json({ ok: false, error: 'TOO_LONG', message: '문의 내용은 1000자까지 가능합니다.' });
  const contact = cleanStr(body.contact, 120);
  const clientVersion = cleanStr(body.clientVersion, 40);
  const tier = cleanStr(body.tier, 30);
  const stage = intIn(body.stage, 0, 100, 0);

  const rl = feedbackLimit(ip);
  if (!rl.ok) {
    res.setHeader('Retry-After', String(rl.retryAfter));
    return res.status(429).json({ ok: false, error: 'RATE_LIMIT', retryAfter: rl.retryAfter, message: rl.retryAfter + '초 후에 다시 보내 주세요.' });
  }

  const store = feedbackStore.get();
  const id = store.nextId++;
  const item = {
    id,
    category,
    message,
    contact,
    clientVersion,
    tier,
    stage,
    at: nowIso()
  };
  store.items.push(item);
  if (store.items.length > MAX_FEEDBACK) store.items.splice(0, store.items.length - MAX_FEEDBACK);
  feedbackStore.set(store);
  res.status(201).json({ ok: true, id });
});

// GET /api/feedback  (관리자 전용: x-admin-token 헤더 == process.env.ADMIN_TOKEN)
function tokenMatches(given) {
  if (!ADMIN_TOKEN || typeof given !== 'string' || !given) return false;
  const a = crypto.createHash('sha256').update(given).digest();
  const b = crypto.createHash('sha256').update(ADMIN_TOKEN).digest();
  return crypto.timingSafeEqual(a, b);
}
app.get('/api/feedback', (req, res) => {
  if (!ADMIN_TOKEN) {
    return res.status(401).json({ ok: false, error: 'ADMIN_TOKEN_NOT_CONFIGURED', message: 'ADMIN_TOKEN 환경변수가 설정되지 않아 조회할 수 없습니다.' });
  }
  if (!tokenMatches(req.headers['x-admin-token'])) {
    return res.status(401).json({ ok: false, error: 'UNAUTHORIZED', message: '관리자 토큰이 필요합니다.' });
  }
  const limit = intIn(req.query.limit, 1, 1000, 200);
  const store = feedbackStore.get();
  const counts = { bug: 0, balance: 0, idea: 0, other: 0 };
  store.items.forEach((it) => { if (counts[it.category] !== undefined) counts[it.category]++; });
  res.json({ ok: true, count: store.items.length, counts, items: store.items.slice(-limit).reverse() });
});

/* ---------- 🏆 글로벌 랭킹 (LP TOP 50) + 👥 친구 코드 ---------- */
const FRIEND_CODE_RE = /^PA-[A-Z0-9]{4}$/;
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';   // 헷갈리는 O/0 · I/1 제외
function normFriendCode(v) {
  if (typeof v !== 'string') return null;
  const s = v.trim().toUpperCase();
  return FRIEND_CODE_RE.test(s) ? s : null;
}
function makeUniqueFriendCode(items){
  const used = new Set((items || []).map((it) => it && it.code).filter(Boolean));
  for (let t = 0; t < 500; t++){
    let code = 'PA-';
    for (let i = 0; i < 4; i++) code += CODE_ALPHABET[crypto.randomInt(0, CODE_ALPHABET.length)];
    if (!used.has(code)) return code;
  }
  return 'PA-' + crypto.randomBytes(2).toString('hex').toUpperCase().slice(0, 4);
}
function leaderboardPayload() {
  const store = leaderboardStore.get();
  const sorted = store.items.slice().sort((a, b) => (b.lp - a.lp) || (b.wins - a.wins) || (a.at < b.at ? -1 : 1)).slice(0, MAX_LEADERBOARD);
  return {
    ok: true,
    updatedAt: store.updatedAt,
    count: sorted.length,
    items: sorted.map((it, i) => ({
      rank: i + 1,
      nickname: it.nickname,
      code: it.code || null,
      lp: it.lp,
      wins: it.wins,
      losses: it.losses,
      bestStage: it.bestStage || 0,
      tier: tierOf(it.lp),
      at: it.at
    }))
  };
}
app.get('/api/leaderboard', (req, res) => {
  const p = leaderboardPayload();
  res.setHeader('Cache-Control', 'no-store');
  res.json(p);
});
// POST /api/leaderboard  { nickname, code, lp, wins, losses, bestStage }
// → 응답의 code 가 플레이어의 공식 친구 코드 (없으면 서버가 유일한 PA-XXXX 배정)
app.post('/api/leaderboard', (req, res) => {
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || 'unknown').toString().split(',')[0].trim();
  const body = req.body && typeof req.body === 'object' ? req.body : {};
  if (typeof body.nickname !== 'string' || !body.nickname.trim()) {
    return res.status(400).json({ ok: false, error: 'BAD_NICKNAME', message: '닉네임이 필요합니다.' });
  }
  const nickname = cleanNickname(body.nickname);
  const lp = intIn(body.lp, 0, 100000, 0);
  const wins = intIn(body.wins, 0, 100000, 0);
  const losses = intIn(body.losses, 0, 100000, 0);
  const bestStage = intIn(body.bestStage, 0, 1000, 0);
  let code = normFriendCode(body.code);
  const rl = leaderboardLimit(ip);
  if (!rl.ok) {
    res.setHeader('Retry-After', String(rl.retryAfter));
    return res.status(429).json({ ok: false, error: 'RATE_LIMIT', retryAfter: rl.retryAfter });
  }
  const store = leaderboardStore.get();
  const idx = store.items.findIndex((it) => it.nickname === nickname);
  const at = nowIso();
  if (code && store.items.some((it, i) => i !== idx && it.code === code)) {
    // 다른 닉네임이 이미 쓰는 코드면 내 기존 코드(또는 새 코드)로 대체
    code = idx >= 0 ? (store.items[idx].code || null) : null;
  }
  if (!code) code = (idx >= 0 && store.items[idx].code) ? store.items[idx].code : makeUniqueFriendCode(store.items);
  if (idx >= 0) {
    const prev = store.items[idx];
    // 진행도(총 판수)가 줄어들지 않을 때만 갱신 (오래된 기록으로 덮어쓰기 방지)
    if (wins + losses < prev.wins + prev.losses) {
      store.items[idx] = Object.assign({}, prev, { code, bestStage: Math.max(prev.bestStage || 0, bestStage), lp: Math.max(prev.lp, lp), wins: Math.max(prev.wins, wins), losses: Math.max(prev.losses, losses), at });
    } else {
      store.items[idx] = { nickname, code, lp, wins, losses, bestStage, at };
    }
  } else {
    store.items.push({ nickname, code, lp, wins, losses, bestStage, at });
  }
  if (store.items.length > 500) {
    // 저장소는 최근 500명만 유지 (조회는 상위 50명)
    store.items.sort((a, b) => b.lp - a.lp);
    store.items.length = 500;
  }
  store.updatedAt = at;
  leaderboardStore.set(store);
  const payload = leaderboardPayload();
  const mine = payload.items.find((x) => x.nickname === nickname);
  const mineFull = store.items.find((x) => x.nickname === nickname);
  res.status(200).json({ ok: true, rank: mine ? mine.rank : null, total: payload.count, code, item: mine || mineFull || null });
});
// GET /api/friends?codes=PA-AAAA,PA-BBBB  → 친구 코드로 공개 요약(닉네임·티어·LP·최고 층) 조회
app.get('/api/friends', (req, res) => {
  const raw = [];
  const pushRaw = (v) => { if (typeof v === 'string') v.split(',').forEach((x) => raw.push(x)); };
  pushRaw(req.query.codes);
  if (Array.isArray(req.query.codes)) req.query.codes.forEach(pushRaw);
  pushRaw(req.query.code);
  const codes = [];
  raw.forEach((c) => { const n = normFriendCode(c); if (n && codes.indexOf(n) < 0 && codes.length < 30) codes.push(n); });
  if (!codes.length) return res.json({ ok: true, items: [], missing: [] });
  const store = leaderboardStore.get();
  const byCode = new Map();
  store.items.forEach((it) => { if (it.code) byCode.set(it.code, it); });
  const items = [], missing = [];
  codes.forEach((c) => {
    const it = byCode.get(c);
    if (!it) { missing.push(c); return; }
    items.push({ code: c, nickname: it.nickname, lp: it.lp, wins: it.wins, losses: it.losses, bestStage: it.bestStage || 0, tier: tierOf(it.lp), updatedAt: it.at });
  });
  res.setHeader('Cache-Control', 'no-store');
  res.json({ ok: true, items, missing });
});

// 정적 파일 (public/index.html) — API 이후에 등록
app.use(express.static(STATIC_DIR, { etag: true, maxAge: 0 }));
app.get('/', (req, res) => res.sendFile(path.join(STATIC_DIR, 'index.html')));

// 알 수 없는 API 경로는 JSON 404
app.use('/api', (req, res) => res.status(404).json({ ok: false, error: 'NOT_FOUND' }));

/* ============================================================
   HTTP + WebSocket 서버
============================================================ */
const server = http.createServer(app);
// ⚡ 실시간 중계 최적화: perMessageDeflate=false (작은 100~700B 스냅샷을 매번 압축/해제하면 CPU·지연만 늘어남)
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024, perMessageDeflate: false });

let nextClientId = 1;
const clients = new Set();            // 접속 중인 모든 소켓
const queue = [];                     // ⚔️ 1:1 빠른 매칭 대기열 (client)
const brawlPool = [];                 // 👑 2~6인 난투 빠른 매칭 풀 ( { c, at } )
const BRAWL_MAX = 6;                  // 👑 난투 최대 인원 (2~6인)
let brawlDeadline = 0;                // 난투 풀 자동 시작 시각 (2명 이상 모이면 +8초)
const BRAWL_WAIT_MS = 8000;
const AUTO_START_DELAY = 1200;        // 정원이 다 찬 방이 정원(예: 6/6)을 잠깐 보여 주고 시작하는 여유
const rooms = new Map();              // code(4자리 문자열) → room
const roomById = new Map();           // roomId → room

/* ============================================================
   방 / 멤버 모델
   room = { id, code, maxPlayers, mode('duel'|'brawl'), ranked, state('lobby'|'playing'),
            hostSeat, members:[{seat,c,nick,profile,connected,gone}], createdAt, lastActivity, autoStartAt }
   - 로비에서는 members[0] 이 방장(seat 0), 자리 번호는 0..k-1 로 촘촘하게 유지
   - 경기 중에는 자리(seat) 고정. 이탈한 멤버는 connected=false, gone=true 로 남아 자리 번호를 지킨다
============================================================================ */
function safeSend(ws, obj) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return false;
  try {
    // 즉시 전송 (큐잉·버퍼링 없음 · compress:false 로 압축 경로 우회)
    ws.send(JSON.stringify(obj), { compress: false });
    return true;
  } catch (e) { return false; }
}
function sanitizeProfile(p) {
  p = p && typeof p === 'object' ? p : {};
  return {
    n: cleanNickname(p.n),
    sz: (p.sz === 'small' || p.sz === 'normal' || p.sz === 'large') ? p.sz : 'normal',
    col: cleanId(p.col, 16),
    skin: cleanId(p.skin, 16),
    face: cleanId(p.face, 16),
    hat: cleanId(p.hat, 16),
    glasses: cleanId(p.glasses, 16),
    wings: cleanId(p.wings, 16),
    pattern: cleanId(p.pattern, 16),
    trail: cleanId(p.trail, 16),
    flag: cleanId(p.flag, 16)            // 🌍 나라 국기 (kr/us/jp/fr/gb/de/br/ca/es/it)
  };
}
function newCode() {
  for (let tries = 0; tries < 200; tries++) {
    const code = String(1000 + crypto.randomInt(0, 9000));
    if (!rooms.has(code)) return code;
  }
  return null;
}
function removeFromQueue(c) {
  let removed = false;
  let i = queue.indexOf(c);
  if (i >= 0) { queue.splice(i, 1); removed = true; }
  for (let k = brawlPool.length - 1; k >= 0; k--) {
    if (brawlPool[k].c === c) { brawlPool.splice(k, 1); removed = true; }
  }
  if (removed) {
    if (brawlPool.length < 2) brawlDeadline = 0;
    notifyBrawlPool();
  }
  return removed;
}
function notifyBrawlPool() {
  for (let i = brawlPool.length - 1; i >= 0; i--) {
    const e = brawlPool[i];
    if (!e.c || e.c.ws.readyState !== WebSocket.OPEN || e.c.room) brawlPool.splice(i, 1);
  }
  const remainMs = brawlDeadline ? Math.max(0, brawlDeadline - Date.now()) : 0;
  brawlPool.forEach((e, idx) => {
    safeSend(e.c.ws, { t: 'queue_pool', pos: idx + 1, count: brawlPool.length, maxPlayers: BRAWL_MAX, deadline: brawlDeadline || 0, remainMs: remainMs });
  });
}
function createRoomEntity(code, maxPlayers, ranked, mode) {
  const room = {
    id: 'r' + (nextClientId++) + '-' + Date.now().toString(36),
    code: code,
    maxPlayers: maxPlayers,
    mode: mode || (maxPlayers >= 3 ? 'brawl' : 'duel'),
    ranked: !!ranked,
    state: 'lobby',
    hostSeat: 0,
    members: [],
    matchSeats: [],
    autoStartAt: 0,
    createdAt: Date.now(),
    lastActivity: Date.now()
  };
  rooms.set(code, room);
  roomById.set(room.id, room);
  return room;
}
function destroyRoom(room) {
  for (const m of room.members) { if (m.c && m.c.room === room) m.c.room = null; }
  rooms.delete(room.code);
  roomById.delete(room.id);
}
function roomStateFor(room, forSeat) {
  return {
    t: 'room_state',
    code: room.code, maxPlayers: room.maxPlayers, mode: room.mode, state: room.state,
    hostSeat: room.hostSeat, count: room.members.length, youSeat: forSeat,
    autoStartAt: room.autoStartAt || 0,
    members: room.members.map((m) => ({ seat: m.seat, nick: m.nick, profile: m.profile, connected: m.connected }))
  };
}
function broadcastRoomState(room) {
  for (const m of room.members) {
    if (m.c && m.c.ws.readyState === WebSocket.OPEN) safeSend(m.c.ws, roomStateFor(room, m.seat));
  }
}
function broadcastRoom(room, msg, exceptSeat) {
  for (const m of room.members) {
    if (!m.connected || !m.c) continue;
    if (exceptSeat !== undefined && m.seat === exceptSeat) continue;
    safeSend(m.c.ws, msg);
  }
}
function removeMemberCompact(room, m) {
  const i = room.members.indexOf(m);
  if (i < 0) return;
  room.members.splice(i, 1);
  room.members.forEach((mm, k) => { mm.seat = k; if (mm.c) mm.c.seat = k; });
  room.hostSeat = 0;
  if (!room.members.length) { destroyRoom(room); return; }
  broadcastRoomState(room);
}
function leaveRoom(c, reason) {
  const room = c.room;
  if (!room) return;
  c.room = null;
  const m = room.members.find((x) => x.c === c);
  if (!m) return;
  m.connected = false; m.gone = true;
  room.lastActivity = Date.now();
  if (room.state === 'lobby') { removeMemberCompact(room, m); return; }
  const alive = room.members.filter((x) => x.connected);
  if (!alive.length) { destroyRoom(room); return; }
  if (room.hostSeat === m.seat) room.hostSeat = Math.min.apply(null, alive.map((x) => x.seat));
  // 경기 중 이탈: 자리는 유지한 채 탈락 처리 + 방장 승계만 알린다 (남은 인원은 계속 진행)
  broadcastRoom(room, { t: 'player_left', seat: m.seat, reason: reason || 'left', hostSeat: room.hostSeat });
}
function makeMatched(room) {
  room.state = 'playing';
  room.autoStartAt = 0;
  room.lastActivity = Date.now();
  const ms = room.members.filter((m) => m.connected).map((m) => ({ seat: m.seat, nick: m.nick, profile: m.profile }));
  const n = ms.length;
  const rw = new Array(room.maxPlayers).fill(0);
  for (const m of room.members) {
    if (!m.connected) continue;
    safeSend(m.c.ws, {
      t: 'matched', code: room.code, roomId: room.id, seat: m.seat, hostSeat: room.hostSeat,
      maxPlayers: room.maxPlayers, mode: room.mode, ranked: room.ranked, n: n, members: ms, rw: rw
    });
  }
}
function startDuelMatch(c1, c2) {
  const code = newCode();
  if (!code) return false;
  const room = createRoomEntity(code, 2, true, 'duel');
  [c1, c2].forEach((cc, i) => {
    c1.room = null; c2.room = null;
    cc.room = room; cc.seat = i;
    room.members.push({ seat: i, c: cc, nick: cc.nick, profile: cc.profile, connected: true, gone: false });
  });
  room.hostSeat = 0;
  makeMatched(room);
  return true;
}
function startQuickBrawl(entries) {
  const list = entries.slice(0, BRAWL_MAX).filter((e) => e.c && e.c.ws.readyState === WebSocket.OPEN && !e.c.room);
  if (list.length < 2) { notifyBrawlPool(); return false; }
  const code = newCode();
  if (!code) return false;
  list.forEach((e) => { const i = brawlPool.indexOf(e); if (i >= 0) brawlPool.splice(i, 1); });
  const room = createRoomEntity(code, BRAWL_MAX, true, 'brawl');
  list.forEach((e, i) => {
    e.c.room = room; e.c.seat = i;
    room.members.push({ seat: i, c: e.c, nick: e.c.nick, profile: e.c.profile, connected: true, gone: false });
  });
  room.hostSeat = 0;
  if (brawlPool.length >= 2) brawlDeadline = Date.now() + BRAWL_WAIT_MS; else brawlDeadline = 0;
  makeMatched(room);
  notifyBrawlPool();
  return true;
}

wss.on('connection', (ws, req) => {
  // ⚡ Nagle 알고리즘 끄기(TCP_NODELAY) — 40ms+ 지연성 패킷 뭉침 제거, 소켓 keepalive 로 모바일 NAT 끊김 방지
  try {
    if (ws._socket) {
      if (typeof ws._socket.setNoDelay === 'function') ws._socket.setNoDelay(true);
      if (typeof ws._socket.setKeepAlive === 'function') ws._socket.setKeepAlive(true, 15000);
    }
  } catch (e) {}
  const c = {
    id: 'c' + (nextClientId++),
    ws,
    ip: (req.socket.remoteAddress || '').toString(),
    nick: '플레이어',
    profile: sanitizeProfile({ n: '플레이어' }),
    room: null,
    seat: 0,
    lastPingAt: Date.now(),
    joinedAt: Date.now()
  };
  ws.isAlive = true;
  clients.add(c);
  ws.on('pong', () => { ws.isAlive = true; c.lastPingAt = Date.now(); });
  safeSend(ws, { t: 'welcome', id: c.id, protocol: PROTOCOL, online: clients.size });

  ws.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data.toString('utf8')); } catch (e) { return; }
    if (!msg || typeof msg !== 'object' || typeof msg.t !== 'string') return;
    c.lastPingAt = Date.now();
    switch (msg.t) {
      case 'ping':
        safeSend(ws, { t: 'pong', ts: typeof msg.ts === 'number' ? msg.ts : Date.now(), serverT: Date.now() });
        break;

      case 'hello':
      case 'set_profile': {
        c.profile = sanitizeProfile(msg.profile || msg);
        c.nick = c.profile.n;
        if (c.room) {
          const mm = c.room.members.find((x) => x.c === c);
          if (mm && c.room.state === 'lobby') { mm.nick = c.nick; mm.profile = c.profile; broadcastRoomState(c.room); }
        }
        safeSend(ws, { t: 'profile_ok', nick: c.nick });
        break;
      }

      case 'quick_match': {
        if (msg.profile) { c.profile = sanitizeProfile(msg.profile); c.nick = c.profile.n; }
        if (c.room) leaveRoom(c, 'left');
        removeFromQueue(c);
        const wantBrawl = (msg.mode === 'brawl') || (Number(msg.maxPlayers) >= 3);
        if (wantBrawl) {
          brawlPool.push({ c: c, at: Date.now() });
          if (brawlPool.length >= BRAWL_MAX) {
            startQuickBrawl(brawlPool.slice());
          } else {
            if (brawlPool.length >= 2 && !brawlDeadline) brawlDeadline = Date.now() + BRAWL_WAIT_MS;
            notifyBrawlPool();
          }
        } else {
          // ⚔️ 1:1 듀얼: 대기열에서 아직 살아있는 상대를 찾는다
          let opp = null;
          while (queue.length) {
            const cand = queue.shift();
            if (cand && cand.ws.readyState === WebSocket.OPEN && cand !== c && !cand.room) { opp = cand; break; }
          }
          if (opp) {
            if (!startDuelMatch(opp, c)) {
              queue.push(opp); queue.push(c);
              safeSend(ws, { t: 'queued', pos: queue.length, mode: 'duel' });
            }
          } else {
            queue.push(c);
            safeSend(ws, { t: 'queued', pos: queue.length, mode: 'duel' });
          }
        }
        break;
      }

      case 'start_now': {
        // ② 대기 중인 사람이 누르는 '지금 시작' — 빠른 매칭 풀이든 친구 방이든 2명 이상이면 시작
        if (c.room && c.room.state === 'lobby') {
          if (c.room.members.length >= 2) { makeMatched(c.room); }
          else safeSend(ws, { t: 'room_error', code: 'NEED_TWO', message: '2명 이상 모이면 시작할 수 있어요.' });
        } else {
          const idx = brawlPool.findIndex((e) => e.c === c);
          if (idx >= 0) {
            if (brawlPool.length >= 2) startQuickBrawl(brawlPool.slice());
            else safeSend(ws, { t: 'room_error', code: 'NEED_TWO', message: '2명 이상 모이면 시작할 수 있어요.' });
          }
        }
        break;
      }

      case 'cancel_queue': {
        removeFromQueue(c);
        safeSend(ws, { t: 'queue_cancelled' });
        break;
      }

      case 'create_room': {
        if (msg.profile) { c.profile = sanitizeProfile(msg.profile); c.nick = c.profile.n; }
        if (c.room) leaveRoom(c, 'left');
        removeFromQueue(c);
        const mpRaw = Math.floor(Number(msg.maxPlayers));
        const mp = (mpRaw >= 2 && mpRaw <= BRAWL_MAX) ? mpRaw : 2;
        const mode = (mp >= 3 || msg.mode === 'brawl') ? 'brawl' : 'duel';
        const maxPlayers = mode === 'duel' ? 2 : mp;
        const code = newCode();
        if (!code) { safeSend(ws, { t: 'room_error', code: 'SERVER_FULL', message: '잠시 후 다시 시도해 주세요.' }); break; }
        const room = createRoomEntity(code, maxPlayers, false, mode);
        c.room = room; c.seat = 0;
        room.members.push({ seat: 0, c: c, nick: c.nick, profile: c.profile, connected: true, gone: false });
        room.hostSeat = 0;
        safeSend(ws, { t: 'room_created', code: code, maxPlayers: room.maxPlayers, mode: room.mode });
        broadcastRoomState(room);
        break;
      }

      case 'join_room': {
        if (msg.profile) { c.profile = sanitizeProfile(msg.profile); c.nick = c.profile.n; }
        const code = String(msg.code || '').replace(/\D/g, '').slice(0, 4);
        if (!/^\d{4}$/.test(code)) { safeSend(ws, { t: 'room_error', code: 'BAD_CODE', message: '4자리 숫자 코드를 입력해 주세요.' }); break; }
        const room = rooms.get(code);
        if (!room) { safeSend(ws, { t: 'room_error', code: 'NOT_FOUND', message: '그 코드의 방을 찾을 수 없어요. 코드를 확인해 주세요.' }); break; }
        if (c.room === room) { safeSend(ws, { t: 'room_error', code: 'OWN_ROOM', message: '내가 만든 방이에요. 친구에게 코드를 알려 주세요.' }); break; }
        if (room.state !== 'lobby') { safeSend(ws, { t: 'room_error', code: 'IN_PROGRESS', message: '이미 게임이 시작된 방이에요.' }); break; }
        if (room.members.length >= room.maxPlayers) { safeSend(ws, { t: 'room_error', code: 'FULL', message: '방이 가득 찼어요 (' + room.members.length + '/' + room.maxPlayers + ').' }); break; }
        if (c.room) leaveRoom(c, 'left');
        removeFromQueue(c);
        const seat = room.members.length;
        room.members.push({ seat: seat, c: c, nick: c.nick, profile: c.profile, connected: true, gone: false });
        c.room = room; c.seat = seat;
        room.lastActivity = Date.now();
        if (room.members.length >= room.maxPlayers) {
          room.autoStartAt = Date.now() + AUTO_START_DELAY;   // 정원 가득(예: 6/6)을 잠깐 보여 주고 자동 시작
        }
        broadcastRoomState(room);
        break;
      }

      case 'leave_room': {
        leaveRoom(c, 'left');
        safeSend(ws, { t: 'left_room' });
        break;
      }

      // 방장 권위 상태 스냅샷 / 게스트 입력 / 이벤트(재대전 등)
      case 'snap': {
        const room = c.room;
        if (!room || room.state !== 'playing') return;
        if (c.seat !== room.hostSeat) return;          // 현재 방장의 스냅샷만 중계
        room.lastActivity = Date.now();
        broadcastRoom(room, Object.assign({}, msg, { from: c.seat }), c.seat);
        break;
      }
      case 'input': {
        const room = c.room;
        if (!room || room.state !== 'playing') return;
        room.lastActivity = Date.now();
        const hm = room.members.find((m) => m.seat === room.hostSeat && m.connected);
        if (hm && hm.c && hm.c !== c) safeSend(hm.c.ws, Object.assign({}, msg, { from: c.seat }));
        break;
      }
      case 'event': {
        const room = c.room;
        if (!room) return;
        room.lastActivity = Date.now();
        broadcastRoom(room, Object.assign({}, msg, { from: c.seat }), c.seat);
        break;
      }

      default:
        break;
    }
  });

  const cleanup = () => {
    if (!clients.has(c)) return;
    clients.delete(c);
    removeFromQueue(c);
    if (c.room) leaveRoom(c, 'disconnect');
  };
  ws.on('close', cleanup);
  ws.on('error', cleanup);
});

// 250ms: 👑 난투 빠른 매칭 풀 자동 시작(정원 6명 즉시 · 2명+ 8초) / 정원 가득 찬 방 자동 시작 / 끊긴 클라이언트 정리
const fastTimer = setInterval(() => {
  const now = Date.now();
  for (let i = brawlPool.length - 1; i >= 0; i--) {
    const e = brawlPool[i];
    if (!e.c || e.c.ws.readyState !== WebSocket.OPEN || e.c.room) brawlPool.splice(i, 1);
  }
  if (brawlPool.length >= BRAWL_MAX) {
    startQuickBrawl(brawlPool.slice());
  } else if (brawlPool.length >= 2) {
    if (!brawlDeadline) { brawlDeadline = now + BRAWL_WAIT_MS; notifyBrawlPool(); }
    else if (now >= brawlDeadline) startQuickBrawl(brawlPool.slice());
  } else if (brawlDeadline) {
    brawlDeadline = 0;
  }
  for (const [code, room] of rooms) {
    if (room.state === 'lobby' && room.autoStartAt && now >= room.autoStartAt) {
      if (room.members.length >= 2) makeMatched(room); else room.autoStartAt = 0;
    }
  }
}, 250);
fastTimer.unref();

// 30초 하트비트: 끊긴 소켓 정리 + 오래된 빈 방/대기열 정리
const heartbeat = setInterval(() => {
  const now = Date.now();
  for (const c of clients) {
    if (c.ws.isAlive === false) { try { c.ws.terminate(); } catch (e) {} continue; }
    c.ws.isAlive = false;
    try { c.ws.ping(); } catch (e) {}
  }
  for (const [code, room] of rooms) {
    const alive = room.members.filter((m) => m.connected && m.c && m.c.ws.readyState === WebSocket.OPEN);
    if (!alive.length) { destroyRoom(room); continue; }
    // 10분 이상 활동 없는 방은 정리 (로비 대기 5분 초과 포함)
    const idle = now - (room.lastActivity || room.createdAt);
    const waitOnly = room.state === 'lobby' && now - room.createdAt > 5 * 60 * 1000;
    if (idle > 10 * 60 * 1000 || waitOnly) {
      for (const m of room.members) {
        if (m.connected && m.c) {
          safeSend(m.c.ws, { t: 'room_closed', reason: 'timeout' });
          if (m.c.room === room) m.c.room = null;
        }
      }
      rooms.delete(code); roomById.delete(room.id);
    }
  }
}, 30000);
heartbeat.unref();

/* ============================================================
   기동 / 종료
============================================================ */
if (require.main === module) {
  server.listen(PORT, () => {
    console.log('==============================================');
    console.log(' 💥 푸시 아레나 온라인 서버 시작');
    console.log(' URL      : http://localhost:' + PORT);
    console.log(' WS       : ws://localhost:' + PORT + '/ws');
    console.log(' 정적폴더 : ' + STATIC_DIR);
    console.log(' 데이터   : ' + DATA_DIR);
    console.log(' ADMIN_TOKEN: ' + (ADMIN_TOKEN ? '설정됨 ✓' : '미설정 (문의 조회 401)'));
    console.log('==============================================');
  });
  const shutdown = () => {
    clearInterval(heartbeat);
    try { wss.close(); } catch (e) {}
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 1500).unref();
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

module.exports = { app, server, wss };
