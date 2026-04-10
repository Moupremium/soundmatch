// ═══════════════════════════════════════════════════════
//  SoundMatch Server — WebRTC Signaling + Matchmaking
//  Node.js + Express + Socket.io
// ═══════════════════════════════════════════════════════

require('dotenv').config();
const express   = require('express');
const http      = require('http');
const { Server } = require('socket.io');
const cors      = require('cors');
const path      = require('path');
const { v4: uuidv4 } = require('uuid');

// ─── App Setup ───────────────────────────────────────────
const app    = express();
const server = http.createServer(app);
const io     = new Server(server, {
  cors: {
    origin: '*',        // في الإنتاج: ضع domain موقعك فقط
    methods: ['GET', 'POST'],
  },
  pingTimeout: 20000,
  pingInterval: 10000,
});

app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, '../client')));

// ─── In-Memory State ─────────────────────────────────────
// waitingQueues: مستخدمون ينتظرون حسب اللغة
// activePairs:  أزواج متصلة حالياً
// users:        معلومات كل مستخدم

const waitingQueues = {};   // { 'ar': [socketId, ...], 'en': [...], ... }
const activePairs   = {};   // { socketId: partnerSocketId }
const users         = {};   // { socketId: { id, lang, joinedAt, ... } }

// ─── Stats ───────────────────────────────────────────────
let stats = {
  totalCalls: 0,
  totalUsers: 0,
};

// ─── Helpers ─────────────────────────────────────────────
function getOnlineCount()  { return Object.keys(users).length; }
function getActiveCalls()  { return Object.keys(activePairs).length / 2; }

function addToQueue(lang, socketId) {
  if (!waitingQueues[lang]) waitingQueues[lang] = [];
  if (!waitingQueues[lang].includes(socketId)) {
    waitingQueues[lang].push(socketId);
  }
}

function removeFromQueue(socketId) {
  for (const lang in waitingQueues) {
    waitingQueues[lang] = waitingQueues[lang].filter(id => id !== socketId);
  }
}

function findPartner(socketId, lang) {
  // أولاً: نحاول نجد شخص بنفس اللغة
  const queue = waitingQueues[lang] || [];
  const idx = queue.findIndex(id => id !== socketId);
  if (idx !== -1) {
    const partnerId = queue.splice(idx, 1)[0];
    return partnerId;
  }

  // ثانياً: نجرب قائمة "any" (أي لغة)
  const anyQueue = waitingQueues['any'] || [];
  const anyIdx = anyQueue.findIndex(id => id !== socketId);
  if (anyIdx !== -1) {
    return anyQueue.splice(anyIdx, 1)[0];
  }

  // ثالثاً: إذا الطالب اختار "any" نبحث في كل اللغات
  if (lang === 'any') {
    for (const l in waitingQueues) {
      const q = waitingQueues[l];
      const i = q.findIndex(id => id !== socketId);
      if (i !== -1) return q.splice(i, 1)[0];
    }
  }

  return null;
}

function pairUsers(id1, id2) {
  activePairs[id1] = id2;
  activePairs[id2] = id1;
  stats.totalCalls++;
  console.log(`🔗 Paired: ${id1.slice(0,6)} ↔ ${id2.slice(0,6)}`);
}

function unpairUsers(socketId) {
  const partnerId = activePairs[socketId];
  if (partnerId) {
    delete activePairs[partnerId];
    delete activePairs[socketId];
    return partnerId;
  }
  return null;
}

function broadcastStats() {
  io.emit('stats', {
    online: getOnlineCount(),
    activeCalls: Math.floor(getActiveCalls()),
  });
}

// ─── Socket.io Events ────────────────────────────────────
io.on('connection', (socket) => {
  const userId = uuidv4();
  users[socket.id] = {
    id: userId,
    socketId: socket.id,
    lang: 'any',
    joinedAt: Date.now(),
    inCall: false,
  };
  stats.totalUsers++;

  console.log(`✅ Connected: ${socket.id.slice(0,6)} (total: ${getOnlineCount()})`);
  broadcastStats();

  // ── ① المستخدم يبحث عن شريك ──────────────────────────
  socket.on('find-partner', ({ lang = 'any' }) => {
    const user = users[socket.id];
    if (!user) return;

    // إذا كان في مكالمة، أنهها أولاً
    const oldPartner = unpairUsers(socket.id);
    if (oldPartner) {
      io.to(oldPartner).emit('partner-left');
      const op = users[oldPartner];
      if (op) op.inCall = false;
    }

    user.lang   = lang;
    user.inCall = false;
    removeFromQueue(socket.id);

    // هل يوجد شريك منتظر؟
    const partnerId = findPartner(socket.id, lang);

    if (partnerId) {
      // وُجد شريك — ابدأ المكالمة
      pairUsers(socket.id, partnerId);
      user.inCall = true;
      if (users[partnerId]) users[partnerId].inCall = true;

      // المتصل الأول (Caller) يُرسل العرض
      socket.emit('matched', {
        role: 'caller',
        partnerId: users[partnerId]?.id,
      });

      // المتصل الثاني (Callee) ينتظر العرض
      io.to(partnerId).emit('matched', {
        role: 'callee',
        partnerId: userId,
      });

      broadcastStats();
    } else {
      // لا يوجد شريك — انتظر في القائمة
      addToQueue(lang, socket.id);
      socket.emit('waiting', { queueSize: (waitingQueues[lang] || []).length });
      console.log(`⏳ Waiting: ${socket.id.slice(0,6)} [${lang}]`);
    }
  });

  // ── ② WebRTC Signaling ────────────────────────────────
  // يُعيد توجيه رسائل WebRTC للشريك مباشرة

  // الـ Caller يُرسل SDP Offer
  socket.on('webrtc-offer', ({ offer }) => {
    const partnerId = activePairs[socket.id];
    if (partnerId) {
      io.to(partnerId).emit('webrtc-offer', { offer });
    }
  });

  // الـ Callee يُرسل SDP Answer
  socket.on('webrtc-answer', ({ answer }) => {
    const partnerId = activePairs[socket.id];
    if (partnerId) {
      io.to(partnerId).emit('webrtc-answer', { answer });
    }
  });

  // تبادل ICE Candidates (مسار الاتصال)
  socket.on('ice-candidate', ({ candidate }) => {
    const partnerId = activePairs[socket.id];
    if (partnerId) {
      io.to(partnerId).emit('ice-candidate', { candidate });
    }
  });

  // ── ③ إنهاء المكالمة ──────────────────────────────────
  socket.on('end-call', () => {
    const partnerId = unpairUsers(socket.id);
    const user = users[socket.id];
    if (user) user.inCall = false;

    if (partnerId) {
      io.to(partnerId).emit('partner-left');
      if (users[partnerId]) users[partnerId].inCall = false;
      console.log(`📵 Call ended: ${socket.id.slice(0,6)} ↔ ${partnerId.slice(0,6)}`);
    }
    broadcastStats();
  });

  // ── ④ إلغاء البحث ─────────────────────────────────────
  socket.on('cancel-search', () => {
    removeFromQueue(socket.id);
    socket.emit('search-cancelled');
    console.log(`❌ Search cancelled: ${socket.id.slice(0,6)}`);
  });

  // ── ⑤ قطع الاتصال ────────────────────────────────────
  socket.on('disconnect', () => {
    removeFromQueue(socket.id);
    const partnerId = unpairUsers(socket.id);

    if (partnerId) {
      io.to(partnerId).emit('partner-left');
      if (users[partnerId]) users[partnerId].inCall = false;
    }

    delete users[socket.id];
    console.log(`❌ Disconnected: ${socket.id.slice(0,6)} (total: ${getOnlineCount()})`);
    broadcastStats();
  });

  // ── ⑥ Ping للإبقاء على الاتصال ───────────────────────
  socket.on('ping', () => socket.emit('pong'));
});

// ─── REST API ────────────────────────────────────────────
app.get('/api/stats', (req, res) => {
  res.json({
    online:      getOnlineCount(),
    activeCalls: Math.floor(getActiveCalls()),
    totalCalls:  stats.totalCalls,
    totalUsers:  stats.totalUsers,
    queues:      Object.fromEntries(
      Object.entries(waitingQueues).map(([k, v]) => [k, v.length])
    ),
  });
});

app.get('/health', (req, res) => {
  res.json({ status: 'ok', uptime: process.uptime() });
});

// Serve frontend
app.get('*', (req, res) => {
  res.sendFile(path.join(__dirname, '../client/index.html'));
});

// ─── Start Server ────────────────────────────────────────
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`
╔══════════════════════════════════════╗
║     🎙️  SoundMatch Server           ║
║     Running on port ${PORT}            ║
╚══════════════════════════════════════╝
  `);
});
