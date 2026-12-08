const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');
const fs = require('fs');
const pino = require('pino');
const {
  default: makeWASocket,
  useMultiFileAuthState,
  DisconnectReason,
  delay,
  fetchLatestBaileysVersion,
  Browsers,
  makeCacheableSignalKeyStore
} = require('@whiskeysockets/baileys');

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const SESSION_DIR = process.env.SESSION_DIR || 'auth';
const STATE_FILE = 'loop_state.json';
const MIN_CUSTOM_DELAY = 500; // minimum 0.5s (500ms) safety guard against 0/negative values

if (!fs.existsSync(SESSION_DIR)) fs.mkdirSync(SESSION_DIR, { recursive: true });

app.use(express.static(path.join(__dirname, 'public')));
app.use(express.json());

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'public', 'index.html'));
});

app.get('/health', (req, res) => {
  res.status(200).json({ ok: true, status: appState.status });
});

const normalizeNum = (v) => String(v || '').replace(/\D/g, '');
const jidKey = (jid) => String(jid || '').split('@')[0].split(':')[0];

function parseCustomDelayMs(rawDelay, fallbackMs = 5000) {
  const num = Number(rawDelay);
  if (!Number.isFinite(num) || num <= 0) return fallbackMs;
  // Agar value 120 se chhoti hai toh usse seconds samajh kar ms mein convert karo (jaise 3 -> 3000ms, 1.5 -> 1500ms)
  const ms = num <= 120 ? Math.round(num * 1000) : Math.round(num);
  return Math.max(MIN_CUSTOM_DELAY, ms);
}

function logEvent(type, msg) {
  const time = new Date().toLocaleTimeString('en-GB', { hour12: false });
  const line = `[${time}] ${msg}`;
  console.log(line);
  io.emit('log', { type, msg: line });
}

function loadSavedState() {
  try {
    if (!fs.existsSync(STATE_FILE)) return null;
    return JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
  } catch {
    return null;
  }
}

function saveStateToDisk() {
  try {
    const payload = {
      lines: savedLines,
      gcJob: gcJob ? {
        active: gcJob.active,
        rawTarget: gcJob.rawTarget,
        groupJid: gcJob.groupJid,
        tagNumber: gcJob.tagNumber,
        delayMs: gcJob.delayMs,
        index: gcJob.index
      } : null,
      dmJob: dmJob ? {
        active: dmJob.active,
        dmJid: dmJob.dmJid,
        delayMs: dmJob.delayMs,
        index: dmJob.index
      } : null
    };
    fs.writeFileSync(STATE_FILE, JSON.stringify(payload, null, 2));
  } catch {}
}

const persisted = loadSavedState();
let savedLines = Array.isArray(persisted?.lines) ? persisted.lines : [];

let gcJob = persisted?.gcJob?.active ? {
  active: true,
  rawTarget: persisted.gcJob.rawTarget,
  groupJid: persisted.gcJob.groupJid,
  tagNumber: persisted.gcJob.tagNumber || '',
  delayMs: parseCustomDelayMs(persisted.gcJob.delayMs, 5000),
  index: persisted.gcJob.index || 0,
  timer: null,
  busy: false
} : null;

let dmJob = persisted?.dmJob?.active ? {
  active: true,
  dmJid: persisted.dmJob.dmJid,
  delayMs: parseCustomDelayMs(persisted.dmJob.delayMs, 5000),
  index: persisted.dmJob.index || 0,
  timer: null,
  busy: false
} : null;

let appState = {
  status: 'Offline',
  connectedNumber: 'Not Connected',
  lineCount: savedLines.length,
  gcRunning: Boolean(gcJob?.active),
  dmRunning: Boolean(dmJob?.active),
  gcDelayMs: gcJob?.delayMs || 5000,
  dmDelayMs: dmJob?.delayMs || 5000
};

function broadcastState() {
  appState.lineCount = savedLines.length;
  appState.gcRunning = Boolean(gcJob?.active);
  appState.dmRunning = Boolean(dmJob?.active);
  appState.gcDelayMs = gcJob?.delayMs || appState.gcDelayMs || 5000;
  appState.dmDelayMs = dmJob?.delayMs || appState.dmDelayMs || 5000;
  io.emit('status_update', appState);
}

let sock = null;
let isConnecting = false;
let pendingPhone = null;

async function resolveGroupJid(rawTarget) {
  const input = String(rawTarget || '').trim();
  if (!input) return null;

  if (input.endsWith('@g.us')) {
    return input;
  }

  const inviteMatch = input.match(/chat\.whatsapp\.com\/([A-Za-z0-9_-]+)/);
  if (inviteMatch && sock) {
    const code = inviteMatch[1];
    try {
      const info = await sock.groupGetInviteInfo(code);
      if (info?.id) return info.id;
    } catch {
      const joinedId = await sock.groupAcceptInvite(code);
      if (joinedId) return joinedId;
    }
  }
  return null;
}

async function sendLineWithCustomGap(targetJid, text, mentions = [], customDelayMs = 5000) {
  if (!sock || appState.status !== 'Online') return false;
  try {
    const typingWait = Math.min(1800, Math.max(250, Math.floor(customDelayMs * 0.35)));
    await sock.sendPresenceUpdate('composing', targetJid).catch(() => {});
    await delay(typingWait);
    await sock.sendPresenceUpdate('paused', targetJid).catch(() => {});
    await sock.sendMessage(targetJid, mentions.length ? { text, mentions } : { text });
    return true;
  } catch (err) {
    logEvent('error', `⚠️ Send error: ${err.message}`);
    return false;
  }
}

function runGcInterval() {
  if (!gcJob || !gcJob.active) return;
  if (gcJob.timer) clearInterval(gcJob.timer);

  gcJob.timer = setInterval(async () => {
    if (!gcJob || !gcJob.active || gcJob.busy) return;
    if (!sock || appState.status !== 'Online') return;
    if (!savedLines.length) return;

    gcJob.busy = true;
    try {
      if (!gcJob.groupJid) {
        gcJob.groupJid = await resolveGroupJid(gcJob.rawTarget);
        saveStateToDisk();
      }
      if (!gcJob.groupJid) {
        logEvent('error', '❌ Invalid Group Link/JID — waiting for valid link.');
        return;
      }

      const line = savedLines[gcJob.index % savedLines.length];
      gcJob.index = (gcJob.index + 1) % savedLines.length;
      saveStateToDisk();

      const tagDigits = normalizeNum(gcJob.tagNumber);
      if (tagDigits.length >= 10) {
        const tagJid = `${tagDigits}@s.whatsapp.net`;
        const finalMsg = `@${tagDigits} ${line}`;
        const sent = await sendLineWithCustomGap(gcJob.groupJid, finalMsg, [tagJid], gcJob.delayMs);
        if (sent) logEvent('success', `📤 [GC @${gcJob.delayMs}ms] Tagged line #${gcJob.index || savedLines.length}`);
      } else {
        const sent = await sendLineWithCustomGap(gcJob.groupJid, line, [], gcJob.delayMs);
        if (sent) logEvent('success', `📤 [GC @${gcJob.delayMs}ms] Line #${gcJob.index || savedLines.length}`);
      }
    } finally {
      gcJob.busy = false;
    }
  }, gcJob.delayMs);
}

function runDmInterval() {
  if (!dmJob || !dmJob.active) return;
  if (dmJob.timer) clearInterval(dmJob.timer);

  dmJob.timer = setInterval(async () => {
    if (!dmJob || !dmJob.active || dmJob.busy) return;
    if (!sock || appState.status !== 'Online') return;
    if (!savedLines.length) return;

    dmJob.busy = true;
    try {
      const line = savedLines[dmJob.index % savedLines.length];
      dmJob.index = (dmJob.index + 1) % savedLines.length;
      saveStateToDisk();

      const sent = await sendLineWithCustomGap(dmJob.dmJid, line, [], dmJob.delayMs);
      if (sent) logEvent('success', `📤 [DM @${dmJob.delayMs}ms] Line #${dmJob.index || savedLines.length}`);
    } finally {
      dmJob.busy = false;
    }
  }, dmJob.delayMs);
}

async function connectWhatsApp(phone = null) {
  if (phone) pendingPhone = normalizeNum(phone);
  if (isConnecting) return;
  isConnecting = true;

  try {
    const { state, saveCreds } = await useMultiFileAuthState(SESSION_DIR);
    const { version } = await fetchLatestBaileysVersion();

    sock = makeWASocket({
      version,
      logger: pino({ level: 'silent' }),
      auth: {
        creds: state.creds,
        keys: makeCacheableSignalKeyStore(state.keys, pino({ level: 'silent' }))
      },
      browser: Browsers.ubuntu('Chrome'),
      printQRInTerminal: false,
      markOnlineOnConnect: false,
      syncFullHistory: false,
      keepAliveIntervalMs: 25000
    });

    sock.ev.on('creds.update', saveCreds);
    let pairAsked = false;

    sock.ev.on('connection.update', async ({ connection, lastDisconnect }) => {
      if (!state.creds.registered && !pairAsked && pendingPhone && (connection === 'connecting' || connection === 'open' || !connection)) {
        pairAsked = true;
        try {
          await delay(3000);
          let code = await sock.requestPairingCode(pendingPhone);
          code = code?.match(/.{1,4}/g)?.join('-') || code;
          logEvent('success', `🔑 Pairing code ready for +${pendingPhone}`);
          io.emit('pairing_code', code);
        } catch (err) {
          pairAsked = false;
          logEvent('error', `❌ Pairing failed: ${err.message}`);
        }
      }

      if (connection === 'open') {
        isConnecting = false;
        pendingPhone = null;
        const num = sock.user?.id ? jidKey(sock.user.id) : 'Connected';
        appState.status = 'Online';
        appState.connectedNumber = num;
        broadcastState();
        logEvent('success', `🟢 WhatsApp Online (+${num})`);

        if (gcJob?.active) {
          logEvent('info', `🔄 Resuming locked Group loop (${gcJob.delayMs}ms)...`);
          runGcInterval();
        }
        if (dmJob?.active) {
          logEvent('info', `🔄 Resuming DM loop (${dmJob.delayMs}ms)...`);
          runDmInterval();
        }
      }

      if (connection === 'close') {
        isConnecting = false;
        pairAsked = false;
        const code = lastDisconnect?.error?.output?.statusCode;
        appState.status = 'Offline';
        appState.connectedNumber = 'Not Connected';
        broadcastState();
        logEvent('error', `🔴 Connection closed (Code: ${code || 'N/A'})`);

        if (code !== DisconnectReason.loggedOut) {
          setTimeout(() => connectWhatsApp(pendingPhone), 7000);
        } else {
          pendingPhone = null;
          if (fs.existsSync(SESSION_DIR)) fs.rmSync(SESSION_DIR, { recursive: true, force: true });
          logEvent('info', '🚪 Session logged out.');
        }
      }
    });
  } catch (err) {
    isConnecting = false;
    logEvent('error', `⚠️ Socket error: ${err.message}`);
    setTimeout(() => connectWhatsApp(pendingPhone), 7000);
  }
}

io.on('connection', (socket) => {
  broadcastState();

  socket.on('pair_bot', async ({ phone }) => {
    const clean = normalizeNum(phone);
    if (!clean || clean.length < 10) {
      return logEvent('error', '⚠️ Valid WhatsApp number daalo.');
    }
    logEvent('info', `⏳ Generating pairing code for +${clean}...`);
    await connectWhatsApp(clean);
  });

  socket.on('logout_bot', async () => {
    if (gcJob?.timer) clearInterval(gcJob.timer);
    if (dmJob?.timer) clearInterval(dmJob.timer);
    gcJob = null;
    dmJob = null;
    saveStateToDisk();

    pendingPhone = null;
    if (sock) {
      try { await sock.logout(); } catch {}
      sock = null;
    }
    if (fs.existsSync(SESSION_DIR)) fs.rmSync(SESSION_DIR, { recursive: true, force: true });
    appState.status = 'Offline';
    appState.connectedNumber = 'Not Connected';
    broadcastState();
    logEvent('info', '🛑 Logged out & cleared session.');
  });

  socket.on('upload_lines', ({ lines }) => {
    if (!Array.isArray(lines) || !lines.length) {
      return logEvent('error', '⚠️ File empty hai.');
    }
    savedLines = lines.map(l => String(l).trim()).filter(Boolean);
    saveStateToDisk();
    broadcastState();
    logEvent('success', `✅ ${savedLines.length} lines saved & ready.`);
  });

  socket.on('start_gc_loop', async ({ gcTarget, tagNumber, delayMs, lines }) => {
    if (Array.isArray(lines) && lines.length) {
      savedLines = lines.map(l => String(l).trim()).filter(Boolean);
    }
    if (!savedLines.length) {
      return logEvent('error', '⚠️ Pehle .txt file upload karo.');
    }
    if (!sock || appState.status !== 'Online') {
      return logEvent('error', '⚠️ Pehle WhatsApp number pair karke Online lao.');
    }

    const resolvedJid = await resolveGroupJid(gcTarget);
    if (!resolvedJid) {
      return logEvent('error', '❌ Invalid Group Link ya Group JID.');
    }

    if (gcJob?.timer) clearInterval(gcJob.timer);
    const customMs = parseCustomDelayMs(delayMs, 5000);

    gcJob = {
      active: true,
      rawTarget: gcTarget,
      groupJid: resolvedJid,
      tagNumber: normalizeNum(tagNumber),
      delayMs: customMs,
      index: 0,
      timer: null,
      busy: false
    };

    saveStateToDisk();
    broadcastState();
    runGcInterval();
    logEvent('success', `🚀 GC Loop LOCKED & STARTED (${resolvedJid}) • Custom Delay: ${customMs}ms`);
  });

  socket.on('update_gc_delay', ({ delayMs }) => {
    const customMs = parseCustomDelayMs(delayMs, 5000);
    appState.gcDelayMs = customMs;
    if (gcJob && gcJob.active) {
      gcJob.delayMs = customMs;
      saveStateToDisk();
      runGcInterval();
      logEvent('success', `⚡ GC Custom Delay updated live to ${customMs}ms`);
    } else {
      logEvent('info', `⚡ GC Custom Delay set to ${customMs}ms`);
    }
    broadcastState();
  });

  socket.on('stop_gc_loop', () => {
    if (gcJob?.timer) clearInterval(gcJob.timer);
    gcJob = null;
    saveStateToDisk();
    broadcastState();
    logEvent('info', '🛑 GC Loop stopped & link removed.');
  });

  socket.on('start_dm_loop', ({ dmNumber, delayMs, lines }) => {
    if (Array.isArray(lines) && lines.length) {
      savedLines = lines.map(l => String(l).trim()).filter(Boolean);
    }
    if (!savedLines.length) {
      return logEvent('error', '⚠️ Pehle .txt file upload karo.');
    }
    if (!sock || appState.status !== 'Online') {
      return logEvent('error', '⚠️ Pehle WhatsApp number pair karke Online lao.');
    }

    const digits = normalizeNum(dmNumber);
    if (!digits || digits.length < 10) {
      return logEvent('error', '⚠️ Valid DM target number daalo.');
    }

    if (dmJob?.timer) clearInterval(dmJob.timer);
    const customMs = parseCustomDelayMs(delayMs, 5000);

    dmJob = {
      active: true,
      dmJid: `${digits}@s.whatsapp.net`,
      delayMs: customMs,
      index: 0,
      timer: null,
      busy: false
    };

    saveStateToDisk();
    broadcastState();
    runDmInterval();
    logEvent('success', `🚀 DM Loop STARTED (+${digits}) • Custom Delay: ${customMs}ms`);
  });

  socket.on('update_dm_delay', ({ delayMs }) => {
    const customMs = parseCustomDelayMs(delayMs, 5000);
    appState.dmDelayMs = customMs;
    if (dmJob && dmJob.active) {
      dmJob.delayMs = customMs;
      saveStateToDisk();
      runDmInterval();
      logEvent('success', `⚡ DM Custom Delay updated live to ${customMs}ms`);
    } else {
      logEvent('info', `⚡ DM Custom Delay set to ${customMs}ms`);
    }
    broadcastState();
  });

  socket.on('stop_dm_loop', () => {
    if (dmJob?.timer) clearInterval(dmJob.timer);
    dmJob = null;
    saveStateToDisk();
    broadcastState();
    logEvent('info', '🛑 DM Loop stopped.');
  });
});

if (fs.existsSync(path.join(SESSION_DIR, 'creds.json'))) {
  connectWhatsApp();
}

setInterval(() => {
  const url = process.env.RENDER_EXTERNAL_URL || `http://127.0.0.1:${process.env.PORT || 3000}`;
  fetch(`${url}/health`).catch(() => {});
}, 5 * 60 * 1000);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`🔥 LEVI Line Engine running on port ${PORT}`);
});
