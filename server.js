const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');
const fs = require('fs');
const pino = require('pino');
const baileys = require('baileys');

const {
  default: makeWASocket,
  useMultiFileAuthState,
  DisconnectReason,
  delay,
  fetchLatestBaileysVersion,
  Browsers,
  makeCacheableSignalKeyStore
} = baileys;

const normalizeJid =
  typeof baileys.jidNormalizedUser === 'function'
    ? baileys.jidNormalizedUser
    : (jid) => {
        const raw = String(jid || '').trim();
        if (!raw) return '';
        const [userPart, domainPart] = raw.split('@');
        const cleanUser = String(userPart || '').split(':')[0];
        return domainPart ? `${cleanUser}@${domainPart}` : cleanUser;
      };

const app = express();
const server = http.createServer(app);
const io = new Server(server);

const SESSION_DIR = process.env.SESSION_DIR || 'auth';
const STATE_FILE = 'loop_state.json';
const MIN_CUSTOM_DELAY = 500;

if (!fs.existsSync(SESSION_DIR)) {
  fs.mkdirSync(SESSION_DIR, { recursive: true });
}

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

function parseQuoteList(raw) {
  return String(raw || '')
    .split(/['\r\n]+/)
    .map((s) => s.trim())
    .filter(Boolean);
}

function parseCustomDelayMs(rawDelay, fallbackMs = 5000) {
  const num = Number(rawDelay);
  if (!Number.isFinite(num) || num <= 0) return fallbackMs;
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
      gcJob: gcJob
        ? {
            active: gcJob.active,
            rawTarget: gcJob.rawTarget,
            groupJid: gcJob.groupJid,
            tagNumbers: gcJob.tagNumbers,
            delayMs: gcJob.delayMs,
            lineIndex: gcJob.lineIndex
          }
        : null,
      dmJob: dmJob
        ? {
            active: dmJob.active,
            dmJids: dmJob.dmJids,
            delayMs: dmJob.delayMs,
            lineIndex: dmJob.lineIndex,
            targetIndex: dmJob.targetIndex
          }
        : null
    };
    fs.writeFileSync(STATE_FILE, JSON.stringify(payload, null, 2));
  } catch {}
}

const persisted = loadSavedState();
let savedLines = Array.isArray(persisted?.lines) ? persisted.lines : [];

let gcJob = persisted?.gcJob?.active
  ? {
      active: true,
      rawTarget: persisted.gcJob.rawTarget || '',
      groupJid: persisted.gcJob.groupJid || null,
      tagNumbers: Array.isArray(persisted.gcJob.tagNumbers) ? persisted.gcJob.tagNumbers : [],
      delayMs: parseCustomDelayMs(persisted.gcJob.delayMs, 5000),
      lineIndex: persisted.gcJob.lineIndex || 0,
      timer: null,
      busy: false
    }
  : null;

let dmJob = persisted?.dmJob?.active
  ? {
      active: true,
      dmJids: Array.isArray(persisted.dmJob.dmJids) ? persisted.dmJob.dmJids : [],
      delayMs: parseCustomDelayMs(persisted.dmJob.delayMs, 5000),
      lineIndex: persisted.dmJob.lineIndex || 0,
      targetIndex: persisted.dmJob.targetIndex || 0,
      timer: null,
      busy: false
    }
  : null;

let appState = {
  status: 'Offline',
  connectedNumber: 'Not Connected',
  lineCount: savedLines.length,
  gcRunning: Boolean(gcJob?.active),
  dmRunning: Boolean(dmJob?.active),
  dmTargetCount: dmJob?.dmJids?.length || 0,
  gcDelayMs: gcJob?.delayMs || 5000,
  dmDelayMs: dmJob?.delayMs || 5000
};

function broadcastState() {
  appState.lineCount = savedLines.length;
  appState.gcRunning = Boolean(gcJob?.active);
  appState.dmRunning = Boolean(dmJob?.active);
  appState.dmTargetCount = dmJob?.dmJids?.length || 0;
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

  const jidMatch = input.match(/(\d{6,}-?\d*@g\.us)/);
  if (jidMatch) return jidMatch[1];
  if (input.endsWith('@g.us')) return input;

  const inviteMatch = input.match(
    /(?:https?:\/\/)?(?:chat\.whatsapp\.com|whatsapp\.com\/invite)\/([A-Za-z0-9_-]{6,})/
  );
  if (inviteMatch && sock) {
    const code = inviteMatch[1];
    try {
      const info = await sock.groupGetInviteInfo(code);
      if (info?.id) return info.id;
    } catch {}

    try {
      const joinedId = await sock.groupAcceptInvite(code);
      if (joinedId) return joinedId;
    } catch {}

    try {
      const groups = await sock.groupFetchAllParticipating();
      const matched = Object.values(groups || {}).find(
        (g) => String(g?.subject || '').toLowerCase() === input.toLowerCase()
      );
      if (matched?.id) return matched.id;
    } catch {}
  }

  return null;
}

async function buildGroupMentions(groupJid, rawTagInputs) {
  const cleanNums = (Array.isArray(rawTagInputs) ? rawTagInputs : [])
    .map(normalizeNum)
    .filter((n) => n.length >= 7);

  if (!cleanNums.length) return { tagText: '', mentions: [], matchedCount: 0, details: [] };

  let participants = [];
  try {
    const meta = await sock.groupMetadata(groupJid);
    participants = Array.isArray(meta?.participants) ? meta.participants : [];
  } catch (err) {
    logEvent('error', `[GROUP META ERR] ${err.message}`);
  }

  const mentions = [];
  const tagLabels = [];
  const details = [];
  let matchedCount = 0;

  for (const num of cleanNums) {
    let matchedParticipant = null;

    for (const p of participants) {
      const candidates = [p?.jid, p?.id, p?.lid, p?.phoneNumber].filter(Boolean);
      const hit = candidates.some((c) => {
        const key = jidKey(c);
        return (
          key === num ||
          (key.length >= 7 && num.endsWith(key)) ||
          (num.length >= 7 && key.endsWith(num))
        );
      });
      if (hit) {
        matchedParticipant = p;
        break;
      }
    }

    if (!matchedParticipant && typeof sock?.onWhatsApp === 'function') {
      try {
        const [waCheck] = await sock.onWhatsApp(num);
        if (waCheck?.exists && waCheck?.jid) {
          const foundInGc = participants.find((p) => {
            const pId = normalizeJid(p?.jid || p?.id || '');
            const waId = normalizeJid(waCheck.jid);
            return pId && waId && pId === waId;
          });
          if (foundInGc) {
            matchedParticipant = foundInGc;
          }
        }
      } catch {}
    }

    if (matchedParticipant) {
      matchedCount += 1;
      const exactJid =
        matchedParticipant?.lid || matchedParticipant?.jid || matchedParticipant?.id;
      const mentionTarget = exactJid.endsWith('@lid')
        ? exactJid
        : normalizeJid(exactJid);
      const handleText = `@${jidKey(mentionTarget)}`;

      if (!mentions.includes(mentionTarget)) {
        mentions.push(mentionTarget);
      }
      tagLabels.push(handleText);
      details.push(`${num}->${handleText}`);
    } else {
      const fallbackJid = `${num}@s.whatsapp.net`;
      const handleText = `@${num}`;
      if (!mentions.includes(fallbackJid)) {
        mentions.push(fallbackJid);
      }
      tagLabels.push(handleText);
      details.push(`${num}->UNMATCHED`);
    }
  }

  return {
    tagText: tagLabels.join(' '),
    mentions,
    matchedCount,
    details
  };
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
    logEvent('error', `[SEND ERROR] ${err.message}`);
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
      if (!gcJob.groupJid && gcJob.rawTarget) {
        gcJob.groupJid = await resolveGroupJid(gcJob.rawTarget);
        saveStateToDisk();
      }
      if (!gcJob.groupJid) {
        logEvent('error', '[GC] Invalid Group Link or JID.');
        return;
      }

      const line = savedLines[gcJob.lineIndex % savedLines.length];
      const currentLineNum = (gcJob.lineIndex % savedLines.length) + 1;
      gcJob.lineIndex = (gcJob.lineIndex + 1) % savedLines.length;
      saveStateToDisk();

      const { tagText, mentions, details } = await buildGroupMentions(
        gcJob.groupJid,
        gcJob.tagNumbers
      );
      if (mentions.length > 0) {
        const finalMsg = `${tagText} ${line}`;
        const sent = await sendLineWithCustomGap(gcJob.groupJid, finalMsg, mentions, gcJob.delayMs);
        if (sent) {
          logEvent(
            'success',
            `[GC @${gcJob.delayMs}ms] Line #${currentLineNum} | ${details.join(', ')}`
          );
        }
      } else {
        const sent = await sendLineWithCustomGap(gcJob.groupJid, line, [], gcJob.delayMs);
        if (sent) {
          logEvent('success', `[GC @${gcJob.delayMs}ms] Line #${currentLineNum} sent`);
        }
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
    if (!dmJob.dmJids.length) return;

    dmJob.busy = true;
    try {
      const targetJid = dmJob.dmJids[dmJob.targetIndex % dmJob.dmJids.length];
      dmJob.targetIndex = (dmJob.targetIndex + 1) % dmJob.dmJids.length;

      const line = savedLines[dmJob.lineIndex % savedLines.length];
      const currentLineNum = (dmJob.lineIndex % savedLines.length) + 1;
      dmJob.lineIndex = (dmJob.lineIndex + 1) % savedLines.length;
      saveStateToDisk();

      const sent = await sendLineWithCustomGap(targetJid, line, [], dmJob.delayMs);
      if (sent) {
        logEvent('success', `[DM @${dmJob.delayMs}ms] Line #${currentLineNum} -> ${jidKey(targetJid)}`);
      }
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
      if (
        !state.creds.registered &&
        !pairAsked &&
        pendingPhone &&
        (connection === 'connecting' || connection === 'open' || !connection)
      ) {
        pairAsked = true;
        try {
          await delay(3000);
          let code = await sock.requestPairingCode(pendingPhone);
          code = code?.match(/.{1,4}/g)?.join('-') || code;
          logEvent('success', `[PAIRING] Code ready for +${pendingPhone}.`);
          io.emit('pairing_code', code);
        } catch (err) {
          pairAsked = false;
          logEvent('error', `[PAIRING FAILED] ${err.message}`);
        }
      }

      if (connection === 'open') {
        isConnecting = false;
        pendingPhone = null;
        const num = sock.user?.id ? jidKey(sock.user.id) : 'Connected';
        appState.status = 'Online';
        appState.connectedNumber = num;
        broadcastState();
        logEvent('success', `[ONLINE] Connected (+${num}).`);

        if (gcJob?.active) {
          logEvent('info', `[GC] Resuming loop (${gcJob.delayMs}ms).`);
          runGcInterval();
        }
        if (dmJob?.active) {
          logEvent('info', `[DM] Resuming loop (${dmJob.delayMs}ms).`);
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
        logEvent('error', `[OFFLINE] Closed (${code || 'N/A'}).`);

        if (code !== DisconnectReason.loggedOut) {
          setTimeout(() => connectWhatsApp(pendingPhone), 7000);
        } else {
          pendingPhone = null;
          if (fs.existsSync(SESSION_DIR)) fs.rmSync(SESSION_DIR, { recursive: true, force: true });
          logEvent('info', '[SESSION] Logged out.');
        }
      }
    });
  } catch (err) {
    isConnecting = false;
    logEvent('error', `[SOCKET ERROR] ${err.message}`);
    setTimeout(() => connectWhatsApp(pendingPhone), 7000);
  }
}

io.on('connection', (socket) => {
  broadcastState();

  socket.on('pair_bot', async ({ phone }) => {
    const clean = normalizeNum(phone);
    if (!clean || clean.length < 10) {
      return logEvent('error', '[ERROR] Enter valid WhatsApp number.');
    }
    logEvent('info', `[PAIRING] Generating code for +${clean}...`);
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
      try {
        await sock.logout();
      } catch {}
      sock = null;
    }
    if (fs.existsSync(SESSION_DIR)) fs.rmSync(SESSION_DIR, { recursive: true, force: true });
    appState.status = 'Offline';
    appState.connectedNumber = 'Not Connected';
    broadcastState();
    logEvent('info', '[LOGOUT] Logged out.');
  });

  socket.on('upload_lines', ({ lines }) => {
    if (!Array.isArray(lines) || !lines.length) {
      return logEvent('error', '[ERROR] File is empty.');
    }
    savedLines = lines.map((l) => String(l).trim()).filter(Boolean);
    saveStateToDisk();
    broadcastState();
    logEvent('success', `[LINES] ${savedLines.length} lines loaded.`);
  });

  socket.on('start_gc_loop', async ({ gcTarget, tagNumbers, delayMs, lines }) => {
    if (Array.isArray(lines) && lines.length) {
      savedLines = lines.map((l) => String(l).trim()).filter(Boolean);
    }
    if (!savedLines.length) {
      return logEvent('error', '[ERROR] Upload .txt file first.');
    }
    if (!sock || appState.status !== 'Online') {
      return logEvent('error', '[ERROR] Pair WhatsApp first.');
    }

    const rawTarget = String(gcTarget || '').trim();
    const resolvedJid = await resolveGroupJid(rawTarget);
    if (!resolvedJid) {
      return logEvent('error', '[ERROR] Invalid Group Link or JID.');
    }

    const parsedTags = Array.isArray(tagNumbers) ? tagNumbers : parseQuoteList(tagNumbers);
    const cleanTags = parsedTags.map(normalizeNum).filter((n) => n.length >= 7);

    if (gcJob?.timer) clearInterval(gcJob.timer);
    const customMs = parseCustomDelayMs(delayMs, 5000);

    gcJob = {
      active: true,
      rawTarget,
      groupJid: resolvedJid,
      tagNumbers: cleanTags,
      delayMs: customMs,
      lineIndex: 0,
      timer: null,
      busy: false
    };

    saveStateToDisk();
    broadcastState();
    runGcInterval();
    logEvent('success', `[GC START] ${resolvedJid} | Tags: ${cleanTags.length} | Delay: ${customMs}ms`);
  });

  socket.on('update_gc_delay', ({ delayMs }) => {
    const customMs = parseCustomDelayMs(delayMs, 5000);
    appState.gcDelayMs = customMs;
    if (gcJob && gcJob.active) {
      gcJob.delayMs = customMs;
      saveStateToDisk();
      runGcInterval();
      logEvent('success', `[GC DELAY] ${customMs}ms`);
    } else {
      logEvent('info', `[GC DELAY] ${customMs}ms`);
    }
    broadcastState();
  });

  socket.on('stop_gc_loop', () => {
    if (gcJob?.timer) clearInterval(gcJob.timer);
    gcJob = null;
    saveStateToDisk();
    broadcastState();
    logEvent('info', '[GC STOP] Stopped & cleared.');
  });

  socket.on('start_dm_loop', ({ dmNumbers, delayMs, lines }) => {
    if (Array.isArray(lines) && lines.length) {
      savedLines = lines.map((l) => String(l).trim()).filter(Boolean);
    }
    if (!savedLines.length) {
      return logEvent('error', '[ERROR] Upload .txt file first.');
    }
    if (!sock || appState.status !== 'Online') {
      return logEvent('error', '[ERROR] Pair WhatsApp first.');
    }

    const parsedNums = Array.isArray(dmNumbers) ? dmNumbers : parseQuoteList(dmNumbers);
    const cleanNumbers = parsedNums.map(normalizeNum).filter((n) => n.length >= 7);

    if (!cleanNumbers.length) {
      return logEvent('error', '[ERROR] Enter valid DM number(s).');
    }

    const dmJids = cleanNumbers.map((n) => `${n}@s.whatsapp.net`);
    if (dmJob?.timer) clearInterval(dmJob.timer);
    const customMs = parseCustomDelayMs(delayMs, 5000);

    dmJob = {
      active: true,
      dmJids,
      delayMs: customMs,
      lineIndex: 0,
      targetIndex: 0,
      timer: null,
      busy: false
    };

    saveStateToDisk();
    broadcastState();
    runDmInterval();
    logEvent('success', `[DM START] ${dmJids.length} target(s) | Delay: ${customMs}ms`);
  });

  socket.on('update_dm_delay', ({ delayMs }) => {
    const customMs = parseCustomDelayMs(delayMs, 5000);
    appState.dmDelayMs = customMs;
    if (dmJob && dmJob.active) {
      dmJob.delayMs = customMs;
      saveStateToDisk();
      runDmInterval();
      logEvent('success', `[DM DELAY] ${customMs}ms`);
    } else {
      logEvent('info', `[DM DELAY] ${customMs}ms`);
    }
    broadcastState();
  });

  socket.on('stop_dm_loop', () => {
    if (dmJob?.timer) clearInterval(dmJob.timer);
    dmJob = null;
    saveStateToDisk();
    broadcastState();
    logEvent('info', '[DM STOP] Stopped.');
  });
});

if (fs.existsSync(path.join(SESSION_DIR, 'creds.json'))) {
  connectWhatsApp();
}

setInterval(() => {
  const url =
    process.env.RENDER_EXTERNAL_URL || `http://127.0.0.1:${process.env.PORT || 3000}`;
  fetch(`${url}/health`).catch(() => {});
}, 5 * 60 * 1000);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`LEVI Empire Engine running on port ${PORT}`);
});
