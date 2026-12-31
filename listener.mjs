/**
 * ABA PayWay Telegram Group Listener Bridge — Strict Whitelist & Zero-Overlap Edition v2.6 (listener.mjs)
 * Synchronized 1:1 with Solaris Cafe `index.html` Application Workspace.
 *
 * Root-Cause Fixes for Render `RPCError: 406: AUTH_KEY_DUPLICATED`:
 *   1. Firestore Lease Handoff (`system_settings/aba_listener_lease`):
 *      During Render zero-downtime deploys, the new container signals the old container via Firestore
 *      to disconnect from Telegram FIRST before the new container calls `client.connect()`.
 *   2. Graceful `SIGTERM` / `SIGINT` Shutdown:
 *      Cleanly disconnects the MTProto socket when Render stops a container.
 *   3. Session Revocation Guard (No Crash Loops):
 *      Detects `AUTH_KEY_DUPLICATED` / `AUTH_KEY_UNREGISTERED` / `SESSION_REVOKED`, reports the exact
 *      status to Firestore `system_settings/aba_live_feed` and `/`, and avoids hammering Telegram.
 *   4. Reduced Background Sweep Pressure:
 *      Relies on instant `NewMessage` push events with a safe 15s fallback sweep to avoid FLOOD_WAIT.
 *
 * New in v2.5:
 *   5. The live feed document keeps only the newest 35 payments. Before, old payments were never removed,
 *      so the document grew until Firestore's 1 MB limit, and every open device downloaded it again every 45s.
 *   6. A payment is only ever CREATED, never overwritten. Before, a restart or a retry could reset
 *      `claimedByOrderId` to null, which made a used payment look unused.
 *   7. Heartbeat moved to its own document (`system_settings/aba_listener_status`), every 5 minutes.
 *      Chat IDs are watched live instead of re-reading all shops and secrets every 45s.
 *   8. If Telegram cannot be reached, it keeps trying by itself (before, one failed start stopped it until a restart),
 *      and a connection that has gone silent is rebuilt.
 *   9. Payment messages must come from the PayWay bot. A copied or typed message in the group is ignored.
 *  10. Payment times are read as Cambodia time (UTC+7) on any server.
 *
 * New in v2.6 (faster):
 *  11. The safety check of the groups runs every 5s, and every 2.5s while a KHQR bill is open at a counter (before: 15s).
 *      If Telegram asks us to slow down, it waits as long as Telegram says and then checks every 15s for 10 minutes.
 *  12. A frozen Telegram connection is noticed after about 45s (before: 4 minutes). One stuck request no longer blocks the next check.
 *  13. The log shows how old the bank message was when it was saved, so a slow step is easy to find.
 *
 * Optional environment variables:
 *   PAYWAY_BOT_USERNAME   default PayWayByABA_bot
 *   PAYWAY_SENDER_CHECK   set to "off" to accept payment messages from anyone (not recommended)
 *   LISTENER_KEY          if set, /recent and /events need ?key=... (they show payer names and amounts)
 */
import http from "node:http";
import crypto from "node:crypto";
import { TelegramClient } from "telegram";
import { StringSession } from "telegram/sessions/index.js";
import { NewMessage } from "telegram/events/index.js";
import { initializeApp, applicationDefault, cert } from "firebase-admin/app";
import { getFirestore } from "firebase-admin/firestore";

const INSTANCE_ID = `${process.env.RENDER_INSTANCE_ID || "local"}-${Date.now()}-${crypto.randomBytes(3).toString("hex")}`;
const LISTENER_VERSION = "v2.6-fast";

// 1. Initialize Firebase Admin SDK (Cloud Env or Local serviceAccountKey.json)
const serviceAccountEnv =
  process.env.FIREBASE_SERVICE_ACCOUNT || process.env.FIREBASE_SERVICE_ACCOUNT_JSON;
if (serviceAccountEnv) {
  try {
    const parsedCreds =
      typeof serviceAccountEnv === "string"
        ? JSON.parse(serviceAccountEnv)
        : serviceAccountEnv;
    initializeApp({ credential: cert(parsedCreds) });
  } catch (e) {
    console.error("Failed to parse Firebase service account JSON:", e.message);
    initializeApp({ credential: applicationDefault() });
  }
} else {
  initializeApp({ credential: applicationDefault() });
}

const db = getFirestore();
db.settings({ ignoreUndefinedProperties: true, preferRest: false });

// Track runtime state for health checks and graceful shutdown
let listenerStatus = "BOOTING"; // BOOTING | HANDOFF_WAIT | CONNECTED | SESSION_REVOKED | DISCONNECTED_HANDOFF | ERROR
let lastErrorMsg = null;
let isShuttingDown = false;
let client = null;
let heartbeatInterval = null;
let sweepInterval = null;
let leaseUnsub = null;
let isSessionRevoked = false;
let lastTelegramOkMs = 0;
let blockedMessageCount = 0;

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// 2. Helper to normalize any Telegram Chat ID (strips -100 or - prefix for canonical comparison)
function normalizeChatId(idInput) {
  return String(idInput || "")
    .trim()
    .replace(/^-100/, "")
    .replace(/^-/, "")
    .trim();
}

// Canonical Supergroup Chat ID formatter (`-100...` or `-...`) for consistent storage in Firestore
function formatCanonicalChatId(idInput) {
  const raw = String(idInput || "").trim();
  if (!raw) return "";
  if (raw.startsWith("-")) return raw;
  const digits = normalizeChatId(raw);
  return digits ? `-100${digits}` : raw;
}

// Default built-in list of strictly allowed Solaris ABA PayWay Telegram Groups
const DEFAULT_PAYWAY_CHAT_IDS = [
  "-1003938546235", // SLR-BSL
  "-1003861176164", // SLR•OTH
];

const rawEnvTargetChats = String(process.env.PAYWAY_CHAT_ID || "").trim();
const allowedChatIdsSet = new Set();

function registerAllowedChatIdsFromString(rawStr) {
  if (!rawStr) return;
  String(rawStr)
    .split(/[\s,|;]+/)
    .map(normalizeChatId)
    .filter(Boolean)
    .forEach((id) => allowedChatIdsSet.add(id));
}

registerAllowedChatIdsFromString(DEFAULT_PAYWAY_CHAT_IDS.join(","));
registerAllowedChatIdsFromString(rawEnvTargetChats);

let lastDialogRefreshMs = 0;

// Watches `shops` and `payway_secrets` live, so a new Chat ID is picked up at once and nothing is read again until it changes
function registerChatIdsFromDoc(d) {
  registerAllowedChatIdsFromString(d.khqrConfig?.paywayChatId);
  registerAllowedChatIdsFromString(d.paywayChatId);
  registerAllowedChatIdsFromString(d.khqrConfigBackup?.paywayChatId);
}

function watchAllowedChatIds(collectionName) {
  if (isShuttingDown) return Promise.resolve();
  return new Promise((resolve) => {
    db.collection(collectionName).onSnapshot(
      (snap) => {
        const beforeSize = allowedChatIdsSet.size;
        snap.docChanges().forEach((change) => {
          if (change.type !== "removed") registerChatIdsFromDoc(change.doc.data() || {});
        });
        const addedCount = allowedChatIdsSet.size - beforeSize;
        if (addedCount > 0) {
          console.log(
            `🔄 Synced +${addedCount} new PayWay Chat ID(s) from Firestore! Total watched groups: ${allowedChatIdsSet.size}`
          );
          lastDialogRefreshMs = 0;
        }
        resolve();
      },
      (e) => {
        console.warn(`Firestore Chat ID watch warning (${collectionName}):`, e.message);
        resolve();
        setTimeout(() => watchAllowedChatIds(collectionName), 60000);
      }
    );
  });
}

async function syncAllowedChatIdsFromFirestore() {
  if (String(process.env.PAYWAY_STRICT_ENV_ONLY || "").toLowerCase() === "true") {
    return;
  }
  await Promise.race([
    Promise.all([watchAllowedChatIds("shops"), watchAllowedChatIds("payway_secrets")]),
    wait(10000),
  ]);
}

const isChatAllowed = (chatIdStr) => {
  if (String(process.env.PAYWAY_ALLOW_ALL_GROUPS || "").toLowerCase() === "true") {
    return true;
  }
  const stripped = normalizeChatId(chatIdStr);
  if (!stripped) return false;
  return allowedChatIdsSet.has(stripped);
};

// 2b. Payment messages must come from the PayWay bot itself (or be forwarded from it).
// Any group member can type a text that looks like a payment. The check starts for a group only after a real
// PayWay bot message was seen there, so a wrong bot name can never silently block real payments.
const PAYWAY_BOT_USERNAME = String(process.env.PAYWAY_BOT_USERNAME || "PayWayByABA_bot").trim().replace(/^@/, "");
const isSenderCheckOn = String(process.env.PAYWAY_SENDER_CHECK || "").toLowerCase() !== "off";
let paywayBotId = null;
const chatsWithPaywayBot = new Set();
const warnedChats = new Set();
const blockedMessageKeys = new Set();

function isFromPaywayBot(message) {
  if (!paywayBotId || !message) return false;
  const ids = [message.senderId, message.fromId?.userId, message.fwdFrom?.fromId?.userId];
  return ids.some((id) => id !== undefined && id !== null && String(id) === paywayBotId);
}

function isSenderTrusted(message, chatIdStr) {
  if (!isSenderCheckOn) return true;
  const chat = normalizeChatId(chatIdStr);
  if (isFromPaywayBot(message)) {
    chatsWithPaywayBot.add(chat);
    return true;
  }
  if (chatsWithPaywayBot.has(chat)) {
    const key = `${chat}:${message?.id}`;
    if (blockedMessageKeys.has(key)) return false; // the sweep sees the same message again and again
    blockedMessageKeys.add(key);
    if (blockedMessageKeys.size > 500) blockedMessageKeys.delete(blockedMessageKeys.values().next().value);
    blockedMessageCount++;
    console.warn(`🚫 Ignored a payment-like message in chat ${chat}: it was not sent by @${PAYWAY_BOT_USERNAME}.`);
    return false;
  }
  if (!warnedChats.has(chat)) {
    warnedChats.add(chat);
    console.warn(`⚠️ Chat ${chat}: no message from @${PAYWAY_BOT_USERNAME} seen yet, so the sender is not checked there.`);
  }
  return true;
}

// 3. In-Memory Ring Buffer & SSE Clients for <5ms Instant Delivery
const recentPaymentsBuffer = [];
const liveFeedMapMemory = {};
const savedTrxMemory = new Set();
const sseClients = new Set();

function broadcastToSseClients(paymentObj) {
  const payload = `data: ${JSON.stringify(paymentObj)}\n\n`;
  for (const res of sseClients) {
    try {
      res.write(payload);
    } catch (e) {
      sseClients.delete(res);
    }
  }
}

// 4. Start HTTP Health-Check & SSE Server IMMEDIATELY (so Render port-binding succeeds before handoff wait)
const port = Number(process.env.PORT || 3000);
const httpServer = http
  .createServer((req, res) => {
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader("Access-Control-Allow-Methods", "GET, OPTIONS");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type");

    if (req.method === "OPTIONS") {
      res.writeHead(204);
      res.end();
      return;
    }

    const requestUrl = new URL(req.url, "http://localhost");
    const path = requestUrl.pathname;
    const requiredKey = String(process.env.LISTENER_KEY || "").trim();
    if (requiredKey && (path === "/events" || path === "/recent") && requestUrl.searchParams.get("key") !== requiredKey) {
      res.writeHead(401, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ ok: false, error: "Missing or wrong key." }));
      return;
    }

    // For an uptime monitor: answers 503 while payments are not being watched
    if (path === "/health") {
      res.writeHead(listenerStatus === "CONNECTED" ? 200 : 503, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      res.end(JSON.stringify({ ok: listenerStatus === "CONNECTED", status: listenerStatus }));
      return;
    }

    if (path === "/events") {
      res.writeHead(200, {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache, no-transform",
        Connection: "keep-alive",
      });
      res.write(`data: ${JSON.stringify({ type: "CONNECTED", status: listenerStatus, ts: Date.now() })}\n\n`);
      sseClients.add(res);
      req.on("close", () => sseClients.delete(res));
      return;
    }

    if (path === "/recent") {
      res.writeHead(200, { "Content-Type": "application/json", "Cache-Control": "no-store" });
      res.end(
        JSON.stringify({
          ok: listenerStatus === "CONNECTED",
          status: listenerStatus,
          lastError: lastErrorMsg,
          watchedChatIds: Array.from(allowedChatIdsSet),
          payments: recentPaymentsBuffer.slice(0, 30),
        })
      );
      return;
    }

    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(
      JSON.stringify({
        status: listenerStatus === "CONNECTED" ? "ok" : listenerStatus.toLowerCase(),
        listenerStatus,
        lastError: lastErrorMsg,
        instanceId: INSTANCE_ID,
        service: `solaris-aba-listener-${LISTENER_VERSION}`,
        uptimeSeconds: Math.round(process.uptime()),
        watchedChatIdsCount: allowedChatIdsSet.size,
        watchedChatIds: Array.from(allowedChatIdsSet),
        cachedPayments: recentPaymentsBuffer.length,
      })
    );
  })
  .listen(port, () => {
    console.log(`🌐 Listener HTTP & SSE server active on port ${port} (Instance: ${INSTANCE_ID})`);
  });

// 5. Status & Heartbeat Publisher to Firestore
// The heartbeat has its own document. `aba_live_feed` is sent to every open POS, so it changes only for payments and status changes.
async function publishListenerStatus(statusOverride = null, errorOverride = null) {
  const isStatusChange = statusOverride !== null && statusOverride !== listenerStatus;
  if (statusOverride) listenerStatus = statusOverride;
  if (errorOverride !== null) lastErrorMsg = errorOverride;
  const statusPayload = {
    listenerHeartbeatAt: Date.now(),
    listenerVersion: LISTENER_VERSION,
    listenerInstanceId: INSTANCE_ID,
    listenerStatus,
    listenerLastError: lastErrorMsg || null,
    watchedChatIdsCount: allowedChatIdsSet.size,
    watchedChatIds: Array.from(allowedChatIdsSet).map((id) => `-100${id}`),
  };
  const settings = db.collection("system_settings");
  try {
    await settings.doc("aba_listener_status").set({ ...statusPayload, blockedMessageCount }, { merge: true });
    if (isStatusChange) await settings.doc("aba_live_feed").set(statusPayload, { merge: true });
  } catch (e) {
    console.warn("Status publish warning:", e.message || e);
  }
}

async function loadRecentPayments() {
  try {
    const snap = await db.collection("aba_payments").orderBy("receivedAt", "desc").limit(60).get();
    snap.forEach((docSnap) => {
      const d = docSnap.data() || {};
      const id = String(d.trxId || docSnap.id).trim();
      if (id) {
        savedTrxMemory.add(id);
        liveFeedMapMemory[id] = d;
      }
    });
  } catch (e) {
    console.warn("Recent payments load warning:", e.message || e);
  }
}

// 6. Minute-Granularity Timestamp Alignment Helper (Synchronized with index.html)
function parseAbaPaidAtToMs(paidAtStr, referenceMs = Date.now()) {
  if (!paidAtStr || typeof paidAtStr !== "string") return referenceMs;
  const clean = paidAtStr.trim();
  // ABA writes Cambodia time (UTC+7, no daylight saving). Servers normally run in UTC, which moved every payment time by 7 hours.
  const CAMBODIA_OFFSET_MS = 7 * 60 * 60 * 1000;
  const currentYear = new Date(referenceMs + CAMBODIA_OFFSET_MS).getUTCFullYear();

  const match = clean.match(
    /^([A-Za-z]{3,9})\s+(\d{1,2})(?:,\s*(\d{4}))?,?\s+(\d{1,2}):(\d{2})(?::(\d{2}))?\s*(AM|PM)?$/i
  );
  if (match) {
    const months = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
    const mIdx = months.indexOf(match[1].slice(0, 3).toLowerCase());
    if (mIdx !== -1) {
      const day = parseInt(match[2], 10);
      const year = match[3] ? parseInt(match[3], 10) : currentYear;
      let hours = parseInt(match[4], 10);
      const mins = parseInt(match[5], 10);
      const hasSecs = !!match[6];
      const secs = hasSecs ? parseInt(match[6], 10) : 0;
      const ampm = (match[7] || "").toUpperCase();

      if (ampm === "PM" && hours < 12) hours += 12;
      if (ampm === "AM" && hours === 12) hours = 0;

      const constructed = new Date(Date.UTC(year, mIdx, day, hours, mins, secs, 0) - CAMBODIA_OFFSET_MS);
      if (!isNaN(constructed.getTime())) {
        if (!match[3] && constructed.getTime() - referenceMs > 60 * 24 * 60 * 60 * 1000) {
          constructed.setUTCFullYear(constructed.getUTCFullYear() - 1);
        }
        if (!hasSecs) {
          const diffMs = referenceMs - constructed.getTime();
          if (diffMs >= 0 && diffMs < 60000) return referenceMs;
          return constructed.getTime() + 59000;
        }
        return constructed.getTime();
      }
    }
  }
  return referenceMs;
}

// 7. Unified Indoor ABA PAY + Outdoor Bank KHQR Parser (Synchronized 1:1 with index.html)
function parseABAPayWay(raw, msgDateMs = Date.now()) {
  if (!raw || typeof raw !== "string") return null;
  const t = raw.replace(/[\r\n\t]+/g, " ").replace(/\s+/g, " ").trim();

  const strictRegex =
    /(?:(៛|\$|KHR|USD)\s*([0-9,]+(?:\.[0-9]{1,2})?))\s+paid by\s+(.+?)(?:\s*\(\s*\*\s*([0-9A-Za-z]+)\s*\))?\s+on\s+([A-Za-z]{3,9}\s+\d{1,2}(?:,\s*\d{4})?,?\s+\d{1,2}:\d{2}(?::\d{2})?\s*(?:AM|PM)?|\d{1,2}:\d{2}(?::\d{2})?\s*(?:AM|PM)?)\s+via\s+(.+?)\s+at\s+(.+?)(?:\.\s*|\s+)Trx\.?\s*ID\s*[:#]?\s*([0-9A-Za-z]+)[,\s]+APV\s*[:#]?\s*([0-9A-Za-z]+)/i;

  const m = t.match(strictRegex);
  if (m) {
    const cur = m[1] === "៛" || /^khr$/i.test(m[1]) ? "KHR" : "USD";
    const amount = parseFloat(m[2].replace(/,/g, ""));
    if (isNaN(amount) || amount <= 0) return null;

    const payerName = m[3].replace(/\(\s*\*\s*[0-9A-Za-z]+\s*\)\s*$/, "").trim();
    const maskedAccount = m[4] ? `*${m[4].trim()}` : "*ABA";
    const paidAtStr = m[5].trim();
    const paymentChannel = m[6].trim();
    const bankParenMatch = paymentChannel.match(/ABA\s*KHQR\s*\(\s*([^)]+)\s*\)/i);
    const isOutdoor = /ABA\s*KHQR/i.test(paymentChannel) || !!bankParenMatch;
    const sourceBank = bankParenMatch
      ? bankParenMatch[1].trim()
      : isOutdoor
      ? paymentChannel.replace(/^ABA\s*KHQR\s*/i, "").replace(/[()]/g, "").trim() || "External Bank"
      : "ABA Bank";

    const merchantName = m[7].replace(/\.$/, "").trim();
    const trxId = m[8].trim();
    const apv = m[9].replace(/\.$/, "").trim();

    return {
      isValid: true,
      currency: cur,
      amount,
      payerName,
      maskedAccount,
      paidAtStr,
      paidTimestamp: parseAbaPaidAtToMs(paidAtStr, msgDateMs),
      paymentChannel,
      paymentCategory: isOutdoor ? "OUTDOOR_KHQR" : "INDOOR_ABA",
      sourceBank,
      merchantName,
      trxId,
      apv,
      rawText: t,
    };
  }

  const amtMatch = t.match(/(?:(៛|\$|KHR|USD)\s*([0-9,]+(?:\.[0-9]{1,2})?))\s*(?:paid by|received from)/i);
  const trxMatch = t.match(/Trx\.?\s*ID\s*[:#]?\s*([0-9A-Za-z]+)/i);
  const apvMatch = t.match(/APV\s*[:#]?\s*([0-9A-Za-z]+)/i);
  if (amtMatch && (trxMatch || apvMatch)) {
    const rawSymbol = amtMatch[1].toUpperCase();
    const currency = rawSymbol === "៛" || rawSymbol === "KHR" ? "KHR" : "USD";
    const amount = parseFloat(amtMatch[2].replace(/,/g, ""));
    if (isNaN(amount) || amount <= 0) return null;

    const payerMatch = t.match(/(?:paid by|received from)\s+([^(]+?)(?:\s*\(\s*\*\s*([0-9A-Za-z]+)\s*\)|\s+on\s+|\s+via\s+)/i);
    const onMatch = t.match(/\bon\s+(.+?)\s+via\s+/i);
    const viaMatch = t.match(/\bvia\s+(.+?)\s+at\s+/i);
    const atMatch = t.match(/\bat\s+(.+?)(?:\.\s*Trx|\s+Trx)/i);
    const generatedId = trxMatch ? trxMatch[1].trim() : `APV-${apvMatch[1].trim()}`;
    const paidAtStr = onMatch
      ? onMatch[1].trim()
      : new Date(msgDateMs).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
    const paymentChannel = viaMatch ? viaMatch[1].trim() : "ABA PAY";
    const bankParenMatch = paymentChannel.match(/ABA\s*KHQR\s*\(\s*([^)]+)\s*\)/i);
    const isOutdoor = /ABA\s*KHQR/i.test(paymentChannel) || !!bankParenMatch;
    const sourceBank = bankParenMatch ? bankParenMatch[1].trim() : isOutdoor ? "External Bank" : "ABA Bank";

    return {
      isValid: true,
      currency,
      amount,
      payerName: payerMatch ? payerMatch[1].trim() : "ABA Customer",
      maskedAccount: payerMatch && payerMatch[2] ? `*${payerMatch[2].trim()}` : "*ABA",
      paidAtStr,
      paidTimestamp: parseAbaPaidAtToMs(paidAtStr, msgDateMs),
      paymentChannel,
      paymentCategory: isOutdoor ? "OUTDOOR_KHQR" : "INDOOR_ABA",
      sourceBank,
      merchantName: atMatch ? atMatch[1].replace(/\.$/, "").trim() : "",
      trxId: generatedId,
      apv: apvMatch ? apvMatch[1].replace(/\.$/, "").trim() : generatedId.slice(-6),
      rawText: t,
    };
  }

  return null;
}

// 8. Lock-First Parallel Dual-Write to Firestore (`aba_payments` + `system_settings/aba_live_feed`)
async function saveParsedPaymentToFirestore(parsed, chatIdStr, msgDateMs = Date.now(), telegramSentMs = 0, foundBy = "push") {
  if (!parsed || !parsed.trxId) return false;
  if (!isChatAllowed(chatIdStr)) return false;

  const trxId = String(parsed.trxId).trim();
  if (savedTrxMemory.has(trxId)) return false;
  savedTrxMemory.add(trxId);

  if (savedTrxMemory.size > 2000) {
    const oldest = savedTrxMemory.values().next().value;
    savedTrxMemory.delete(oldest);
  }

  const writeStartMs = performance.now();
  const effectiveReceivedAt =
    Number(msgDateMs) > 0 && Math.abs(Date.now() - Number(msgDateMs)) < 365 * 86400000
      ? Number(msgDateMs)
      : Date.now();
  const cleanChatId = formatCanonicalChatId(chatIdStr);

  const docPayload = {
    ...parsed,
    chatId: cleanChatId,
    receivedAt: effectiveReceivedAt,
    telegramSentAt: telegramSentMs || null,
    savedAt: Date.now(),
    foundBy,
    claimedByOrderId: null,
  };

  // 1) The payment itself. `create` fails if it already exists, so an order's claim on it can never be wiped.
  try {
    await db.collection("aba_payments").doc(trxId).create(docPayload);
  } catch (e) {
    if (e.code === 6 || /ALREADY_EXISTS/i.test(String(e.message || ""))) return false; // saved earlier: nothing to do
    savedTrxMemory.delete(trxId); // the next check will try again
    console.error("Firestore write error:", e.message || e);
    return false;
  }

  recentPaymentsBuffer.unshift(docPayload);
  if (recentPaymentsBuffer.length > 50) recentPaymentsBuffer.pop();
  broadcastToSseClients(docPayload);

  const elapsedMs = Math.round(performance.now() - writeStartMs);
  console.log(
    `⚡ [ABA VERIFIED -> CLOUD in ${elapsedMs}ms, by ${foundBy}, bank message was ${telegramSentMs ? ((docPayload.savedAt - telegramSentMs) / 1000).toFixed(1) : "?"}s old] Chat: ${cleanChatId} | Trx: ${trxId} | ${parsed.currency} ${parsed.amount} | ${parsed.payerName} (${parsed.maskedAccount}) via ${parsed.paymentChannel} [${parsed.sourceBank}] at ${parsed.merchantName} | APV: ${parsed.apv}`
  );

  // 2) The live feed: only the newest 35. `mergeFields` replaces the whole list; `merge: true` kept every old payment forever.
  liveFeedMapMemory[trxId] = docPayload;
  const newest = Object.values(liveFeedMapMemory)
    .filter((item) => item && item.trxId)
    .sort((a, b) => Number(b.receivedAt || 0) - Number(a.receivedAt || 0))
    .slice(0, 35);
  const prunedPaymentsMap = {};
  newest.forEach((item) => {
    prunedPaymentsMap[String(item.trxId).trim()] = item;
  });
  Object.keys(liveFeedMapMemory).forEach((id) => {
    if (!prunedPaymentsMap[id]) delete liveFeedMapMemory[id];
  });
  try {
    await db
      .collection("system_settings")
      .doc("aba_live_feed")
      .set(
        { lastUpdated: Date.now(), latestPayment: docPayload, payments: prunedPaymentsMap },
        { mergeFields: ["lastUpdated", "latestPayment", "payments"] }
      );
  } catch (e) {
    console.warn("Live feed write warning (the payment itself is saved):", e.message || e);
  }
  return true;
}

// 9. Graceful Disconnect & Shutdown Routine (Prevents AUTH_KEY_DUPLICATED on Render rolling deploys)
async function disconnectTelegramCleanly(reason = "SHUTDOWN") {
  if (isShuttingDown) return;
  isShuttingDown = true;

  if (heartbeatInterval) clearInterval(heartbeatInterval);
  if (sweepInterval) clearInterval(sweepInterval);
  if (typeof leaseUnsub === "function") {
    leaseUnsub();
    leaseUnsub = null;
  }

  console.log(`🛑 Disconnecting Telegram MTProto cleanly (${reason})...`);
  try {
    if (client) {
      await client.disconnect();
      client = null;
    }
  } catch (e) {}

  try {
    await db
      .collection("system_settings")
      .doc("aba_listener_lease")
      .set(
        {
          lastDisconnectedInstanceId: INSTANCE_ID,
          lastDisconnectedAt: Date.now(),
        },
        { merge: true }
      );
  } catch (e) {}
}

process.on("SIGTERM", async () => {
  await disconnectTelegramCleanly("RENDER_SIGTERM");
  httpServer.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000);
});

process.on("SIGINT", async () => {
  await disconnectTelegramCleanly("SIGINT");
  httpServer.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000);
});

// Catch fatal GramJS auth errors cleanly without infinite crash loops
async function handleFatalAuthError(err) {
  const msg = String(err?.errorMessage || err?.message || err || "");
  if (/AUTH_KEY_DUPLICATED|AUTH_KEY_UNREGISTERED|SESSION_REVOKED|USER_DEACTIVATED/i.test(msg)) {
    if (isSessionRevoked) return true;
    isSessionRevoked = true;
    console.error("==================================================================");
    console.error(`❌ TELEGRAM SESSION ERROR: ${msg}`);
    console.error("   ACTION REQUIRED:");
    console.error("   1. Generate a brand-new TG_SESSION by running `node login.mjs` ONCE.");
    console.error("   2. Update TG_SESSION in Render Environment Variables and Redeploy.");
    console.error("   3. NEVER use the same TG_SESSION in a browser or second server at the same time.");
    console.error("==================================================================");
    await publishListenerStatus("SESSION_REVOKED", `${msg}: Generate a fresh TG_SESSION with login.mjs and update Render env.`);
    if (sweepInterval) clearInterval(sweepInterval);
    try {
      if (client) await client.disconnect();
    } catch (e) {}
    return true;
  }
  return false;
}

process.on("unhandledRejection", async (reason) => {
  const handled = await handleFatalAuthError(reason);
  if (!handled) console.error("Unhandled Promise Rejection:", reason);
});

process.on("uncaughtException", async (err) => {
  const handled = await handleFatalAuthError(err);
  if (!handled) console.error("Uncaught Exception:", err);
});

// 10. Zero-Overlap Render Deploy Handoff via Firestore Lease
async function acquireSingleActiveLease() {
  const leaseRef = db.collection("system_settings").doc("aba_listener_lease");
  listenerStatus = "HANDOFF_WAIT";

  let previousInstanceId = null;
  try {
    const snap = await leaseRef.get();
    if (snap.exists) {
      const d = snap.data() || {};
      // Wait for any previous instance that has not said goodbye. The old check only waited if it had STARTED
      // less than 2 minutes ago, so a listener that had run for days was never waited for.
      if (d.activeInstanceId && d.activeInstanceId !== INSTANCE_ID && d.lastDisconnectedInstanceId !== d.activeInstanceId) {
        previousInstanceId = d.activeInstanceId;
      }
    }
  } catch (e) {}

  // Claim the active lease so any older Render container disconnects immediately
  await leaseRef.set(
    {
      activeInstanceId: INSTANCE_ID,
      updatedAt: Date.now(),
    },
    { merge: true }
  );

  // Wait up to 10s for it to confirm disconnect
  if (previousInstanceId) {
    console.log(`⏳ Waiting for previous instance (${previousInstanceId}) to release Telegram session...`);
    const waitStart = Date.now();
    while (Date.now() - waitStart < 10000) {
      await new Promise((r) => setTimeout(r, 500));
      try {
        const checkSnap = await leaseRef.get();
        if (checkSnap.exists && checkSnap.data()?.lastDisconnectedInstanceId === previousInstanceId) {
          console.log(`✅ Previous instance (${previousInstanceId}) disconnected cleanly in ${Date.now() - waitStart}ms!`);
          break;
        }
      } catch (e) {}
    }
  }

  watchLease(leaseRef);
}

// Listens for a newer deployment taking over. Starts again if the watch itself fails, otherwise two listeners could run at once.
function watchLease(leaseRef) {
  if (isShuttingDown) return;
  leaseUnsub = leaseRef.onSnapshot(
    async (snap) => {
      if (!snap.exists || isShuttingDown) return;
      const d = snap.data() || {};
      if (d.activeInstanceId && d.activeInstanceId !== INSTANCE_ID) {
        console.log(`🔁 Newer instance (${d.activeInstanceId}) took over lease. Yielding Telegram connection...`);
        listenerStatus = "DISCONNECTED_HANDOFF";
        await disconnectTelegramCleanly("LEASE_YIELDED_TO_NEW_DEPLOY");
      }
    },
    (e) => {
      console.warn("Lease watch warning:", e.message || e);
      setTimeout(() => watchLease(leaseRef), 30000);
    }
  );
}

// 11. One Telegram session: connect, listen, sweep. Returns when the connection has gone silent and must be rebuilt.
const apiId = Number(process.env.TG_API_ID);
const apiHash = String(process.env.TG_API_HASH || "").trim();
const sessionStr = String(process.env.TG_SESSION || "").trim();

const SWEEP_MS = Number(process.env.SWEEP_MS || 5000); // normal safety check
const FAST_SWEEP_MS = Math.min(SWEEP_MS, Number(process.env.FAST_SWEEP_MS || 2500)); // while a KHQR bill is open at a counter
const SLOW_SWEEP_MS = Math.max(SWEEP_MS, 15000); // after Telegram asked us to slow down
const REQUEST_LIMIT_MS = 8000;
const SILENT_LIMIT_MS = Number(process.env.SILENT_LIMIT_MS || 45000);
const HEARTBEAT_MS = 5 * 60 * 1000;

// A message counts as "now" when it is less than 2 minutes old, otherwise its own time is used
function effectiveMessageMs(dateSeconds) {
  const serverMs = dateSeconds ? Number(dateSeconds) * 1000 : Date.now();
  return Math.abs(Date.now() - serverMs) < 120000 ? Date.now() : serverMs;
}

// Knows which counters show a KHQR bill now, so the listener checks faster exactly while a customer is paying
let openBills = [];
function watchOpenBills() {
  if (isShuttingDown) return;
  db.collection("system_settings")
    .where("status", "==", "ACTIVE")
    .onSnapshot(
      (snap) => {
        openBills = snap.docs.filter((d) => d.id.startsWith("khqr_display_")).map((d) => Number(d.data().expiresAt) || 0);
      },
      (e) => {
        console.warn("Open bill watch warning:", e.message || e);
        openBills = [];
        setTimeout(watchOpenBills, 60000);
      }
    );
}
const isBillOpen = () => openBills.some((expiresAt) => Date.now() < expiresAt + 90000);

// A request that Telegram never answers must not block the next check
function withTimeLimit(promise, ms = REQUEST_LIMIT_MS) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`No answer from Telegram within ${ms / 1000}s`)), ms);
    }),
  ]).finally(() => clearTimeout(timer));
}

async function handleIncomingMessage(message, chatIdStr, foundBy = "push") {
  const text = message?.message || message?.text || "";
  if (!text || typeof text !== "string" || !isChatAllowed(chatIdStr)) return;
  const effectiveMs = effectiveMessageMs(message.date);
  const parsed = parseABAPayWay(text, effectiveMs);
  if (!parsed || !isSenderTrusted(message, chatIdStr)) return;
  await saveParsedPaymentToFirestore(parsed, chatIdStr, effectiveMs, message.date ? Number(message.date) * 1000 : 0, foundBy);
}

async function runTelegramSession() {
  const session = new TelegramClient(new StringSession(sessionStr), apiId, apiHash, {
    connectionRetries: 5,
    retryDelay: 2000,
    autoReconnect: true,
    useWSS: false,
  });
  client = session;
  session.floodSleepThreshold = 0; // a "slow down" answer is handled below instead of silently blocking the check
  session.setLogLevel("error");

  await session.connect();
  const isAuth = await session.checkAuthorization();
  if (!isAuth) {
    throw new Error("AUTH_KEY_UNREGISTERED: TG_SESSION is not authorized.");
  }

  if (isSenderCheckOn && !paywayBotId) {
    try {
      const bot = await session.getEntity(PAYWAY_BOT_USERNAME);
      if (bot?.id) paywayBotId = String(bot.id);
    } catch (e) {
      console.warn(`⚠️ Could not look up @${PAYWAY_BOT_USERNAME} (${e.message || e}). Senders are not checked for now.`);
    }
  }

  lastTelegramOkMs = Date.now();
  await publishListenerStatus("CONNECTED", "");
  console.log("==================================================================");
  console.log(`⚡ Connected to Telegram MTProto (${LISTENER_VERSION} | Instance: ${INSTANCE_ID})!`);
  console.log(
    `   Strictly Watching ${allowedChatIdsSet.size} Normalized PayWay Chat ID(s):`,
    Array.from(allowedChatIdsSet).join(", ")
  );
  console.log("==================================================================");

  // REAL-TIME EVENT LISTENER (Instant Push)
  session.addEventHandler(async (ev) => {
    try {
      if (isShuttingDown || client !== session) return;
      const peer = ev.message?.peerId;
      const rawPeerId =
        ev.chatId ||
        ev.message?.chatId ||
        (peer?.channelId ? `-100${peer.channelId}` : peer?.chatId ? `-${peer.chatId}` : "");
      await handleIncomingMessage(ev.message, String(rawPeerId || ""));
    } catch (err) {
      console.warn("Message handler warning:", err.message || err);
    }
  }, new NewMessage({}));

  // RAW MTPROTO UPDATE FALLBACK
  session.addEventHandler(async (update) => {
    try {
      if (isShuttingDown || client !== session) return;
      const wrapped = update?.message || update?.newMessage?.message;
      const msgObj = typeof wrapped === "string" ? update : wrapped;
      if (!msgObj) return;
      const peer = msgObj.peerId || update?.peerId;
      const rawPeerId = peer?.channelId
        ? `-100${peer.channelId}`
        : peer?.chatId
        ? `-${peer.chatId}`
        : "";
      await handleIncomingMessage(msgObj, rawPeerId);
    } catch (err) {
      console.warn("Raw update handler warning:", err.message || err);
    }
  });

  // SAFETY-NET HISTORY SWEEP (catches any message that Telegram did not push)
  let cachedTargetDialogs = [];
  let isSweeping = false;
  let pausedUntil = 0; // Telegram said: wait
  let slowUntil = 0;

  function noteFloodWait(err) {
    const seconds = Number(err?.seconds) || Number((String(err?.errorMessage || err?.message || "").match(/FLOOD_WAIT_(\d+)/) || [])[1]) || 0;
    if (!seconds) return false;
    lastTelegramOkMs = Date.now() + seconds * 1000; // it did answer: this is not a dead connection
    pausedUntil = Math.max(pausedUntil, Date.now() + seconds * 1000 + 500);
    slowUntil = Math.max(slowUntil, pausedUntil + 10 * 60 * 1000);
    console.warn(`🐢 Telegram asks to wait ${seconds}s. New payments still arrive by push; checks are slower for 10 minutes.`);
    return true;
  }

  async function syncRecentGroupHistory(isInitialBoot = false) {
    if (isSweeping || isShuttingDown || client !== session) return;
    isSweeping = true;
    try {
      const now = Date.now();
      if (isInitialBoot || cachedTargetDialogs.length === 0 || now - lastDialogRefreshMs > 180000) {
        const dialogs = await withTimeLimit(session.getDialogs({ limit: 100 }), 15000);
        cachedTargetDialogs = dialogs.filter((d) => {
          const dialogIdStr = String(d.id || "");
          return (d.isGroup || d.isChannel) && isChatAllowed(dialogIdStr);
        });
        lastDialogRefreshMs = now;
        lastTelegramOkMs = Date.now();
        if (isInitialBoot) {
          console.log(
            `📡 Active Dialog Sweep strictly locked onto ${cachedTargetDialogs.length} Whitelisted Group(s):`,
            cachedTargetDialogs.map((d) => `${d.title} (${d.id})`).join(" | ")
          );
        }
      }

      await Promise.all(
        cachedTargetDialogs.map(async (d) => {
          try {
            if (isShuttingDown || client !== session) return;
            const dialogIdStr = String(d.id || "");
            // The first sweep looks further back, to catch payments that arrived while the listener was off
            const messages = await withTimeLimit(session.getMessages(d.entity, { limit: isInitialBoot ? 30 : 8 }));
            lastTelegramOkMs = Date.now();
            // First learn whether the real PayWay bot posts in this group, then judge the messages
            if (messages.some(isFromPaywayBot)) chatsWithPaywayBot.add(normalizeChatId(dialogIdStr));
            for (const msg of messages) await handleIncomingMessage(msg, dialogIdStr, "check");
          } catch (innerErr) {
            if (noteFloodWait(innerErr) || (await handleFatalAuthError(innerErr))) return;
            console.warn(`Sweep warning (${d.title}):`, innerErr.message || innerErr);
          }
        })
      );
    } catch (err) {
      const wasHandled = noteFloodWait(err) || (await handleFatalAuthError(err));
      if (!wasHandled) console.warn("History sweep warning:", err.message || err);
    } finally {
      isSweeping = false;
    }
  }

  syncRecentGroupHistory(true);
  let lastSweepMs = Date.now();
  sweepInterval = setInterval(() => {
    const now = Date.now();
    if (now < pausedUntil) return;
    const gapMs = now < slowUntil ? SLOW_SWEEP_MS : isBillOpen() ? FAST_SWEEP_MS : SWEEP_MS;
    if (now - lastSweepMs < gapMs - 50) return;
    lastSweepMs = now;
    syncRecentGroupHistory(false);
  }, Math.min(500, FAST_SWEEP_MS));

  // Telegram can stop answering without any error. If nothing worked for 45 seconds, leave and build a new connection.
  while (!isShuttingDown && !isSessionRevoked) {
    await wait(Math.min(15000, SILENT_LIMIT_MS / 4));
    if (Date.now() - lastTelegramOkMs > SILENT_LIMIT_MS) {
      throw new Error(`Telegram has not answered for ${Math.round((Date.now() - lastTelegramOkMs) / 1000)}s`);
    }
  }
}

async function closeTelegramSession() {
  if (sweepInterval) clearInterval(sweepInterval);
  sweepInterval = null;
  const old = client;
  client = null;
  if (old) await Promise.race([Promise.resolve(old.disconnect()).catch(() => {}), wait(8000)]);
}

// 12. Main Boot Sequence
if (!apiId || !apiHash || !sessionStr) {
  console.error("Missing TG_API_ID, TG_API_HASH, or TG_SESSION in environment variables.");
  await publishListenerStatus("ERROR", "Missing TG_API_ID, TG_API_HASH, or TG_SESSION.");
} else {
  await Promise.all([publishListenerStatus(), syncAllowedChatIdsFromFirestore(), loadRecentPayments()]);
  watchOpenBills();
  heartbeatInterval = setInterval(() => publishListenerStatus(), HEARTBEAT_MS);
  while (!isShuttingDown) {
    try {
      await acquireSingleActiveLease();
      break;
    } catch (e) {
      console.warn("Could not reach Firestore to take the lease, trying again in 10s:", e.message || e);
      await wait(10000);
    }
  }

  let retryDelayMs = Number(process.env.RETRY_MS || 5000);
  while (!isShuttingDown && !isSessionRevoked) {
    const startedAt = Date.now();
    try {
      await runTelegramSession();
    } catch (err) {
      if (isShuttingDown || (await handleFatalAuthError(err))) break;
      console.error("Telegram connection error:", err.message || err);
      await publishListenerStatus("RECONNECTING", err.message || String(err));
    }
    if (isShuttingDown || isSessionRevoked) break;
    await closeTelegramSession();
    if (Date.now() - startedAt > 10 * 60 * 1000) retryDelayMs = 5000; // it had been working: start again quickly
    console.log(`🔄 Connecting to Telegram again in ${Math.round(retryDelayMs / 1000)}s...`);
    await wait(retryDelayMs);
    retryDelayMs = Math.min(retryDelayMs * 2, 2 * 60 * 1000);
  }
}
