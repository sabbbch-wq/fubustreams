const express = require('express');
const cors = require('cors');
const path = require('path');
const fs = require('fs');
const os = require('os');
const zlib = require('zlib');
const crypto = require('crypto');
const { Readable, Transform, pipeline } = require('stream');
const compression = require('compression');
const helmet = require('helmet');
const { LRUCache } = require('lru-cache');
const { rateLimit } = require('express-rate-limit');
const { XMLParser } = require('fast-xml-parser');
const m3uPlaylistParser = require('iptv-playlist-parser');
const extractors = require('./lib/extractors');
const { createSourceHealthManager } = require('./lib/source-health');
const { createNativeExtractor } = require('./lib/native-extractor');
const { createEpgCache } = require('./lib/epg-cache');
const { createUnifiedSearch } = require('./lib/unified-search');
const { createStremioDebridResolver } = require('./lib/stremio-debrid');
const { createCacheWarmer } = require('./lib/cache-warmer');
const IS_CF_WORKER = Boolean(typeof navigator !== 'undefined' && navigator?.userAgent === 'Cloudflare-Workers');
let vercelBlob = null;
if (!IS_CF_WORKER) {
  try { vercelBlob = require('@vercel/blob'); } catch (_) {}
}
let QRCode = null;
try { QRCode = require('qrcode'); } catch (_) {}
let ghosteryAdblocker = null;
if (!IS_CF_WORKER) {
  try { ghosteryAdblocker = require('@ghostery/adblocker'); } catch (_) {}
}

const app = express();
// Express 4 async safety: automatically forward rejected promises from async middleware/routes to Express error handler
for (const method of ['get', 'post', 'put', 'patch', 'delete', 'use']) {
  const orig = app[method].bind(app);
  app[method] = function (...args) {
    const wrapped = args.map((arg) => {
      if (typeof arg === 'function' && arg.constructor?.name === 'AsyncFunction' && arg.length <= 3) {
        return function asyncRouteGuard(req, res, next) {
          Promise.resolve(arg(req, res, next)).catch(next);
        };
      }
      return arg;
    });
    return orig(...wrapped);
  };
}
app.set('trust proxy', 1);
app.set('etag', 'strong');
const PORT = process.env.PORT || 3000;
const APP_VERSION = '24.0';
function isAccessGateEnabled() { return process.env.FUBU_ACCESS_GATE === '1'; }
function getAdminKey() { return (process.env.FUBU_ADMIN_KEY || '').trim(); }
const ACCESS_GATE_ENABLED = isAccessGateEnabled();
const ADMIN_KEY = getAdminKey();
const EXPLICIT_ACCESS_SECRET = (process.env.FUBU_ACCESS_SECRET || ADMIN_KEY).trim();
if (ACCESS_GATE_ENABLED && !EXPLICIT_ACCESS_SECRET) {
  const isProdDeploy = Boolean(process.env.RENDER || process.env.VERCEL || process.env.NODE_ENV === 'production');
  if (isProdDeploy) {
    throw new Error('FATAL: FUBU_ACCESS_GATE=1 requires FUBU_ACCESS_SECRET or FUBU_ADMIN_KEY to be set so sessions persist across instances and restarts.');
  }
  console.warn('[Fubustreams] WARNING: FUBU_ACCESS_GATE=1 without FUBU_ACCESS_SECRET/FUBU_ADMIN_KEY; using ephemeral local secret.');
}
let FALLBACK_ACCESS_SECRET = '';
function getAccessSecret() {
  const configured = (process.env.FUBU_ACCESS_SECRET || process.env.FUBU_ADMIN_KEY || '').trim() || EXPLICIT_ACCESS_SECRET;
  if (configured) return configured;
  if (!FALLBACK_ACCESS_SECRET) FALLBACK_ACCESS_SECRET = crypto.randomBytes(32).toString('hex');
  return FALLBACK_ACCESS_SECRET;
}
function getServerExternalProxy() {
  return (process.env.FUBU_EXTERNAL_PROXY || '').trim();
}
function isMeteredOriginHost() {
  return Boolean(process.env.VERCEL || process.env.RENDER || process.env.RENDER_EXTERNAL_URL || process.env.FUBU_ZERO_SEGMENT_PIPE === '1');
}
const SESSION_COOKIE_NAME = 'fubu_session';

// Bounded response readers + async gzip decompression (prevents OOM & gzip-bomb event-loop blocks)
async function readBoundedBuffer(response, maxBytes = 2 * 1024 * 1024) {
  const cl = Number(response.headers?.get('content-length') || 0);
  if (cl > maxBytes) throw new Error(`Response exceeded ${Math.round(maxBytes / 1024)}KB limit`);
  if (!response.body || typeof response.body.getReader !== 'function') {
    const buf = Buffer.from(await response.arrayBuffer());
    if (buf.length > maxBytes) throw new Error(`Response exceeded ${Math.round(maxBytes / 1024)}KB limit`);
    return buf;
  }
  const reader = response.body.getReader();
  const chunks = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => {});
        throw new Error(`Response exceeded ${Math.round(maxBytes / 1024)}KB limit`);
      }
      chunks.push(Buffer.from(value));
    }
  } finally {
    try { reader.releaseLock(); } catch (_) {}
  }
  return Buffer.concat(chunks, total);
}

async function readBoundedText(response, maxBytes = 2 * 1024 * 1024) {
  return (await readBoundedBuffer(response, maxBytes)).toString('utf8');
}

function gunzipBounded(buf, maxOutputLength = 25 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    zlib.gunzip(buf, { maxOutputLength }, (err, out) => {
      if (err) return reject(err);
      resolve(out);
    });
  });
}

// Helmet HTTP security headers + Permissions-Policy + Server-Timing telemetry (Fastify/Helmet pattern)
app.use(helmet({
  contentSecurityPolicy: false,
  crossOriginEmbedderPolicy: false,
  crossOriginResourcePolicy: false,
  frameguard: false,
  referrerPolicy: { policy: 'strict-origin-when-cross-origin' }
}));

app.use((req, res, next) => {
  res.setHeader('Permissions-Policy', 'interest-cohort=(), browsing-topics=()');
  if (req.path.startsWith('/api/')) {
    const startNs = process.hrtime.bigint();
    const origWriteHead = res.writeHead;
    res.writeHead = function (...args) {
      if (!res.headersSent) {
        const durMs = Number(process.hrtime.bigint() - startNs) / 1e6;
        res.setHeader('Server-Timing', `app;dur=${durMs.toFixed(1)}`);
      }
      return origWriteHead.apply(this, args);
    };
  }
  next();
});

// In-Flight Request Coalescing (TanStack Query pattern: prevents thundering-herd upstream fetches)
const inFlightRequests = new Map();
function coalesceInFlight(key, fn) {
  if (inFlightRequests.has(key)) return inFlightRequests.get(key);
  const promise = Promise.resolve().then(fn).finally(() => inFlightRequests.delete(key));
  inFlightRequests.set(key, promise);
  return promise;
}

// Gzip compression for JSON APIs & HTML shell (skip binary video proxy segments)
app.use(IS_CF_WORKER ? ((req, res, next) => next()) : compression({
  threshold: 1024,
  filter: (req, res) => {
    if (req.path.startsWith('/api/hls-proxy')) return false;
    return compression.filter(req, res);
  }
}));

// Apply CORS on public streaming/catalog routes only (never wildcard-expose admin/auth routes)
app.use((req, res, next) => {
  if (req.path.startsWith('/api/admin') || req.path.startsWith('/api/auth')) return next();
  return cors()(req, res, next);
});
if (IS_CF_WORKER) {
  // Lightweight JSON body reader (avoids body-parser/iconv-lite streams, which don't bundle on Workers)
  app.use((req, res, next) => {
    if (!['POST', 'PUT', 'PATCH', 'DELETE'].includes(req.method) || !/json/i.test(req.headers['content-type'] || '')) {
      req.body = req.body || {};
      return next();
    }
    let data = '';
    let size = 0;
    req.setEncoding('utf8');
    req.on('data', (c) => {
      size += c.length;
      if (size > 1024 * 1024) { req.destroy(); return; }
      data += c;
    });
    req.on('end', () => {
      try { req.body = data ? JSON.parse(data) : {}; } catch (_) { return res.status(400).json({ error: 'Malformed JSON' }); }
      next();
    });
    req.on('error', next);
  });
} else {
  app.use(express.json({ limit: '1mb' }));
}

// Generous multi-user rate limiters (protects shared friends & family endpoints from loops/abuse; CF-Connecting-IP aware)
const clientIpKey = (req) => String(req.headers['cf-connecting-ip'] || req.ip || 'unknown').split(',')[0].trim();
const syncLimiter = rateLimit({
  windowMs: 60 * 1000,
  limit: 60,
  keyGenerator: clientIpKey,
  standardHeaders: 'draft-7',
  legacyHeaders: false
});
const castLimiter = rateLimit({
  windowMs: 60 * 1000,
  limit: 180,
  keyGenerator: clientIpKey,
  standardHeaders: 'draft-7',
  legacyHeaders: false
});
const proxyLimiter = rateLimit({
  windowMs: 60 * 1000,
  limit: 600,
  keyGenerator: clientIpKey,
  standardHeaders: 'draft-7',
  legacyHeaders: false
});
const apiReadLimiter = rateLimit({
  windowMs: 60 * 1000,
  limit: 180,
  keyGenerator: clientIpKey,
  standardHeaders: 'draft-7',
  legacyHeaders: false
});
const healthReportLimiter = rateLimit({
  windowMs: 60 * 1000,
  limit: 120,
  keyGenerator: clientIpKey,
  standardHeaders: 'draft-7',
  legacyHeaders: false
});
app.use('/api/cloud-sync', syncLimiter);
app.use('/api/parse-m3u', syncLimiter);
app.use('/api/resolve-stream', syncLimiter);
app.use('/api/tv-pair', castLimiter);
app.use('/api/hls-proxy', proxyLimiter);
app.use('/api/clean-hls', proxyLimiter);
app.use('/api/vod-hls', proxyLimiter);
app.use('/api/stream-frame', apiReadLimiter);
app.use('/api/search-shows', apiReadLimiter);
app.use('/api/catalog/more', apiReadLimiter);
app.use('/api/vod-links', apiReadLimiter);
app.use('/api/episodes', apiReadLimiter);
app.use('/api/subtitles', apiReadLimiter);
app.use('/api/epg', apiReadLimiter);
app.use('/api/stream-health', healthReportLimiter);

const authRedeemLimiter = rateLimit({
  windowMs: 15 * 60 * 1000,
  limit: 20,
  keyGenerator: clientIpKey,
  standardHeaders: 'draft-7',
  legacyHeaders: false,
  message: { error: 'Too many invite code attempts. Try again in 15 minutes.' }
});
app.use('/api/auth/redeem', authRedeemLimiter);

const cloudReadLimiter = rateLimit({
  windowMs: 15 * 60 * 1000,
  limit: 25,
  keyGenerator: clientIpKey,
  standardHeaders: 'draft-7',
  legacyHeaders: false,
  message: { error: 'Too many Cloud PIN lookups. Try again in 15 minutes.' }
});

// Same-Origin CSRF & sandboxed-origin guard on state-changing mutations (blocks Origin: null from sandboxed iframes & cross-site POST/DELETE)
function requireSameOriginMutation(req, res, next) {
  if (!['POST', 'PUT', 'PATCH', 'DELETE'].includes(req.method)) return next();
  const origin = String(req.headers.origin || '').trim();
  const secFetchSite = String(req.headers['sec-fetch-site'] || '').trim().toLowerCase();
  if (secFetchSite === 'cross-site') {
    return res.status(403).json({ error: 'Cross-site mutation blocked' });
  }
  if (origin) {
    if (origin.toLowerCase() === 'null') {
      return res.status(403).json({ error: 'Sandboxed or opaque-origin mutation blocked' });
    }
    const reqHost = String(req.headers['x-forwarded-host'] || req.headers.host || '').split(',')[0].trim().toLowerCase();
    try {
      const originHost = new URL(origin).host.toLowerCase();
      if (reqHost && originHost !== reqHost) {
        return res.status(403).json({ error: 'Cross-origin mutation blocked' });
      }
    } catch (_) {
      return res.status(403).json({ error: 'Invalid Origin header' });
    }
  }
  return next();
}
app.use('/api/admin', (req, res, next) => {
  res.setHeader('X-Frame-Options', 'SAMEORIGIN');
  next();
}, requireSameOriginMutation);
app.use('/api/auth/logout', requireSameOriginMutation);
app.use('/api/cloud-sync', requireSameOriginMutation);
app.use('/api/tv-pair', requireSameOriginMutation);

// === PRIVATE BETA ACCESS GATE & DEVICE-BOUND INVITE SYSTEM ===
const INVITE_STORE_KEY = 'access-invites-v1';
let inviteStoreCache = { updatedAt: 0, data: null };
let blobQuotaBlockedUntil = 0;

function getEnvRevokedSet() {
  const raw = String(process.env.FUBU_REVOKED_CODES || '').trim();
  const set = new Set();
  if (!raw) return set;
  for (const part of raw.split(/[\s,;]+/)) {
    const clean = part.trim().toUpperCase();
    if (clean) set.add(clean);
  }
  return set;
}

function getEnvSeededInvites() {
  const raw = String(process.env.FUBU_INVITE_CODES || '').trim();
  const revokedSet = getEnvRevokedSet();
  const codes = {};
  if (!raw) return codes;
  let idx = 1;
  for (const entry of raw.split(/[\n,;]+/)) {
    const trimmed = entry.trim();
    if (!trimmed) continue;
    const [rawCode, ...labelParts] = trimmed.split(':');
    const code = String(rawCode || '').trim().toUpperCase();
    if (!code) continue;
    const label = labelParts.join(':').trim() || `Tester #${idx}`;
    codes[code] = {
      code,
      label,
      maxDevices: 2,
      devices: [],
      revoked: revokedSet.has(code),
      blockedAttempts: 0,
      createdAt: Date.now() - idx * 1000,
      expiresAt: null,
      source: 'env-seed'
    };
    idx++;
  }
  return codes;
}

function setApiCacheControl(res, publicHeader, privateMaxAge = 30) {
  if (isAccessGateEnabled()) {
    res.setHeader('Cache-Control', `private, max-age=${privateMaxAge}`);
  } else {
    res.setHeader('Cache-Control', publicHeader);
  }
}

function timingSafeStrEqual(a = '', b = '') {
  const bufA = Buffer.from(String(a), 'utf8');
  const bufB = Buffer.from(String(b), 'utf8');
  if (bufA.length !== bufB.length || bufA.length === 0) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

function parseCookies(req) {
  const header = req.headers?.cookie || '';
  const out = {};
  for (const part of header.split(';')) {
    const idx = part.indexOf('=');
    if (idx <= 0) continue;
    const k = part.slice(0, idx).trim();
    const v = part.slice(idx + 1).trim();
    if (k) {
      try { out[k] = decodeURIComponent(v); } catch (_) { out[k] = v; }
    }
  }
  return out;
}

function signSessionPayload(payloadObj) {
  const body = Buffer.from(JSON.stringify(payloadObj), 'utf8').toString('base64url');
  const sig = crypto.createHmac('sha256', getAccessSecret()).update(body).digest('base64url');
  return `${body}.${sig}`;
}

function verifySessionToken(token) {
  if (!token || typeof token !== 'string') return null;
  const parts = token.split('.');
  if (parts.length !== 2) return null;
  const [body, sig] = parts;
  const expected = crypto.createHmac('sha256', getAccessSecret()).update(body).digest('base64url');
  if (!timingSafeStrEqual(sig, expected)) return null;
  try {
    const parsed = JSON.parse(Buffer.from(body, 'base64url').toString('utf8'));
    if (!parsed || typeof parsed !== 'object') return null;
    if (parsed.exp && Date.now() > parsed.exp) return null;
    return parsed;
  } catch (_) {
    return null;
  }
}

function setSessionCookie(req, res, payloadObj) {
  const token = signSessionPayload(payloadObj);
  const isSecure = Boolean(IS_CF_WORKER || process.env.VERCEL || process.env.RENDER || req.secure || req.headers['x-forwarded-proto'] === 'https');
  const attrs = [
    `${SESSION_COOKIE_NAME}=${encodeURIComponent(token)}`,
    'Path=/',
    'HttpOnly',
    'SameSite=Lax',
    'Max-Age=2592000'
  ];
  if (isSecure) attrs.push('Secure');
  res.setHeader('Set-Cookie', attrs.join('; '));
}

function clearSessionCookie(req, res) {
  const isSecure = Boolean(IS_CF_WORKER || process.env.VERCEL || process.env.RENDER || req.secure || req.headers['x-forwarded-proto'] === 'https');
  const attrs = [`${SESSION_COOKIE_NAME}=`, 'Path=/', 'HttpOnly', 'SameSite=Lax', 'Max-Age=0'];
  if (isSecure) attrs.push('Secure');
  res.setHeader('Set-Cookie', attrs.join('; '));
}

function summarizeDeviceUa(ua = '') {
  const s = String(ua || '');
  let osLabel = 'Device';
  if (/GoogleTV|Android TV|BRAVIA|AFT|TCL/i.test(s)) osLabel = 'Google TV';
  else if (/iPhone/i.test(s)) osLabel = 'iPhone';
  else if (/iPad/i.test(s)) osLabel = 'iPad';
  else if (/Android/i.test(s)) osLabel = 'Android';
  else if (/Windows/i.test(s)) osLabel = 'Windows';
  else if (/Macintosh|Mac OS X/i.test(s)) osLabel = 'Mac';
  else if (/Linux/i.test(s)) osLabel = 'Linux';

  let brLabel = 'Browser';
  if (/Edg\//i.test(s)) brLabel = 'Edge';
  else if (/Chrome\//i.test(s) && !/Edg\//i.test(s)) brLabel = 'Chrome';
  else if (/Firefox\//i.test(s)) brLabel = 'Firefox';
  else if (/Safari\//i.test(s) && !/Chrome\//i.test(s)) brLabel = 'Safari';
  return `${osLabel} • ${brLabel}`;
}

function generateReadableInviteCode(prefix = 'FUBU') {
  const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  const cleanPrefix = String(prefix || 'FUBU').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8) || 'FUBU';
  let suffix = '';
  for (let i = 0; i < 4; i++) {
    suffix += alphabet[crypto.randomInt(0, alphabet.length)];
  }
  return `${cleanPrefix}-${suffix}`;
}

async function loadInviteStore(force = false) {
  const now = Date.now();
  if (!force && inviteStoreCache.data && now - inviteStoreCache.updatedAt < 120 * 1000) {
    return inviteStoreCache.data;
  }
  const envSeeds = getEnvSeededInvites();
  const revokedSet = getEnvRevokedSet();
  const raw = await kvGet(INVITE_STORE_KEY);
  const blobCodes = (raw && typeof raw === 'object' && raw.codes && typeof raw.codes === 'object') ? raw.codes : {};
  // Merge env-seeded invites underneath Blob/local records so quota lockouts NEVER erase active beta codes
  const merged = { ...envSeeds, ...blobCodes };
  for (const code of Object.keys(merged)) {
    if (revokedSet.has(code)) merged[code] = { ...merged[code], revoked: true };
  }
  const store = { codes: merged, updatedAt: raw?.updatedAt || now };
  inviteStoreCache = { updatedAt: now, data: store };
  return store;
}

let inviteStoreMutex = Promise.resolve();
function withInviteStoreLock(fn) {
  const next = inviteStoreMutex.then(() => fn(), () => fn());
  inviteStoreMutex = next.catch(() => {});
  return next;
}

async function saveInviteStore(store) {
  const clean = { codes: store?.codes || {}, updatedAt: Date.now() };
  inviteStoreCache = { updatedAt: Date.now(), data: clean };
  return kvSet(INVITE_STORE_KEY, clean);
}

async function resolveRequestSession(req, forceFresh = false) {
  const cookies = parseCookies(req);
  const session = verifySessionToken(cookies[SESSION_COOKIE_NAME]);
  if (!session) return { valid: false, reason: 'missing' };

  if (session.role === 'owner') {
    return { valid: true, role: 'owner', label: 'Owner (Admin)', code: 'OWNER', deviceId: session.deviceId || 'owner', deviceCount: 1, maxDevices: 99 };
  }

  if (session.role === 'tester' && session.code && session.deviceId) {
    const revokedSet = getEnvRevokedSet();
    if (revokedSet.has(session.code)) return { valid: false, reason: 'revoked' };

    // Fast path for streaming & API traffic (!forceFresh): trust HMAC-signed cookie without burning Vercel Blob reads!
    if (!forceFresh) {
      const warmRec = inviteStoreCache.data?.codes?.[session.code];
      if (warmRec) {
        if (warmRec.revoked) return { valid: false, reason: 'revoked' };
        if (warmRec.expiresAt && Date.now() > warmRec.expiresAt) return { valid: false, reason: 'expired' };
      }
      return {
        valid: true,
        role: 'tester',
        label: warmRec?.label || session.label || session.code,
        code: session.code,
        deviceId: session.deviceId,
        deviceCount: warmRec?.devices?.length || 1,
        maxDevices: warmRec?.maxDevices || 2,
        expiresAt: warmRec?.expiresAt || session.exp || null
      };
    }

    // Explicit auth status check: consult store if Blob is healthy; gracefully honor signed cookie if Blob is quota-paused
    const store = await loadInviteStore(true);
    const rec = store.codes[session.code];
    const blobPaused = Date.now() < blobQuotaBlockedUntil;
    if (!rec) {
      if (blobPaused) {
        return { valid: true, role: 'tester', label: session.label || session.code, code: session.code, deviceId: session.deviceId, deviceCount: 1, maxDevices: 2, expiresAt: session.exp || null };
      }
      return { valid: false, reason: 'revoked' };
    }
    if (rec.revoked) return { valid: false, reason: 'revoked' };
    if (rec.expiresAt && Date.now() > rec.expiresAt) return { valid: false, reason: 'expired' };
    const dev = (rec.devices || []).find(d => d.id === session.deviceId);
    if (!dev && !blobPaused && rec.source !== 'env-seed') return { valid: false, reason: 'device_reset' };
    return {
      valid: true,
      role: 'tester',
      label: rec.label || rec.code,
      code: rec.code,
      deviceId: session.deviceId,
      deviceCount: Math.max(1, (rec.devices || []).length),
      maxDevices: rec.maxDevices || 2,
      expiresAt: rec.expiresAt || null
    };
  }
  return { valid: false, reason: 'invalid' };
}

function isLoopbackIp(ip = '') {
  const clean = String(ip || '').trim().toLowerCase();
  return clean === '127.0.0.1' || clean === '::1' || clean === '::ffff:127.0.0.1';
}

function isAdminAuthorized(req) {
  const cookies = parseCookies(req);
  const session = verifySessionToken(cookies[SESSION_COOKIE_NAME]);
  if (session?.role === 'owner') return true;
  const headerKey = String(req.headers['x-admin-key'] || '').trim();
  const activeAdminKey = getAdminKey();
  if (activeAdminKey && headerKey && timingSafeStrEqual(headerKey, activeAdminKey)) return true;
  // On unlocked loopback localhost dev with no ADMIN_KEY configured, allow local admin testing (never on LAN, Docker, Workers, Vercel, or Render)
  const remoteIp = req.ip || req.socket?.remoteAddress || '';
  if (!isAccessGateEnabled() && !activeAdminKey && !IS_CF_WORKER && !process.env.VERCEL && !process.env.RENDER && isLoopbackIp(remoteIp)) return true;
  return false;
}

function getCastScopeKey(pathname, queryObj = {}) {
  const p = String(pathname || '').replace(/^\/api/, '');
  if (p === '/hls-proxy') {
    const rawUrl = typeof queryObj.url === 'string' ? queryObj.url.trim() : '';
    const parsed = extractors.parseStreamInput(rawUrl);
    return parsed.url ? `hls:${parsed.url}` : '';
  }
  if (p === '/clean-hls') {
    const provider = String(queryObj.p || '').trim().toLowerCase();
    const slug = String(queryObj.slug || '').trim();
    const name = String(queryObj.n || '').trim();
    const code = String(queryObj.c || '').trim();
    const d = queryObj.d === '1' ? '1' : '0';
    const id = String(queryObj.id || '').trim();
    return provider ? `clean:${provider}:${slug}:${name}:${code}:${d}:${id}` : '';
  }
  if (p === '/vod-hls') {
    const type = queryObj.type === 'tv' ? 'tv' : 'movie';
    const tmdbId = /^\d+$/.test(String(queryObj.tmdbId || '')) ? String(queryObj.tmdbId) : '';
    const season = Math.max(1, Number(queryObj.season) || 1);
    const episode = Math.max(1, Number(queryObj.episode) || 1);
    const srv = String(queryObj.srv || 'Nova').replace(/[^A-Za-z0-9_-]/g, '').slice(0, 24).toLowerCase();
    return tmdbId ? `vod:${type}:${tmdbId}:${season}:${episode}:${srv}` : '';
  }
  return '';
}

function getCastScopeFromPath(rawApiUrl) {
  try {
    const u = new URL(String(rawApiUrl || ''), 'https://fubustreams.local');
    return getCastScopeKey(u.pathname, Object.fromEntries(u.searchParams));
  } catch (_) {
    return '';
  }
}

function signCastStreamToken(scopeKey, ttlMs = 4 * 3600 * 1000) {
  const scope = String(scopeKey || '').trim();
  if (!scope) return '';
  const exp = Date.now() + ttlMs;
  const scopeHash = crypto.createHash('sha256').update(scope).digest('base64url').slice(0, 24);
  const sig = crypto.createHmac('sha256', getAccessSecret()).update(`cast:${exp}:${scopeHash}`).digest('base64url');
  return `${exp}.${sig}`;
}

function verifyCastStreamToken(rawToken, scopeKey) {
  const scope = String(scopeKey || '').trim();
  if (!scope) return false;
  const parts = String(rawToken || '').trim().split('.');
  if (parts.length !== 2) return false;
  const exp = Number(parts[0]);
  if (!Number.isFinite(exp) || Date.now() > exp) return false;
  const scopeHash = crypto.createHash('sha256').update(scope).digest('base64url').slice(0, 24);
  const expected = crypto.createHmac('sha256', getAccessSecret()).update(`cast:${exp}:${scopeHash}`).digest('base64url');
  return timingSafeStrEqual(parts[1], expected);
}

async function requireBetaAccess(req, res, next) {
  const p = req.path || '';
  if (
    p === '/health' ||
    p === '/epg-cache' ||
    p.startsWith('/auth/') ||
    p.startsWith('/admin/') ||
    p.startsWith('/logo/') ||
    p.startsWith('/cast-hls/')
  ) {
    return next();
  }
  if (p === '/cast/extract-hls' && getAdminKey() && req.headers['x-fubu-sniff-key'] && timingSafeStrEqual(String(req.headers['x-fubu-sniff-key']), getAdminKey())) {
    return next();
  }
  if ((p === '/hls-proxy' || p === '/clean-hls' || p === '/vod-hls') && req.query?.ct && verifyCastStreamToken(req.query.ct, getCastScopeKey(p, req.query))) {
    return next();
  }
  if (!isAccessGateEnabled()) return next();

  const auth = await resolveRequestSession(req);
  if (!auth.valid) {
    if (auth.reason === 'revoked' || auth.reason === 'expired' || auth.reason === 'device_reset') {
      clearSessionCookie(req, res);
    }
    return res.status(401).json({
      error: auth.reason === 'revoked'
        ? 'Your invite access was revoked by the host.'
        : auth.reason === 'expired'
        ? 'Your beta invite has expired.'
        : 'Private beta invite code required.',
      code: 'ACCESS_REQUIRED'
    });
  }
  req.fubuAuth = auth;
  return next();
}

app.use('/api', requireBetaAccess);

app.get('/api/auth/status', async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const gateOn = isAccessGateEnabled();
  const activeAdminKey = getAdminKey();
  const auth = await resolveRequestSession(req, true);
  res.json({
    gateEnabled: gateOn,
    authenticated: gateOn ? auth.valid : true,
    sessionActive: auth.valid,
    role: auth.valid ? auth.role : (gateOn ? 'guest' : 'local'),
    label: auth.valid ? auth.label : (gateOn ? '' : 'Local Dev'),
    code: auth.valid ? auth.code : '',
    deviceCount: auth.valid ? auth.deviceCount : 0,
    maxDevices: auth.valid ? auth.maxDevices : 2,
    expiresAt: auth.valid ? (auth.expiresAt || null) : null,
    adminConfigured: Boolean(activeAdminKey),
    canAdmin: isAdminAuthorized(req)
  });
});

app.post('/api/auth/redeem', async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const rawInput = String(req.body?.code || '').trim();
  if (!rawInput) return res.status(400).json({ error: 'Enter your personal invite code.' });

  // Owner master key unlock (unlimited devices + Admin panel access)
  const activeAdminKey = getAdminKey();
  if (activeAdminKey && timingSafeStrEqual(rawInput, activeAdminKey)) {
    const payload = { role: 'owner', deviceId: 'owner', iat: Date.now(), exp: Date.now() + 30 * 24 * 60 * 60 * 1000 };
    setSessionCookie(req, res, payload);
    return res.json({ ok: true, role: 'owner', label: 'Owner (Admin)', code: 'OWNER', deviceCount: 1, maxDevices: 99, canAdmin: true });
  }

  const normalized = rawInput.toUpperCase().replace(/\s+/g, '');
  const outcome = await withInviteStoreLock(async () => {
    const store = await loadInviteStore(true);
    const rec = store.codes[normalized];
    if (!rec) {
      return { status: 403, body: { error: 'Invalid invite code. Double-check spelling or ask the host.' } };
    }
    if (rec.revoked) {
      return { status: 403, body: { error: 'This invite code has been revoked by the host.' } };
    }
    if (rec.expiresAt && Date.now() > rec.expiresAt) {
      return { status: 403, body: { error: 'This beta invite code has expired.' } };
    }

    rec.devices = Array.isArray(rec.devices) ? rec.devices : [];
    const maxDevices = Math.max(1, Math.min(10, Number(rec.maxDevices) || 2));

    // If this exact browser already holds a valid device slot for this code, reuse it without burning another slot
    const existingCookie = verifySessionToken(parseCookies(req)[SESSION_COOKIE_NAME]);
    if (existingCookie?.role === 'tester' && existingCookie.code === normalized) {
      const existingDev = rec.devices.find(d => d.id === existingCookie.deviceId);
      if (existingDev) {
        existingDev.lastSeenAt = Date.now();
        await saveInviteStore(store);
        return {
          status: 200,
          cookie: {
            role: 'tester',
            code: normalized,
            deviceId: existingDev.id,
            iat: Date.now(),
            exp: rec.expiresAt || (Date.now() + 30 * 24 * 60 * 60 * 1000)
          },
          body: { ok: true, role: 'tester', label: rec.label || normalized, code: normalized, deviceCount: rec.devices.length, maxDevices }
        };
      }
    }

    // Enforce strict per-code device limit (blocks casual link/code sharing!)
    if (rec.devices.length >= maxDevices) {
      rec.blockedAttempts = (Number(rec.blockedAttempts) || 0) + 1;
      rec.lastBlockedAt = Date.now();
      await saveInviteStore(store);
      return {
        status: 403,
        body: { error: `This invite code already reached its ${maxDevices}-device limit and cannot be shared on more devices.` }
      };
    }

    const deviceId = `dev_${crypto.randomBytes(10).toString('hex')}`;
    rec.devices.push({
      id: deviceId,
      ua: summarizeDeviceUa(req.headers['user-agent'] || ''),
      claimedAt: Date.now(),
      lastSeenAt: Date.now()
    });
    await saveInviteStore(store);

    return {
      status: 200,
      cookie: {
        role: 'tester',
        code: normalized,
        deviceId,
        iat: Date.now(),
        exp: rec.expiresAt || (Date.now() + 30 * 24 * 60 * 60 * 1000)
      },
      body: {
        ok: true,
        role: 'tester',
        label: rec.label || normalized,
        code: normalized,
        deviceCount: rec.devices.length,
        maxDevices
      }
    };
  });

  if (outcome.cookie) setSessionCookie(req, res, outcome.cookie);
  return res.status(outcome.status).json(outcome.body);
});

app.post('/api/auth/logout', (req, res) => {
  clearSessionCookie(req, res);
  res.json({ ok: true });
});

function requireAdmin(req, res, next) {
  if (!isAdminAuthorized(req)) {
    return res.status(403).json({ error: 'Owner Admin Key required.' });
  }
  return next();
}

app.get('/api/admin/invites', requireAdmin, async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const store = await loadInviteStore(true);
  const invites = Object.values(store.codes || {}).sort((a, b) => (b.createdAt || 0) - (a.createdAt || 0));
  res.json({ ok: true, gateEnabled: isAccessGateEnabled(), count: invites.length, invites });
});

app.post('/api/admin/invites/create', requireAdmin, async (req, res) => {
  const { label = 'Beta Tester', maxDevices = 2, expiresInDays = 0, customCode = '' } = req.body || {};
  const record = await withInviteStoreLock(async () => {
    const store = await loadInviteStore(true);
    let code = String(customCode || '').trim().toUpperCase().replace(/[^A-Z0-9-]/g, '').slice(0, 20);
    if (!code || store.codes[code]) {
      const prefix = String(label || 'FUBU').split(/\s+/)[0].replace(/[^A-Za-z0-9]/g, '').slice(0, 6) || 'FUBU';
      do { code = generateReadableInviteCode(prefix); } while (store.codes[code]);
    }
    const days = Number(expiresInDays) || 0;
    const rec = {
      code,
      label: String(label || code).trim().slice(0, 40),
      maxDevices: Math.max(1, Math.min(10, Number(maxDevices) || 2)),
      devices: [],
      blockedAttempts: 0,
      lastBlockedAt: null,
      revoked: false,
      expiresAt: days > 0 ? Date.now() + days * 24 * 60 * 60 * 1000 : null,
      createdAt: Date.now()
    };
    store.codes[code] = rec;
    await saveInviteStore(store);
    return rec;
  });
  res.json({ ok: true, invite: record });
});

app.post('/api/admin/invites/batch', requireAdmin, async (req, res) => {
  const count = Math.max(1, Math.min(25, Number(req.body?.count) || 10));
  const maxDevices = Math.max(1, Math.min(10, Number(req.body?.maxDevices) || 2));
  const days = Number(req.body?.expiresInDays) || 0;
  const labelPrefix = String(req.body?.labelPrefix || 'Tester').trim().slice(0, 24) || 'Tester';
  const created = await withInviteStoreLock(async () => {
    const store = await loadInviteStore(true);
    const existingCount = Object.keys(store.codes).length;
    const batch = [];

    for (let i = 1; i <= count; i++) {
      let code;
      do { code = generateReadableInviteCode('FUBU'); } while (store.codes[code]);
      const record = {
        code,
        label: `${labelPrefix} #${existingCount + i}`,
        maxDevices,
        devices: [],
        blockedAttempts: 0,
        lastBlockedAt: null,
        revoked: false,
        expiresAt: days > 0 ? Date.now() + days * 24 * 60 * 60 * 1000 : null,
        createdAt: Date.now() + i
      };
      store.codes[code] = record;
      batch.push(record);
    }
    await saveInviteStore(store);
    return batch;
  });
  res.json({ ok: true, created });
});

app.post('/api/admin/invites/revoke', requireAdmin, async (req, res) => {
  const code = String(req.body?.code || '').trim().toUpperCase();
  const revoked = req.body?.revoked !== false;
  const invite = await withInviteStoreLock(async () => {
    const store = await loadInviteStore(true);
    if (!store.codes[code]) return null;
    store.codes[code].revoked = Boolean(revoked);
    await saveInviteStore(store);
    return store.codes[code];
  });
  if (!invite) return res.status(404).json({ error: 'Invite code not found' });
  res.json({ ok: true, invite });
});

app.post('/api/admin/invites/reset-devices', requireAdmin, async (req, res) => {
  const code = String(req.body?.code || '').trim().toUpperCase();
  const invite = await withInviteStoreLock(async () => {
    const store = await loadInviteStore(true);
    if (!store.codes[code]) return null;
    store.codes[code].devices = [];
    store.codes[code].blockedAttempts = 0;
    await saveInviteStore(store);
    return store.codes[code];
  });
  if (!invite) return res.status(404).json({ error: 'Invite code not found' });
  res.json({ ok: true, invite });
});

app.delete('/api/admin/invites/:code', requireAdmin, async (req, res) => {
  const code = String(req.params.code || '').trim().toUpperCase();
  const deleted = await withInviteStoreLock(async () => {
    const store = await loadInviteStore(true);
    if (!store.codes[code]) return false;
    delete store.codes[code];
    await saveInviteStore(store);
    return true;
  });
  if (!deleted) return res.status(404).json({ error: 'Invite code not found' });
  res.json({ ok: true, deleted: code });
});

// Multi-Viewer Shared LRU Cache for lightweight .m3u8/.mpd text manifests only (zero binary video caching)
const hlsSegmentCache = new LRUCache({
  maxSize: 4 * 1024 * 1024,
  sizeCalculation: (val) => (val?.buf ? val.buf.length : 512) + 128,
  ttl: 5 * 1000
});
const hlsCacheStats = { hits: 0, misses: 0 };

const xmltvParser = new XMLParser({
  ignoreAttributes: false,
  attributeNamePrefix: '@_',
  textNodeName: '#text',
  trimValues: true
});

let staticDir = typeof __dirname === 'string' ? __dirname : '/';
if (!IS_CF_WORKER) {
  try {
    if (fs.existsSync(path.join(__dirname, 'public'))) staticDir = path.join(__dirname, 'public');
  } catch (_) {}
  app.use(express.static(staticDir, {
    setHeaders(res, filePath) {
      if (/\.html?$/i.test(filePath)) res.setHeader('X-Frame-Options', 'SAMEORIGIN');
    }
  }));
}

// Active DaddyLive mirror domains (ordered by verified reachability)
const DL_MIRRORS = [
  'https://dlstreams.pk',
  'https://thedaddy.li',
  'https://thedaddy.pk',
  'https://dlhd.pk'
];
const DEFAULT_DL_EMBED_BASE = 'https://dembed.st/premiumtv/daddy.php';
let sportsScheduleCache = {
  updatedAt: 0,
  embedUpdatedAt: 0,
  embedBase: DEFAULT_DL_EMBED_BASE,
  events: [],
  sportsonline: [],
  redzone: null
};

// Verified Channel Directory: accurate DaddyLive IDs, brand colors, and live-verified HLS streams
const VERIFIED_CHANNELS = [
  // Sports & RSNs
  {
    id: '44', slug: 'espn', name: 'ESPN', category: 'Sports',
    badge: 'ESPN', color: '#dc2626', accent: '#991b1b',
    aliases: ['espn usa', 'espn hd', 'espn'],
    m3uKeys: ['espn', 'espn 1'],
    verifiedHls: []
  },
  {
    id: '45', slug: 'espn2', name: 'ESPN 2', category: 'Sports',
    badge: 'ESPN2', color: '#b91c1c', accent: '#7f1d1d',
    aliases: ['espn2 usa', 'espn2', 'espn 2'],
    m3uKeys: ['espn 2', 'espn2'],
    verifiedHls: [
      { label: 'ESPN 2 US HD (Direct HLS)', url: 'http://23.237.104.27:8080/USA_ESPN2/index.m3u8', exactNetwork: true }
    ]
  },
  {
    id: '338', slug: 'tnt', name: 'TNT', category: 'Sports',
    badge: 'TNT', color: '#e11d48', accent: '#881337',
    aliases: ['tnt usa', 'tnt'],
    m3uKeys: ['tnt usa'],
    verifiedHls: []
  },
  {
    id: '404', slug: 'nbatv', name: 'NBA TV', category: 'Sports',
    badge: 'NBA TV', color: '#1d4ed8', accent: '#dc2626',
    aliases: ['nba tv usa', 'nba tv', 'nbatv'],
    m3uKeys: ['nba tv', 'nbatv'],
    verifiedHls: [
      { label: 'NBA TV HD (Direct HLS)', url: 'http://23.237.104.106:8080/USA_NBA/index.m3u8', exactNetwork: true }
    ]
  },
  {
    id: '111', slug: 'tsn1', name: 'TSN 1', category: 'Sports',
    badge: 'TSN 1', color: '#dc2626', accent: '#1e293b',
    aliases: ['tsn1', 'tsn 1'],
    m3uKeys: ['tsn 1', 'tsn1'],
    verifiedHls: []
  },
  {
    id: '112', slug: 'tsn2', name: 'TSN 2', category: 'Sports',
    badge: 'TSN 2', color: '#dc2626', accent: '#1e293b',
    aliases: ['tsn2', 'tsn 2'],
    m3uKeys: ['tsn 2', 'tsn2'],
    verifiedHls: []
  },
  {
    id: '113', slug: 'tsn3', name: 'TSN 3', category: 'Sports',
    badge: 'TSN 3', color: '#dc2626', accent: '#1e293b',
    aliases: ['tsn3', 'tsn 3'],
    m3uKeys: ['tsn 3', 'tsn3'],
    verifiedHls: []
  },
  {
    id: '114', slug: 'tsn4', name: 'TSN 4', category: 'Sports',
    badge: 'TSN 4', color: '#dc2626', accent: '#1e293b',
    aliases: ['tsn4', 'tsn 4'],
    m3uKeys: ['tsn 4', 'tsn4'],
    verifiedHls: []
  },
  {
    id: '115', slug: 'tsn5', name: 'TSN 5', category: 'Sports',
    badge: 'TSN 5', color: '#dc2626', accent: '#1e293b',
    aliases: ['tsn5', 'tsn 5'],
    m3uKeys: ['tsn 5', 'tsn5'],
    verifiedHls: []
  },
  {
    id: '406', slug: 'sportsnet', name: 'Sportsnet Ontario', category: 'Sports',
    badge: 'SN ONT', color: '#2563eb', accent: '#f59e0b',
    aliases: ['sportsnet ontario', 'sportsnet', 'sn ontario'],
    m3uKeys: ['sportsnet ontario', 'sportsnet'],
    verifiedHls: []
  },
  {
    id: '411', slug: 'sportsnet1', name: 'Sportsnet One', category: 'Sports',
    badge: 'SN ONE', color: '#1d4ed8', accent: '#fbbf24',
    aliases: ['sportsnet one', 'sn1'],
    m3uKeys: ['sportsnet one'],
    verifiedHls: []
  },
  {
    id: '409', slug: 'sportsnet360', name: 'Sportsnet 360', category: 'Sports',
    badge: 'SN 360', color: '#1e40af', accent: '#ef4444',
    aliases: ['sportsnet 360', 'sn360'],
    m3uKeys: ['sportsnet 360'],
    verifiedHls: []
  },
  {
    id: '38', slug: 'skysports', name: 'Sky Sports Main Event', category: 'Sports',
    badge: 'SKY ME', color: '#0284c7', accent: '#dc2626',
    aliases: ['sky sports main event', 'sky sports'],
    m3uKeys: ['sky sports main event', 'sky sports'],
    verifiedHls: []
  },
  {
    id: '39', slug: 'fs1', name: 'FS1 (Fox Sports 1)', category: 'Sports',
    badge: 'FS1', color: '#0369a1', accent: '#1e293b',
    aliases: ['fox sports 1 usa', 'fox sports 1', 'fs1'],
    m3uKeys: ['fox sports 1', 'fs1'],
    verifiedHls: [
      { label: 'FS1 US 1080p (Direct HLS)', url: 'http://23.237.104.27:8080/USA_FS1/index.m3u8', exactNetwork: true }
    ]
  },
  {
    id: '763', slug: 'yes', name: 'YES Network', category: 'Sports',
    badge: 'YES', color: '#1d4ed8', accent: '#38bdf8',
    aliases: ['yes network usa', 'yes network'],
    m3uKeys: ['yes network'],
    verifiedHls: []
  },
  {
    id: '765', slug: 'msg', name: 'MSG Network', category: 'Sports',
    badge: 'MSG', color: '#2563eb', accent: '#f97316',
    aliases: ['msg usa', 'msg network', 'msg'],
    m3uKeys: ['msg'],
    verifiedHls: []
  },

  // Major Broadcast Networks
  {
    id: '51', slug: 'abc', name: 'ABC', category: 'Entertainment',
    badge: 'ABC', color: '#111827', accent: '#38bdf8',
    aliases: ['abc usa', 'abc ny usa', 'wabc'],
    m3uKeys: ['abc news live', 'abc'],
    verifiedHls: [
      { label: 'ABC News Live 1080p (HLS)', url: 'https://abcnews-livestreams.akamaized.net/out/v1/42a9b78d0a1f4b6599bbdfb1ae512bc4/abcn-live-01-cmaf-manifest/abcn-live-01-index.m3u8' },
      { label: 'ABC Local 1080p (Backup HLS)', url: 'https://amg01942-amg01942c6-stirr-us-10178.playouts.now.amagi.tv/playlist.m3u8' }
    ]
  },
  {
    id: '52', slug: 'cbs', name: 'CBS', category: 'Entertainment',
    badge: 'CBS', color: '#1e3a8a', accent: '#60a5fa',
    aliases: ['cbs usa', 'cbsny usa', 'wcbs'],
    m3uKeys: ['cbs', 'cbs news'],
    verifiedHls: [
      { label: 'CBS Live HD (Direct HLS)', url: 'https://content.uplynk.com/channel/d1f868588ae5476dadaeff450170a183.m3u8' },
      { label: 'CBS Local 1080p (Backup HLS)', url: 'https://amg01438-amg01438c32-vizio-us-10898.playouts.now.amagi.tv/playlist.m3u8' }
    ]
  },
  {
    id: '53', slug: 'nbc', name: 'NBC', category: 'Entertainment',
    badge: 'NBC', color: '#7c3aed', accent: '#f59e0b',
    aliases: ['nbc usa', 'wnbc'],
    m3uKeys: ['nbc news now', 'nbc'],
    verifiedHls: [
      { label: 'NBC News NOW 1080p (HLS)', url: 'https://d1si3n1st4nkgb.cloudfront.net/10502/88896001/hls/master.m3u8?ads.xumo_channelId=88896001' },
      { label: 'NBC Local 1080p (Backup HLS)', url: 'https://content.uplynk.com/channel/e72660594b7a4182982af1690609683d.m3u8' }
    ]
  },
  {
    id: '54', slug: 'fox', name: 'FOX', category: 'Entertainment',
    badge: 'FOX', color: '#0f172a', accent: '#3b82f6',
    aliases: ['fox usa', 'wnyw'],
    m3uKeys: ['fox usa', 'fox 4 live'],
    verifiedHls: []
  },

  // Kids & Family
  {
    id: '312', slug: 'disney', name: 'Disney Channel', category: 'Kids & Family',
    badge: 'DISNEY', color: '#2563eb', accent: '#38bdf8',
    aliases: ['disney channel', 'disney channel usa'],
    m3uKeys: ['disney channel'],
    verifiedHls: [
      { label: 'Disney Channel HD (Direct HLS)', url: 'http://15.204.246.24:8080/DisneyHD/index.m3u8' }
    ]
  },
  {
    id: '314', slug: 'disneyxd', name: 'Disney XD', category: 'Kids & Family',
    badge: 'DXD', color: '#65a30d', accent: '#1e293b',
    aliases: ['disney xd', 'disney xd usa'],
    m3uKeys: ['disney xd'],
    verifiedHls: []
  },
  {
    id: '652', slug: 'disneyjr', name: 'Disney Junior', category: 'Kids & Family',
    badge: 'DISNEY JR', color: '#db2777', accent: '#fbbf24',
    aliases: ['disney jr', 'disney junior'],
    m3uKeys: ['disney junior', 'disney jr'],
    verifiedHls: []
  },
  {
    id: '339', slug: 'cartoonnetwork', name: 'Cartoon Network', category: 'Kids & Family',
    badge: 'CN', color: '#0f172a', accent: '#ec4899',
    aliases: ['cartoon network', 'cartoon network usa', 'cn'],
    m3uKeys: ['cartoon network usa'],
    verifiedHls: [
      { label: 'Cartoon Network US (Direct HLS)', url: 'https://turnerlive.warnermediacdn.com/hls/live/2023160/tooneast/noslate/VIDEO_3_1928000.m3u8' }
    ]
  },
  {
    id: '330', slug: 'nickelodeon', name: 'Nickelodeon', category: 'Kids & Family',
    badge: 'NICK', color: '#f97316', accent: '#ea580c',
    aliases: ['nick', 'nickelodeon', 'nickelodeon usa'],
    m3uKeys: ['nicktoons (united states)', 'nickelodeon'],
    verifiedHls: [
      { label: 'Nickelodeon US/CA HD (Direct HLS)', url: 'https://jmp2.uk/plu-654ca7f92c1d3300086b608c.m3u8' },
      { label: 'Nickelodeon Live HD (Backup HLS)', url: 'https://r.eu.cdn-redge.media/livehls/oeu/mt/live/nickelodeon/live.livx/playlist.m3u8' }
    ]
  },
  {
    id: '649', slug: 'nicktoons', name: 'Nicktoons', category: 'Kids & Family',
    badge: 'NICKTOONS', color: '#ea580c', accent: '#22c55e',
    aliases: ['nicktoons', 'nicktoons usa'],
    m3uKeys: ['nicktoons'],
    verifiedHls: [
      { label: 'Nicktoons US/CA HD (Direct HLS)', url: 'https://jmp2.uk/plu-654ca7f92c1d3300086b608c.m3u8' },
      { label: 'Nicktoons Live HD (Backup HLS)', url: 'https://stmv2.srvif.com/nicktoons/nicktoons/playlist.m3u8' }
    ]
  },
  {
    id: '295', slug: 'adultswim', name: 'Adult Swim', category: 'Kids & Family',
    badge: '[as]', color: '#09090b', accent: '#f8fafc',
    aliases: ['adult swim'],
    m3uKeys: ['adult swim'],
    verifiedHls: [
      { label: 'Adult Swim West (Direct HLS)', url: 'https://turnerlive.warnermediacdn.com/hls/live/2023185/aswest/noslate/VIDEO_1_5128000.m3u8' },
      { label: 'Adult Swim East (Backup HLS)', url: 'https://turnerlive.warnermediacdn.com/hls/live/2023183/aseast/noslate/VIDEO_1_5128000.m3u8' }
    ]
  },

  // Lifestyle, Drama & News
  {
    id: '306', slug: 'bet', name: 'BET', category: 'Entertainment',
    badge: 'BET', color: '#0f172a', accent: '#fbbf24',
    aliases: ['bet usa', 'bet', 'black entertainment'],
    m3uKeys: ['bet pluto tv', 'bet classics pluto tv', 'bet throwbacks', 'bet'],
    verifiedHls: [
      { label: 'BET Pluto TV HD (Direct HLS)', url: 'https://jmp2.uk/plu-5ca670f6593a5d78f0e85aed.m3u8' },
      { label: 'BET Classics (Backup HLS)', url: 'https://jmp2.uk/plu-60f85644a9493e0007a1f035.m3u8' },
      { label: 'BET Throwbacks (HLS Fallback)', url: 'https://jmp2.uk/plu-61326275b3c86a00078e4833.m3u8' }
    ]
  },
  {
    id: '382', slug: 'hgtv', name: 'HGTV', category: 'Lifestyle',
    badge: 'HGTV', color: '#0d9488', accent: '#14b8a6',
    aliases: ['hgtv', 'hgtv usa'],
    m3uKeys: ['hgtv'],
    verifiedHls: [
      { label: 'HGTV Live 1080p (Direct HLS)', url: 'https://mediapackage-sky-hgtv-source.fullscreen.nz/index.m3u8' }
    ]
  },
  {
    id: '384', slug: 'foodnetwork', name: 'Food Network', category: 'Lifestyle',
    badge: 'FOOD', color: '#dc2626', accent: '#f59e0b',
    aliases: ['the food network', 'food network', 'food network usa'],
    m3uKeys: ['food network', 'cooking channel', 'pluto tv food'],
    verifiedHls: [
      { label: 'Pluto TV Food (Direct HLS)', url: 'https://jmp2.uk/plu-5dc280c9aa218c0009724b4b.m3u8' }
    ]
  },
  {
    id: '324', slug: 'id', name: 'ID (Investigation Discovery)', category: 'Crime & Docs',
    badge: 'ID', color: '#1e293b', accent: '#ef4444',
    aliases: ['investigation discovery (id usa)', 'investigation discovery', 'id channel'],
    m3uKeys: ['investigation discovery'],
    verifiedHls: []
  },
  {
    id: '320', slug: 'hallmark', name: 'Hallmark Channel', category: 'Movies & Drama',
    badge: 'HALLMARK', color: '#6d28d9', accent: '#a78bfa',
    aliases: ['the hallmark channel', 'hallmark', 'hallmark channel'],
    m3uKeys: ['hallmark movies & more', 'hallmark'],
    verifiedHls: [
      { label: 'Hallmark Movies & More 1080p (HLS)', url: 'https://dbrb49pjoymg4.cloudfront.net/v1/master/3fec3e5cac39a52b2132f9c66c83dae043dc17d4/prod_default_xumo-ams-aws/master.m3u8?ads.xumo_channelId=99991709' }
    ]
  },
  {
    id: '303', slug: 'amc', name: 'AMC', category: 'Movies & Drama',
    badge: 'AMC', color: '#ca8a04', accent: '#0f172a',
    aliases: ['amc usa', 'amc'],
    m3uKeys: ['amc thrillers', 'stories by amc', 'amc'],
    verifiedHls: [
      { label: 'AMC Thrillers 1080p (Direct HLS)', url: 'https://amc-rushbyamc-1-us.vizio.wurl.tv/playlist.m3u8' },
      { label: 'Stories by AMC 1080p (Backup HLS)', url: 'https://amc-amcpresents-1-us.xumo.wurl.tv/playlist.m3u8' }
    ]
  },
  {
    id: '321', slug: 'hbo', name: 'HBO', category: 'Movies & Drama',
    badge: 'HBO', color: '#18181b', accent: '#6366f1',
    aliases: ['hbo usa', 'hbo'],
    m3uKeys: ['hbo'],
    verifiedHls: []
  },
  {
    id: '345', slug: 'cnn', name: 'CNN', category: 'News',
    badge: 'CNN', color: '#dc2626', accent: '#7f1d1d',
    aliases: ['cnn usa', 'cnn'],
    m3uKeys: ['cnn'],
    verifiedHls: []
  },
  {
    id: '309', slug: 'cnbc', name: 'CNBC', category: 'News',
    badge: 'CNBC', color: '#0369a1', accent: '#f59e0b',
    aliases: ['cnbc usa', 'cnbc'],
    m3uKeys: ['cnbc europe', 'cnbc'],
    verifiedHls: [
      { label: 'CNBC Europe HD (Direct HLS)', url: 'https://r.eu.cdn-redge.media/livehls/oeu/mt/live/cnbc_europe/live.livx/playlist.m3u8' }
    ]
  },
  {
    id: '347', slug: 'foxnews', name: 'Fox News', category: 'News',
    badge: 'FOX NEWS', color: '#1e3a8a', accent: '#dc2626',
    aliases: ['fox news', 'fox news channel'],
    m3uKeys: ['fox news radio', 'fox news'],
    verifiedHls: [
      { label: 'Fox News Live (Direct HLS)', url: 'https://radiovid.foxnews.com/hls/live/661547/RADIOVID/index.m3u8' },
      { label: 'FOX 4 Live 1080p (HLS Fallback)', url: 'https://amg00488-foxdigital-fox4dallaskdfw-vizious-g5zvc.amagi.tv/playlist/amg00488-foxdigital-fox4dallaskdfw-vizious/playlist.m3u8' }
    ]
  },

  // === EXPANDED LIVE TV LINEUP (+53 VERIFIED CHANNELS -> 90 TOTAL) ===
  // Expanded US & Regional Sports
  {
    id: '375', slug: 'espnplus', name: 'ESPN+ / Deportes', category: 'Sports',
    badge: 'ESPN+', color: '#b91c1c', accent: '#f59e0b',
    aliases: ['espn deportes', 'espn+', 'espn plus'],
    m3uKeys: ['espn deportes', 'espn+'],
    verifiedHls: []
  },
  {
    id: '316', slug: 'espnu', name: 'ESPN U', category: 'Sports',
    badge: 'ESPNU', color: '#991b1b', accent: '#ef4444',
    aliases: ['espnu usa', 'espnu', 'espn u'],
    m3uKeys: ['espnu', 'espn u'],
    verifiedHls: []
  },
  {
    id: '288', slug: 'espnews', name: 'ESPN News', category: 'Sports',
    badge: 'ESPNEWS', color: '#dc2626', accent: '#1e293b',
    aliases: ['espnews', 'espn news'],
    m3uKeys: ['espnews', 'espn news'],
    verifiedHls: []
  },
  {
    id: '758', slug: 'fs2', name: 'FS2 (Fox Sports 2)', category: 'Sports',
    badge: 'FS2', color: '#1d4ed8', accent: '#0284c7',
    aliases: ['fox sports 2 usa', 'fs2 usa', 'fs2', 'fox sports 2'],
    m3uKeys: [],
    verifiedHls: []
  },
  {
    id: '405', slug: 'nflnet', name: 'NFL Network', category: 'Sports',
    badge: 'NFL NET', color: '#1e3a8a', accent: '#dc2626',
    aliases: ['nfl network', 'nfl network usa'],
    m3uKeys: ['nfl network'],
    verifiedHls: []
  },
  {
    id: '667', slug: 'nflredzone', name: 'NFL RedZone', category: 'Sports',
    badge: 'REDZONE', color: '#dc2626', accent: '#facc15',
    aliases: ['nfl redzone', 'redzone'],
    m3uKeys: ['nfl redzone', 'redzone'],
    verifiedHls: []
  },
  {
    id: '399', slug: 'mlbnet', name: 'MLB Network', category: 'Sports',
    badge: 'MLB NET', color: '#1e3a8a', accent: '#e11d48',
    aliases: ['mlb network usa', 'mlb network'],
    m3uKeys: ['mlb network'],
    verifiedHls: []
  },
  {
    id: '663', slug: 'nhlnet', name: 'NHL Network', category: 'Sports',
    badge: 'NHL NET', color: '#0f172a', accent: '#38bdf8',
    aliases: ['nhl network usa', 'nhl network'],
    m3uKeys: ['nhl network'],
    verifiedHls: []
  },
  {
    id: '308', slug: 'cbssn', name: 'CBS Sports Network', category: 'Sports',
    badge: 'CBSSN', color: '#1e40af', accent: '#06b6d4',
    aliases: ['cbs sports network (cbssn)', 'cbs sports network', 'cbssn'],
    m3uKeys: ['cbs sports network'],
    verifiedHls: []
  },
  {
    id: '318', slug: 'golf', name: 'Golf Channel', category: 'Sports',
    badge: 'GOLF', color: '#15803d', accent: '#eab308',
    aliases: ['golf channel usa', 'golf channel'],
    m3uKeys: ['golf channel'],
    verifiedHls: [
      { label: 'Golf Channel HD (Direct HLS)', url: 'https://dash4.antik.sk/live/test_golf_channel/playlist.m3u8' }
    ]
  },
  {
    id: '40', slug: 'tennis', name: 'Tennis Channel', category: 'Sports',
    badge: 'TENNIS', color: '#65a30d', accent: '#0ea5e9',
    aliases: ['tennis channel', 'tennis channel usa'],
    m3uKeys: ['tennis channel'],
    verifiedHls: []
  },
  {
    id: '408', slug: 'sn-east', name: 'Sportsnet East', category: 'Sports',
    badge: 'SN EAST', color: '#0369a1', accent: '#ef4444',
    aliases: ['sportsnet east'],
    m3uKeys: ['sportsnet east'],
    verifiedHls: []
  },
  {
    id: '407', slug: 'sn-west', name: 'Sportsnet West', category: 'Sports',
    badge: 'SN WEST', color: '#1d4ed8', accent: '#f97316',
    aliases: ['sportsnet west'],
    m3uKeys: ['sportsnet west'],
    verifiedHls: []
  },
  {
    id: '762', slug: 'nesn', name: 'NESN', category: 'Sports',
    badge: 'NESN', color: '#1e3a8a', accent: '#dc2626',
    aliases: ['nesn usa', 'nesn'],
    m3uKeys: ['nesn'],
    verifiedHls: []
  },
  {
    id: '754', slug: 'nbcs-boston', name: 'NBC Sports Boston', category: 'Sports',
    badge: 'NBCS BOS', color: '#166534', accent: '#facc15',
    aliases: ['nbc sports boston', 'nbcs boston'],
    m3uKeys: ['nbc sports boston'],
    verifiedHls: []
  },
  {
    id: '753', slug: 'nbcs-bayarea', name: 'NBC Sports Bay Area', category: 'Sports',
    badge: 'NBCS BAY', color: '#1d4ed8', accent: '#facc15',
    aliases: ['nbc sports bay area', 'nbcs bay area'],
    m3uKeys: ['nbc sports bay area'],
    verifiedHls: []
  },
  {
    id: '982', slug: 'spectrum-la', name: 'Spectrum SportsNet', category: 'Sports',
    badge: 'SPECTRUM', color: '#581c87', accent: '#facc15',
    aliases: ['spectrum sportsnet usa', 'spectrum sportsnet la', 'spectrum sportsnet'],
    m3uKeys: ['spectrum sportsnet'],
    verifiedHls: []
  },

  // Montreal & Quebec Channels (14 total with RDS/TVA Sports + 10 newly added Montreal/Quebec networks)
  {
    id: '839', slug: 'rds', name: 'RDS', category: 'Quebec',
    badge: 'RDS', color: '#b91c1c', accent: '#1e3a8a',
    aliases: ['rds ca', 'rds'],
    m3uKeys: ['rds ca', 'rds'],
    verifiedHls: []
  },
  {
    id: '840', slug: 'rds2', name: 'RDS 2', category: 'Quebec',
    badge: 'RDS 2', color: '#991b1b', accent: '#0284c7',
    aliases: ['rds 2 ca', 'rds 2', 'rds2'],
    m3uKeys: ['rds 2'],
    verifiedHls: []
  },
  {
    id: '841', slug: 'rdsinfo', name: 'RDS Info', category: 'Quebec',
    badge: 'RDS INFO', color: '#b91c1c', accent: '#38bdf8',
    aliases: ['rds info ca', 'rds info'],
    m3uKeys: ['rds info'],
    verifiedHls: []
  },
  {
    id: '833', slug: 'tvasports', name: 'TVA Sports', category: 'Quebec',
    badge: 'TVA SP', color: '#0369a1', accent: '#38bdf8',
    aliases: ['tva sports', 'tva sports 1'],
    m3uKeys: ['tva sports'],
    verifiedHls: []
  },
  {
    id: '834', slug: 'tvasports2', name: 'TVA Sports 2', category: 'Quebec',
    badge: 'TVA SP 2', color: '#075985', accent: '#06b6d4',
    aliases: ['tva sports 2'],
    m3uKeys: ['tva sports 2'],
    verifiedHls: []
  },
  {
    id: '', slug: 'icitele', name: 'ICI Télé Montréal', category: 'Quebec',
    badge: 'ICI TÉLÉ', color: '#dc2626', accent: '#f97316',
    aliases: ['ici radio-canada tele', 'ici tele montreal', 'radio-canada', 'cbft'],
    m3uKeys: [],
    verifiedHls: [
      { label: 'ICI Télé Montréal HD (Direct CDN HLS)', url: 'https://rcavlive.akamaized.net/hls/live/696615/xcancbft/master.m3u8', exactNetwork: true, directCdn: true },
      { label: 'ICI Télé Montréal HD (Proxied HLS Backup)', url: 'https://rcavlive.akamaized.net/hls/live/696615/xcancbft/master.m3u8', exactNetwork: true }
    ]
  },
  {
    id: '', slug: 'icirdi', name: 'ICI RDI', category: 'Quebec',
    badge: 'ICI RDI', color: '#b91c1c', accent: '#ef4444',
    aliases: ['ici rdi', 'rdi', 'radio-canada rdi'],
    m3uKeys: [],
    verifiedHls: [
      { label: 'ICI RDI Canada (Direct CDN HLS)', url: 'https://rcavlive.akamaized.net/hls/live/704026/canrdi/master.m3u8', exactNetwork: true, directCdn: true },
      { label: 'ICI RDI Canada (Proxied HLS Backup)', url: 'https://rcavlive.akamaized.net/hls/live/704026/canrdi/master.m3u8', exactNetwork: true }
    ]
  },
  {
    id: '', slug: 'tva', name: 'TVA Montréal', category: 'Quebec',
    badge: 'TVA', color: '#0284c7', accent: '#38bdf8',
    aliases: ['tva montreal', 'tva quebec', 'tva cftm', 'tva'],
    m3uKeys: [],
    verifiedHls: [
      { label: 'TVA Montréal HD (Direct CDN HLS)', url: 'https://tvalive-dai01.akamaized.net/Content/HLS/Live/channel(575b93c5-be31-ee34-6285-14620fd14048)/index.m3u8', exactNetwork: true, directCdn: true },
      { label: 'TVA Montréal HD (Proxied HLS Backup)', url: 'https://tvalive-dai01.akamaized.net/Content/HLS/Live/channel(575b93c5-be31-ee34-6285-14620fd14048)/index.m3u8', exactNetwork: true }
    ]
  },
  {
    id: '', slug: 'lcn', name: 'LCN (TVA Nouvelles)', category: 'Quebec',
    badge: 'LCN', color: '#1d4ed8', accent: '#60a5fa',
    aliases: ['lcn', 'tva nouvelles', 'lcn quebec'],
    m3uKeys: [],
    verifiedHls: [
      { label: 'LCN Nouvelles HD (Direct CDN HLS)', url: 'https://tvalive.akamaized.net/hls/live/2014213/tvan01/tvan01.m3u8', exactNetwork: true, directCdn: true },
      { label: 'LCN Nouvelles HD (Proxied HLS Backup)', url: 'https://tvalive.akamaized.net/hls/live/2014213/tvan01/tvan01.m3u8', exactNetwork: true }
    ]
  },
  {
    id: '835', slug: 'noovo', name: 'Noovo', category: 'Quebec',
    badge: 'NOOVO', color: '#18181b', accent: '#a855f7',
    aliases: ['noovo ca', 'noovo', 'noovo montreal', 'cfjp'],
    m3uKeys: [],
    verifiedHls: []
  },
  {
    id: '836', slug: 'globalmontreal', name: 'Global Montreal', category: 'Quebec',
    badge: 'GLOBAL MTL', color: '#dc2626', accent: '#fb7185',
    aliases: ['global montreal', 'global news montreal', 'global ca', 'ckmi'],
    m3uKeys: [],
    verifiedHls: [
      { label: 'Global News Montreal HD (Direct HLS)', url: 'https://live.corusdigitaldev.com/groupd/live/49a91e7f-1023-430f-8d66-561055f3d0f7/live.isml/.m3u8', exactNetwork: true }
    ]
  },
  {
    id: '831', slug: 'citytv', name: 'Citytv Montreal', category: 'Quebec',
    badge: 'CITYTV MTL', color: '#0369a1', accent: '#f97316',
    aliases: ['citytv', 'citytv montreal', 'citytv ca', 'cjnt'],
    m3uKeys: [],
    verifiedHls: []
  },
  {
    id: '', slug: 'savoirmedia', name: 'Savoir média', category: 'Quebec',
    badge: 'SAVOIR', color: '#0f766e', accent: '#2dd4bf',
    aliases: ['savoir media', 'savoir média', 'canal savoir', 'cftu'],
    m3uKeys: [],
    verifiedHls: [
      { label: 'Savoir média Montréal (Direct CDN HLS)', url: 'https://hls.savoir.media/live/stream.m3u8', exactNetwork: true, directCdn: true },
      { label: 'Savoir média Montréal (Proxied HLS Backup)', url: 'https://hls.savoir.media/live/stream.m3u8', exactNetwork: true }
    ]
  },
  {
    id: '', slug: 'icimontreal', name: 'ICI Montréal', category: 'Quebec',
    badge: 'ICI MTL', color: '#0284c7', accent: '#22c55e',
    aliases: ['ici montreal', 'ici television montreal', 'cfhd'],
    m3uKeys: [],
    verifiedHls: [
      { label: 'ICI Télévision Montréal HD (Direct CDN HLS)', url: 'https://amdici.akamaized.net/hls/live/873426/ICI-Live-Stream/master.m3u8', exactNetwork: true, directCdn: true },
      { label: 'ICI Télévision Montréal HD (Proxied HLS Backup)', url: 'https://amdici.akamaized.net/hls/live/873426/ICI-Live-Stream/master.m3u8', exactNetwork: true }
    ]
  },

  // Canadian National
  {
    id: '832', slug: 'cbc', name: 'CBC Canada', category: 'Canada',
    badge: 'CBC', color: '#dc2626', accent: '#f97316',
    aliases: ['cbc ca', 'cbc canada', 'cbc'],
    m3uKeys: ['cbc'],
    verifiedHls: []
  },
  {
    id: '602', slug: 'ctv', name: 'CTV Canada', category: 'Canada',
    badge: 'CTV', color: '#1d4ed8', accent: '#10b981',
    aliases: ['ctv canada', 'ctv ca', 'ctv'],
    m3uKeys: ['ctv canada'],
    verifiedHls: []
  },

  // Expanded News
  {
    id: '327', slug: 'msnbc', name: 'MSNBC', category: 'News',
    badge: 'MSNBC', color: '#1e3a8a', accent: '#06b6d4',
    aliases: ['msnbc', 'msnbc usa', 'ms now'],
    m3uKeys: ['msnbc'],
    verifiedHls: []
  },
  {
    id: '349', slug: 'bbcnews', name: 'BBC News', category: 'News',
    badge: 'BBC NEWS', color: '#991b1b', accent: '#1e293b',
    aliases: ['bbc news channel hd', 'bbc news', 'bbc world news'],
    m3uKeys: ['bbc news'],
    verifiedHls: []
  },
  {
    id: '', slug: 'bloomberg', name: 'Bloomberg TV', category: 'News',
    badge: 'BLOOMBERG', color: '#0f172a', accent: '#3b82f6',
    aliases: ['bloomberg tv', 'bloomberg', 'bnn bloomberg'],
    m3uKeys: ['bloomberg'],
    verifiedHls: [
      { label: 'Bloomberg US 1080p (CORS Direct HLS)', url: 'https://www.bloomberg.com/media-manifest/streams/us.m3u8' },
      { label: 'Bloomberg Fastly HD (Backup HLS)', url: 'https://liveprodusphoenixeast.global.ssl.fastly.net/USPhx-HD/Channel-TX-USPhx-AWS-virginia-1/Source-USPhx-16k-1-s6lk2-BP-07-02-81ykIWnsMsg_live.m3u8' }
    ]
  },
  {
    id: '695', slug: 'skynews', name: 'Sky News', category: 'News',
    badge: 'SKY NEWS', color: '#b91c1c', accent: '#0284c7',
    aliases: ['sky news uk', 'sky news'],
    m3uKeys: ['sky news'],
    verifiedHls: []
  },

  // Broadcast & Entertainment
  {
    id: '300', slug: 'cw', name: 'The CW', category: 'Broadcast',
    badge: 'THE CW', color: '#15803d', accent: '#22c55e',
    aliases: ['cw usa', 'the cw'],
    m3uKeys: ['the cw', 'cw usa'],
    verifiedHls: []
  },
  {
    id: '317', slug: 'fx', name: 'FX', category: 'Entertainment',
    badge: 'FX', color: '#111827', accent: '#f59e0b',
    aliases: ['fx usa', 'fx'],
    m3uKeys: ['fx usa'],
    verifiedHls: []
  },
  {
    id: '298', slug: 'fxx', name: 'FXX', category: 'Entertainment',
    badge: 'FXX', color: '#18181b', accent: '#ef4444',
    aliases: ['fxx usa', 'fxx'],
    m3uKeys: ['fxx'],
    verifiedHls: []
  },
  {
    id: '343', slug: 'usa', name: 'USA Network', category: 'Entertainment',
    badge: 'USA', color: '#1e3a8a', accent: '#ef4444',
    aliases: ['usa network', 'usa network usa'],
    m3uKeys: ['usa network'],
    verifiedHls: []
  },
  {
    id: '307', slug: 'bravo', name: 'Bravo', category: 'Entertainment',
    badge: 'BRAVO', color: '#0284c7', accent: '#38bdf8',
    aliases: ['bravo usa', 'bravo'],
    m3uKeys: ['bravo usa'],
    verifiedHls: []
  },
  {
    id: '373', slug: 'syfy', name: 'Syfy', category: 'Entertainment',
    badge: 'SYFY', color: '#4c1d95', accent: '#a855f7',
    aliases: ['syfy usa', 'syfy'],
    m3uKeys: ['syfy'],
    verifiedHls: []
  },
  {
    id: '310', slug: 'comedycentral', name: 'Comedy Central', category: 'Entertainment',
    badge: 'COMEDY', color: '#ca8a04', accent: '#facc15',
    aliases: ['comedy central', 'comedy central usa'],
    m3uKeys: ['comedy central'],
    verifiedHls: [
      { label: 'Comedy Central Pluto TV (Direct HLS)', url: 'https://jmp2.uk/plu-5ca671f215a62078d2ec0abf.m3u8' },
      { label: 'Comedy Central Animation (Backup HLS)', url: 'https://jmp2.uk/plu-64f8a949f5b5e4000862467c.m3u8' }
    ]
  },
  {
    id: '334', slug: 'paramount', name: 'Paramount Network', category: 'Entertainment',
    badge: 'PARAMOUNT', color: '#1d4ed8', accent: '#60a5fa',
    aliases: ['paramount network', 'paramount'],
    m3uKeys: ['paramount network'],
    verifiedHls: [
      { label: 'Paramount Movie Channel (Direct HLS)', url: 'https://jmp2.uk/plu-5cb0cae7a461406ffe3f5213.m3u8' },
      { label: 'Paramount+ Picks (Backup HLS)', url: 'https://jmp2.uk/plu-5ff8c708653d080007361b14.m3u8' }
    ]
  },
  {
    id: '302', slug: 'ae', name: 'A&E', category: 'Entertainment',
    badge: 'A&E', color: '#1e293b', accent: '#06b6d4',
    aliases: ['a&e usa', 'a&e'],
    m3uKeys: [],
    verifiedHls: []
  },
  {
    id: '336', slug: 'tbs', name: 'TBS', category: 'Entertainment',
    badge: 'TBS', color: '#0284c7', accent: '#ec4899',
    aliases: ['tbs usa', 'tbs'],
    m3uKeys: ['tbs usa'],
    verifiedHls: []
  },
  {
    id: '341', slug: 'trutv', name: 'truTV', category: 'Entertainment',
    badge: 'TRUTV', color: '#059669', accent: '#10b981',
    aliases: ['trutv usa', 'trutv'],
    m3uKeys: [],
    verifiedHls: []
  },
  {
    id: '326', slug: 'lifetime', name: 'Lifetime', category: 'Entertainment',
    badge: 'LIFETIME', color: '#be185d', accent: '#f472b6',
    aliases: ['lifetime network', 'lifetime usa', 'lifetime'],
    m3uKeys: [],
    verifiedHls: []
  },

  // Lifestyle & Docs
  {
    id: '337', slug: 'tlc', name: 'TLC', category: 'Lifestyle',
    badge: 'TLC', color: '#dc2626', accent: '#f43f5e',
    aliases: ['tlc', 'tlc usa'],
    m3uKeys: ['tlc usa'],
    verifiedHls: []
  },
  {
    id: '313', slug: 'discovery', name: 'Discovery Channel', category: 'Lifestyle',
    badge: 'DISCOVERY', color: '#0369a1', accent: '#0ea5e9',
    aliases: ['discovery channel', 'discovery usa'],
    m3uKeys: ['discovery channel'],
    verifiedHls: [
      { label: 'Discovery Channel UK HD (Direct HLS)', url: 'http://85.237.89.70:9590/uk-s/Discovery-Channel/index.m3u8' }
    ]
  },
  {
    id: '322', slug: 'history', name: 'History Channel', category: 'Lifestyle',
    badge: 'HISTORY', color: '#b45309', accent: '#f59e0b',
    aliases: ['history usa', 'history channel', 'history'],
    m3uKeys: ['history channel'],
    verifiedHls: []
  },
  {
    id: '328', slug: 'natgeo', name: 'National Geographic', category: 'Lifestyle',
    badge: 'NAT GEO', color: '#ca8a04', accent: '#eab308',
    aliases: ['national geographic (ngc)', 'national geographic', 'nat geo'],
    m3uKeys: ['national geographic'],
    verifiedHls: []
  },
  {
    id: '304', slug: 'animalplanet', name: 'Animal Planet', category: 'Lifestyle',
    badge: 'ANIMAL PL', color: '#15803d', accent: '#4ade80',
    aliases: ['animal planet', 'animal planet usa'],
    m3uKeys: ['animal planet'],
    verifiedHls: []
  },

  // Movies & Premium
  {
    id: '689', slug: 'hbo2', name: 'HBO 2', category: 'Movies & Drama',
    badge: 'HBO 2', color: '#1e1b4b', accent: '#818cf8',
    aliases: ['hbo2 usa', 'hbo 2', 'hbo2'],
    m3uKeys: ['hbo 2', 'hbo2'],
    verifiedHls: []
  },
  {
    id: '333', slug: 'showtime', name: 'Showtime', category: 'Movies & Drama',
    badge: 'SHOWTIME', color: '#b91c1c', accent: '#111827',
    aliases: ['showtime usa', 'showtime'],
    m3uKeys: ['showtime'],
    verifiedHls: []
  },
  {
    id: '335', slug: 'starz', name: 'Starz', category: 'Movies & Drama',
    badge: 'STARZ', color: '#0f172a', accent: '#22d3ee',
    aliases: ['starz', 'starz usa'],
    m3uKeys: ['starz'],
    verifiedHls: [
      { label: 'Starz West US (Direct HLS)', url: 'http://23.237.104.106:8080/USA_STARZ_WEST/index.m3u8' },
      { label: 'Starz Comedy US (Backup HLS)', url: 'http://23.237.104.106:8080/USA_STARZ_COMEDY/index.m3u8' }
    ]
  },
  {
    id: '374', slug: 'cinemax', name: 'Cinemax', category: 'Movies & Drama',
    badge: 'CINEMAX', color: '#1e293b', accent: '#f59e0b',
    aliases: ['cinemax usa', 'cinemax'],
    m3uKeys: ['cinemax'],
    verifiedHls: [
      { label: 'Cinemax West US (Direct HLS)', url: 'http://23.237.104.106:8080/USA_CINEMAX_WEST/index.m3u8' },
      { label: 'Cinemax Hits US (Backup HLS)', url: 'http://23.237.104.106:8080/USA_MOREMAX/index.m3u8' }
    ]
  },
  {
    id: '644', slug: 'tcm', name: 'TCM', category: 'Movies & Drama',
    badge: 'TCM', color: '#27272a', accent: '#eab308',
    aliases: ['tcm usa', 'turner classic movies', 'tcm'],
    m3uKeys: ['tcm'],
    verifiedHls: [
      { label: 'TCM East 1080p (Direct HLS)', url: 'https://turnerlive.warnermediacdn.com/hls/live/2023186/tcmeast/noslate/VIDEO_1_5128000.m3u8' },
      { label: 'TCM West 1080p (Backup HLS)', url: 'https://turnerlive.warnermediacdn.com/hls/live/2023187/tcmwest/noslate/VIDEO_1_5128000.m3u8' }
    ]
  },

  // Kids & Music
  {
    id: '329', slug: 'nickjr', name: 'Nick Jr.', category: 'Kids & Family',
    badge: 'NICK JR', color: '#ea580c', accent: '#38bdf8',
    aliases: ['nick jr', 'nick jr.', 'nick jr usa'],
    m3uKeys: ['nick jr'],
    verifiedHls: []
  },
  {
    id: '371', slug: 'mtv', name: 'MTV', category: 'Music',
    badge: 'MTV', color: '#db2777', accent: '#facc15',
    aliases: ['mtv usa', 'mtv'],
    m3uKeys: ['mtv usa'],
    verifiedHls: [
      { label: 'MTV Pluto TV (Direct HLS)', url: 'https://jmp2.uk/plu-5ca672f515a62078d2ec0ad2.m3u8' },
      { label: 'MTV Biggest Pop (Backup HLS)', url: 'https://jmp2.uk/plu-5d14fd1a252d35decbc4080c.m3u8' },
      { label: 'MTV Classics (HLS Fallback)', url: 'https://jmp2.uk/plu-5f92b56a367e170007cd43f4.m3u8' }
    ]
  },
  {
    id: '344', slug: 'vh1', name: 'VH1', category: 'Music',
    badge: 'VH1', color: '#7c3aed', accent: '#ec4899',
    aliases: ['vh1 usa', 'vh1'],
    m3uKeys: ['vh1 usa'],
    verifiedHls: [
      { label: 'VH1 US HD (Direct HLS)', url: 'http://23.237.104.106:8080/USA_VH1/index.m3u8' }
    ]
  },
  {
    id: '647', slug: 'cmt', name: 'CMT', category: 'Music',
    badge: 'CMT', color: '#92400e', accent: '#f59e0b',
    aliases: ['cmt usa', 'cmt'],
    m3uKeys: ['cmt usa'],
    verifiedHls: [
      { label: 'CMT Equal Play US (Direct HLS)', url: 'https://jmp2.uk/plu-5f68f53eb1e5800007390bf8.m3u8' }
    ]
  },
  // Expanded Sports & Regional (14)
  { id: '425', slug: 'beinsports', name: 'beIN Sports USA', category: 'Sports', badge: 'BEIN USA', color: '#4c1d95', accent: '#a855f7', aliases: ['bein sports usa', 'bein sports'], m3uKeys: ['bein sports usa'], verifiedHls: [] },
  { id: '385', slug: 'secnetwork', name: 'SEC Network', category: 'Sports', badge: 'SEC', color: '#1e3a8a', accent: '#f59e0b', aliases: ['sec network usa', 'sec network'], m3uKeys: ['sec network'], verifiedHls: [] },
  { id: '664', slug: 'accnetwork', name: 'ACC Network', category: 'Sports', badge: 'ACCN', color: '#1d4ed8', accent: '#38bdf8', aliases: ['acc network usa', 'acc network'], m3uKeys: ['acc network'], verifiedHls: [] },
  { id: '397', slug: 'btn', name: 'Big Ten Network', category: 'Sports', badge: 'BTN', color: '#0369a1', accent: '#38bdf8', aliases: ['big ten network', 'big ten network (btn usa)', 'btn usa'], m3uKeys: ['big ten network', 'btn'], verifiedHls: [] },
  { id: '759', slug: 'sny', name: 'SNY', category: 'Sports', badge: 'SNY', color: '#1e40af', accent: '#f97316', aliases: ['sportsnet new york', 'sportsnet new york (sny)', 'sny'], m3uKeys: ['sny'], verifiedHls: [] },
  { id: '31', slug: 'tntsports1', name: 'TNT Sports 1 UK', category: 'Sports', badge: 'TNT 1 UK', color: '#991b1b', accent: '#f43f5e', aliases: ['tnt sports 1 uk', 'tnt sports 1'], m3uKeys: ['tnt sports 1'], verifiedHls: [] },
  { id: '32', slug: 'tntsports2', name: 'TNT Sports 2 UK', category: 'Sports', badge: 'TNT 2 UK', color: '#7f1d1d', accent: '#fb7185', aliases: ['tnt sports 2 uk', 'tnt sports 2'], m3uKeys: ['tnt sports 2'], verifiedHls: [] },
  { id: '230', slug: 'dazn1', name: 'DAZN 1', category: 'Sports', badge: 'DAZN 1', color: '#18181b', accent: '#facc15', aliases: ['dazn 1 uk', 'dazn 1'], m3uKeys: ['dazn 1'], verifiedHls: [] },
  { id: '910', slug: 'cbssportsgolazo', name: 'CBS Sports Golazo', category: 'Sports', badge: 'GOLAZO', color: '#1d4ed8', accent: '#22d3ee', aliases: ['cbs sports golazo', 'golazo'], m3uKeys: ['cbs sports golazo'], verifiedHls: [] },
  { id: '66', slug: 'tudn', name: 'TUDN USA', category: 'Sports', badge: 'TUDN', color: '#047857', accent: '#34d399', aliases: ['tudn usa', 'tudn'], m3uKeys: ['tudn'], verifiedHls: [] },
  { id: '643', slug: 'foxdeportes', name: 'FOX Deportes', category: 'Sports', badge: 'FOX DEP', color: '#1e3a8a', accent: '#ef4444', aliases: ['fox deportes usa', 'fox deportes'], m3uKeys: ['fox deportes'], verifiedHls: [] },
  { id: '771', slug: 'premiersports1', name: 'Premier Sports 1', category: 'Sports', badge: 'PREM 1', color: '#0f766e', accent: '#2dd4bf', aliases: ['premier sports ireland 1', 'premier sports 1'], m3uKeys: ['premier sports 1'], verifiedHls: [] },
  { id: '61', slug: 'beinen1', name: 'beIN Sports 1', category: 'Sports', badge: 'BEIN 1', color: '#5b21b6', accent: '#c084fc', aliases: ['bein sports mena english 1', 'bein sports 1'], m3uKeys: ['bein sports 1'], verifiedHls: [] },
  { id: '90', slug: 'beinen2', name: 'beIN Sports 2', category: 'Sports', badge: 'BEIN 2', color: '#6d28d9', accent: '#a855f7', aliases: ['bein sports mena english 2', 'bein sports 2'], m3uKeys: ['bein sports 2'], verifiedHls: [] },
  // Expanded Quebec / French & Canadian (6)
  { id: '838', slug: 'ctv2', name: 'CTV 2 Canada', category: 'Quebec', badge: 'CTV 2', color: '#dc2626', accent: '#2563eb', aliases: ['ctv 2 canada', 'ctv 2'], m3uKeys: ['ctv 2'], verifiedHls: [] },
  { id: '469', slug: 'tf1', name: 'TF1', category: 'Quebec', badge: 'TF1', color: '#1d4ed8', accent: '#ef4444', aliases: ['tf1 france', 'tf1'], m3uKeys: ['tf1'], verifiedHls: [] },
  { id: '470', slug: 'm6', name: 'M6', category: 'Quebec', badge: 'M6', color: '#1e293b', accent: '#f43f5e', aliases: ['m6 france', 'm6'], m3uKeys: ['m6'], verifiedHls: [] },
  { id: '950', slug: 'france2', name: 'France 2', category: 'Quebec', badge: 'FRANCE 2', color: '#b91c1c', accent: '#f87171', aliases: ['france 2'], m3uKeys: ['france 2'], verifiedHls: [] },
  { id: '951', slug: 'france3', name: 'France 3', category: 'Quebec', badge: 'FRANCE 3', color: '#0369a1', accent: '#38bdf8', aliases: ['france 3'], m3uKeys: ['france 3'], verifiedHls: [] },
  { id: '273', slug: 'canalplusf1', name: 'Canal+ F1', category: 'Quebec', badge: 'CANAL+ F1', color: '#111827', accent: '#ef4444', aliases: ['canal+ formula 1', 'canal+ f1'], m3uKeys: ['canal+'], verifiedHls: [] },
  // Expanded Movies & Drama (10)
  { id: '791', slug: 'mgmplus', name: 'MGM+', category: 'Movies & Drama', badge: 'MGM+', color: '#78350f', accent: '#f59e0b', aliases: ['mgm+ usa / epix', 'mgm+', 'epix'], m3uKeys: ['mgm+', 'epix'], verifiedHls: [] },
  { id: '792', slug: 'showtime2', name: 'Showtime 2', category: 'Movies & Drama', badge: 'SHO 2', color: '#991b1b', accent: '#ef4444', aliases: ['showtime 2 usa', 'showtime 2 usa (sho2) usa', 'showtime 2'], m3uKeys: ['showtime 2'], verifiedHls: [] },
  { id: '970', slug: 'starzcinema', name: 'Starz Cinema', category: 'Movies & Drama', badge: 'STARZ CIN', color: '#0f172a', accent: '#38bdf8', aliases: ['starz cinema'], m3uKeys: ['starz cinema'], verifiedHls: [] },
  { id: '971', slug: 'starzcomedy', name: 'Starz Comedy', category: 'Movies & Drama', badge: 'STARZ COM', color: '#1e1b4b', accent: '#a855f7', aliases: ['starz comedy'], m3uKeys: ['starz comedy'], verifiedHls: [] },
  { id: '656', slug: 'ifc', name: 'IFC', category: 'Movies & Drama', badge: 'IFC', color: '#18181b', accent: '#10b981', aliases: ['ifc tv usa', 'ifc'], m3uKeys: ['ifc'], verifiedHls: [] },
  { id: '658', slug: 'sundance', name: 'Sundance TV', category: 'Movies & Drama', badge: 'SUNDANCE', color: '#1f2937', accent: '#f59e0b', aliases: ['sundance tv', 'sundancetv'], m3uKeys: ['sundance'], verifiedHls: [] },
  { id: '389', slug: 'lmn', name: 'LMN (Lifetime Movies)', category: 'Movies & Drama', badge: 'LMN', color: '#831843', accent: '#f472b6', aliases: ['lifetime movies network', 'lmn'], m3uKeys: ['lmn', 'lifetime movies'], verifiedHls: [] },
  { id: '296', slug: 'hallmarkmovies', name: 'Hallmark Mystery', category: 'Movies & Drama', badge: 'HMM', color: '#312e81', accent: '#818cf8', aliases: ['hallmark movies & mystery', 'hallmark movies & mysterie', 'hallmark mystery'], m3uKeys: ['hallmark movies'], verifiedHls: [] },
  { id: '293', slug: 'reelz', name: 'Reelz', category: 'Movies & Drama', badge: 'REELZ', color: '#7f1d1d', accent: '#f87171', aliases: ['reelz channel', 'reelz'], m3uKeys: ['reelz'], verifiedHls: [] },
  { id: '662', slug: 'metv', name: 'MeTV', category: 'Movies & Drama', badge: 'METV', color: '#9a3412', accent: '#fb923c', aliases: ['metv usa', 'metv'], m3uKeys: ['metv'], verifiedHls: [] },
  // Expanded News & Weather (6)
  { id: '297', slug: 'foxbusiness', name: 'Fox Business', category: 'News', badge: 'FBN', color: '#1e3a8a', accent: '#60a5fa', aliases: ['fox business'], m3uKeys: ['fox business'], verifiedHls: [] },
  { id: '292', slug: 'newsnation', name: 'NewsNation', category: 'News', badge: 'NEWSNAT', color: '#1e293b', accent: '#38bdf8', aliases: ['newsnation usa', 'newsnation'], m3uKeys: ['newsnation'], verifiedHls: [] },
  { id: '613', slug: 'newsmax', name: 'Newsmax', category: 'News', badge: 'NEWSMAX', color: '#1d4ed8', accent: '#ef4444', aliases: ['newsmax usa', 'newsmax'], m3uKeys: ['newsmax'], verifiedHls: [{ label: 'Newsmax Live HD (Direct HLS)', url: 'https://nmx1ota.akamaized.net/hls/live/2107010/Live_1/index.m3u8' }] },
  { id: '323', slug: 'hln', name: 'HLN', category: 'News', badge: 'HLN', color: '#1e40af', accent: '#93c5fd', aliases: ['headline news', 'hln'], m3uKeys: ['hln', 'headline news'], verifiedHls: [] },
  { id: '394', slug: 'weatherchannel', name: 'The Weather Channel', category: 'News', badge: 'WEATHER', color: '#0369a1', accent: '#38bdf8', aliases: ['the weather channel', 'weather channel'], m3uKeys: ['weather channel'], verifiedHls: [{ label: 'The Weather Channel HD (Direct HLS)', url: 'https://twcprod-live.twc-tv.com/v1/manifest/b4d4d63a49309cc5140171fb2e92485c31be1e9e/DSP_6228e4760505741a116f1ba2_twcprod-live/6bf09ce5-366b-463c-b67e-c4b799f73c3f/4.m3u8' }] },
  { id: '775', slug: 'foxweather', name: 'FOX Weather', category: 'News', badge: 'FOX WX', color: '#0f172a', accent: '#f59e0b', aliases: ['fox weather channel', 'fox weather'], m3uKeys: ['fox weather'], verifiedHls: [] },
  // Expanded Entertainment, Docs, Lifestyle & Kids (14)
  { id: '210', slug: 'pbs', name: 'PBS', category: 'Entertainment', badge: 'PBS', color: '#1e3a8a', accent: '#38bdf8', aliases: ['pbs usa', 'pbs'], m3uKeys: ['pbs'], verifiedHls: [] },
  { id: '301', slug: 'freeform', name: 'Freeform', category: 'Entertainment', badge: 'FREEFORM', color: '#0369a1', accent: '#22d3ee', aliases: ['freeform'], m3uKeys: ['freeform'], verifiedHls: [] },
  { id: '315', slug: 'e', name: 'E! Entertainment', category: 'Entertainment', badge: 'E!', color: '#18181b', accent: '#ef4444', aliases: ['e! entertainment television', 'e!'], m3uKeys: ['e!'], verifiedHls: [] },
  { id: '331', slug: 'own', name: 'OWN', category: 'Entertainment', badge: 'OWN', color: '#4c1d95', accent: '#c084fc', aliases: ['oprah winfrey network (own)', 'own'], m3uKeys: ['own'], verifiedHls: [] },
  { id: '332', slug: 'oxygen', name: 'Oxygen True Crime', category: 'Entertainment', badge: 'OXYGEN', color: '#0f172a', accent: '#ec4899', aliases: ['oxygen true crime', 'oxygen'], m3uKeys: ['oxygen'], verifiedHls: [] },
  { id: '281', slug: 'courttv', name: 'Court TV', category: 'Entertainment', badge: 'COURT TV', color: '#1e293b', accent: '#f59e0b', aliases: ['court tv usa', 'court tv'], m3uKeys: ['court tv'], verifiedHls: [] },
  { id: '659', slug: 'vice', name: 'VICE TV', category: 'Entertainment', badge: 'VICE', color: '#18181b', accent: '#e5e7eb', aliases: ['vice tv', 'vice'], m3uKeys: ['vice'], verifiedHls: [] },
  { id: '669', slug: 'crimeinv', name: 'Crime+ Investigation', category: 'Docs & Science', badge: 'C+I', color: '#7f1d1d', accent: '#f59e0b', aliases: ['crime+ investigation usa', 'crime+ investigation'], m3uKeys: ['crime+ investigation'], verifiedHls: [] },
  { id: '603', slug: 'smithsonian', name: 'Smithsonian Channel', category: 'Docs & Science', badge: 'SMITHSON', color: '#92400e', accent: '#facc15', aliases: ['smithsonian channel'], m3uKeys: ['smithsonian'], verifiedHls: [] },
  { id: '294', slug: 'science', name: 'Science Channel', category: 'Docs & Science', badge: 'SCIENCE', color: '#1e3a8a', accent: '#22d3ee', aliases: ['science channel'], m3uKeys: ['science channel'], verifiedHls: [] },
  { id: '745', slug: 'natgeowild', name: 'Nat Geo Wild', category: 'Docs & Science', badge: 'NG WILD', color: '#713f12', accent: '#eab308', aliases: ['nat geo wild usa', 'nat geo wild'], m3uKeys: ['nat geo wild'], verifiedHls: [] },
  { id: '697', slug: 'cooking', name: 'Cooking Channel', category: 'Lifestyle', badge: 'COOKING', color: '#991b1b', accent: '#fb923c', aliases: ['cooking channel usa', 'cooking channel'], m3uKeys: ['cooking channel'], verifiedHls: [] },
  { id: '299', slug: 'magnolia', name: 'Magnolia Network', category: 'Lifestyle', badge: 'MAGNOLIA', color: '#3f6212', accent: '#a3e635', aliases: ['magnolia network'], m3uKeys: ['magnolia'], verifiedHls: [] },
  { id: '648', slug: 'boomerang', name: 'Boomerang', category: 'Kids & Family', badge: 'BOOM', color: '#0369a1', accent: '#facc15', aliases: ['boomerang'], m3uKeys: ['boomerang'], verifiedHls: [] }
];

function getChannelBySlug(slug) {
  return VERIFIED_CHANNELS.find(c => c.slug === slug) || VERIFIED_CHANNELS[0];
}

let liveDirectoryCache = { updatedAt: 0, map: {}, activeDomain: DL_MIRRORS[0] };
let famelackHlsCache = { updatedAt: 0, streams: {} };

// Background Stream Health Prefetch & Self-Healing Mirror Ranker (bounded LRU cache)
const streamHealthCache = new LRUCache({ max: 500, ttl: 30 * 60 * 1000 });
let streamHealthState = { running: false, lastRunAt: 0, healthyCount: 0, totalCount: 0, avgLatencyMs: 0 };

// Lightweight on-demand HEAD probe with Range-GET fallback for CloudFront/MediaTailor CDNs that reject HEAD (404/403/405)
async function probeHlsHealth(url) {
  const started = Date.now();
  const ua = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36';
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 3500);
  try {
    const r = await fetch(url, {
      method: 'HEAD',
      signal: controller.signal,
      redirect: 'follow',
      headers: { 'User-Agent': ua }
    });
    clearTimeout(timer);
    let ok = r.ok || r.status === 405;
    if (!ok && (r.status === 404 || r.status === 403 || r.status === 400 || r.status === 501)) {
      const c2 = new AbortController();
      const t2 = setTimeout(() => c2.abort(), 3500);
      try {
        const r2 = await fetch(url, {
          method: 'GET',
          signal: c2.signal,
          redirect: 'follow',
          headers: { 'User-Agent': ua, 'Range': 'bytes=0-127' }
        });
        if (r2.ok) {
          const text = await readBoundedText(r2, 4096);
          ok = text.trimStart().startsWith('#EXTM3U');
        }
      } catch (_) {
      } finally {
        clearTimeout(t2);
      }
    }
    const latencyMs = Date.now() - started;
    return {
      ok,
      status: ok ? (latencyMs < 900 ? 'fast' : 'ok') : 'degraded',
      latencyMs: ok ? latencyMs : 9999,
      checkedAt: Date.now()
    };
  } catch (_) {
    return { ok: false, status: 'degraded', latencyMs: 9999, checkedAt: Date.now() };
  } finally {
    clearTimeout(timer);
  }
}

async function runStreamHealthPrefetch(force = false) {
  const now = Date.now();
  if (streamHealthState.running) return streamHealthState;
  if (!force && now - streamHealthState.lastRunAt < 15 * 60 * 1000 && streamHealthCache.size > 0) {
    return streamHealthState;
  }
  streamHealthState.running = true;
  try {
    const uniqueUrls = [...new Set(VERIFIED_CHANNELS.flatMap(c => (c.verifiedHls || []).map(h => h.url)))];
    const BATCH = 18;
    let healthy = 0;
    let latencySum = 0;
    for (let i = 0; i < uniqueUrls.length; i += BATCH) {
      const slice = uniqueUrls.slice(i, i + BATCH);
      await Promise.all(slice.map(async (u) => {
        const prev = streamHealthCache.get(u);
        if (prev?.clientDegradedUntil && prev.clientDegradedUntil > Date.now()) return;
        const result = await probeHlsHealth(u);
        streamHealthCache.set(u, result);
        if (result.ok) {
          healthy++;
          latencySum += result.latencyMs;
        }
      }));
    }
    streamHealthState = {
      running: false,
      lastRunAt: Date.now(),
      healthyCount: healthy,
      totalCount: uniqueUrls.length,
      avgLatencyMs: healthy > 0 ? Math.round(latencySum / healthy) : 0
    };
  } catch (_) {
    streamHealthState.running = false;
  }
  return streamHealthState;
}

function rankHlsItemsByHealth(hlsItems = []) {
  const now = Date.now();
  return [...hlsItems]
    .map((item, origIdx) => {
      const h = streamHealthCache.get(item.url);
      const clientDegraded = Boolean(h?.clientDegradedUntil && h.clientDegradedUntil > now);
      let rankScore = origIdx * 25; // Preserve curated primary preference among fast healthy streams
      if (clientDegraded || h?.ok === false) rankScore += 5000;
      else if (h?.ok) rankScore += Math.min(h.latencyMs, 2500) * 0.15;
      else rankScore += 300;
      return {
        ...item,
        health: clientDegraded
          ? { status: 'degraded', latencyMs: null }
          : h
          ? { status: h.status, latencyMs: h.ok ? h.latencyMs : null }
          : { status: 'ready', latencyMs: null },
        _rank: rankScore
      };
    })
    .sort((a, b) => a._rank - b._rank)
    .map(({ _rank, ...rest }) => rest);
}

function getLanIp() {
  if (IS_CF_WORKER) return 'edge';
  try {
    const nets = os.networkInterfaces();
    for (const name of Object.keys(nets || {})) {
      for (const net of nets[name] || []) {
        if (net.family === 'IPv4' && !net.internal) return net.address;
      }
    }
  } catch (_) {}
  return '127.0.0.1';
}

function escapeHtml(str = '') {
  return String(str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function safeJsonForScript(val) {
  return JSON.stringify(val)
    .replace(/</g, '\\u003c')
    .replace(/>/g, '\\u003e')
    .replace(/&/g, '\\u0026')
    .replace(/\u2028/g, '\\u2028')
    .replace(/\u2029/g, '\\u2029');
}

const { isBlockedPrivateHost } = extractors;

// Crisp local vector logos so zero Wikimedia 429/404 errors ever occur
app.get('/api/logo/:slug.svg', (req, res) => {
  const slug = String(req.params.slug || '');
  const bespokeWordmarks = {
    noovo: `<svg xmlns="http://www.w3.org/2000/svg" width="160" height="56" viewBox="0 0 160 56">
      <text x="76" y="40" fill="#ffffff" font-family="Inter,system-ui,-apple-system,sans-serif" font-weight="900" font-size="38" letter-spacing="-1.5" text-anchor="middle">noovo</text>
      <circle cx="141" cy="36" r="5" fill="#c084fc"/>
    </svg>`,
    savoirmedia: `<svg xmlns="http://www.w3.org/2000/svg" width="180" height="56" viewBox="0 0 180 56">
      <text x="90" y="27" fill="#ffffff" font-family="Inter,system-ui,-apple-system,sans-serif" font-weight="900" font-size="22" letter-spacing="2.2" text-anchor="middle">SAVOIR</text>
      <text x="90" y="45" fill="#2dd4bf" font-family="Inter,system-ui,-apple-system,sans-serif" font-weight="700" font-size="14" letter-spacing="3.5" text-anchor="middle">média</text>
    </svg>`,
    icimontreal: `<svg xmlns="http://www.w3.org/2000/svg" width="160" height="56" viewBox="0 0 160 56">
      <rect x="26" y="7" width="108" height="27" rx="6" fill="#0284c7"/>
      <text x="80" y="27" fill="#ffffff" font-family="Inter,system-ui,-apple-system,sans-serif" font-weight="900" font-size="21" letter-spacing="3" text-anchor="middle">ICI</text>
      <text x="80" y="48" fill="#e5e7eb" font-family="Inter,system-ui,-apple-system,sans-serif" font-weight="700" font-size="11" letter-spacing="2.4" text-anchor="middle">MONTRÉAL</text>
    </svg>`
  };
  if (bespokeWordmarks[slug]) {
    res.setHeader('Content-Type', 'image/svg+xml; charset=utf-8');
    res.setHeader('Cache-Control', 'public, max-age=86400, s-maxage=604800, stale-while-revalidate=86400');
    return res.send(bespokeWordmarks[slug]);
  }
  const ch = VERIFIED_CHANNELS.find(c => c.slug === slug);
  const label = (ch?.badge || slug || 'TV').slice(0, 10).toUpperCase();
  const c1 = ch?.color || '#312e81';
  const c2 = ch?.accent || '#06b6d4';
  const fontSize = label.length > 7 ? 13 : label.length > 5 ? 16 : 20;
  const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="120" height="44" viewBox="0 0 120 44">
    <defs>
      <linearGradient id="g" x1="0" y1="0" x2="1" y2="1">
        <stop offset="0%" stop-color="${c1}"/>
        <stop offset="100%" stop-color="${c2}"/>
      </linearGradient>
    </defs>
    <rect width="120" height="44" rx="10" fill="url(#g)"/>
    <rect x="1.5" y="1.5" width="117" height="41" rx="8.5" fill="none" stroke="rgba(255,255,255,0.22)" stroke-width="1.5"/>
    <text x="60" y="28" fill="#ffffff" font-family="Inter,system-ui,-apple-system,sans-serif" font-weight="900" font-size="${fontSize}" letter-spacing="0.5" text-anchor="middle">${label.replace(/&/g, '&amp;').replace(/</g, '&lt;')}</text>
  </svg>`;
  res.setHeader('Content-Type', 'image/svg+xml; charset=utf-8');
  res.setHeader('Cache-Control', 'public, max-age=86400, s-maxage=604800, stale-while-revalidate=86400');
  res.send(svg);
});

app.get('/api/health', (req, res) => {
  const isVercel = Boolean(process.env.VERCEL);
  const isRender = Boolean(process.env.RENDER || process.env.RENDER_EXTERNAL_URL);
  const isCloudflare = IS_CF_WORKER;
  const forwardedHost = String(req.headers['x-forwarded-host'] || '').split(',')[0].trim().toLowerCase();
  const reqHost = String(req.headers.host || '').split(',')[0].trim().toLowerCase();
  const effectiveHost = forwardedHost || reqHost;
  const isProxied = Boolean(forwardedHost) || effectiveHost.includes('fubustreams.duckdns.org');
  const lanIp = getLanIp();
  const hasCloudBlob = Boolean(vercelBlob && process.env.BLOB_READ_WRITE_TOKEN);
  const hasCfKv = Boolean(globalThis.__FUBU_KV__);
  let staticFound = true;
  if (!IS_CF_WORKER) {
    try { staticFound = fs.existsSync(path.join(staticDir, 'index.html')); } catch (_) {}
  }
  res.json({
    ok: true,
    version: APP_VERSION,
    mode: isCloudflare ? 'Cloudflare Workers' : isVercel ? 'Vercel Cloud' : isRender ? 'Render Cloud' : isProxied ? 'Production Proxy' : `Local WiFi (${lanIp}:${PORT})`,
    lanUrl: isCloudflare ? 'https://workers.cloudflare.com' : isProxied ? `https://${effectiveHost}` : `http://${lanIp}:${PORT}`,
    isCloudflare,
    isVercel,
    isRender,
    storageBackend: (process.env.UPSTASH_REDIS_REST_URL && process.env.UPSTASH_REDIS_REST_TOKEN)
      ? 'Upstash Redis (Distributed)'
      : hasCfKv ? 'Cloudflare KV (Edge)' : hasCloudBlob ? 'Vercel Blob (Cloud)' : (isCloudflare ? 'Cloudflare Edge Memory' : isRender ? 'Render Persistent Memory' : 'Local Store'),
    integrations: {
      cloudflare: true,
      github: true,
      upstashRedis: Boolean(process.env.UPSTASH_REDIS_REST_URL && process.env.UPSTASH_REDIS_REST_TOKEN),
      sentry: Boolean(process.env.SENTRY_DSN),
      posthog: Boolean(process.env.POSTHOG_KEY),
      resend: Boolean(process.env.RESEND_API_KEY)
    },
    accessGateEnabled: isAccessGateEnabled(),
    adShieldEngine: `Multi-Layer (${ghosteryAdblocker ? `@ghostery/adblocker EasyList ${adblockState.ruleCount} rules` : `EasyList ${adblockState.ruleCount} curated rules`} + Aetherly Anti-Hijack + 3-Tier Smart Sandbox)`,
    originOffload: isCloudflare ? 'manifest-only + zero-cap edge bridge' : 'manifest-only (direct client-to-CDN segments)',
    channelsCount: VERIFIED_CHANNELS.length,
    engines: {
      compression: true,
      helmet: true,
      rateLimit: true,
      xmltvParser: 'fast-xml-parser',
      m3uParser: 'iptv-playlist-parser',
      streamExtractors: 'lib/extractors.js',
      adblocker: ghosteryAdblocker ? `@ghostery/adblocker (${adblockState.ruleCount} rules)` : `@ghostery/adblocker-lite (${adblockState.ruleCount} rules)`,
      lruCache: {
        items: hlsSegmentCache.size,
        hits: hlsCacheStats.hits,
        misses: hlsCacheStats.misses
      }
    },
    staticFilesFound: staticFound,
    activeDomain: liveDirectoryCache.activeDomain,
    mirrors: DL_MIRRORS
  });
});

function formatExternalProxyUrl(extProxy, targetAbsUrl) {
  if (!extProxy || !/^https?:\/\//i.test(extProxy)) return targetAbsUrl;
  const clean = extProxy.trim();
  if (clean.includes('{url}')) return clean.replace('{url}', encodeURIComponent(targetAbsUrl));
  if (clean.endsWith('=') || clean.includes('?url=')) return `${clean}${encodeURIComponent(targetAbsUrl)}`;
  const sep = clean.includes('?') ? '&' : '?';
  return `${clean}${sep}url=${encodeURIComponent(targetAbsUrl)}`;
}

function isBinaryMediaSegmentUrl(urlStr = '') {
  return /\.(ts|m4s|m4a|m4v|mp4|aac|cmfv|cmfa|vtt|webp|jpg|jpeg|png)(\?|$)/i.test(urlStr);
}

// Curated EasyList / Hagezi / Streaming Popunder & Ad-Network Blocklist (zero external runtime fetches)
const AD_TRACKER_DOMAINS = [
  'livenswhacked.com', 'cogwayskerb.com', 'llvpn.com', 'profitableratecpmnetwork.com',
  'adsco.re', 'dtscout.com', 'teck4all.com', 'sportsonline.website', 'monetag.com',
  'popads.net', 'popcash.net', 'propellerads.com', 'exoclick.com', 'hilltopads.net',
  'clickadu.com', 'adsterra.com', 'juicyads.com', 'trafficjunky.net', 'trafficstars.com',
  'doubleclick.net', 'googlesyndication.com', 'googleadservices.com', 'imasdk.googleapis.com',
  'springserve.com', 'spotxchange.com', 'innovid.com', 'adnxs.com', 'pubmatic.com',
  'rubiconproject.com', 'openx.net', 'criteo.com', 'taboola.com', 'outbrain.com',
  'mgid.com', 'revcontent.com', 'adcash.com', 'acscdn.com', 'aclib.net', 'bidgear.com',
  'histats.com', 'whos.amung.us', 'yandex.ru', 'mc.yandex.ru', 'clarity.ms',
  'stake.com', 'stake.bet', '1xbet.com', 'bet365.com', 'bc.game', 'roobet.com',
  'richpush.co', 'pushground.com', 'evadav.com', 'galaksion.com', 'onclkds.com',
  'onclickalgo.com', 'highperformanceformat.com', 'topcreativeformat.com', 'plugrush.com',
  'tsyndicate.com', 'realsrv.com', 'magsrv.com', 'exosrv.com', 'syndication.realsrv.com',
  'admaven.com', 'ad-maven.com', 'popunder.net', 'popmyads.com', 'clicksor.com',
  'bidvertiser.com', 'infolinks.com', 'adroll.com', 'scorecardresearch.com', 'quantserve.com',
  'moatads.com', 'adsafeprotected.com', 'amazon-adsystem.com', 'pagead2.googlesyndication.com',
  'partner.googleadservices.com', 'tpc.googlesyndication.com', 'googletagmanager.com',
  'effectivegatecpm.com', 'onclicka.com', 'xstats.st', 'betteradsystem.com',
  'pubfuture.com', 'tsyndicate.net', 'dolohen.com', 'wpadmngr.com', 'jads.co', 'a-ads.com',
  'palledanswer.com', 'propu.sh', 'alwingulla.com', 'glimtors.net', 'ouphouch.com',
  'al5sm.com', 'rtmark.net', '255md.com', 'clearonclick.com', 'boredflix.to', 'prudycrest.cfd',
  'bugworttonga.com', 'fritsimoons.cyou', 'veuveatar.cyou', 'wheeshtnitch.qpon', 'stallonbeleaptdolor.cyou', 'furanswinded.cyou', 'couponmoto.us', 'baseswiki.org'
];

const AD_DOMAIN_REGEX = new RegExp(
  '(?:^|[./:@"\'])(' + AD_TRACKER_DOMAINS.map(d => d.replace(/\./g, '\\.')).join('|') + ')(?:$|[/:?"\'&])',
  'i'
);

// Lightweight @ghostery/adblocker (EasyList/Peter Lowe 3,600+ live ad-server rules + streaming popunder rules, ~23 MB RAM)
const CURATED_ABP_RULES = AD_TRACKER_DOMAINS.map(d => `||${d}^`).join('\n');
const adblockState = {
  engine: null,
  ruleCount: AD_TRACKER_DOMAINS.length,
  updatedAt: 0,
  loading: false
};

if (ghosteryAdblocker?.FiltersEngine) {
  try {
    adblockState.engine = ghosteryAdblocker.FiltersEngine.parse(CURATED_ABP_RULES, { loadCosmeticFilters: false });
  } catch (_) {}
}

function refreshGhosteryFilterList() {
  if (!ghosteryAdblocker?.FiltersEngine || adblockState.loading) return;
  if (Date.now() - adblockState.updatedAt < 24 * 60 * 60 * 1000 && adblockState.ruleCount > 500) return;
  adblockState.loading = true;
  (async () => {
    try {
      const r = await extractors.safeFetch(
        'https://pgl.yoyo.org/adservers/serverlist.php?hostformat=adblockplus&showintro=0&mimetype=plaintext',
        { timeoutMs: 8000, maxRedirects: 2, isBlockedPrivateHost }
      );
      if (r.ok) {
        const listTxt = await readBoundedText(r, 512 * 1024);
        if (listTxt && listTxt.includes('||')) {
          const merged = `${listTxt}\n${CURATED_ABP_RULES}`;
          const nextEngine = ghosteryAdblocker.FiltersEngine.parse(merged, { loadCosmeticFilters: false });
          adblockState.engine = nextEngine;
          adblockState.ruleCount = merged.split(/\r?\n/).filter(l => l.startsWith('||')).length;
          adblockState.updatedAt = Date.now();
        }
      }
    } catch (_) {
    } finally {
      adblockState.loading = false;
    }
  })();
}
// Warm Ghostery EasyList/Peter Lowe rules asynchronously on Node without running global timers in Cloudflare Workers
if (!IS_CF_WORKER) {
  setTimeout(refreshGhosteryFilterList, 1500).unref?.();
}

function isAdTrackerUrl(urlStr = '', sourceUrl = 'https://fubustreams.local/') {
  if (!urlStr) return false;
  const raw = String(urlStr).trim();
  if (AD_DOMAIN_REGEX.test(raw)) return true;
  if (adblockState.engine && ghosteryAdblocker?.Request) {
    try {
      const absUrl = raw.startsWith('//') ? `https:${raw}` : /^https?:\/\//i.test(raw) ? raw : new URL(raw, sourceUrl).href;
      const res = adblockState.engine.match(ghosteryAdblocker.Request.fromRawDetails({
        type: 'script',
        url: absUrl,
        sourceUrl
      }));
      if (res?.match) return true;
    } catch (_) {}
  }
  return false;
}

// Server-side HTML Ad-Script Scrubber (@ghostery/adblocker EasyList + Aetherly Anti-Sandbox-Detection Guard) for /api/stream-frame
function cleanStreamHtml(rawHtml = '', origin = '') {
  refreshGhosteryFilterList();
  let html = String(rawHtml || '');
  let strippedCount = 0;
  const srcOrigin = origin || 'https://fubustreams.local/';

  // 0. Strip explicit <!-- ADS -->...<!-- ADS --> blocks and fixed full-screen/corner banner traps (e.g. SportsOnline #html1/#button1 overlays)
  html = html.replace(/<!--\s*ADS\s*-->[\s\S]*?<!--\s*ADS\s*-->/gi, () => { strippedCount++; return ''; });
  html = html.replace(/<div\b[^>]*id=["'](?:html1|button1|ad-overlay|popup-overlay)["'][^>]*style=["'][^"']*position:\s*fixed[^"']*["'][^>]*>[\s\S]*?<\/div>/gi, () => { strippedCount++; return ''; });

  // 1. Strip external <script src="..."> matching @ghostery/adblocker EasyList/Peter Lowe or data-cfasync third-party ad tags
  html = html.replace(/<script\b[^>]*\bsrc=["']([^"']+)["'][^>]*>[\s\S]*?<\/script>/gi, (match, src) => {
    if (isAdTrackerUrl(src, srcOrigin) || /data-cfasync=["']false["']/i.test(match) || /aclib|popunder|popads|monetag|adserver|ads\.js|tag\.min\.js|lolo_\d+/i.test(src)) {
      strippedCount++;
      return '';
    }
    return match;
  });

  // 2. Strip inline popunder / resizeTo(1,1) / aclib / dataset.zone / blur-hijack scripts
  html = html.replace(/<script\b(?![^>]*\bsrc=)[^>]*>([\s\S]*?)<\/script>/gi, (match, body) => {
    if (/aclib\.(?:runAutoTag|runPop)|loadAclib|dataset\.zone\s*=|window\.resizeTo\s*\(\s*1\s*,\s*1\s*\)|phashc|onblur\s*=\s*deploy|popunder|monetag|profitableratecpmnetwork|llvpn\.com|livenswhacked|cogwayskerb|stake\.com/i.test(body)) {
      strippedCount++;
      return '';
    }
    return match;
  });

  // 3. Strip hidden/ad iframes (NEVER strip the primary 100% video player iframe like #thatframe)
  html = html.replace(/<iframe\b([^>]*)\bsrc=["']([^"']+)["']([^>]*)>[\s\S]*?<\/iframe>/gi, (match, pre, src, post) => {
    const attrs = `${pre} ${post}`;
    if (/id=["']thatframe["']|width=["']100%["']/i.test(attrs)) {
      // Sandbox inner player iframe to block popups/top-redirects inside the scrubbed frame
      if (!/\bsandbox=/i.test(attrs)) {
        return `<iframe${pre}src="${src}" sandbox="allow-scripts allow-same-origin allow-forms allow-presentation"${post}></iframe>`;
      }
      return match;
    }
    if (isAdTrackerUrl(src, srcOrigin)) {
      strippedCount++;
      return '';
    }
    return match;
  });
  html = html.replace(/<link\b[^>]*\bhref=["']([^"']+)["'][^>]*>/gi, (match, href) => {
    if (isAdTrackerUrl(href, srcOrigin)) {
      strippedCount++;
      return '';
    }
    return match;
  });

  // 4. Strip <meta name="monetag" ...>
  html = html.replace(/<meta[^>]+name=["']monetag["'][^>]*>/gi, () => { strippedCount++; return ''; });

  // 5. Inject Aetherly-style Anti-Sandbox-Detection + Anti-Popunder Runtime (in-memory Storage shim + realistic fake window.open + clickjack overlay killer)
  const blockedListJson = safeJsonForScript(AD_TRACKER_DOMAINS);
  const antiHijackHead = `<base href="${escapeHtml(origin)}/">
<style>
  html, body { width: 100%; height: 100%; margin: 0; padding: 0; overflow: hidden; background: #000; }
  iframe#thatframe, iframe[width="100%"] { width: 100% !important; height: 100% !important; display: block; border: 0; }
  a[target="_blank"][style*="position: fixed"], a[target="_blank"][style*="position:fixed"],
  div[style*="z-index: 2147483647"], div[style*="z-index:2147483647"],
  div[id^="html"][style*="position: fixed"], div[id^="button"][style*="position: fixed"],
  [class*="ad-overlay"], [id*="ad-overlay"], [class*="popunder"],
  a[href*="apk" i][style*="position"],
  iframe[src*="adsco.re"], iframe[src*="doubleclick"], iframe[src*="popads"], iframe[src*="profitableratecpmnetwork"] { display:none !important; pointer-events:none !important; }
</style>
<script>
(function(){
  // Memory-backed Storage shim so video players inside opaque CSP sandbox never throw SecurityError on localStorage/sessionStorage
  function makeMemStorage(){
    var m = Object.create(null);
    return {
      getItem: function(k){ return Object.prototype.hasOwnProperty.call(m, k) ? m[k] : null; },
      setItem: function(k, v){ m[String(k)] = String(v); },
      removeItem: function(k){ delete m[String(k)]; },
      clear: function(){ m = Object.create(null); },
      key: function(i){ return Object.keys(m)[i] || null; },
      get length(){ return Object.keys(m).length; }
    };
  }
  ['localStorage', 'sessionStorage'].forEach(function(prop){
    try { void window[prop]; } catch(_) {
      try { Object.defineProperty(window, prop, { configurable: true, value: makeMemStorage() }); } catch(__){}
    }
  });
  var BLOCKED = ${blockedListJson};
  var STRIPPED = ${strippedCount};
  function isAd(u){
    if(!u) return false;
    var s = String(u).toLowerCase();
    for(var i=0;i<BLOCKED.length;i++){ if(s.indexOf(BLOCKED[i])!==-1) return true; }
    return false;
  }
  function notifyBlocked(n){ try { window.parent && window.parent.postMessage({ type: 'fubu_ad_blocked', count: n || 1 }, '*'); } catch(_){} }
  if (STRIPPED > 0) notifyBlocked(STRIPPED);
  // Realistic fake Window stub (closed: false) so anti-sandbox/anti-adblock checks think popup succeeded without opening any tab
  var dummyWin = {
    closed: false,
    focus: function(){},
    blur: function(){},
    close: function(){ this.closed = true; },
    postMessage: function(){},
    location: { href: '', assign: function(){}, replace: function(){} },
    document: { open: function(){ return this; }, write: function(){}, writeln: function(){}, close: function(){} }
  };
  try {
    Object.defineProperty(window, 'open', {
      configurable: false,
      get: function(){ return function(){ notifyBlocked(); return dummyWin; }; },
      set: function(){}
    });
  } catch(_) { window.open = function(){ notifyBlocked(); return dummyWin; }; }
  window.alert = function(){}; window.confirm = function(){ return false; }; window.prompt = function(){ return null; };
  try {
    if (navigator.sendBeacon) {
      var origBeacon = navigator.sendBeacon.bind(navigator);
      navigator.sendBeacon = function(u, d){ if (isAd(u)) { notifyBlocked(); return true; } return origBeacon(u, d); };
    }
  } catch(_) {}
  try {
    var origAClick = HTMLAnchorElement.prototype.click;
    HTMLAnchorElement.prototype.click = function(){
      if (this.target === '_blank' || isAd(this.href)) { notifyBlocked(); return; }
      return origAClick.apply(this, arguments);
    };
  } catch(_) {}
  try {
    var origFormSubmit = HTMLFormElement.prototype.submit;
    HTMLFormElement.prototype.submit = function(){
      if (this.target === '_blank' || isAd(this.action)) { notifyBlocked(); return; }
      return origFormSubmit.apply(this, arguments);
    };
  } catch(_) {}
  document.addEventListener('click', function(e){
    var a = e.target && e.target.closest ? e.target.closest('a[href]') : null;
    if (a && (a.target === '_blank' || isAd(a.href))) { e.preventDefault(); e.stopImmediatePropagation(); notifyBlocked(); }
  }, true);
  document.addEventListener('submit', function(e){
    var f = e.target;
    if (f && (f.target === '_blank' || isAd(f.action))) { e.preventDefault(); e.stopImmediatePropagation(); notifyBlocked(); }
  }, true);
  try {
    var origCreateEl = document.createElement.bind(document);
    document.createElement = function(tag){
      var el = origCreateEl(tag);
      var t = String(tag || '').toLowerCase();
      if (t === 'script' || t === 'iframe') {
        var origSetAttr = el.setAttribute.bind(el);
        el.setAttribute = function(k, v){
          if (String(k).toLowerCase() === 'src' && isAd(v)) { notifyBlocked(); return; }
          return origSetAttr(k, v);
        };
        try {
          var desc = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(el), 'src');
          if (desc && desc.set) {
            Object.defineProperty(el, 'src', {
              configurable: true,
              get: function(){ return desc.get ? desc.get.call(el) : ''; },
              set: function(v){ if (isAd(v)) { notifyBlocked(); return; } desc.set.call(el, v); }
            });
          }
        } catch(_) {}
      }
      return el;
    };
  } catch(_) {}
  function neutralizeOverlays(){
    try {
      var els = document.querySelectorAll('div, a, ins');
      for (var i = 0; i < els.length; i++) {
        var el = els[i];
        if (el.querySelector && el.querySelector('video, canvas')) continue;
        var st = window.getComputedStyle ? window.getComputedStyle(el) : el.style;
        if (!st) continue;
        var pos = st.position;
        var zi = parseInt(st.zIndex, 10) || 0;
        var op = parseFloat(st.opacity);
        if ((pos === 'fixed' || pos === 'absolute') && zi >= 9999 && (op === 0 || el.tagName === 'A' || (!el.textContent.trim() && el.offsetWidth > 260 && el.offsetHeight > 160))) {
          el.style.setProperty('pointer-events', 'none', 'important');
          el.style.setProperty('display', 'none', 'important');
          notifyBlocked();
        }
      }
    } catch(_) {}
  }
  try {
    if (typeof MutationObserver !== 'undefined') {
      new MutationObserver(neutralizeOverlays).observe(document.documentElement, { childList: true, subtree: true });
    }
    window.addEventListener('DOMContentLoaded', neutralizeOverlays);
  } catch(_) {}
  try {
    var origAppend = Node.prototype.appendChild;
    Node.prototype.appendChild = function(node){
      if (node && node.tagName === 'SCRIPT' && isAd(node.src)) { notifyBlocked(); return node; }
      if (node && node.tagName === 'IFRAME' && isAd(node.src)) { notifyBlocked(); return node; }
      return origAppend.apply(this, arguments);
    };
    var origInsert = Node.prototype.insertBefore;
    Node.prototype.insertBefore = function(node, ref){
      if (node && node.tagName === 'SCRIPT' && isAd(node.src)) { notifyBlocked(); return node; }
      if (node && node.tagName === 'IFRAME' && isAd(node.src)) { notifyBlocked(); return node; }
      return origInsert.apply(this, arguments);
    };
  } catch(_) {}
})();
</script>`;

  if (/<head[^>]*>/i.test(html)) {
    html = html.replace(/<head[^>]*>/i, match => `${match}\n${antiHijackHead}`);
  } else {
    html = `${antiHijackHead}\n${html}`;
  }

  return { html, strippedCount };
}

// Normalize proxy/embed responses for Smart TV / Android System WebView compatibility
function applyStreamProxyCorsHeaders(res, { stripCsp = true } = {}) {
  res.removeHeader('X-Frame-Options');
  res.removeHeader('Cross-Origin-Resource-Policy');
  if (stripCsp) {
    res.removeHeader('Content-Security-Policy');
    res.removeHeader('Content-Security-Policy-Report-Only');
  }
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, HEAD, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Range, Origin, Referer, User-Agent, Content-Type, Accept, Authorization, X-Requested-With');
  res.setHeader('Access-Control-Expose-Headers', 'Content-Length, Content-Range, Accept-Ranges, Content-Type, X-Fubu-Cache, X-Fubu-Origin-Offload, X-Fubu-Ads-Stripped, X-Fubu-Shield-Version');
}

app.options(['/api/hls-proxy', '/api/clean-hls', '/api/hls-player', '/api/stream-frame'], (req, res) => {
  applyStreamProxyCorsHeaders(res, { stripCsp: true });
  return res.status(204).end();
});

// Zero-Bandwidth Manifest-Only HLS Rewriter (NEVER pipes heavy .ts/.m4s/.aac video bytes through Vercel!)
app.get('/api/hls-proxy', async (req, res) => {
  applyStreamProxyCorsHeaders(res, { stripCsp: true });
  const rawUrlParam = typeof req.query.url === 'string' ? req.query.url.trim() : '';
  const { url: targetUrl, headers: pipeHeaders } = extractors.parseStreamInput(rawUrlParam);
  const isLivePipe = req.query.live === '1';
  let extProxy = '';
  if (typeof req.query.extProxy === 'string' && /^https?:\/\//i.test(req.query.extProxy.trim())) {
    try {
      const extParsed = new URL(req.query.extProxy.trim());
      if (!isBlockedPrivateHost(extParsed.hostname)) {
        extProxy = extParsed.href;
      }
    } catch (_) {}
  }
  if (!targetUrl || !/^https?:\/\//i.test(targetUrl)) {
    return res.status(400).send('Invalid stream URL');
  }
  let parsed;
  try {
    parsed = new URL(targetUrl);
  } catch (_) {
    return res.status(400).send('Malformed URL');
  }
  if (isBlockedPrivateHost(parsed.hostname)) {
    return res.status(403).send('Forbidden host');
  }

  // Merge allowlisted custom upstream headers (pipe suffix, base64url ?h=, or explicit ?referer=/origin=/ua=)
  const decodedParamHeaders = extractors.decodeHeaderParam(req.query.h, targetUrl, isBlockedPrivateHost);
  const queryHeaderOverrides = {};
  if (typeof req.query.referer === 'string' && req.query.referer.trim()) queryHeaderOverrides.Referer = req.query.referer.trim();
  if (typeof req.query.origin === 'string' && req.query.origin.trim()) queryHeaderOverrides.Origin = req.query.origin.trim();
  if (typeof req.query.ua === 'string' && req.query.ua.trim()) queryHeaderOverrides['User-Agent'] = req.query.ua.trim();
  const { headers: upstreamHeaders, customHeaders } = extractors.sanitizeCustomHeaders(
    { ...pipeHeaders, ...decodedParamHeaders, ...queryHeaderOverrides },
    targetUrl,
    isBlockedPrivateHost
  );
  const encodedHeaderStr = extractors.encodeHeaderParam(customHeaders);
  const headerParam = encodedHeaderStr ? `&h=${encodeURIComponent(encodedHeaderStr)}` : '';
  const rawCt = typeof req.query.ct === 'string' && verifyCastStreamToken(req.query.ct, `hls:${targetUrl}`) ? req.query.ct.trim() : '';
  const ctQueryFor = (childAbsUrl) => rawCt ? `&ct=${encodeURIComponent(signCastStreamToken(`hls:${childAbsUrl}`))}` : '';

  const isHttpsOrigin = Boolean(IS_CF_WORKER || process.env.VERCEL || process.env.RENDER || req.secure || req.headers['x-forwarded-proto'] === 'https');
  const meteredOrigin = isMeteredOriginHost();
  const serverExtProxy = getServerExternalProxy();
  const activeExtProxy = extProxy || serverExtProxy;
  const isManifestUrl = /\.m3u8?(\?|$)/i.test(targetUrl) || /\.mpd(\?|$)/i.test(targetUrl);
  // NEVER pipe raw .ts/.m4s video chunks through metered origins (Vercel/Render). Only allow on unlimited Cloudflare Workers or local LAN when no external proxy is set.
  const allowHttpMixedContentBridge = !meteredOrigin && !activeExtProxy && req.query.mc === '1' && parsed.protocol === 'http:' && !isManifestUrl;
  const allowCastSignedSegment = !activeExtProxy && req.query.seg === '1' && Boolean(rawCt) && !isManifestUrl;
  const allowCorsSegmentBridge = allowCastSignedSegment || (!meteredOrigin && !activeExtProxy && req.query.cb === '1' && !isManifestUrl && (/(^|\.)(cdnlivetv\.tv|hdm1\.net)$/i.test(parsed.hostname) || (req.query.seg === '1' && /(^|\.)(planetaryodyssey\.xyz|ngcloud\.app)$/i.test(parsed.hostname))));
  const allowSegmentBridge = allowHttpMixedContentBridge || allowCorsSegmentBridge;

  // HARD GUARD: Never proxy heavy video chunks (.ts/.m4s/.aac/.mp4) through metered origin servers!
  if ((isBinaryMediaSegmentUrl(targetUrl) && !allowSegmentBridge) || (isLivePipe && meteredOrigin)) {
    const dest = activeExtProxy ? formatExternalProxyUrl(activeExtProxy, targetUrl) : targetUrl;
    res.setHeader('X-Fubu-Origin-Offload', activeExtProxy ? 'EXTERNAL-WORKER' : 'DIRECT-CDN');
    setApiCacheControl(res, 'public, max-age=30', 30);
    return res.redirect(302, dest);
  }

  // Mixed-Content / CORS-Bridged HTTPS segment streamer (DNS+redirect SSRF-checked, 15 MB cap)
  const pipeMixedContentResponse = async (mcRes) => {
    const MAX_MC_SEGMENT_BYTES = 15 * 1024 * 1024;
    if (!mcRes.ok) {
      try { await mcRes.body?.cancel(); } catch (_) {}
      return res.status(mcRes.status).send(`Upstream HTTP ${mcRes.status}`);
    }
    const declaredLen = Number(mcRes.headers.get('content-length') || 0);
    if (declaredLen > MAX_MC_SEGMENT_BYTES) {
      try { await mcRes.body?.cancel(); } catch (_) {}
      return res.status(413).send('Segment exceeds 15 MB limit');
    }
    let ct = mcRes.headers.get('content-type') || 'video/mp2t';
    if (req.query.seg === '1' && /^(image\/|text\/|application\/octet-stream)/i.test(ct)) {
      ct = /\.m4s(\?|$)/i.test(targetUrl) ? 'video/iso.segment' : 'video/mp2t';
    }
    const acceptRanges = mcRes.headers.get('accept-ranges');
    res.setHeader('Content-Type', ct);
    if (declaredLen > 0) res.setHeader('Content-Length', String(declaredLen));
    if (acceptRanges) res.setHeader('Accept-Ranges', acceptRanges);
    res.setHeader('X-Fubu-Origin-Offload', allowCorsSegmentBridge ? 'ADFREE-HLS-CORS-BRIDGE' : 'MIXED-CONTENT-HTTPS-BRIDGE');
    setApiCacheControl(res, 'public, max-age=60, s-maxage=60', 30);
    if (mcRes.body) {
      const nodeStream = Readable.fromWeb(mcRes.body);
      let streamedBytes = 0;
      const limiter = new Transform({
        transform(chunk, _enc, cb) {
          streamedBytes += chunk.length;
          if (streamedBytes > MAX_MC_SEGMENT_BYTES) {
            nodeStream.destroy();
            return cb(new Error('Segment exceeded 15 MB cap'));
          }
          cb(null, chunk);
        }
      });
      req.on('close', () => nodeStream.destroy());
      pipeline(nodeStream, limiter, res, () => {});
      return;
    }
    return res.status(502).send('Upstream segment stream unavailable');
  };

  if (allowSegmentBridge && (isBinaryMediaSegmentUrl(targetUrl) || allowCorsSegmentBridge)) {
    try {
      const mcRes = await extractors.safeFetch(targetUrl, {
        headers: upstreamHeaders,
        timeoutMs: 12000,
        maxRedirects: 3,
        isBlockedPrivateHost
      });
      return await pipeMixedContentResponse(mcRes);
    } catch (err) {
      if (err?.status === 403 || err?.name === 'SsrfBlockedError') {
        if (!res.headersSent) return res.status(403).send(err.message || 'Forbidden host');
      }
      if (!res.headersSent) return res.status(502).send(`Segment bridge error: ${err.message}`);
    }
    return;
  }

  const cbManifestFlag = !meteredOrigin && !activeExtProxy && req.query.cb === '1';
  const cacheKey = `${targetUrl}::${encodedHeaderStr}::${activeExtProxy || ''}::${isHttpsOrigin ? 'https' : 'http'}::${cbManifestFlag ? 'cb1' : 'cb0'}::${rawCt}`;
  // Serve tiny rewritten manifests from shared LRU cache (cuts repeated upstream manifest fetches)
  if (!isLivePipe) {
    const cached = hlsSegmentCache.get(cacheKey);
    if (cached) {
      hlsCacheStats.hits++;
      res.setHeader('X-Fubu-Cache', 'HIT');
      res.setHeader('X-Fubu-Origin-Offload', extProxy ? 'EXTERNAL-WORKER' : 'MANIFEST-ONLY');
      res.setHeader('Content-Type', cached.contentType);
      setApiCacheControl(res, cached.cacheControl, 2);
      return res.send(cached.buf);
    }
    hlsCacheStats.misses++;
  }

  try {
    const upstream = await extractors.safeFetch(targetUrl, {
      headers: upstreamHeaders,
      timeoutMs: isLivePipe ? 20000 : 10000,
      maxRedirects: 3,
      isBlockedPrivateHost
    });

    if (!upstream.ok) {
      return res.status(upstream.status).send(`Upstream HTTP ${upstream.status}`);
    }

    const finalUrl = upstream.finalUrl || upstream.url || targetUrl;
    const lowerFinal = finalUrl.toLowerCase();
    const contentType = (upstream.headers.get('content-type') || '').toLowerCase();
    const looksLikeM3u8 =
      lowerFinal.includes('.m3u8') ||
      contentType.includes('mpegurl') ||
      contentType.includes('x-mpegurl');
    const looksLikeMpd = lowerFinal.includes('.mpd') || contentType.includes('dash+xml');

    // Local LAN / Workers only: continuous raw MPEG-TS live pipe (metered origins always redirect direct above)
    if (isLivePipe && !meteredOrigin && !looksLikeM3u8 && !looksLikeMpd && contentType.includes('mp2t')) {
      res.setHeader('Content-Type', contentType || 'video/mp2t');
      res.setHeader('Cache-Control', 'no-store');
      res.setHeader('X-Fubu-Cache', 'STREAM');
      if (upstream.body) {
        const nodeStream = Readable.fromWeb(upstream.body);
        req.on('close', () => nodeStream.destroy());
        pipeline(nodeStream, res, () => {});
        return;
      }
    }

    if (looksLikeM3u8) {
      const bodyText = await readBoundedText(upstream, 2 * 1024 * 1024);
      if (bodyText.trimStart().startsWith('#EXTM3U')) {
        const base = new URL(finalUrl);
        const extParam = extProxy ? `&extProxy=${encodeURIComponent(extProxy)}` : '';
        const cbParam = cbManifestFlag ? '&cb=1' : '';
        const reqProto = req.headers['x-forwarded-proto'] ? String(req.headers['x-forwarded-proto']).split(',')[0].trim() : (isHttpsOrigin ? 'https' : 'http');
        const reqHost = req.headers['x-forwarded-host'] || req.headers.host || '';
        const castOriginPrefix = (rawCt && reqHost) ? `${reqProto}://${reqHost}` : '';
        const mapMediaSegmentUrl = (absUrl) => {
          if (activeExtProxy) return formatExternalProxyUrl(activeExtProxy, absUrl);
          // Signed Cast streams or disguised image/web segments (.jpg/.png/.html) MUST bridge through hls-proxy so Chromecast receives video/mp2t
          if (rawCt || /\.(jpg|jpeg|png|webp|gif|html|css|js)(\?|$)/i.test(absUrl)) {
            if (rawCt || (!meteredOrigin && cbManifestFlag)) {
              return `${castOriginPrefix}/api/hls-proxy?cb=1&seg=1&url=${encodeURIComponent(absUrl)}${headerParam}${ctQueryFor(absUrl)}`;
            }
          }
          // Propagate Referer/CORS segment bridge ONLY on unlimited Cloudflare Workers or local LAN (never on metered origins)
          if (cbManifestFlag) {
            try {
              const segHost = new URL(absUrl).hostname;
              if (/(^|\.)(cdnlivetv\.tv|hdm1\.net|planetaryodyssey\.xyz|ngcloud\.app)$/i.test(segHost)) {
                return `${castOriginPrefix}/api/hls-proxy?cb=1&seg=1&url=${encodeURIComponent(absUrl)}${headerParam}${ctQueryFor(absUrl)}`;
              }
            } catch (_) {}
          }
          // HTTPS pages & Smart TV WebViews block plain http:// XHR segments/keys as Mixed Content -> bridge on unlimited Edge/local
          if (!meteredOrigin && (isHttpsOrigin || req.query.mc === '1') && /^http:\/\//i.test(absUrl)) {
            return `${castOriginPrefix}/api/hls-proxy?mc=1&url=${encodeURIComponent(absUrl)}${headerParam}${ctQueryFor(absUrl)}`;
          }
          return absUrl;
        };
        const lines = bodyText.split(/\r?\n/);
        let nextLineIsVariantPlaylist = false;
        let skipNextAdSegment = false;
        let strippedAdSegs = 0;

        const outLines = [];
        for (let i = 0; i < lines.length; i++) {
          const line = lines[i];
          const trimmed = line.trim();
          if (!trimmed) { outLines.push(line); continue; }
          if (trimmed.startsWith('#')) {
            // Skip SCTE-35 / SSAI third-party ad-tracker metadata lines pointing to blocked ad networks
            if (isAdTrackerUrl(trimmed)) {
              strippedAdSegs++;
              continue;
            }
            if (trimmed.startsWith('#EXT-X-STREAM-INF')) {
              nextLineIsVariantPlaylist = true;
              outLines.push(line);
              continue;
            }
            // Peek ahead for #EXTINF: if the segment URL belongs to an ad-server domain, drop both #EXTINF and segment
            if (trimmed.startsWith('#EXTINF') && i + 1 < lines.length) {
              const nextTrim = (lines[i + 1] || '').trim();
              if (nextTrim && !nextTrim.startsWith('#')) {
                try {
                  const nextAbs = new URL(nextTrim, base).href;
                  if (isAdTrackerUrl(nextAbs)) {
                    skipNextAdSegment = true;
                    strippedAdSegs++;
                    continue;
                  }
                } catch (_) {}
              }
            }
            // Rewrite URI="..." inside tags: keep sub-manifests on tiny manifest rewriter, point media/init segments directly to upstream CDN (or extProxy)!
            outLines.push(line.replace(/URI="([^"]+)"/g, (_, uri) => {
              try {
                const abs = new URL(uri, base).href;
                const isSubPlaylist = /\.m3u8?(\?|$)/i.test(abs) && !isBinaryMediaSegmentUrl(abs);
                if (isSubPlaylist) {
                  return `URI="${castOriginPrefix}/api/hls-proxy?url=${encodeURIComponent(abs)}${headerParam}${extParam}${cbParam}${ctQueryFor(abs)}"`;
                }
                const directDest = mapMediaSegmentUrl(abs);
                return `URI="${directDest}"`;
              } catch (_) {
                return `URI="${uri}"`;
              }
            }));
            continue;
          }

          if (skipNextAdSegment) {
            skipNextAdSegment = false;
            continue;
          }

          const wasVariant = nextLineIsVariantPlaylist;
          nextLineIsVariantPlaylist = false;
          try {
            const abs = new URL(trimmed, base).href;
            if (isAdTrackerUrl(abs)) {
              strippedAdSegs++;
              continue;
            }
            const isSubPlaylist = wasVariant || (/\.m3u8?(\?|$)/i.test(abs) && !isBinaryMediaSegmentUrl(abs));
            if (isSubPlaylist) {
              // Lightweight text sub-playlist (1-4 KB) stays on manifest rewriter
              outLines.push(`${castOriginPrefix}/api/hls-proxy?url=${encodeURIComponent(abs)}${headerParam}${extParam}${cbParam}${ctQueryFor(abs)}`);
            } else {
              // HTTPS media segments -> DIRECT client-to-CDN (0 Vercel bytes); plain http:// on HTTPS -> Mixed-Content HTTPS bridge
              outLines.push(mapMediaSegmentUrl(abs));
            }
          } catch (_) {
            outLines.push(line);
          }
        }
        const rewritten = outLines.join('\n');

        const outBuf = Buffer.from(rewritten, 'utf8');
        const manifestTtlMs = /jmp2\.uk/i.test(targetUrl) ? 8000 : 2500;
        hlsSegmentCache.set(cacheKey, {
          buf: outBuf,
          contentType: 'application/vnd.apple.mpegurl; charset=utf-8',
          cacheControl: `public, max-age=${Math.round(manifestTtlMs / 1000)}, s-maxage=${Math.round(manifestTtlMs / 1000)}`
        }, { ttl: manifestTtlMs });
        res.setHeader('X-Fubu-Cache', 'MISS');
        res.setHeader('X-Fubu-Origin-Offload', extProxy ? 'EXTERNAL-WORKER' : 'MANIFEST-ONLY');
        res.setHeader('X-Fubu-Ads-Stripped', String(strippedAdSegs));
        res.setHeader('Content-Type', 'application/vnd.apple.mpegurl; charset=utf-8');
        setApiCacheControl(res, 'public, max-age=2, s-maxage=2', 2);
        return res.send(outBuf);
      }
      res.setHeader('Content-Type', contentType || 'text/plain');
      return res.send(bodyText);
    }

    if (looksLikeMpd) {
      const mpdText = await readBoundedText(upstream, 2 * 1024 * 1024);
      const outBuf = Buffer.from(mpdText, 'utf8');
      hlsSegmentCache.set(cacheKey, {
        buf: outBuf,
        contentType: 'application/dash+xml; charset=utf-8',
        cacheControl: 'public, max-age=3, s-maxage=3'
      }, { ttl: 3000 });
      res.setHeader('X-Fubu-Cache', 'MISS');
      res.setHeader('X-Fubu-Origin-Offload', 'MANIFEST-ONLY');
      res.setHeader('Content-Type', 'application/dash+xml; charset=utf-8');
      setApiCacheControl(res, 'public, max-age=3, s-maxage=3', 3);
      return res.send(outBuf);
    }

    // If a plain http:// encryption key or extensionless binary segment was requested via mc=1, bridge it over HTTPS instead of 302-redirecting to http://
    if (allowHttpMixedContentBridge && /^http:\/\//i.test(finalUrl)) {
      return await pipeMixedContentResponse(upstream);
    }

    // Any other non-manifest binary payload redirects directly to upstream CDN (or extProxy) so Vercel never transfers video chunks
    const directDest = extProxy ? formatExternalProxyUrl(extProxy, finalUrl) : finalUrl;
    res.setHeader('X-Fubu-Origin-Offload', extProxy ? 'EXTERNAL-WORKER' : 'DIRECT-CDN');
    return res.redirect(302, directDest);
  } catch (err) {
    if (err?.status === 403 || err?.name === 'SsrfBlockedError') {
      if (!res.headersSent) return res.status(403).send(err.message || 'Forbidden host');
    }
    if (!res.headersSent) return res.status(502).send(`Stream manifest error: ${err.message}`);
  }
});

// === v22.2 INSIDE-OUT AD-FREE DIRECT HLS EXTRACTOR (0 Ads, 0 Popups, 0 Extensions on Any Device) ===
// All 17 channels verified HTTP 200 #EXTM3U from Render at up to 1080p 60fps via Referer-bridged /api/hls-proxy?cb=1
const WIDEIPTV_CHANNEL_SLUGS = {
  espn: 'ESPN',
  espn2: 'ESPN2',
  espnu: 'ESPNU',
  espnews: 'ESPNNEWS',
  espnplus: 'ESPNDEPORTES',
  nbatv: 'NBATV',
  tsn1: 'TSN1',
  fs1: 'FOXSPORTS1',
  fs2: 'FOXSPORTS2',
  nflnet: 'NFLNETWORK',
  nflredzone: 'NFLREDZONE',
  cbssn: 'CBSSPORTSNETWORK',
  skysports: 'skysportsmainevent',
  golf: 'GOLFChannel',
  tennis: 'TENNISCHANNEL',
  tvasports: 'TVASports',
  bbcnews: 'BBCNEWS'
};

// Verified exact matches to live online channels on api.cdnlivetv.tv (synced every 15 min)
const CDNLIVETV_CHANNEL_NAMES = {
  espn: ['ESPN HD US'],
  espn2: ['ESPN 2 FHD US'],
  espnu: ['ESPN U FHD US'],
  espnews: ['ESPN News FHD US'],
  espnplus: ['ESPN Deportes US'],
  tnt: ['TNT US'],
  tsn3: ['TSN 3 FHD CA'],
  tsn4: ['TSN 4 FHD CA'],
  tsn5: ['TSN 5 FHD CA'],
  skysports: ['Sky Sports Main Event FHD UK'],
  fs1: ['Fox Sports 1 FHD US'],
  fs2: ['Fox Sports 2 FHD US'],
  msg: ['MSG HD US'],
  mlbnet: ['MLB Network HD US'],
  golf: ['Golf Channel FHD US'],
  tennis: ['Tennis Channel HD US'],
  abc: ['ABC US'],
  cbs: ['CBS US'],
  nbc: ['NBC US'],
  fox: ['FOX US'],
  disney: ['Disney Channel US'],
  nickelodeon: ['Nickelodeon US'],
  bet: ['BET UHD US'],
  hallmark: ['Hallmark Channel US'],
  cnbc: ['CNBC US'],
  foxnews: ['FOX NEWS UHD US'],
  usa: ['USA Network US'],
  tbs: ['TBS UHD US'],
  lifetime: ['Lifetime UHD US'],
  tlc: ['TLC UHD US'],
  discovery: ['Discovery Channel FHD UK'],
  history: ['History US'],
  showtime: ['Showtime Extreme US']
};

let cdnLiveDirCache = { updatedAt: 0, byLowerName: {}, count: 0 };
let cdnLiveSportsCache = { updatedAt: 0, events: [] };
const cleanHlsTokenCache = new LRUCache({ max: 250, ttl: 45 * 1000 });

function decodeBase64UrlUtf8(s = '') {
  let clean = String(s).replace(/-/g, '+').replace(/_/g, '/');
  while (clean.length % 4) clean += '=';
  return Buffer.from(clean, 'base64').toString('utf8');
}

function parseCdnLiveM3u8FromHtml(html = '') {
  const vars = {};
  for (const m of html.matchAll(/var\s+([A-Za-z0-9_$]+)\s*=\s*'([A-Za-z0-9_=-]+)'/g)) {
    vars[m[1]] = m[2];
  }
  const concatM = html.match(/var\s+[A-Za-z0-9_$]+\s*=\s*((?:[A-Za-z0-9_$]+\([A-Za-z0-9_$]+\)\+?)+);/);
  if (concatM) {
    const varNames = [...concatM[1].matchAll(/\(([A-Za-z0-9_$]+)\)/g)].map(m => m[1]);
    const joined = varNames.map(v => decodeBase64UrlUtf8(vars[v] || '')).join('');
    if (/^https?:\/\/.+\.m3u8/i.test(joined)) return joined;
  }
  const direct = html.match(/https?:\/\/api\.cdnlivetv\.tv\/secure\/[^\s"'<>\\]+\.m3u8[^\s"'<>\\]*/i);
  return direct ? direct[0] : '';
}

async function syncCdnLiveDirectory() {
  const now = Date.now();
  if (now - cdnLiveDirCache.updatedAt < 15 * 60 * 1000 && cdnLiveDirCache.count > 0) {
    return cdnLiveDirCache;
  }
  return coalesceInFlight('syncCdnLiveDirectory', async () => {
    try {
      const r = await extractors.safeFetch('https://api.cdnlivetv.tv/api/v1/channels/?user=cdnlivetv&plan=free', {
        headers: { 'User-Agent': extractors.DEFAULT_UA },
        timeoutMs: 4500,
        maxRedirects: 2,
        isBlockedPrivateHost
      });
      if (!r.ok) return cdnLiveDirCache;
      // Probe 1 player endpoint so 401/403 upstream blocks never inject 35+ dead p=cdn Source #1 links
      const probeRes = await extractors.safeFetch('https://api.cdnlivetv.tv/api/v1/channels/player/?name=ESPN%20HD%20US&code=&user=cdnlivetv&plan=free', {
        headers: { 'User-Agent': extractors.DEFAULT_UA, 'Referer': 'https://cdnlivetv.tv/' },
        timeoutMs: 3500,
        maxRedirects: 2,
        isBlockedPrivateHost
      }).catch(() => null);
      if (!probeRes || !probeRes.ok) {
        cdnLiveDirCache = { updatedAt: now, byLowerName: {}, count: 0 };
        return cdnLiveDirCache;
      }
      const probeHtml = await readBoundedText(probeRes, 256 * 1024).catch(() => '');
      const probeM3u8 = parseCdnLiveM3u8FromHtml(probeHtml);
      if (!probeM3u8) {
        cdnLiveDirCache = { updatedAt: now, byLowerName: {}, count: 0 };
        return cdnLiveDirCache;
      }
      const m3u8ProbeRes = await extractors.safeFetch(probeM3u8, {
        headers: {
          'User-Agent': extractors.DEFAULT_UA,
          'Referer': 'https://api.cdnlivetv.tv/',
          'Origin': 'https://api.cdnlivetv.tv',
          'Accept': '*/*'
        },
        timeoutMs: 3500,
        maxRedirects: 2,
        isBlockedPrivateHost
      }).catch(() => null);
      const m3u8ProbeTxt = (m3u8ProbeRes && m3u8ProbeRes.ok)
        ? await readBoundedText(m3u8ProbeRes, 16 * 1024).catch(() => '')
        : '';
      if (!m3u8ProbeTxt.trimStart().startsWith('#EXTM3U')) {
        cdnLiveDirCache = { updatedAt: now, byLowerName: {}, count: 0 };
        return cdnLiveDirCache;
      }
      const data = JSON.parse(await readBoundedText(r, 1024 * 1024));
      const byLowerName = {};
      let count = 0;
      for (const ch of data?.channels || []) {
        if (!ch?.name || ch.status === 'offline') continue;
        byLowerName[String(ch.name).trim().toLowerCase()] = {
          name: String(ch.name).trim(),
          code: String(ch.code || '').trim()
        };
        count++;
      }
      if (count > 20) {
        cdnLiveDirCache = { updatedAt: now, byLowerName, count };
      }
    } catch (_) {}
    return cdnLiveDirCache;
  });
}

let matchoraLiveCache = { updatedAt: 0, events: [] };
let matchoraChannelsCache = { updatedAt: 0, byLowerName: {} };
let ondemandStreamsCache = { updatedAt: 0, events: [], by247Name: {} };

async function syncOndemandStreams() {
  const now = Date.now();
  if (now - ondemandStreamsCache.updatedAt < 90 * 1000 && ondemandStreamsCache.events.length > 0) {
    return ondemandStreamsCache;
  }
  return coalesceInFlight('syncOndemandStreams', async () => {
    try {
      const r = await extractors.safeFetch('https://ondemand.st/papi/api/streams', {
        headers: { 'User-Agent': extractors.DEFAULT_UA, Accept: 'application/json' },
        timeoutMs: 4500,
        maxRedirects: 2,
        isBlockedPrivateHost
      });
      if (!r.ok) return ondemandStreamsCache;
      const data = JSON.parse(await readBoundedText(r, 3 * 1024 * 1024));
      if (data?.success && Array.isArray(data.streams)) {
        const events = [];
        const by247Name = {};
        for (const cat of data.streams) {
          for (const st of (cat?.streams || [])) {
            if (!st || !st.id) continue;
            if (cat.category === '24/7-streams' || st.always_live === 1) {
              const key = String(st.name || '').trim().toLowerCase();
              const embedUrl = st.sources?.[0]?.embed || st.embed;
              if (key && embedUrl && !by247Name[key]) {
                by247Name[key] = { name: st.name, url: embedUrl, sources: st.sources || [] };
              }
            } else {
              events.push({ ...st, _cat: cat.category });
            }
          }
        }
        ondemandStreamsCache = { updatedAt: now, events, by247Name };
      }
    } catch (_) {}
    return ondemandStreamsCache;
  });
}

function matchOndemandSportsEvent(espnId, awayName, awayFull, homeName, homeFull, ondemandEvents = []) {
  if (!Array.isArray(ondemandEvents) || !ondemandEvents.length) return null;
  const cleanId = String(espnId || '').trim();
  if (cleanId) {
    const byId = ondemandEvents.find(e => e.id === `m${cleanId}` || e.id === cleanId);
    if (byId) return byId;
  }
  const norm = (s) => String(s || '').toLowerCase().replace(/[^a-z0-9\s]/g, ' ').replace(/\s+/g, ' ').trim();
  const tokens = (s) => norm(s).split(' ').filter(w => w.length >= 3);
  const aToks = new Set([...tokens(awayName), ...tokens(awayFull)]);
  const hToks = new Set([...tokens(homeName), ...tokens(homeFull)]);
  for (const ev of ondemandEvents) {
    const evName = norm(ev.name || '');
    const awayHit = [...aToks].some(t => evName.includes(t));
    const homeHit = [...hToks].some(t => evName.includes(t));
    if (awayHit && homeHit) return ev;
  }
  return null;
}

async function syncMatchoraLive() {
  const now = Date.now();
  if (now - matchoraLiveCache.updatedAt < 3 * 60 * 1000 && matchoraLiveCache.events.length > 0) {
    return matchoraLiveCache.events;
  }
  return coalesceInFlight('syncMatchoraLive', async () => {
    try {
      const r = await extractors.safeFetch('https://matchora.st/api/v1/live', {
        headers: { 'User-Agent': extractors.DEFAULT_UA, Accept: 'application/json' },
        timeoutMs: 4500,
        maxRedirects: 2,
        isBlockedPrivateHost
      });
      if (!r.ok) return matchoraLiveCache.events;
      const data = JSON.parse(await readBoundedText(r, 2 * 1024 * 1024));
      if (Array.isArray(data?.events)) {
        matchoraLiveCache = { updatedAt: now, events: data.events };
      }
    } catch (_) {}
    return matchoraLiveCache.events;
  });
}

async function syncMatchoraChannels() {
  const now = Date.now();
  if (now - matchoraChannelsCache.updatedAt < 15 * 60 * 1000 && Object.keys(matchoraChannelsCache.byLowerName).length > 0) {
    return matchoraChannelsCache.byLowerName;
  }
  return coalesceInFlight('syncMatchoraChannels', async () => {
    try {
      const r = await extractors.safeFetch('https://matchora.st/api/v1/channels', {
        headers: { 'User-Agent': extractors.DEFAULT_UA, Accept: 'application/json' },
        timeoutMs: 4500,
        maxRedirects: 2,
        isBlockedPrivateHost
      });
      if (!r.ok) return matchoraChannelsCache.byLowerName;
      const data = JSON.parse(await readBoundedText(r, 2 * 1024 * 1024));
      const byLowerName = {};
      for (const ch of data?.channels || []) {
        const key = String(ch?.name || '').trim().toLowerCase();
        const feedUrl = ch?.feeds?.[0]?.embed_url;
        if (key && feedUrl && !byLowerName[key]) {
          byLowerName[key] = { name: String(ch.name).trim(), url: feedUrl };
        }
      }
      if (Object.keys(byLowerName).length > 50) {
        matchoraChannelsCache = { updatedAt: now, byLowerName };
      }
    } catch (_) {}
    return matchoraChannelsCache.byLowerName;
  });
}

function matchMatchoraSportsEvent(awayName, awayFull, homeName, homeFull, matchoraEvents = []) {
  if (!Array.isArray(matchoraEvents) || !matchoraEvents.length) return null;
  const norm = (s) => String(s || '').toLowerCase().replace(/[^a-z0-9\s]/g, ' ').replace(/\s+/g, ' ').trim();
  const tokens = (s) => norm(s).split(' ').filter(w => w.length >= 3);
  const aToks = new Set([...tokens(awayName), ...tokens(awayFull)]);
  const hToks = new Set([...tokens(homeName), ...tokens(homeFull)]);
  for (const ev of matchoraEvents) {
    const evAway = norm(ev.away || '');
    const evHome = norm(ev.home || '');
    const awayHit = [...aToks].some(t => evAway.includes(t) || evHome.includes(t));
    const homeHit = [...hToks].some(t => evHome.includes(t) || evAway.includes(t));
    if (awayHit && homeHit && Array.isArray(ev.channels) && ev.channels.length) {
      return ev;
    }
  }
  return null;
}

let wideIptvHealthCache = { updatedAt: 0, ok: false };
async function syncWideIptvHealth() {
  if (IS_CF_WORKER || isMeteredOriginHost()) return false;
  const now = Date.now();
  if (now - wideIptvHealthCache.updatedAt < 10 * 60 * 1000) {
    return wideIptvHealthCache.ok;
  }
  return coalesceInFlight('syncWideIptvHealth', async () => {
    let ok = false;
    try {
      const r = await extractors.safeFetch('https://wideiptv.top/player/TSN1', {
        headers: { 'User-Agent': extractors.DEFAULT_UA, 'Referer': 'https://wideiptv.top/' },
        timeoutMs: 4000,
        maxRedirects: 2,
        isBlockedPrivateHost
      });
      if (r.ok) {
        const html = await readBoundedText(r, 256 * 1024);
        const streamUrl = html.match(/streamUrl:\s*"([^"]+)"/)?.[1]?.replace(/\\\//g, '/');
        if (streamUrl && /^https?:\/\/.+\.m3u8/i.test(streamUrl)) {
          const mRes = await extractors.safeFetch(streamUrl, {
            headers: { 'User-Agent': extractors.DEFAULT_UA, 'Referer': 'https://wideiptv.top/', 'Origin': 'https://wideiptv.top' },
            timeoutMs: 4000,
            maxRedirects: 2,
            isBlockedPrivateHost
          });
          if (mRes.ok) {
            const mTxt = await readBoundedText(mRes, 16 * 1024);
            ok = mTxt.trimStart().startsWith('#EXTM3U');
          }
        }
      }
    } catch (_) {
      ok = false;
    }
    wideIptvHealthCache = { updatedAt: now, ok };
    return ok;
  });
}

async function syncCdnLiveSports() {
  const now = Date.now();
  if (now - cdnLiveSportsCache.updatedAt < 5 * 60 * 1000 && cdnLiveSportsCache.events.length > 0) {
    return cdnLiveSportsCache.events;
  }
  return coalesceInFlight('syncCdnLiveSports', async () => {
    try {
      const r = await extractors.safeFetch('https://api.cdnlivetv.tv/api/v1/events/sports/?user=cdnlivetv&plan=free', {
        headers: { 'User-Agent': extractors.DEFAULT_UA },
        timeoutMs: 4500,
        maxRedirects: 2,
        isBlockedPrivateHost
      });
      if (!r.ok) return cdnLiveSportsCache.events;
      const data = JSON.parse(await readBoundedText(r, 2 * 1024 * 1024));
      const root = data?.['cdn-live-tv'] || data || {};
      const collected = [];
      for (const cat of ['NBA', 'NHL', 'NFL', 'Basketball', 'Hockey']) {
        for (const ev of root[cat] || []) {
          if (!ev || !Array.isArray(ev.channels) || !ev.channels.length) continue;
          collected.push({
            homeTeam: String(ev.homeTeam || ''),
            awayTeam: String(ev.awayTeam || ''),
            tournament: String(ev.tournament || ''),
            status: String(ev.status || ''),
            channels: ev.channels.map(c => ({
              name: String(c.channel_name || c.name || '').trim(),
              code: String(c.channel_code || c.code || '').trim()
            })).filter(c => c.name)
          });
        }
      }
      cdnLiveSportsCache = { updatedAt: now, events: collected };
    } catch (_) {}
    return cdnLiveSportsCache.events;
  });
}

function resolveCdnLiveMatchForChannel(slug, cdnDir) {
  const names = CDNLIVETV_CHANNEL_NAMES[slug] || [];
  const map = cdnDir?.byLowerName || {};
  for (const n of names) {
    const hit = map[n.toLowerCase()];
    if (hit) return hit;
  }
  return null;
}

function matchCdnLiveSportsEvent(awayName, awayFull, homeName, homeFull, cdnEvents = []) {
  const norm = (s) => String(s || '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim();
  const aTokens = [norm(awayName), norm(awayFull)].filter(Boolean);
  const hTokens = [norm(homeName), norm(homeFull)].filter(Boolean);
  for (const ev of cdnEvents) {
    const evStr = `${norm(ev.awayTeam)} ${norm(ev.homeTeam)}`;
    const hasA = aTokens.some(t => t.length >= 3 && evStr.includes(t));
    const hasH = hTokens.some(t => t.length >= 3 && evStr.includes(t));
    if (hasA && hasH) return ev;
  }
  return null;
}

async function resolveCleanHlsTarget(provider, params = {}, forceRefresh = false) {
  const cacheKey = `${provider}:${JSON.stringify(params)}`;
  if (!forceRefresh) {
    const cached = cleanHlsTokenCache.get(cacheKey);
    if (cached) return cached;
  }

  let result = null;
  if (provider === 'wideiptv') {
    const slug = String(params.slug || '').replace(/[^A-Za-z0-9_.-]/g, '').slice(0, 48);
    if (!slug) return null;
    const r = await extractors.safeFetch(`https://wideiptv.top/player/${encodeURIComponent(slug)}`, {
      headers: { 'User-Agent': extractors.DEFAULT_UA, 'Referer': 'https://wideiptv.top/' },
      timeoutMs: 7000,
      maxRedirects: 2,
      isBlockedPrivateHost
    });
    if (!r.ok) return null;
    const html = await readBoundedText(r, 256 * 1024);
    const streamUrl = html.match(/streamUrl:\s*"([^"]+)"/)?.[1]?.replace(/\\\//g, '/');
    if (streamUrl && /^https?:\/\/.+\.m3u8/i.test(streamUrl)) {
      result = {
        m3u8Url: streamUrl,
        referer: 'https://wideiptv.top/',
        origin: 'https://wideiptv.top',
        needsCorsBridge: !isMeteredOriginHost(), // cdn.hdm1.net enforces Referer on .ts segments (bridged only on zero-cap Edge/LAN)
        ttlMs: 180 * 1000
      };
    }
  } else if (provider === 'cdn') {
    const name = String(params.name || '').trim().slice(0, 96);
    const code = String(params.code || '').replace(/[^a-zA-Z]/g, '').slice(0, 8);
    const useDaddy = params.d === '1';
    if (!name) return null;
    const baseEp = useDaddy
      ? 'https://api.cdnlivetv.tv/api/v1/channels/player/daddylive/'
      : 'https://api.cdnlivetv.tv/api/v1/channels/player/';
    const playerUrl = `${baseEp}?name=${encodeURIComponent(name)}&code=${encodeURIComponent(code)}&user=cdnlivetv&plan=free`;
    const r = await extractors.safeFetch(playerUrl, {
      headers: { 'User-Agent': extractors.DEFAULT_UA, 'Referer': useDaddy ? 'https://thedaddy.li/' : 'https://cdnlivetv.tv/' },
      timeoutMs: 7000,
      maxRedirects: 2,
      isBlockedPrivateHost
    });
    if (!r.ok) return null;
    const html = await readBoundedText(r, 256 * 1024);
    const m3u8Url = parseCdnLiveM3u8FromHtml(html);
    if (m3u8Url) {
      result = {
        m3u8Url,
        referer: 'https://api.cdnlivetv.tv/',
        origin: 'https://api.cdnlivetv.tv',
        needsCorsBridge: !isMeteredOriginHost(),
        ttlMs: 45 * 1000
      };
    }
  } else if (provider === 'dl') {
    const id = String(params.id || '').replace(/\D/g, '').slice(0, 6);
    if (!id) return null;
    const activeDomain = liveDirectoryCache.activeDomain || DL_MIRRORS[0];
    // Try /player/ (wideiptv direct ACAO:*) and /casting/ (api.cdnlivetv.tv) server-side
    for (const subPath of [`/player/stream-${id}.php`, `/casting/stream-${id}.php`]) {
      try {
        const outerUrl = `${activeDomain}${subPath}`;
        const r = await extractors.safeFetch(outerUrl, {
          headers: { 'User-Agent': extractors.DEFAULT_UA, 'Referer': `${activeDomain}/` },
          timeoutMs: 5000,
          maxRedirects: 2,
          isBlockedPrivateHost
        });
        if (!r.ok) continue;
        const html = await readBoundedText(r, 900 * 1024);
        const wMatch = html.match(/https?:\/\/wideiptv\.top\/(?:daddy\.php\?stream=|player\/)([A-Za-z0-9_.-]+)/i);
        if (wMatch) {
          const resolved = await resolveCleanHlsTarget('wideiptv', { slug: wMatch[1] }, forceRefresh);
          if (resolved) { result = resolved; break; }
        }
        const cMatch = html.match(/https?:\/\/(?:api\.)?cdnlivetv\.tv\/api\/v1\/channels\/player\/[^\s"'<>]+/i);
        if (cMatch) {
          try {
            const cu = new URL(cMatch[0]);
            const cName = cu.searchParams.get('name') || '';
            const cCode = cu.searchParams.get('code') || '';
            const isDaddyPath = cu.pathname.includes('/daddylive');
            if (cName) {
              const resolved = await resolveCleanHlsTarget('cdn', { name: cName, code: cCode, d: isDaddyPath ? '1' : '0' }, forceRefresh);
              if (resolved) { result = resolved; break; }
            }
          } catch (_) {}
        }
      } catch (_) {}
    }
  }

  if (result) {
    cleanHlsTokenCache.set(cacheKey, result, { ttl: result.ttlMs || 45 * 1000 });
  }
  return result;
}

app.get('/api/clean-hls', async (req, res) => {
  applyStreamProxyCorsHeaders(res, { stripCsp: true });
  const provider = String(req.query.p || '').trim().toLowerCase();
  if (!['wideiptv', 'cdn', 'dl'].includes(provider)) {
    return res.status(400).send('Invalid clean-hls provider');
  }
  const params = {
    slug: typeof req.query.slug === 'string' ? req.query.slug.trim() : '',
    name: typeof req.query.n === 'string' ? req.query.n.trim() : '',
    code: typeof req.query.c === 'string' ? req.query.c.trim() : '',
    d: req.query.d === '1' ? '1' : '0',
    id: typeof req.query.id === 'string' ? req.query.id.trim() : ''
  };

  try {
    let target = await resolveCleanHlsTarget(provider, params, false);
    if (!target) return res.status(503).send('Ad-free stream temporarily unavailable');

    const fetchManifest = async (t) => {
      const r = await extractors.safeFetch(t.m3u8Url, {
        headers: {
          'User-Agent': extractors.DEFAULT_UA,
          'Referer': t.referer,
          'Origin': t.origin,
          'Accept': '*/*'
        },
        timeoutMs: 8000,
        maxRedirects: 3,
        isBlockedPrivateHost
      });
      return r;
    };

    let upstream = await fetchManifest(target);
    if (!upstream.ok && [401, 403, 404, 503].includes(upstream.status)) {
      try { await upstream.body?.cancel(); } catch (_) {}
      target = await resolveCleanHlsTarget(provider, params, true);
      if (!target) return res.status(503).send('Ad-free stream unavailable after token refresh');
      upstream = await fetchManifest(target);
    }

    if (!upstream.ok) {
      try { await upstream.body?.cancel(); } catch (_) {}
      return res.status(503).send(`Upstream HLS HTTP ${upstream.status}`);
    }

    const bodyText = await readBoundedText(upstream, 2 * 1024 * 1024);
    if (!bodyText.trimStart().startsWith('#EXTM3U')) {
      return res.status(503).send('Upstream response was not a valid HLS manifest');
    }

    const finalUrl = upstream.finalUrl || target.m3u8Url;
    const base = new URL(finalUrl);
    const encodedHdr = extractors.encodeHeaderParam({
      Referer: target.referer,
      Origin: target.origin
    });
    const hdrParam = encodedHdr ? `&h=${encodeURIComponent(encodedHdr)}` : '';
    const isHttpsOrigin = Boolean(IS_CF_WORKER || process.env.VERCEL || process.env.RENDER || req.secure || req.headers['x-forwarded-proto'] === 'https');
    const meteredOrigin = isMeteredOriginHost();
    const serverExtProxy = getServerExternalProxy();

    const rawCt = typeof req.query.ct === 'string' && verifyCastStreamToken(req.query.ct, getCastScopeKey('/clean-hls', req.query)) ? req.query.ct.trim() : '';
    const ctQueryFor = (childAbsUrl) => rawCt ? `&ct=${encodeURIComponent(signCastStreamToken(`hls:${childAbsUrl}`))}` : '';
    const reqProto = req.headers['x-forwarded-proto'] ? String(req.headers['x-forwarded-proto']).split(',')[0].trim() : (isHttpsOrigin ? 'https' : 'http');
    const reqHost = req.headers['x-forwarded-host'] || req.headers.host || '';
    const castOriginPrefix = (rawCt && reqHost) ? `${reqProto}://${reqHost}` : '';

    const rewriteLineUrl = (absUrl, isPlaylist) => {
      if (isPlaylist) {
        return `${castOriginPrefix}/api/hls-proxy?url=${encodeURIComponent(absUrl)}${hdrParam}${target.needsCorsBridge ? '&cb=1' : ''}${ctQueryFor(absUrl)}`;
      }
      if (serverExtProxy) {
        return formatExternalProxyUrl(serverExtProxy, absUrl);
      }
      if (rawCt || (target.needsCorsBridge && !meteredOrigin)) {
        return `${castOriginPrefix}/api/hls-proxy?cb=1&seg=1&url=${encodeURIComponent(absUrl)}${hdrParam}${ctQueryFor(absUrl)}`;
      }
      if (!meteredOrigin && isHttpsOrigin && /^http:\/\//i.test(absUrl)) {
        return `${castOriginPrefix}/api/hls-proxy?mc=1&url=${encodeURIComponent(absUrl)}${hdrParam}${ctQueryFor(absUrl)}`;
      }
      return absUrl;
    };

    const lines = bodyText.split(/\r?\n/);
    let nextIsVariant = false;
    const outLines = [];
    for (const line of lines) {
      const trimmed = line.trim();
      if (!trimmed) { outLines.push(line); continue; }
      if (trimmed.startsWith('#')) {
        if (isAdTrackerUrl(trimmed)) continue;
        if (trimmed.startsWith('#EXT-X-STREAM-INF')) {
          nextIsVariant = true;
          outLines.push(line);
          continue;
        }
        outLines.push(line.replace(/URI="([^"]+)"/g, (_, uri) => {
          try {
            const abs = new URL(uri, base).href;
            const isPl = /\.m3u8?(\?|$)/i.test(abs) && !isBinaryMediaSegmentUrl(abs);
            return `URI="${rewriteLineUrl(abs, isPl)}"`;
          } catch (_) {
            return `URI="${uri}"`;
          }
        }));
        continue;
      }
      const wasVar = nextIsVariant;
      nextIsVariant = false;
      try {
        const abs = new URL(trimmed, base).href;
        if (isAdTrackerUrl(abs)) continue;
        const isPl = wasVar || (/\.m3u8?(\?|$)/i.test(abs) && !isBinaryMediaSegmentUrl(abs));
        outLines.push(rewriteLineUrl(abs, isPl));
      } catch (_) {
        outLines.push(line);
      }
    }

    res.setHeader('X-Fubu-AdFree-Engine', provider);
    res.setHeader('Content-Type', 'application/vnd.apple.mpegurl; charset=utf-8');
    setApiCacheControl(res, 'public, max-age=2, s-maxage=2', 2);
    return res.send(outLines.join('\n'));
  } catch (err) {
    if (err?.status === 403 || err?.name === 'SsrfBlockedError') {
      return res.status(403).send(err.message || 'Forbidden host');
    }
    return res.status(503).send(`Clean HLS extraction error: ${err.message}`);
  }
});

// Resilient HLS iframe player (used by 4-Cam MultiView) with full hls.js error recovery, Smart TV WebView support, mid-stream stall guard & instant postMessage mute
app.get('/api/hls-player', (req, res) => {
  applyStreamProxyCorsHeaders(res, { stripCsp: true });
  const src = typeof req.query.src === 'string' ? req.query.src : '';
  const fallbacks = typeof req.query.fallbacks === 'string' ? req.query.fallbacks.split('|').filter(Boolean) : [];
  const sources = [src, ...fallbacks].filter(Boolean);
  const muted = req.query.muted === '1';
  const maxQuality = /^(480|720)$/.test(String(req.query.maxQuality || '')) ? Number(req.query.maxQuality) : 0;

  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  res.send(`<!DOCTYPE html><html><head><meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <script src="https://cdn.jsdelivr.net/npm/hls.js@1.5.20/dist/hls.min.js"></script>
  <style>
    html,body,video{margin:0;padding:0;width:100%;height:100%;background:#000;overflow:hidden}
    #status{position:fixed;bottom:10px;left:10px;padding:4px 10px;border-radius:999px;background:rgba(15,18,33,.88);color:#67e8f9;font:600 11px system-ui,sans-serif;border:1px solid rgba(6,182,212,.4);pointer-events:none;transition:opacity .3s}
    #status.hide{opacity:0}
  </style></head>
  <body>
    <video id="v" controls autoplay ${muted ? 'muted' : ''} playsinline webkit-playsinline x5-playsinline="true" crossorigin="anonymous"></video>
    <div id="status">Connecting...</div>
    <script>
      const v = document.getElementById('v');
      const statusEl = document.getElementById('status');
      const sources = ${safeJsonForScript(sources)};
      const maxQuality = ${maxQuality};
      const isAndroidWebView = /;\\s*wv\\b|\\bWebView\\b|TV\\s*Bro|BrowseHere|Android TV|GoogleTV|AFT|TCL|BRAVIA|Web0S|Tizen|SmartTV/i.test(navigator.userAgent || '');
      let idx = 0, hls = null, netRetries = 0, mediaRetries = 0, watchdog = null, stallTimer = null, retryTimer = null, stableTimer = null;

      function clearTimers() {
        clearTimeout(watchdog); watchdog = null;
        clearTimeout(stallTimer); stallTimer = null;
        clearTimeout(retryTimer); retryTimer = null;
        clearTimeout(stableTimer); stableTimer = null;
      }

      function setStatus(msg, autoHide) {
        statusEl.textContent = msg;
        statusEl.classList.remove('hide');
        if (autoHide) setTimeout(() => statusEl.classList.add('hide'), 2000);
      }

      function tryPlay() {
        const p = v.play();
        if (p && p.catch) {
          p.catch(() => {
            v.muted = true;
            v.play().catch(() => {});
          });
        }
      }

      // Allow parent 4-Cam MultiView to toggle Solo Audio cleanly without destroying & reloading iframes
      window.addEventListener('message', (ev) => {
        if (ev.origin !== window.location.origin) return;
        const d = ev.data || {};
        if (d.type === 'fubu_mv_mute') {
          v.muted = Boolean(d.muted);
          if (!v.muted && v.paused) tryPlay();
        }
      });

      function cleanupPlayer() {
        clearTimers();
        if (hls) { try { hls.destroy(); } catch (_) {} hls = null; }
      }
      window.addEventListener('pagehide', cleanupPlayer);
      window.addEventListener('beforeunload', cleanupPlayer);

      function nextSource() {
        clearTimers();
        if (idx + 1 < sources.length) {
          idx++;
          loadCurrent();
        } else {
          setStatus('Stream unavailable — switch source', false);
        }
      }

      function loadCurrent() {
        clearTimers();
        netRetries = 0; mediaRetries = 0;
        const url = sources[idx];
        if (!url) return setStatus('No stream source', false);
        setStatus(idx === 0 ? 'Loading HLS...' : 'Fallback source #' + (idx + 1) + '...', false);
        if (hls) { hls.destroy(); hls = null; }

        watchdog = setTimeout(() => {
          if (v.readyState < 2) nextSource();
        }, 5000);

        v.onplaying = () => {
          clearTimeout(watchdog);
          clearTimeout(stallTimer);
          setStatus('LIVE', true);
          clearTimeout(stableTimer);
          stableTimer = setTimeout(() => { netRetries = 0; mediaRetries = 0; }, 15000);
        };
        v.onwaiting = () => {
          clearTimeout(stallTimer);
          stallTimer = setTimeout(() => {
            if (hls && !v.paused) {
              setStatus('Re-syncing live edge...', false);
              try { hls.startLoad(); } catch (_) {}
            }
          }, 12000);
        };

        if (window.Hls && Hls.isSupported()) {
          hls = new Hls({
            enableWorker: !isAndroidWebView,
            lowLatencyMode: false,
            capLevelToPlayerSize: true,
            startFragPrefetch: false,
            backBufferLength: 15,
            maxBufferLength: 12,
            maxMaxBufferLength: 24,
            maxBufferHole: 0.5,
            manifestLoadingTimeOut: isAndroidWebView ? 10000 : 5000,
            manifestLoadingMaxRetry: 1,
            fragLoadingTimeOut: isAndroidWebView ? 15000 : 10000,
            fragLoadingMaxRetry: 2,
            xhrSetup: (xhr, reqUrl) => {
              try {
                const sameOrigin = reqUrl.startsWith('/') || new URL(reqUrl, window.location.origin).origin === window.location.origin;
                xhr.withCredentials = sameOrigin;
              } catch (_) {}
            }
          });
          hls.loadSource(url);
          hls.attachMedia(v);
          hls.on(Hls.Events.MANIFEST_PARSED, () => {
            if (maxQuality && Array.isArray(hls.levels) && hls.levels.length) {
              let best = 0;
              for (let i = 0; i < hls.levels.length; i++) {
                if ((hls.levels[i].height || 0) <= maxQuality) best = i;
              }
              hls.autoLevelCapping = best;
            }
            tryPlay();
          });
          hls.on(Hls.Events.ERROR, (_, data) => {
            if (!data.fatal) return;
            const httpCode = Number(data.response?.code || 0);
            if ((data.details === 'manifestLoadError' && httpCode >= 400) || data.details === 'manifestIncompatibleCodecsError' || data.details === 'bufferAddCodecError') {
              nextSource();
              return;
            }
            if (data.type === Hls.ErrorTypes.NETWORK_ERROR && netRetries < 2) {
              netRetries++;
              setStatus('Recovering network (' + netRetries + '/2)...', false);
              clearTimeout(retryTimer);
              retryTimer = setTimeout(() => hls && hls.startLoad(), 700 * netRetries);
            } else if (data.type === Hls.ErrorTypes.MEDIA_ERROR && mediaRetries < 2) {
              mediaRetries++;
              setStatus('Recovering media (' + mediaRetries + '/2)...', false);
              if (mediaRetries === 2) hls.swapAudioCodec();
              hls.recoverMediaError();
            } else {
              nextSource();
            }
          });
        } else if (v.canPlayType('application/vnd.apple.mpegurl')) {
          v.src = url;
          v.onerror = () => nextSource();
          tryPlay();
        } else {
          setStatus('HLS not supported in this browser', false);
        }
      }
      loadCurrent();
    </script>
  </body></html>`);
});

// Cleans M3U channel names while keeping US/English signal intact for scoring
function cleanM3uName(raw) {
  return raw
    .replace(/\([^)]*\)/g, '')
    .replace(/\[[^\]]*\]/g, '')
    .replace(/\b(us|usa|ca|uk|hd|fhd|sd|east|west|live)\b/gi, '')
    .replace(/\s+/g, ' ')
    .trim()
    .toLowerCase();
}

function isNonEnglishRegion(rawTitle) {
  return /\b(brazil|brasil|colombia|argentina|chile|peru|mexico|poland|hungary|czech|italy|germany|france|turkiye|turkey|arabic|vietnam|india|asia|bulgaria|romania|croatia|netherlands|espanol|latino|latam|dk|no|br|de|es|fr|it|se)\b/i.test(rawTitle);
}

function isBadCommunityStreamUrl(streamUrl = '') {
  return /\/slate\/|zhongying|kanal_|calabasas|186\.33\.57\.100|31\.148\.5\.241|103\.255\.250\.188|212\.5\.144\.156|stream\.mcquack\.net|aynascope\.net|stream\.cammonitorplus\.net|109\.104\.153\.220|45\.153\.24\.78|168\.228\.44\.241|cache0\.wonvt\.st|cbsnews\.akamaized\.net\/hls\/live\/2020607|85\.237\.89\.160:9590|edge02\.cdn\.omxx\.net\/live\/en\/us\/unit\/espnu|23\.237\.104\.106:8080\/USA_(?:YES_NETWORK|BOOMERANG|FOOD_NETWORK|COOKING|SYFY|PARAMOUNT_NETWORK|ANIMAL_PLANET|MTV|MTV_LIVE|CMT)|23\.237\.104\.27:8080\/USA_(?:COMEDY_CENTRAL|DISCOVERY|ESPN1)/i.test(streamUrl);
}

// Multi-Source Public HLS Directory (IPTV-Org US/CA/Sports/Entertainment/Kids/Cooking + Free-TV)
async function syncFamelackHls() {
  const now = Date.now();
  if (now - famelackHlsCache.updatedAt < 1000 * 60 * 60 && Object.keys(famelackHlsCache.streams).length > 0) {
    return famelackHlsCache.streams;
  }
  return coalesceInFlight('syncFamelackHls', async () => {
  const sources = [
    'https://iptv-org.github.io/iptv/countries/us.m3u',
    'https://iptv-org.github.io/iptv/countries/ca.m3u',
    'https://iptv-org.github.io/iptv/countries/uk.m3u',
    'https://iptv-org.github.io/iptv/categories/sports.m3u',
    'https://iptv-org.github.io/iptv/categories/entertainment.m3u',
    'https://iptv-org.github.io/iptv/categories/movies.m3u',
    'https://iptv-org.github.io/iptv/categories/news.m3u',
    'https://iptv-org.github.io/iptv/categories/kids.m3u',
    'https://iptv-org.github.io/iptv/categories/cooking.m3u',
    'https://raw.githubusercontent.com/Free-TV/IPTV/master/playlist.m3u8',
    'https://raw.githubusercontent.com/Free-TV/IPTV/master/playlists/playlist_usa.m3u8',
    'https://raw.githubusercontent.com/Free-TV/IPTV/master/playlists/playlist_canada.m3u8'
  ];
  const map = {};
  await Promise.all(sources.map(async (url) => {
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 5000);
      const r = await fetch(url, { signal: controller.signal });
      clearTimeout(timer);
      if (!r.ok) return;
      const text = await readBoundedText(r, 4 * 1024 * 1024);
      const lines = text.split('\n');
      let currentTitle = '';
      let rawTitle = '';
      for (const line of lines) {
        if (line.startsWith('#EXTINF:')) {
          const commaIdx = line.lastIndexOf(',');
          rawTitle = commaIdx >= 0 ? line.slice(commaIdx + 1).trim() : '';
          currentTitle = cleanM3uName(rawTitle);
        } else if (line.startsWith('http') && line.includes('.m3u8') && currentTitle) {
          const streamUrl = line.trim();
          if (isNonEnglishRegion(rawTitle) || isBadCommunityStreamUrl(streamUrl) || /(?:10shake-nsw\.m3u8|amg01079-nbcuuk|USA_NESN\/index\.m3u8|185\.118\.50\.218\/cbc|dpg-eventstreams\.akamaized\.net\/hlnl|151\.80\.18\.177:86\/TF1_HD)/i.test(streamUrl)) {
            currentTitle = '';
            rawTitle = '';
            continue;
          }
          if (!map[currentTitle]) map[currentTitle] = [];
          if (map[currentTitle].length < 3 && !map[currentTitle].includes(streamUrl)) {
            map[currentTitle].push(streamUrl);
          }
          currentTitle = '';
          rawTitle = '';
        }
      }
    } catch (_) {}
  }));

  if (Object.keys(map).length > 0) {
    famelackHlsCache = { updatedAt: now, streams: map };
  }
  return famelackHlsCache.streams;
  });
}

async function fetchFromActiveMirror(endpoint) {
  for (const domain of DL_MIRRORS) {
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 3500);
      const res = await fetch(`${domain}${endpoint}`, {
        signal: controller.signal,
        headers: {
          'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36',
          'Referer': `${domain}/`
        }
      });
      clearTimeout(timer);
      if (res.ok) {
        const text = await readBoundedText(res, 2 * 1024 * 1024);
        if (text.length > 10000) {
          liveDirectoryCache.activeDomain = domain;
          return { text, domain };
        }
      }
    } catch (_) {}
  }
  return null;
}

async function syncLiveDirectory() {
  const now = Date.now();
  if (now - liveDirectoryCache.updatedAt < 1000 * 60 * 20 && Object.keys(liveDirectoryCache.map).length > 0) {
    return liveDirectoryCache;
  }
  return coalesceInFlight('syncLiveDirectory', async () => {
  const page = await fetchFromActiveMirror('/24-7-channels.php');
  if (page && page.text) {
    const freshMap = {};
    // Pattern 1: Modern thedaddy.li cards (<a href="/watch.php?id=44" ...><div class="card__title">ESPN USA</div></a>)
    const cardRegex = /href=["'][^"']*watch\.php\?id=(\d+)["'][^>]*>[\s\S]{0,220}?<div class="card__title">([^<]+)<\/div>/gi;
    let match;
    while ((match = cardRegex.exec(page.text)) !== null) {
      const id = match[1].trim();
      const rawName = match[2].replace(/&amp;/g, '&').replace(/\s+/g, ' ').trim();
      freshMap[rawName.toLowerCase()] = { id, name: rawName };
    }
    // Pattern 2: Legacy stream-XX.php anchors
    if (Object.keys(freshMap).length < 20) {
      const legacyRegex = /href=["'][^"']*stream-(\d+)\.php["'][^>]*>([^<]+)<\/a>/gi;
      while ((match = legacyRegex.exec(page.text)) !== null) {
        const id = match[1].trim();
        const rawName = match[2].replace(/&amp;/g, '&').replace(/\s+/g, ' ').trim();
        freshMap[rawName.toLowerCase()] = { id, name: rawName };
      }
    }
    if (Object.keys(freshMap).length > 20) {
      liveDirectoryCache.map = freshMap;
      liveDirectoryCache.updatedAt = now;
      liveDirectoryCache.activeDomain = page.domain;
    }
  }
  return liveDirectoryCache;
  });
}

function resolveExactChannelId(channelObj, liveMap) {
  const targets = [channelObj.name.toLowerCase(), ...(channelObj.aliases || [])];
  for (const target of targets) {
    if (liveMap[target]) return liveMap[target].id;
    if (liveMap[`${target} usa`]) return liveMap[`${target} usa`].id;
  }
  return channelObj.id;
}

function findMatchingHlsList(channelObj, hlsMap) {
  const found = [];
  const seen = new Set();

  // 1. Prioritize verified live-tested HLS feeds first
  for (const item of channelObj.verifiedHls || []) {
    if (!seen.has(item.url)) {
      seen.add(item.url);
      found.push({ label: item.label, url: item.url, exactNetwork: Boolean(item.exactNetwork), directCdn: Boolean(item.directCdn) });
    }
  }

  // 2. Append exact dynamic M3U matches if not already included (skip known dead/404 upstream hosts)
  for (const key of channelObj.m3uKeys || []) {
    if (hlsMap[key]) {
      for (const u of hlsMap[key]) {
        if (/aynaott\.com|pbs\.lls\.cdn\.pbs\.org/i.test(u)) continue;
        if (!seen.has(u) && found.length < 4) {
          seen.add(u);
          found.push({ label: `Community HLS (${found.length + 1})`, url: u });
        }
      }
    }
  }
  return found.slice(0, 3);
}

app.get('/api/stream-frame', async (req, res) => {
  applyStreamProxyCorsHeaders(res, { stripCsp: false });
  res.setHeader('X-Fubu-Shield-Version', '2.0');
  // Force an opaque sandboxed origin (no allow-same-origin) on both success and error responses so third-party embed scripts can NEVER access Fubustreams cookies, localStorage, or /api/admin/*
  res.setHeader('Content-Security-Policy', 'sandbox allow-scripts allow-forms allow-presentation');
  const targetUrl = typeof req.query.url === 'string' ? req.query.url.trim() : '';
  if (!targetUrl || !/^https?:\/\//i.test(targetUrl)) {
    return res.status(400).send('Invalid stream URL');
  }
  try {
    const parsed = new URL(targetUrl);
    if (isBlockedPrivateHost(parsed.hostname)) {
      return res.status(403).send('Forbidden host');
    }
    const origin = parsed.origin;
    const upstream = await extractors.safeFetch(targetUrl, {
      timeoutMs: 10000,
      maxRedirects: 3,
      isBlockedPrivateHost,
      headers: {
        'User-Agent': extractors.DEFAULT_UA,
        'Referer': `${origin}/`,
        'Origin': origin
      }
    });
    if (!upstream.ok) throw new Error(`HTTP ${upstream.status}`);
    const rawHtml = await readBoundedText(upstream, 2 * 1024 * 1024);
    const { html, strippedCount } = cleanStreamHtml(rawHtml, origin);
    res.setHeader('X-Fubu-Ads-Stripped', String(strippedCount));
    res.setHeader('Content-Type', 'text/html; charset=utf-8');
    res.send(html);
  } catch (err) {
    if (err?.status === 403 || err?.name === 'SsrfBlockedError') {
      return res.status(403).send(err.message || 'Forbidden host');
    }
    res.status(502).send(`<html><body style="background:#07080f;color:#cbd5e1;font-family:sans-serif;display:flex;flex-direction:column;align-items:center;justify-content:center;height:100vh;margin:0;padding:20px;text-align:center">
      <h3 style="color:#ededed;margin-bottom:8px;font-weight:600">Stream temporarily unavailable</h3>
      <p style="font-size:13px;max-width:420px;color:#a1a1a6;margin-bottom:16px">Try another source in the player or open the stream in a new tab.</p>
      <a href="${escapeHtml(targetUrl)}" target="_blank" rel="noopener" style="background:#ededed;color:#141415;padding:10px 18px;border-radius:10px;text-decoration:none;font-weight:600;font-size:13px">Open direct stream</a>
    </body></html>`);
  }
});

// Multi-Source Link Builder: Health-Ranked Proxied HLS + Server-Extracted Ad-Free HLS + Active DaddyLive Mirrors
function buildChannelLinks(channelObj, exactId, activeDomain, hlsItems = [], cdnDir = null, wideHealthy = true, matchoraChMap = null, ondemand247Map = null) {
  const links = [];
  const rankedHls = rankHlsItemsByHealth(hlsItems);
  const targetHlsUrls = rankedHls.map(h => h.directCdn ? h.url : `/api/hls-proxy?url=${encodeURIComponent(h.url)}`);

  // 1. Direct verified/community HLS sources (proxied or CORS-open direct CDN for Canadian geo-native feeds)
  // On Cloudflare Workers, skip literal-IP http:// sources (Workers fetch blocks literal IPv4 with HTTP 403 Error 1003)
  const cfSafeHls = IS_CF_WORKER
    ? rankedHls.filter(h => !/^https?:\/\/\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\//i.test(h.url || ''))
    : rankedHls;
  const cfTargetHlsUrls = cfSafeHls.map(h => h.directCdn ? h.url : `/api/hls-proxy?url=${encodeURIComponent(h.url)}`);
  cfSafeHls.forEach((hlsItem, idx) => {
    const streamUrl = cfTargetHlsUrls[idx];
    const fallbackChain = cfTargetHlsUrls.filter((_, fi) => fi !== idx).join('|');
    links.push({
      label: hlsItem.label || (idx === 0 ? 'Direct HLS (HD)' : `HLS Backup ${idx + 1}`),
      url: streamUrl,
      rawUrl: hlsItem.url,
      iframeUrl: `/api/hls-player?src=${encodeURIComponent(streamUrl)}${fallbackChain ? `&fallbacks=${encodeURIComponent(fallbackChain)}` : ''}`,
      directUrl: hlsItem.url,
      isHls: true,
      directCdn: Boolean(hlsItem.directCdn),
      sourceType: 'hls',
      health: hlsItem.health || { status: 'ready', latencyMs: null }
    });
  });

  // 1b. Server-extracted Ad-Free Direct HLS (enabled on zero-cap origins when wideiptv is healthy; disabled only on metered Vercel/Render)
  const wideSlug = (!isMeteredOriginHost() && wideHealthy) ? WIDEIPTV_CHANNEL_SLUGS[channelObj.slug] : null;
  if (wideSlug) {
    const cleanUrl = `/api/clean-hls?p=wideiptv&slug=${encodeURIComponent(wideSlug)}`;
    links.push({
      label: `${channelObj.name} Ad-Free HD (Direct HLS)`,
      url: cleanUrl,
      iframeUrl: `/api/hls-player?src=${encodeURIComponent(cleanUrl)}`,
      directUrl: cleanUrl,
      isHls: true,
      adFreeExtracted: true,
      sourceType: 'hls',
      health: { status: 'ready', latencyMs: null }
    });
  }
  const cdnHit = (!IS_CF_WORKER && !process.env.VERCEL && !process.env.RENDER) ? resolveCdnLiveMatchForChannel(channelObj.slug, cdnDir) : null;
  if (cdnHit) {
    const cleanUrl = `/api/clean-hls?p=cdn&n=${encodeURIComponent(cdnHit.name)}&c=${encodeURIComponent(cdnHit.code || '')}`;
    links.push({
      label: `${channelObj.name} Clean HD (Direct HLS)`,
      url: cleanUrl,
      iframeUrl: `/api/hls-player?src=${encodeURIComponent(cleanUrl)}`,
      directUrl: cleanUrl,
      isHls: true,
      adFreeExtracted: true,
      sourceType: 'hls',
      health: { status: 'ready', latencyMs: null }
    });
  }

  // 2. Active DaddyLive embeds — prefer Turnstile-free /cast/ primary player, /player/ for Ad-Scrubbed Frame (avoids chaosdie.net 403 in opaque sandbox), plus /casting/, /stream/, and watch.php
  if (exactId) {
    const primaryMirror = activeDomain || DL_MIRRORS[0];
    const dlCastPlayer = `${primaryMirror}/cast/stream-${exactId}.php`;
    const dlPlayerEmbed = `${primaryMirror}/player/stream-${exactId}.php`;
    const dlCastingEmbed = `${primaryMirror}/casting/stream-${exactId}.php`;
    const dlStreamPlayer = `${primaryMirror}/stream/stream-${exactId}.php`;
    const dlWatchPrimary = `${primaryMirror}/watch.php?id=${exactId}`;

    links.push(
      {
        label: `${channelObj.name || 'Live'} HD Player`,
        url: dlCastPlayer,
        iframeUrl: dlCastPlayer,
        directUrl: dlCastPlayer,
        domainGroup: 'daddylive',
        sourceType: 'embed',
        fallbackDomains: [dlCastPlayer, dlPlayerEmbed, dlCastingEmbed, dlStreamPlayer, dlWatchPrimary]
      },
      {
        label: 'Ad-Scrubbed Frame',
        url: `/api/stream-frame?url=${encodeURIComponent(dlPlayerEmbed)}`,
        iframeUrl: `/api/stream-frame?url=${encodeURIComponent(dlPlayerEmbed)}`,
        directUrl: dlPlayerEmbed,
        isProxy: true,
        sourceType: 'scrubbed'
      },
      {
        label: `${channelObj.name || 'Live'} Player Mirror`,
        url: dlPlayerEmbed,
        iframeUrl: dlPlayerEmbed,
        directUrl: dlPlayerEmbed,
        domainGroup: 'daddylive',
        sourceType: 'embed',
        fallbackDomains: [dlPlayerEmbed, dlCastingEmbed, dlStreamPlayer]
      },
      {
        label: `${channelObj.name || 'Live'} Backup Player`,
        url: dlStreamPlayer,
        iframeUrl: dlStreamPlayer,
        directUrl: dlStreamPlayer,
        domainGroup: 'daddylive',
        sourceType: 'embed',
        fallbackDomains: [dlStreamPlayer, dlWatchPrimary]
      },
      {
        label: `${new URL(primaryMirror).hostname} All Servers`,
        url: dlWatchPrimary,
        iframeUrl: dlWatchPrimary,
        directUrl: dlWatchPrimary,
        domainGroup: 'daddylive',
        sourceType: 'embed'
      }
    );
  }

  const matchoraCh = matchoraChMap && (
    matchoraChMap[String(channelObj.name || '').trim().toLowerCase()] ||
    (channelObj.aliases || []).map(a => matchoraChMap[String(a).trim().toLowerCase()]).find(Boolean)
  );
  if (matchoraCh?.url && !links.some(l => l.url === matchoraCh.url)) {
    links.push({
      label: `${channelObj.name} Matchora HD`,
      url: matchoraCh.url,
      iframeUrl: matchoraCh.url,
      directUrl: matchoraCh.url,
      domainGroup: 'matchora',
      sourceType: 'embed'
    });
  }

  const odCh = ondemand247Map && (
    ondemand247Map[String(channelObj.name || '').trim().toLowerCase()] ||
    (channelObj.aliases || []).map(a => ondemand247Map[String(a).trim().toLowerCase()]).find(Boolean)
  );
  if (odCh?.url && !links.some(l => l.url === odCh.url)) {
    links.push({
      label: `${channelObj.name} OnDemand HD`,
      url: odCh.url,
      iframeUrl: odCh.url,
      directUrl: odCh.url,
      domainGroup: 'ondemand',
      sourceType: 'embed'
    });
  }

  const seenUrls = new Set();
  const dedupedLinks = links.filter(l => {
    const key = String(l?.url || '').trim();
    if (!key || seenUrls.has(key)) return false;
    seenUrls.add(key);
    return true;
  });

  return sourceHealthMgr.rankLinks(dedupedLinks);
}

// Verified 90/90 official broadcast network logos from tv-logo/tv-logos via jsDelivr CDN (with /api/logo/:slug.svg fallback)
const TV_LOGO_CDN = 'https://cdn.jsdelivr.net/gh/tv-logo/tv-logos@main/';
const REAL_CHANNEL_LOGOS = {
  espn: 'countries/united-states/espn-us.png',
  espn2: 'countries/united-states/espn-2-us.png',
  tnt: 'countries/united-states/tnt-us.png',
  nbatv: 'countries/united-states/nba-tv-us.png',
  tsn1: 'countries/canada/tsn-1-ca.png',
  tsn2: 'countries/canada/tsn-2-ca.png',
  tsn3: 'countries/canada/tsn-3-ca.png',
  tsn4: 'countries/canada/tsn-4-ca.png',
  tsn5: 'countries/canada/tsn-5-ca.png',
  sportsnet: 'countries/canada/sportsnet-ontario-ca.png',
  sportsnet1: 'countries/canada/sportsnet-one-ca.png',
  sportsnet360: 'countries/canada/sportsnet-360-ca.png',
  skysports: 'countries/united-kingdom/sky-sports-main-event-uk.png',
  fs1: 'countries/united-states/fox-sports-1-us.png',
  yes: 'countries/united-states/yes-network-us.png',
  msg: 'countries/united-states/msg-us.png',
  abc: 'countries/united-states/abc-us.png',
  cbs: 'countries/united-states/cbs-logo-white-us.png',
  nbc: 'countries/united-states/nbc-us.png',
  fox: 'countries/united-states/fox-us.png',
  disney: 'countries/united-states/disney-channel-us.png',
  disneyxd: 'countries/united-states/disney-xd-us.png',
  disneyjr: 'countries/united-states/disney-jr-us.png',
  cartoonnetwork: 'countries/united-states/cartoon-network-us.png',
  nickelodeon: 'countries/united-states/nickelodeon-us.png',
  nicktoons: 'countries/united-states/nick-toons-us.png',
  adultswim: 'countries/united-states/adult-swim-us.png',
  bet: 'countries/united-states/bet-us.png',
  hgtv: 'countries/united-states/hgtv-us.png',
  foodnetwork: 'countries/united-states/food-network-us.png',
  id: 'countries/united-states/investigation-discovery-us.png',
  hallmark: 'countries/united-states/hallmark-channel-us.png',
  amc: 'countries/united-states/amc-us.png',
  hbo: 'countries/united-states/hbo-us.png',
  cnn: 'countries/united-states/cnn-us.png',
  cnbc: 'countries/united-states/cnbc-us.png',
  foxnews: 'countries/united-states/fox-news-us.png',
  espnplus: 'countries/united-states/espn-deportes-us.png',
  espnu: 'countries/united-states/espn-u-us.png',
  espnews: 'countries/united-states/espnews-us.png',
  fs2: 'countries/united-states/fox-sports-2-us.png',
  nflnet: 'countries/united-states/nfl-network-us.png',
  nflredzone: 'countries/united-states/nfl-red-zone-us.png',
  mlbnet: 'countries/united-states/mlb-network-us.png',
  nhlnet: 'countries/united-states/nhl-network-us.png',
  cbssn: 'countries/united-states/cbs-sports-network-us.png',
  golf: 'countries/united-states/nbc-golf-channel-us.png',
  tennis: 'countries/united-states/tennis-channel-us.png',
  'sn-east': 'countries/canada/sportsnet-east-ca.png',
  'sn-west': 'countries/canada/sportsnet-west-ca.png',
  nesn: 'countries/united-states/nesn-us.png',
  'nbcs-boston': 'countries/united-states/nbcsn-boston-us.png',
  'nbcs-bayarea': 'countries/united-states/nbcsn-bay-area-us.png',
  'spectrum-la': 'countries/united-states/spectrum-sportsnet-us.png',
  rds: 'countries/canada/rds-ca.png',
  rds2: 'countries/canada/rds-2-ca.png',
  rdsinfo: 'countries/canada/rds-info-ca.png',
  tvasports: 'countries/canada/tva-sports-ca.png',
  tvasports2: 'countries/canada/tva-sports-2-ca.png',
  icitele: 'countries/canada/ici-tele-ca.png',
  icirdi: 'countries/canada/ici-rdi-ca.png',
  tva: 'countries/canada/tva-ca.png',
  lcn: 'countries/canada/lcn-ca.png',
  globalmontreal: 'countries/canada/global-montreal-ca.png',
  citytv: 'countries/canada/city-tv-ca.png',
  cbc: 'countries/canada/cbc-ca.png',
  ctv: 'countries/canada/ctv-ca.png',
  msnbc: 'countries/united-states/msnbc-hz-us.png',
  bbcnews: 'countries/united-kingdom/bbc-news-uk.png',
  bloomberg: 'countries/united-states/bloomberg-television-us.png',
  skynews: 'countries/united-kingdom/sky-news-uk.png',
  cw: 'countries/united-states/the-cw-us.png',
  fx: 'countries/united-states/fx-us.png',
  fxx: 'countries/united-states/fxx-us.png',
  usa: 'countries/united-states/usa-us.png',
  bravo: 'countries/united-states/bravo-us.png',
  syfy: 'countries/united-states/syfy-us.png',
  comedycentral: 'countries/united-states/comedy-central-us.png',
  paramount: 'countries/united-states/paramount-network-us.png',
  ae: 'countries/united-states/a-and-e-us.png',
  tbs: 'countries/united-states/tbs-us.png',
  trutv: 'countries/united-states/tru-tv-us.png',
  lifetime: 'countries/united-states/lifetime-us.png',
  tlc: 'countries/united-states/tlc-us.png',
  discovery: 'countries/united-states/discovery-channel-us.png',
  history: 'countries/united-states/history-channel-us.png',
  natgeo: 'countries/united-states/national-geographic-us.png',
  animalplanet: 'countries/united-states/animal-planet-us.png',
  hbo2: 'countries/canada/hbo-2-ca.png',
  showtime: 'countries/united-states/showtime-us.png',
  starz: 'countries/united-states/starz-us.png',
  cinemax: 'countries/united-states/cinemax-us.png',
  tcm: 'countries/united-states/tcm-us.png',
  nickjr: 'countries/united-states/nick-jr-us.png',
  mtv: 'countries/united-states/mtv-us.png',
  vh1: 'countries/united-states/vh1-us.png',
  cmt: 'countries/united-states/cmt-us.png',
  beinsports: 'countries/united-states/bein-sports-us.png',
  secnetwork: 'countries/united-states/sec-network-hz-us.png',
  accnetwork: 'countries/united-states/acc-network-extra-us.png',
  btn: 'countries/united-states/big-ten-network-us.png',
  sny: 'countries/united-states/sny-us.png',
  tntsports1: 'countries/united-kingdom/tnt-sports-1-uk.png',
  tntsports2: 'countries/united-kingdom/tnt-sports-2-uk.png',
  dazn1: 'countries/belgium/dazn-1-be.png',
  cbssportsgolazo: 'countries/united-states/cbs-sports-golazo-network-us.png',
  tudn: 'countries/united-states/tudn-us.png',
  premiersports1: 'countries/united-kingdom/hd/premier-sports-1-hd-uk.png',
  beinen1: 'countries/france/bein-sports-1-french-fr.png',
  beinen2: 'countries/france/bein-sports-2-french-fr.png',
  ctv2: 'countries/canada/ctv-2-ca.png',
  tf1: 'countries/france/tf1-fr.png',
  m6: 'countries/france/m6-fr.png',
  france2: 'countries/france/france-2-fr.png',
  france3: 'countries/france/france-3-fr.png',
  mgmplus: 'countries/united-states/mgm-plus-us.png',
  showtime2: 'countries/united-states/showtime-2-us.png',
  starzcinema: 'countries/united-states/starz-cinema-us.png',
  starzcomedy: 'countries/united-states/starz-comedy-us.png',
  ifc: 'countries/united-states/ifc-us.png',
  sundance: 'countries/united-states/sundance-tv-us.png',
  lmn: 'countries/united-states/lifetime-movies-us.png',
  hallmarkmovies: 'countries/united-states/hallmark-mystery-us.png',
  reelz: 'countries/united-states/reelz-us.png',
  foxbusiness: 'countries/united-states/fox-business-us.png',
  newsmax: 'countries/united-states/newsmax-tv-us.png',
  hln: 'countries/united-states/hln-us.png',
  weatherchannel: 'countries/united-states/weather-channel-us.png',
  foxweather: 'countries/united-states/fox-weather-us.png',
  pbs: 'countries/united-states/pbs-us.png',
  freeform: 'countries/united-states/freeform-us.png',
  oxygen: 'countries/united-states/oxygen-us.png',
  courttv: 'countries/united-states/court-tv-us.png',
  vice: 'countries/united-states/vice-us.png',
  crimeinv: 'countries/united-states/crime-and-investigation-us.png',
  smithsonian: 'countries/united-states/smithsonian-channel-us.png',
  natgeowild: 'countries/united-states/nat-geo-wild-us.png',
  cooking: 'countries/united-states/cooking-channel-us.png',
  magnolia: 'countries/united-states/magnolia-network-us.png',
  boomerang: 'countries/united-states/boomerang-us.png'
};

const withDeadline = (p, fallback, ms = 6000) => Promise.race([
  Promise.resolve(p).catch(() => fallback),
  new Promise(r => setTimeout(() => r(fallback), ms))
]);

let channelsResponseCache = { updatedAt: 0, jsonStr: '', etag: '' };
const CHANNELS_CACHE_TTL_MS = 30 * 1000;

app.get('/api/channels', async (req, res) => {
  const sendChannelsCached = (jsonStr, etag) => {
    setApiCacheControl(res, 'public, max-age=30, s-maxage=60, stale-while-revalidate=300', 30);
    res.setHeader('ETag', etag);
    if (req.headers['if-none-match'] === etag) {
      return res.status(304).end();
    }
    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    return res.send(jsonStr);
  };

  if (channelsResponseCache.jsonStr && (Date.now() - channelsResponseCache.updatedAt) < CHANNELS_CACHE_TTL_MS) {
    return sendChannelsCached(channelsResponseCache.jsonStr, channelsResponseCache.etag);
  }

  const cachedEntry = await coalesceInFlight('api:channels:build', async () => {
    if (channelsResponseCache.jsonStr && (Date.now() - channelsResponseCache.updatedAt) < CHANNELS_CACHE_TTL_MS) {
      return channelsResponseCache;
    }
    const canPersistChannelsCache = !process.env.VERCEL || Boolean(process.env.UPSTASH_REDIS_REST_URL && process.env.UPSTASH_REDIS_REST_TOKEN);
    const kvCached = canPersistChannelsCache ? await withDeadline(kvGet('channels-cache-v1'), null, 500) : null;
    if (kvCached && kvCached.jsonStr && kvCached.etag && (Date.now() - Number(kvCached.updatedAt || 0)) < CHANNELS_CACHE_TTL_MS) {
      channelsResponseCache = kvCached;
      return channelsResponseCache;
    }

    await withDeadline(sourceHealthMgr.hydrateFromRedis(), 0, 700);

    // Never probe all HLS streams on serverless cold starts (zero wasted origin bandwidth)
    const [{ map, activeDomain }, hlsMap, cdnDir, wideHealthy, matchoraChMap, ondemandData] = await Promise.all([
      withDeadline(syncLiveDirectory(), { map: liveDirectoryCache.map || {}, activeDomain: liveDirectoryCache.activeDomain || DL_MIRRORS[0] }, 3500),
      withDeadline(syncFamelackHls(), famelackHlsCache.streams || {}, 3500),
      withDeadline(syncCdnLiveDirectory(), cdnLiveDirCache, 3500),
      withDeadline(syncWideIptvHealth(), wideIptvHealthCache.ok || false, 3500),
      withDeadline(syncMatchoraChannels(), matchoraChannelsCache.byLowerName || {}, 3500),
      withDeadline(syncOndemandStreams(), ondemandStreamsCache, 3500)
    ]);
    const channels = VERIFIED_CHANNELS.map(ch => {
      const exactId = resolveExactChannelId(ch, map);
      const hlsItems = findMatchingHlsList(ch, hlsMap);
      return {
        id: exactId,
        slug: ch.slug,
        name: ch.name,
        category: ch.category,
        logo: `/api/logo/${ch.slug}.svg`,
        realLogo: REAL_CHANNEL_LOGOS[ch.slug] ? `${TV_LOGO_CDN}${REAL_CHANNEL_LOGOS[ch.slug]}` : `/api/logo/${ch.slug}.svg`,
        links: buildChannelLinks(ch, exactId, activeDomain, hlsItems, cdnDir, wideHealthy, matchoraChMap, ondemandData?.by247Name || null)
      };
    });
    const jsonStr = JSON.stringify({ activeDomain, mirrors: DL_MIRRORS, streamHealth: streamHealthState, channels });
    const etag = `"ch-${crypto.createHash('sha1').update(jsonStr).digest('hex').slice(0, 16)}"`;
    const entry = { updatedAt: Date.now(), jsonStr, etag };
    channelsResponseCache = entry;
    if (canPersistChannelsCache) {
      await kvSet('channels-cache-v1', entry).catch(() => null);
    }
    return entry;
  });

  return sendChannelsCached(cachedEntry.jsonStr, cachedEntry.etag);
});

app.get('/api/stream-health', async (req, res) => {
  // On-demand lightweight HEAD probe only when explicitly requested (15-min Vercel Edge cache)
  if (req.query.refresh === '1') {
    await runStreamHealthPrefetch(true);
  }
  const entries = {};
  for (const [url, info] of streamHealthCache.entries()) {
    entries[url] = { ok: info.ok, status: info.status, latencyMs: info.latencyMs };
  }
  setApiCacheControl(res, 'public, max-age=300, s-maxage=900, stale-while-revalidate=1800', 300);
  res.json({ summary: streamHealthState, entries });
});

app.post('/api/stream-health/report', (req, res) => {
  const { url, ok = false, latencyMs = null } = req.body || {};
  if (!url || typeof url !== 'string' || url.length > 2048 || !/^https?:\/\//i.test(url.trim())) {
    return res.status(400).json({ error: 'Invalid stream url' });
  }
  let parsed;
  try { parsed = new URL(url.trim()); } catch (_) { return res.status(400).json({ error: 'Malformed url' }); }
  if (isBlockedPrivateHost(parsed.hostname)) {
    return res.status(403).json({ error: 'Forbidden host' });
  }
  const cleanUrl = parsed.href;
  const validLatency = (typeof latencyMs === 'number' && Number.isFinite(latencyMs) && latencyMs >= 0 && latencyMs < 60000) ? Math.round(latencyMs) : null;
  const prev = streamHealthCache.get(cleanUrl) || {};
  if (ok) {
    streamHealthCache.set(cleanUrl, { ...prev, ok: true, status: 'fast', latencyMs: validLatency ?? prev.latencyMs ?? null, clientDegradedUntil: 0, checkedAt: Date.now() });
    sourceHealthMgr.recordOutcome(cleanUrl, true, validLatency ?? prev.latencyMs ?? null, false);
  } else {
    streamHealthCache.set(cleanUrl, {
      ...prev,
      ok: false,
      status: 'degraded',
      latencyMs: 9999,
      clientDegradedUntil: Date.now() + 3 * 60 * 1000,
      checkedAt: Date.now()
    });
    sourceHealthMgr.recordOutcome(cleanUrl, false, 9999, true);
  }
  res.json({ ok: true });
});

// Custom M3U / Xtream / Direct Stream URL Parser (powered by freearhey/iptv-playlist-parser + fallback)
function parseM3uText(rawText, limit = 100) {
  const slugify = (str, idx) => {
    const base = String(str || 'channel').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '').slice(0, 28) || 'stream';
    return `custom-${base}-${idx}`;
  };

  // Primary: battle-tested iptv-playlist-parser (handles tvg-id, tvg-logo, group-title, kodi/vlc headers)
  try {
    const normalizedText = String(rawText || '').trimStart().startsWith('#EXTM3U')
      ? String(rawText)
      : `#EXTM3U\n${String(rawText || '')}`;
    const result = m3uPlaylistParser.parse(normalizedText);
    if (Array.isArray(result?.items) && result.items.length > 0) {
      const parsed = [];
      const seenUrls = new Set();
      for (const item of result.items) {
        const extracted = extractors.extractM3uEntryHeaders(item, isBlockedPrivateHost);
        const streamUrl = extracted.url;
        if (!/^https?:\/\//i.test(streamUrl) || seenUrls.has(streamUrl)) continue;
        seenUrls.add(streamUrl);
        const entryName = (item.name || item.tvg?.name || `Custom Channel ${parsed.length + 1}`).trim();
        const logo = (item.tvg?.logo && /^https?:\/\//i.test(item.tvg.logo.trim())) ? item.tvg.logo.trim() : '';
        const entryObj = {
          slug: slugify(entryName, parsed.length + 1),
          name: entryName.slice(0, 48),
          category: (item.group?.title || 'Custom').trim().slice(0, 24) || 'Custom',
          logo,
          streamUrl,
          isCustom: true
        };
        if (Object.keys(extracted.headers).length > 0) {
          entryObj.headers = extracted.headers;
        }
        parsed.push(entryObj);
        if (parsed.length >= limit) break;
      }
      if (parsed.length > 0) return parsed;
    }
  } catch (_) {}

  // Fallback line-by-line parser for raw URL lists
  const lines = String(rawText || '').split(/\r?\n/);
  const parsed = [];
  const seenUrls = new Set();
  let meta = null;
  for (const rawLine of lines) {
    const line = rawLine.trim();
    if (!line) continue;
    if (line.startsWith('#EXTINF:')) {
      const logoMatch = line.match(/tvg-logo="([^"]+)"/i);
      const groupMatch = line.match(/group-title="([^"]+)"/i);
      const nameAttr = line.match(/tvg-name="([^"]+)"/i);
      const commaIdx = line.lastIndexOf(',');
      const displayName = (commaIdx >= 0 ? line.slice(commaIdx + 1).trim() : '') || (nameAttr ? nameAttr[1].trim() : '');
      meta = {
        name: displayName || `Custom Channel ${parsed.length + 1}`,
        category: (groupMatch && groupMatch[1].trim()) || 'Custom',
        logo: (logoMatch && /^https?:\/\//i.test(logoMatch[1].trim())) ? logoMatch[1].trim() : ''
      };
    } else if (/^https?:\/\//i.test(line)) {
      const parsedLine = extractors.parseStreamInput(line);
      const cleanLineUrl = parsedLine.url;
      if (!/^https?:\/\//i.test(cleanLineUrl) || seenUrls.has(cleanLineUrl)) { meta = null; continue; }
      seenUrls.add(cleanLineUrl);
      const { customHeaders } = extractors.sanitizeCustomHeaders(parsedLine.headers, cleanLineUrl, isBlockedPrivateHost);
      const entryName = meta?.name || `Custom Stream ${parsed.length + 1}`;
      const entryObj = {
        slug: slugify(entryName, parsed.length + 1),
        name: entryName.slice(0, 48),
        category: (meta?.category || 'Custom').slice(0, 24),
        logo: meta?.logo || '',
        streamUrl: cleanLineUrl,
        isCustom: true
      };
      if (Object.keys(customHeaders).length > 0) entryObj.headers = customHeaders;
      parsed.push(entryObj);
      meta = null;
      if (parsed.length >= limit) break;
    }
  }
  return parsed;
}

// Modular Stream & Custom Header Resolver (powered by lib/extractors.js)
app.post('/api/resolve-stream', async (req, res) => {
  const { url = '', headers = {}, probe = true } = req.body || {};
  if (typeof url !== 'string' || !url.trim()) {
    return res.status(400).json({ ok: false, error: 'Provide a stream URL' });
  }
  const result = await extractors.resolveStreamSource(url, {
    headers: headers && typeof headers === 'object' ? headers : {},
    probe: probe !== false,
    isBlockedPrivateHost
  });
  return res.status(result.status || (result.ok ? 200 : 400)).json(result);
});

app.post('/api/parse-m3u', async (req, res) => {
  const { url = '', text = '', limit = 80 } = req.body || {};
  const maxItems = Math.min(120, Math.max(1, Number(limit) || 80));

  try {
    let rawText = String(text || '').trim();
    if (!rawText && url) {
      const cleanUrl = String(url).trim();
      if (!/^https?:\/\//i.test(cleanUrl)) {
        return res.status(400).json({ error: 'Playlist URL must start with http:// or https://' });
      }
      let parsedUrl;
      try { parsedUrl = new URL(cleanUrl); } catch (_) { return res.status(400).json({ error: 'Malformed URL' }); }
      if (isBlockedPrivateHost(parsedUrl.hostname)) {
        return res.status(403).json({ error: 'Private/local hosts are not allowed' });
      }

      const upstream = await extractors.safeFetch(cleanUrl, {
        timeoutMs: 9000,
        maxRedirects: 3,
        isBlockedPrivateHost,
        headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36' }
      });
      if (!upstream.ok) return res.status(502).json({ error: `Upstream returned HTTP ${upstream.status}` });
      const ct = String(upstream.headers.get('content-type') || '').toLowerCase();
      if (/^(image|video|audio)\/|application\/(pdf|zip|octet-stream|x-msdownload)/i.test(ct)) {
        try { await upstream.body?.cancel(); } catch (_) {}
        return res.status(400).json({ error: 'Unsupported binary file type — expected M3U/M3U8 text playlist' });
      }
      rawText = await readBoundedText(upstream, 5 * 1024 * 1024);

      // If the URL itself is a direct HLS media playlist (.m3u8 with #EXT-X-TARGETDURATION / #EXT-X-STREAM-INF), return it as 1 playable custom channel!
      const isDirectHls = rawText.includes('#EXT-X-TARGETDURATION') || rawText.includes('#EXT-X-STREAM-INF');
      if (isDirectHls) {
        const baseName = decodeURIComponent(parsedUrl.pathname.split('/').filter(Boolean).pop() || parsedUrl.hostname)
          .replace(/\.(m3u8?|ts)$/i, '').replace(/[-_]+/g, ' ').trim() || parsedUrl.hostname;
        return res.json({
          channels: [{
            slug: `custom-${baseName.toLowerCase().replace(/[^a-z0-9]+/g, '-').slice(0, 24)}-${Date.now().toString(36).slice(-4)}`,
            name: baseName.slice(0, 40),
            category: 'Custom',
            logo: '',
            streamUrl: cleanUrl,
            isCustom: true
          }]
        });
      }
    }

    if (!rawText) return res.status(400).json({ error: 'Provide an M3U URL or playlist text' });
    const channels = parseM3uText(rawText, maxItems);
    if (!channels.length) return res.status(400).json({ error: 'No playable stream URLs found in playlist' });
    res.json({ channels });
  } catch (err) {
    if (err?.status === 403 || err?.name === 'SsrfBlockedError') {
      return res.status(403).json({ error: err.message || 'Private/local hosts are not allowed' });
    }
    res.status(502).json({ error: `Could not load playlist: ${err.message}` });
  }
});

function resolveBroadcastChannel(broadcast, defaultCh) {
  const bLower = (broadcast || '').toLowerCase();
  // Strip streaming-only labels ("ESPN+", "Peacock", "Prime Video", "League Pass") so they never hijack linear cable channels
  const bLinear = bLower.replace(/\bespn\s*\+|\bespn\s+plus\b/g, ' ').replace(/\bpeacock\b|\bprime\s+video\b|\bleague\s+pass\b/g, ' ');
  if (bLinear.includes('nfl redzone') || bLinear.includes('redzone')) return getChannelBySlug('nflredzone');
  if (bLinear.includes('nfl net')) return getChannelBySlug('nflnet');
  if (bLinear.includes('nhl net')) return getChannelBySlug('nhlnet');
  if (bLinear.includes('mlb net')) return getChannelBySlug('mlbnet');
  if (bLinear.includes('cbs sports') || bLinear.includes('cbssn')) return getChannelBySlug('cbssn');
  if (bLinear.includes('espn2') || bLinear.includes('espn 2')) return getChannelBySlug('espn2');
  if (bLinear.includes('espnu') || bLinear.includes('espn u')) return getChannelBySlug('espnu');
  if (bLinear.includes('espnews')) return getChannelBySlug('espnews');
  if (/\bespn\b/.test(bLinear)) return getChannelBySlug('espn');
  if (bLinear.includes('trutv')) return getChannelBySlug('trutv');
  if (/\btbs\b/.test(bLinear)) return getChannelBySlug('tbs');
  if (/\btnt\b/.test(bLinear)) return getChannelBySlug('tnt');
  if (bLinear.includes('nba tv') || bLinear.includes('nbatv')) return getChannelBySlug('nbatv');
  if (bLinear.includes('fs2') || bLinear.includes('fox sports 2')) return getChannelBySlug('fs2');
  if (bLinear.includes('fs1') || bLinear.includes('fox sports')) return getChannelBySlug('fs1');
  if (bLinear.includes('spectrum sports')) return getChannelBySlug('spectrum-la');
  if (bLinear.includes('nbcs bay') || bLinear.includes('nbc sports bay')) return getChannelBySlug('nbcs-bayarea');
  if (bLinear.includes('nbcs boston') || bLinear.includes('nbc sports boston')) return getChannelBySlug('nbcs-boston');
  if (/\bnesn\b/.test(bLinear)) return getChannelBySlug('nesn');
  if (bLinear.includes('rds 2') || bLinear.includes('rds2')) return getChannelBySlug('rds2');
  if (/\brds\b/.test(bLinear)) return getChannelBySlug('rds');
  if (bLinear.includes('tva sports 2')) return getChannelBySlug('tvasports2');
  if (bLinear.includes('tva sports')) return getChannelBySlug('tvasports');
  if (bLinear.includes('sportsnet east')) return getChannelBySlug('sn-east');
  if (bLinear.includes('sportsnet west')) return getChannelBySlug('sn-west');
  if (bLinear.includes('sportsnet one')) return getChannelBySlug('sportsnet1');
  if (bLinear.includes('sportsnet 360')) return getChannelBySlug('sportsnet360');
  if (bLinear.includes('sportsnet') || /\bsn\b/.test(bLinear)) return getChannelBySlug('sportsnet');
  if (bLinear.includes('tsn5') || bLinear.includes('tsn 5')) return getChannelBySlug('tsn5');
  if (bLinear.includes('tsn4') || bLinear.includes('tsn 4')) return getChannelBySlug('tsn4');
  if (bLinear.includes('tsn3') || bLinear.includes('tsn 3')) return getChannelBySlug('tsn3');
  if (bLinear.includes('tsn2') || bLinear.includes('tsn 2')) return getChannelBySlug('tsn2');
  if (/\btsn\b/.test(bLinear)) return getChannelBySlug('tsn1');
  if (/\byes\b/.test(bLinear)) return getChannelBySlug('yes');
  if (/\bmsg\b/.test(bLinear)) return getChannelBySlug('msg');
  if (/\babc\b/.test(bLinear)) return getChannelBySlug('abc');
  if (/\bcbs\b/.test(bLinear)) return getChannelBySlug('cbs');
  if (/\bnbc\b/.test(bLinear)) return getChannelBySlug('nbc');
  if (/\bfox\b/.test(bLinear)) return getChannelBySlug('fox');
  return defaultCh;
}

// Live Per-Game Sports Schedule Scraper (4-min cache + 2-min failure backoff + in-flight coalescing)
async function syncSportsGameSchedule() {
  const now = Date.now();
  const ttlMs = sportsScheduleCache.events.length > 0 ? 4 * 60 * 1000 : 2 * 60 * 1000;
  if (now - sportsScheduleCache.updatedAt < ttlMs) return sportsScheduleCache;

  return coalesceInFlight('sports-schedule', async () => {
    const startTs = Date.now();
    const jobs = [];
    jobs.push((async () => {
      const page = await fetchFromActiveMirror('/');
      if (!page || !page.text) return;
      const re = /data-title="([^"]+)"[\s\S]*?<div class="schedule__channels">([\s\S]*?)<\/div>/gi;
      const parsed = [];
      let redzone = null;
      let m;
      while ((m = re.exec(page.text)) !== null) {
        const rawTitle = m[1].replace(/&amp;/g, '&').replace(/\s+/g, ' ').trim();
        const lowerTitle = rawTitle.toLowerCase();
        let sport = null;
        if (/\bnfl\b/i.test(lowerTitle)) sport = 'NFL FOOTBALL';
        else if (/\bnba\b/i.test(lowerTitle) && !/g-league|gleague|wnba/i.test(lowerTitle)) sport = 'NBA BASKETBALL';
        else if (/\bnhl\b/i.test(lowerTitle)) sport = 'NHL HOCKEY';
        if (!sport) continue;

        const chHtml = m[2];
        const channels = [];
        const seenIds = new Set();
        const lre = /<a[^>]+href="[^"]*watch\.php\?id=(\d+)"[^>]*>([\s\S]*?)<\/a>/gi;
        let lm;
        while ((lm = lre.exec(chHtml)) !== null) {
          const id = lm[1].trim();
          const label = lm[2].replace(/<[^>]+>/g, '').replace(/&amp;/g, '&').replace(/\s+/g, ' ').trim();
          if (id && !seenIds.has(id)) {
            seenIds.add(id);
            channels.push({ id, label });
          }
        }
        if (!channels.length) continue;

        if (sport === 'NFL FOOTBALL' && /\bredzone\b/i.test(lowerTitle)) {
          redzone = { sport, rawTitle, lowerTitle, channels };
        } else {
          parsed.push({ sport, rawTitle, lowerTitle, channels });
        }
      }
      if (parsed.length > 0) {
        sportsScheduleCache.events = parsed;
        sportsScheduleCache.redzone = redzone;
      }
    })().catch(() => {}));

    // Also pull SportsOnline.st daily prog.txt as an independent backup per-game provider
    jobs.push((async () => {
      const ctrl = new AbortController();
      const t = setTimeout(() => ctrl.abort(), 3500);
      try {
        const r = await fetch('https://sportsonline.st/prog.txt', {
          signal: ctrl.signal,
          headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36' }
        });
        if (!r.ok) return;
        const txt = await readBoundedText(r, 1024 * 1024);
        const soEvents = [];
        for (const line of txt.split(/\r?\n/)) {
          if (!line.includes('|') || !/https?:\/\//.test(line)) continue;
          const [metaPart, urlPart] = line.split('|');
          const url = (urlPart || '').trim().match(/https?:\/\/\S+/)?.[0];
          if (!url) continue;
          const lower = (metaPart || '').toLowerCase();
          let sport = null;
          if (/\bnfl\b/.test(lower)) sport = 'NFL FOOTBALL';
          else if (/\bnba\b/.test(lower)) sport = 'NBA BASKETBALL';
          else if (/\bnhl\b/.test(lower)) sport = 'NHL HOCKEY';
          if (!sport) continue;
          soEvents.push({ sport, lowerTitle: lower, url });
        }
        if (soEvents.length > 0) sportsScheduleCache.sportsonline = soEvents;
      } finally {
        clearTimeout(t);
      }
    })().catch(() => {}));

    await Promise.all(jobs);
    sportsScheduleCache.updatedAt = startTs;
    return sportsScheduleCache;
  });
}

function getSportsTeamTokens(shortName, fullName) {
  const s = (shortName || '').toLowerCase().replace(/[^a-z0-9 ]/g, ' ').replace(/\s+/g, ' ').trim();
  const f = (fullName || '').toLowerCase().replace(/[^a-z0-9 ]/g, ' ').replace(/\s+/g, ' ').trim();
  const tokens = new Set([s, f].filter(Boolean));
  if (s.includes('trail blazers')) tokens.add('blazers');
  if (s.includes('76ers')) tokens.add('sixers');
  if (s.includes('timberwolves')) tokens.add('wolves');
  if (s.includes('maple leafs')) tokens.add('leafs');
  if (s.includes('blue jackets')) tokens.add('jackets');
  if (s.includes('golden knights')) tokens.add('knights');
  if (s.includes('red wings')) tokens.add('wings');
  if (s.includes('buccaneers')) tokens.add('bucs');
  if (s.includes('mavericks')) tokens.add('mavs');
  if (s.includes('cavaliers')) tokens.add('cavs');
  if (s.includes('49ers')) tokens.add('niners');
  const lastWord = s.split(' ').pop();
  if (lastWord && lastWord.length >= 4) tokens.add(lastWord);
  return [...tokens];
}

function matchSportsScheduleEvent(sport, awayShort, awayFull, homeShort, homeFull, scheduleEvents) {
  const awayToks = getSportsTeamTokens(awayShort, awayFull);
  const homeToks = getSportsTeamTokens(homeShort, homeFull);
  if (!awayToks.length || !homeToks.length) return null;
  return (scheduleEvents || []).find(ev => {
    if (ev.sport !== sport) return false;
    const t = ev.lowerTitle || '';
    return awayToks.some(tok => t.includes(tok)) && homeToks.some(tok => t.includes(tok));
  }) || null;
}

// Identify unrelated FAST News/Highlights streams that NEVER show live NFL/NBA/NHL games
function isFastNewsOrHighlightsHls(url = '', label = '') {
  const hay = `${url} ${label}`.toLowerCase();
  return (
    hay.includes('amagi.tv') ||
    hay.includes('cbsnews') ||
    hay.includes('abcnews') ||
    hay.includes('abc local') ||
    hay.includes('nbc news now') ||
    hay.includes('nbcnews') ||
    hay.includes('espntheocho') ||
    hay.includes('espn8 ocho') ||
    hay.includes('tsn_the_ocho') ||
    hay.includes('tsn the ocho') ||
    hay.includes('cbs sports hq') ||
    hay.includes('plu-5e9f2c05172a0f0007db4786') ||
    hay.includes('plu-5ced7d5df64be98e07ed47b6') ||
    hay.includes('nfl channel') ||
    hay.includes('nbc sports now') ||
    hay.includes('99993008') ||
    hay.includes('pontiscloud.com/live/gt/fox') ||
    hay.includes('fox 4 live') ||
    hay.includes('fox 13 live') ||
    hay.includes('cbs local 1080p') ||
    hay.includes('uplynk.com/channel/d1f868588ae5476dadaeff4501') ||
    hay.includes('/slate/')
  );
}

// Match a verified game broadcast label (e.g. "ESPN", "NBA TV", "FS1", "YES") ONLY to an exact-network, non-FAST Direct HLS simulcast
function findDirectSportsBroadcastHls(matchedSchedule, targetCh, hlsItems = [], hlsMap = {}, broadcastStr = '', isLive = true) {
  const collected = [];
  const seen = new Set();
  const addItems = (items, chName) => {
    for (const h of rankHlsItemsByHealth(items)) {
      if (!h?.url || h.exactNetwork !== true || seen.has(h.url) || isFastNewsOrHighlightsHls(h.url, h.label)) continue;
      seen.add(h.url);
      const baseLbl = h.label || `${chName} Direct HLS`;
      collected.push({ ...h, label: isLive ? baseLbl : `${baseLbl.replace(/\s*\(Direct HLS\)/i, '')} (Pre-Game HLS)` });
    }
  };
  // 1. Check national/regional broadcast channels explicitly carrying this live game in today's schedule
  if (matchedSchedule?.channels?.length) {
    for (const sc of matchedSchedule.channels) {
      const lbl = (sc.label || '').toLowerCase();
      if (/brazil|argentina|nl|deportes|espanol|latino/i.test(lbl)) continue;
      let slug = '';
      if (/^espn\s*2\b|^espn2\b/.test(lbl)) slug = 'espn2';
      else if (/^espn\s*u\b|^espnu\b/.test(lbl)) slug = 'espnu';
      else if (/^espn(\s+usa|\s+hd)?$/.test(lbl)) slug = 'espn';
      else if (/^nba\s*tv/.test(lbl)) slug = 'nbatv';
      else if (/^fs1\b|^fox sports 1/.test(lbl)) slug = 'fs1';
      else if (/^yes\b/.test(lbl)) slug = 'yes';
      else if (/^msg\b/.test(lbl)) slug = 'msg';
      if (slug) {
        const vch = getChannelBySlug(slug);
        if (vch) addItems(findMatchingHlsList(vch, hlsMap), vch.name);
      }
    }
  }
  // 2. Also check the ESPN-reported broadcast ONLY when the game's actual broadcast string explicitly names that network (never defaultCh fallbacks like Prime Video)
  const bLower = String(broadcastStr || '').toLowerCase();
  const bLinear = bLower.replace(/\bespn\s*\+|\bespn\s+plus\b/g, ' ');
  const explicitMatch =
    (targetCh?.slug === 'espn' && /\bespn\b/.test(bLinear) && !/\bespn\s*2\b|\bespn2\b|\bespn\s*u\b|\bespnu\b/.test(bLinear)) ||
    (targetCh?.slug === 'espn2' && /\bespn\s*2\b|\bespn2\b/.test(bLower)) ||
    (targetCh?.slug === 'espnu' && /\bespn\s*u\b|\bespnu\b/.test(bLower)) ||
    (targetCh?.slug === 'nbatv' && /\bnba\s*tv\b/.test(bLower)) ||
    (targetCh?.slug === 'fs1' && /\bfs1\b|\bfox sports 1\b/.test(bLower)) ||
    (targetCh?.slug === 'yes' && /\byes\b/.test(bLower)) ||
    (targetCh?.slug === 'msg' && /\bmsg\b/.test(bLower));
  if (explicitMatch) {
    addItems(hlsItems, targetCh.name);
  }
  return collected.slice(0, 2);
}

function scoreSportsChannel(ch) {
  const l = (ch.label || '').toLowerCase();
  if (/nfl sunday ticket|nba league pass|nhl gamecenter|nfl redzone/i.test(l)) {
    return Number(ch.id) < 1000 ? 100 : 92; // Primary dedicated feed first, secondary HD feed next
  }
  if (/^(cbs|fox|nbc|espn|abc|tnt|tbs|msg|yes|nesn|spectrum|nbcs|altitude|chicago sports|nhl network|nba tv|tsn|sportsnet)/i.test(l) && !/brazil|argentina|nl|deportes/i.test(l)) {
    return 85;
  }
  if (/sky sports|viaplay|5action|channel 5|bein sports english/i.test(l)) return 75;
  if (/rds|tva sports/i.test(l)) return 60;
  if (/event sd/i.test(l)) return 50;
  if (/backup stream/i.test(l)) return 40;
  return 10; // Foreign-language feeds kept low priority
}

// Build exact per-game links:
// 1. Exact-Network Direct HLS + Server-Extracted Ad-Free HLS (.m3u8) -> 2. SportsOnline Exact Match
// -> 3. Turnstile-Free Cast HD + Mirror HD Game Feeds -> 4. All Servers + Ad-Scrubbed Frame
function buildSportsGameLinks(matchedSchedule, targetCh, exactId, activeDomain, embedBase, hlsItems = [], sportsonlineMatch = null, hlsMap = {}, broadcastStr = '', isLive = true, cdnDir = null, cdnSportsMatch = null, matchoraMatch = null, ondemandMatch = null) {
  const primaryMirror = activeDomain || DL_MIRRORS[0];
  const links = [];
  const seenUrls = new Set();

  const pushLink = (obj) => {
    if (!obj || !obj.url || seenUrls.has(obj.url)) return;
    seenUrls.add(obj.url);
    links.push(obj);
  };

  // 1a. Exact broadcast network Ad-Free Direct HLS (wideiptv / cdnlivetv) FIRST when broadcastStr names this network
  const bLowerCheck = String(broadcastStr || '').toLowerCase();
  const broadcastExplicitlyMatches = targetCh && bLowerCheck && (
    bLowerCheck.includes(targetCh.name.toLowerCase()) ||
    (targetCh.aliases || []).some(a => a.length >= 3 && bLowerCheck.includes(a.toLowerCase()))
  );
  if (broadcastExplicitlyMatches && targetCh && !isMeteredOriginHost()) {
    const cdnCh = (!process.env.VERCEL && !process.env.RENDER) ? resolveCdnLiveMatchForChannel(targetCh.slug, cdnDir) : null;
    if (cdnCh) {
      const cleanUrl = `/api/clean-hls?p=cdn&n=${encodeURIComponent(cdnCh.name)}&c=${encodeURIComponent(cdnCh.code || '')}`;
      pushLink({
        label: `${targetCh.name} Clean HD (Direct HLS)`,
        url: cleanUrl,
        iframeUrl: `/api/hls-player?src=${encodeURIComponent(cleanUrl)}`,
        directUrl: cleanUrl,
        isHls: true,
        adFreeExtracted: true,
        sourceType: 'hls',
        gameSpecific: true
      });
    }
    const wSlug = WIDEIPTV_CHANNEL_SLUGS[targetCh.slug];
    if (wSlug) {
      const cleanUrl = `/api/clean-hls?p=wideiptv&slug=${encodeURIComponent(wSlug)}`;
      pushLink({
        label: `${targetCh.name} Ad-Free HD (Direct HLS)`,
        url: cleanUrl,
        iframeUrl: `/api/hls-player?src=${encodeURIComponent(cleanUrl)}`,
        directUrl: cleanUrl,
        isHls: true,
        adFreeExtracted: true,
        sourceType: 'hls',
        gameSpecific: true
      });
    }
  }

  // 1b. Prioritize genuine exact-network, non-FAST Ad-Free Direct HLS (.m3u8) feeds
  const directBroadcastHls = findDirectSportsBroadcastHls(matchedSchedule, targetCh, hlsItems, hlsMap, broadcastStr, isLive);
  directBroadcastHls.forEach((hlsItem, idx) => {
    const proxiedUrl = `/api/hls-proxy?url=${encodeURIComponent(hlsItem.url)}`;
    pushLink({
      label: hlsItem.label || `${targetCh.name} Direct HLS ${idx + 1}`,
      url: proxiedUrl,
      rawUrl: hlsItem.url,
      iframeUrl: `/api/hls-player?src=${encodeURIComponent(proxiedUrl)}`,
      directUrl: hlsItem.url,
      isHls: true,
      sourceType: 'hls',
      gameSpecific: true,
      health: hlsItem.health || { status: 'ready', latencyMs: null }
    });
  });

  // 1c. Exact game match from api.cdnlivetv.tv live sports events (local/residential deployments; Render datacenter IPs blocked by cdnlivetv player)
  if (!process.env.VERCEL && !process.env.RENDER && cdnSportsMatch && Array.isArray(cdnSportsMatch.channels)) {
    cdnSportsMatch.channels.slice(0, 2).forEach((ch) => {
      const cleanUrl = `/api/clean-hls?p=cdn&n=${encodeURIComponent(ch.name)}&c=${encodeURIComponent(ch.code || '')}`;
      pushLink({
        label: `${ch.name} Ad-Free HD (Direct HLS)`,
        url: cleanUrl,
        iframeUrl: `/api/hls-player?src=${encodeURIComponent(cleanUrl)}`,
        directUrl: cleanUrl,
        isHls: true,
        adFreeExtracted: true,
        sourceType: 'hls',
        gameSpecific: true
      });
    });
  }

  if (matchedSchedule && matchedSchedule.channels && matchedSchedule.channels.length > 0) {
    const sorted = [...matchedSchedule.channels].sort((a, b) => scoreSportsChannel(b) - scoreSportsChannel(a));
    // Prefer English/dedicated game feeds; fall back to top available if none scored >= 40
    const englishFeeds = sorted.filter(c => scoreSportsChannel(c) >= 40);
    const chosen = (englishFeeds.length > 0 ? englishFeeds : sorted).slice(0, 4);
    const primaryGameCh = chosen[0];

    // 1d. Dynamic on-demand ad-free HLS extraction from the primary game feed ID (local/residential deployments)
    if (!process.env.VERCEL && !process.env.RENDER && primaryGameCh?.id && links.length === 0) {
      const autoCleanUrl = `/api/clean-hls?p=dl&id=${encodeURIComponent(primaryGameCh.id)}`;
      pushLink({
        label: `${primaryGameCh.label} Ad-Free HD (Auto-HLS)`,
        url: autoCleanUrl,
        iframeUrl: `/api/hls-player?src=${encodeURIComponent(autoCleanUrl)}`,
        directUrl: autoCleanUrl,
        isHls: true,
        adFreeExtracted: true,
        sourceType: 'hls',
        gameSpecific: true
      });
    }

    // 1d-bis. OnDemand.st Live Sports Feeds (1080p DAMITV HLS embeds matched by ESPN ID or teams)
    if (ondemandMatch) {
      const odSources = Array.isArray(ondemandMatch.sources) && ondemandMatch.sources.length
        ? [...ondemandMatch.sources].sort((a, b) => ((b.hd ? 1 : 0) - (a.hd ? 1 : 0)))
        : (ondemandMatch.embed ? [{ name: 'Server 1', embed: ondemandMatch.embed, hd: 1 }] : []);
      for (const os of odSources.slice(0, 4)) {
        if (!os?.embed) continue;
        pushLink({
          label: `OnDemand ${os.hd ? 'HD' : 'SD'} (${String(os.name || 'Live').slice(0, 24)})`,
          url: os.embed,
          iframeUrl: os.embed,
          directUrl: os.embed,
          domainGroup: 'ondemand',
          sourceType: 'embed',
          gameSpecific: true
        });
      }
    }

    // 1e. Matchora Live Sports Backup Feeds (playing & non-dead embeds; works even when DaddyLive embeds fail)
    if (matchoraMatch && Array.isArray(matchoraMatch.channels)) {
      const activeMatchora = matchoraMatch.channels
        .filter(mc => mc && mc.embed_url && !mc.dead && mc.playing !== false)
        .sort((a, b) => ((b.lang === 'English' ? 1 : 0) - (a.lang === 'English' ? 1 : 0)) || ((b.watching || 0) - (a.watching || 0)))
        .slice(0, 3);
      for (const mc of activeMatchora) {
        pushLink({
          label: `Matchora HD (${String(mc.name || 'Live').slice(0, 28)})`,
          url: mc.embed_url,
          iframeUrl: mc.embed_url,
          directUrl: mc.embed_url,
          domainGroup: 'matchora',
          sourceType: 'embed',
          gameSpecific: true
        });
      }
    }

    // 2. Independent SportsOnline.st exact match stream (Turnstile-free!)
    if (sportsonlineMatch?.url) {
      pushLink({
        label: 'SportsOnline HD',
        url: sportsonlineMatch.url,
        iframeUrl: sportsonlineMatch.url,
        directUrl: sportsonlineMatch.url,
        domainGroup: 'sportsonline',
        sourceType: 'embed',
        gameSpecific: true
      });
    }

    // 4. Turnstile-free /cast/ (waterera) primary per-game feeds FIRST, followed by /stream/ mirrors
    const labelCounts = {};
    chosen.forEach((ch) => {
      labelCounts[ch.label] = (labelCounts[ch.label] || 0) + 1;
      const suffix = labelCounts[ch.label] > 1 ? ` ${labelCounts[ch.label]}` : '';
      const castUrl = `${primaryMirror}/cast/stream-${ch.id}.php`;
      const streamUrl = `${primaryMirror}/stream/stream-${ch.id}.php`;
      const watchUrl = `${primaryMirror}/watch.php?id=${ch.id}`;
      pushLink({
        label: `${ch.label}${suffix} (Cast HD)`,
        url: castUrl,
        iframeUrl: castUrl,
        directUrl: castUrl,
        domainGroup: 'daddylive',
        sourceType: 'embed',
        gameSpecific: true,
        streamId: ch.id,
        fallbackDomains: [castUrl, streamUrl, watchUrl]
      });
    });

    chosen.slice(0, 2).forEach((ch) => {
      const streamUrl = `${primaryMirror}/stream/stream-${ch.id}.php`;
      const watchUrl = `${primaryMirror}/watch.php?id=${ch.id}`;
      pushLink({
        label: `${ch.label} (Mirror HD)`,
        url: streamUrl,
        iframeUrl: streamUrl,
        directUrl: streamUrl,
        domainGroup: 'daddylive',
        sourceType: 'embed',
        gameSpecific: true,
        streamId: ch.id,
        fallbackDomains: [streamUrl, watchUrl]
      });
    });

    // 5. Multi-tab Watch Page (All 7 Player Backends) + Ad-Scrubbed Frame for the primary exact game ID
    const primaryWatchUrl = `${primaryMirror}/watch.php?id=${primaryGameCh.id}`;
    pushLink({
      label: `All Servers (#${primaryGameCh.id})`,
      url: primaryWatchUrl,
      iframeUrl: primaryWatchUrl,
      directUrl: primaryWatchUrl,
      domainGroup: 'daddylive',
      sourceType: 'embed',
      gameSpecific: true
    });
    pushLink({
      label: 'Ad-Scrubbed Frame',
      url: `/api/stream-frame?url=${encodeURIComponent(primaryWatchUrl)}`,
      iframeUrl: `/api/stream-frame?url=${encodeURIComponent(primaryWatchUrl)}`,
      directUrl: primaryWatchUrl,
      isProxy: true,
      sourceType: 'scrubbed',
      gameSpecific: true
    });

    return { links, verifiedFeed: directBroadcastHls[0]?.label || primaryGameCh.label, matchVerified: true };
  }

  // Exact match on SportsOnline.st even when not yet listed on thedaddy.li (e.g. Prime Video / Thursday Night Football!)
  if (sportsonlineMatch?.url) {
    pushLink({
      label: 'SportsOnline HD (Exact Game)',
      url: sportsonlineMatch.url,
      iframeUrl: sportsonlineMatch.url,
      directUrl: sportsonlineMatch.url,
      domainGroup: 'sportsonline',
      sourceType: 'embed',
      gameSpecific: true
    });
    return { links, verifiedFeed: 'SportsOnline HD', matchVerified: true };
  }

  // Upcoming game not yet on today's schedule: ONLY attach targetCh live feeds when broadcastStr explicitly names that network
  const bLower = String(broadcastStr || '').toLowerCase();
  const isStreamingExclusive = /\b(prime video|amazon prime|peacock|apple tv|espn\+|paramount\+|dazn|league pass)\b/i.test(bLower);
  const dlCast = `${primaryMirror}/cast/stream-${exactId}.php`;
  const dlStream = `${primaryMirror}/stream/stream-${exactId}.php`;
  const dlWatch = `${primaryMirror}/watch.php?id=${exactId}`;

  pushLink({
    label: isStreamingExclusive ? `${broadcastStr || 'Game'} Feed (Pre-Game)` : `${targetCh.name} Cast HD`,
    url: dlCast,
    iframeUrl: dlCast,
    directUrl: dlCast,
    domainGroup: 'daddylive',
    sourceType: 'embed',
    fallbackDomains: [dlCast, dlStream, dlWatch]
  });

  pushLink({
    label: `${targetCh.name} Mirror HD`,
    url: dlStream,
    iframeUrl: dlStream,
    directUrl: dlStream,
    domainGroup: 'daddylive',
    sourceType: 'embed',
    fallbackDomains: [dlStream, dlWatch]
  });

  pushLink({
    label: `${targetCh.name} All Servers`,
    url: dlWatch,
    iframeUrl: dlWatch,
    directUrl: dlWatch,
    domainGroup: 'daddylive',
    sourceType: 'embed'
  });

  pushLink({
    label: 'Ad-Scrubbed Frame',
    url: `/api/stream-frame?url=${encodeURIComponent(dlWatch)}`,
    iframeUrl: `/api/stream-frame?url=${encodeURIComponent(dlWatch)}`,
    directUrl: dlWatch,
    isProxy: true,
    sourceType: 'scrubbed'
  });

  return { links, verifiedFeed: directBroadcastHls[0]?.label || (isStreamingExclusive ? `${broadcastStr} (Pre-Game)` : targetCh.name), matchVerified: false };
}

// Shared cached ESPN Major Sports scoreboards (30s TTL + in-flight coalescing shared by /api/sports & /api/epg)
const ESPN_LEAGUE_CONFIGS = [
  { sport: 'NBA BASKETBALL', code: 'nba', url: 'https://site.web.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard', defaultSlug: 'nbatv', leagueLogo: 'https://a.espncdn.com/i/teamlogos/leagues/500/nba.png' },
  { sport: 'NHL HOCKEY', code: 'nhl', url: 'https://site.web.api.espn.com/apis/site/v2/sports/hockey/nhl/scoreboard', defaultSlug: 'tsn1', leagueLogo: 'https://a.espncdn.com/i/teamlogos/leagues/500/nhl.png' },
  { sport: 'NFL FOOTBALL', code: 'nfl', url: 'https://site.web.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard', defaultSlug: 'espn', leagueLogo: 'https://a.espncdn.com/i/teamlogos/leagues/500/nfl.png' },
  { sport: 'MLB BASEBALL', code: 'mlb', url: 'https://site.web.api.espn.com/apis/site/v2/sports/baseball/mlb/scoreboard', defaultSlug: 'espn', leagueLogo: 'https://a.espncdn.com/i/teamlogos/leagues/500/mlb.png' },
  { sport: 'NCAA BASKETBALL', code: 'ncaa', url: 'https://site.web.api.espn.com/apis/site/v2/sports/basketball/mens-college-basketball/scoreboard', defaultSlug: 'espn2', leagueLogo: 'https://a.espncdn.com/redesign/assets/img/icons/NCAASports_MensBasketball.png' },
  { sport: 'NCAA FOOTBALL', code: 'ncaa', url: 'https://site.web.api.espn.com/apis/site/v2/sports/football/college-football/scoreboard', defaultSlug: 'espn', leagueLogo: 'https://a.espncdn.com/redesign/assets/img/icons/NCAASports_Football.png' },
  { sport: 'PREMIER LEAGUE', code: 'soccer', url: 'https://site.web.api.espn.com/apis/site/v2/sports/soccer/eng.1/scoreboard', defaultSlug: 'espn', leagueLogo: 'https://a.espncdn.com/i/leaguelogos/soccer/500/23.png' },
  { sport: 'CHAMPIONS LEAGUE', code: 'soccer', url: 'https://site.web.api.espn.com/apis/site/v2/sports/soccer/uefa.champions/scoreboard', defaultSlug: 'espn', leagueLogo: 'https://a.espncdn.com/i/leaguelogos/soccer/500/2.png' },
  { sport: 'MLS SOCCER', code: 'mls', url: 'https://site.web.api.espn.com/apis/site/v2/sports/soccer/usa.1/scoreboard', defaultSlug: 'espn', leagueLogo: 'https://a.espncdn.com/i/teamlogos/leagues/500/mls.png' },
  { sport: 'UFC MMA', code: 'ufc', url: 'https://site.web.api.espn.com/apis/site/v2/sports/mma/ufc/scoreboard', defaultSlug: 'espn', leagueLogo: 'https://a.espncdn.com/i/teamlogos/leagues/500/ufc.png' }
];
let espnScoreboardsCache = { updatedAt: 0, leagues: [] };

async function fetchEspnScoreboards() {
  const now = Date.now();
  if (now - espnScoreboardsCache.updatedAt < 30 * 1000 && espnScoreboardsCache.leagues.length > 0) {
    return espnScoreboardsCache.leagues;
  }
  return coalesceInFlight('espn-scoreboards', async () => {
    const results = await Promise.all(ESPN_LEAGUE_CONFIGS.map(async (lg) => {
      let data = await fetchJsonWithRetry(lg.url, { timeoutMs: 4500, retries: 0 });
      if (!Array.isArray(data?.events)) {
        data = await fetchJsonWithRetry(lg.url.replace('site.web.api.espn.com', 'site.api.espn.com'), { timeoutMs: 3500, retries: 0 });
      }
      return { ...lg, events: Array.isArray(data?.events) ? data.events : [] };
    }));
    espnScoreboardsCache = { updatedAt: Date.now(), leagues: results };
    return results;
  });
}

let sportsResponseCache = { updatedAt: 0, events: [], staleEvents: [] };
const SPORTS_CACHE_TTL_MS = 45 * 1000;

app.get('/api/sports', async (req, res) => {
  setApiCacheControl(res, 'public, max-age=30, s-maxage=60, stale-while-revalidate=300', 30);
  const now = Date.now();
  if (sportsResponseCache.events.length > 0 && (now - sportsResponseCache.updatedAt) < SPORTS_CACHE_TTL_MS) {
    return res.json({ events: sportsResponseCache.events });
  }

  let redisStaleEvents = [];
  const rawRedisSports = await withDeadline(upstashRedisCmd(['GET', 'sports-cache-v1']), null, 700);
  if (typeof rawRedisSports === 'string' && rawRedisSports) {
    try {
      const parsed = JSON.parse(rawRedisSports);
      if (Array.isArray(parsed?.events) && parsed.events.length > 0) {
        if ((now - Number(parsed.updatedAt || 0)) < SPORTS_CACHE_TTL_MS) {
          sportsResponseCache = { updatedAt: Number(parsed.updatedAt || now), events: parsed.events, staleEvents: parsed.events };
          return res.json({ events: parsed.events });
        }
        redisStaleEvents = parsed.events;
      }
    } catch (_) {}
  }

  const events = await coalesceInFlight('api:sports:build', async () => {
    await withDeadline(sourceHealthMgr.hydrateFromRedis(), 0, 700);
    const [{ map, activeDomain }, hlsMap, sportsSched, espnLeagues, cdnDir, cdnSports, matchoraLive, ondemandData] = await Promise.all([
      withDeadline(syncLiveDirectory(), { map: liveDirectoryCache.map || {}, activeDomain: liveDirectoryCache.activeDomain || DL_MIRRORS[0] }, 5000),
      withDeadline(syncFamelackHls(), famelackHlsCache.streams || {}, 5000),
      withDeadline(syncSportsGameSchedule(), sportsScheduleCache, 5000),
      withDeadline(fetchEspnScoreboards(), espnScoreboardsCache.leagues || [], 9500),
      withDeadline(syncCdnLiveDirectory(), cdnLiveDirCache, 5000),
      withDeadline(syncCdnLiveSports(), cdnLiveSportsCache.events || [], 5000),
      withDeadline(syncMatchoraLive(), matchoraLiveCache.events || [], 4500),
      withDeadline(syncOndemandStreams(), ondemandStreamsCache, 4500)
    ]);

  const espnCh = getChannelBySlug('espn');
  const tntCh = getChannelBySlug('tnt');
  const nbaCh = getChannelBySlug('nbatv');
  const tsnCh = getChannelBySlug('tsn1');
  const redzoneCh = getChannelBySlug('nflredzone') || espnCh;
  const liveEvents = [];

  for (const lg of espnLeagues) {
    const defaultCh = getChannelBySlug(lg.defaultSlug) || espnCh;
    const leagueCode = lg.code || (lg.sport === 'NBA BASKETBALL' ? 'nba' : lg.sport === 'NHL HOCKEY' ? 'nhl' : 'nfl');
    const leagueLogo = lg.leagueLogo || `https://a.espncdn.com/i/teamlogos/leagues/500/${leagueCode}.png`;
    for (const ev of lg.events || []) {
      const comp = ev.competitions?.[0];
      if (!comp) continue;
      const statusState = ev.status?.type?.state || 'pre';
      const isFinal = statusState === 'post';

      const away = comp.competitors?.find(c => c.homeAway === 'away');
      const home = comp.competitors?.find(c => c.homeAway === 'home');
      const awayName = away?.team?.shortDisplayName || away?.team?.abbreviation || 'Away';
      const homeName = home?.team?.shortDisplayName || home?.team?.abbreviation || 'Home';
      const awayFull = away?.team?.displayName || awayName;
      const homeFull = home?.team?.displayName || homeName;
      const awayScore = away?.score || '0';
      const homeScore = home?.score || '0';
      const broadcastNames = (comp.broadcasts || []).flatMap(b => b.names || []);
      const broadcast = broadcastNames[0] || defaultCh.name;

      const targetCh = resolveBroadcastChannel(broadcastNames.join(' '), defaultCh);
      const exactId = resolveExactChannelId(targetCh, map);
      const hlsItems = findMatchingHlsList(targetCh, hlsMap);
      const matchedSched = matchSportsScheduleEvent(lg.sport, awayName, awayFull, homeName, homeFull, sportsSched.events);
      const soMatch = matchSportsScheduleEvent(lg.sport, awayName, awayFull, homeName, homeFull, sportsSched.sportsonline);
      const cdnEvMatch = matchCdnLiveSportsEvent(awayName, awayFull, homeName, homeFull, cdnSports);
      const matchoraEvMatch = matchMatchoraSportsEvent(awayName, awayFull, homeName, homeFull, matchoraLive);
      const ondemandEvMatch = matchOndemandSportsEvent(ev.id, awayName, awayFull, homeName, homeFull, ondemandData?.events || []);
      const gameStreamInfo = buildSportsGameLinks(
        matchedSched,
        targetCh,
        exactId,
        activeDomain,
        sportsSched.embedBase,
        hlsItems,
        soMatch,
        hlsMap,
        broadcastNames.join(' '),
        statusState === 'in',
        cdnDir,
        cdnEvMatch,
        matchoraEvMatch,
        ondemandEvMatch
      );

      const periodNum = Number(ev.status?.period || 0);
      const shortDetail = ev.status?.type?.shortDetail || 'Today';
      const aScoreNum = Number(awayScore) || 0;
      const hScoreNum = Number(homeScore) || 0;
      const scoreDiff = Math.abs(aScoreNum - hScoreNum);
      const isOvertime = statusState === 'in' && (
        (lg.sport === 'NHL HOCKEY' && periodNum >= 4) ||
        (lg.sport !== 'NHL HOCKEY' && periodNum >= 5) ||
        /\bOT\b|overtime|shootout/i.test(shortDetail)
      );
      const isCloseLate = statusState === 'in' && (
        isOvertime ||
        (lg.sport === 'NBA BASKETBALL' && periodNum >= 4 && scoreDiff <= 3) ||
        (lg.sport === 'NFL FOOTBALL' && periodNum >= 4 && scoreDiff <= 8) ||
        (lg.sport === 'NHL HOCKEY' && periodNum >= 3 && scoreDiff <= 1)
      );

      const cleanHex = (c, fb) => {
        const s = String(c || '').replace(/^#/, '').trim();
        return /^[0-9a-f]{6}$/i.test(s) ? `#${s.toLowerCase()}` : fb;
      };
      const awayLead = away?.leaders?.[0]?.leaders?.[0] || null;
      const homeLead = home?.leaders?.[0]?.leaders?.[0] || null;
      const replayQuery = `${awayFull} vs ${homeFull} ${leagueCode.toUpperCase()} full game highlights`;
      const replayUrl = `https://www.youtube.com/results?search_query=${encodeURIComponent(replayQuery)}`;
      const espnRecapUrl = `https://www.espn.com/${leagueCode}/game/_/gameId/${encodeURIComponent(String(ev.id || ''))}`;

      liveEvents.push({
        id: String(ev.id),
        state: statusState,
        isLive: statusState === 'in',
        isFinal,
        startTimeIso: ev.date || '',
        leagueLogo,
        replayUrl,
        espnRecapUrl,
        period: periodNum,
        displayClock: ev.status?.displayClock || '',
        awayTeam: awayName,
        homeTeam: homeName,
        awayFull,
        homeFull,
        awayAbbr: away?.team?.abbreviation || awayName.slice(0, 3).toUpperCase(),
        homeAbbr: home?.team?.abbreviation || homeName.slice(0, 3).toUpperCase(),
        awayLogo: away?.team?.logo || '',
        homeLogo: home?.team?.logo || '',
        awayColor: cleanHex(away?.team?.color, '#1d4ed8'),
        homeColor: cleanHex(home?.team?.color, '#0f766e'),
        awayHeadshot: awayLead?.athlete?.headshot || '',
        homeHeadshot: homeLead?.athlete?.headshot || '',
        awayLeaderName: awayLead?.athlete?.shortName || '',
        homeLeaderName: homeLead?.athlete?.shortName || '',
        awayLeaderStat: awayLead?.displayValue || '',
        homeLeaderStat: homeLead?.displayValue || '',
        awayRecord: away?.records?.[0]?.summary || '',
        homeRecord: home?.records?.[0]?.summary || '',
        awayLinescores: Array.isArray(away?.linescores) ? away.linescores.map(l => Number(l.value ?? l.displayValue ?? 0)) : [],
        homeLinescores: Array.isArray(home?.linescores) ? home.linescores.map(l => Number(l.value ?? l.displayValue ?? 0)) : [],
        venue: comp.venue?.fullName || '',
        awayScore: aScoreNum,
        homeScore: hScoreNum,
        scoreDiff,
        isOvertime,
        isCloseLate,
        sport: lg.sport,
        network: broadcast,
        channelSlug: targetCh.slug,
        matchVerified: gameStreamInfo.matchVerified,
        verifiedFeed: gameStreamInfo.verifiedFeed,
        time: shortDetail,
        title: `${awayName} @ ${homeName}`,
        score: (statusState === 'in' || isFinal) ? `${away?.team?.abbreviation} ${awayScore} - ${homeScore} ${home?.team?.abbreviation}` : shortDetail,
        links: gameStreamInfo.links
      });
    }
  }

  // Include live NFL RedZone whip-around coverage whenever it is on today's live sports schedule
  if (sportsSched.redzone && sportsSched.redzone.channels.length > 0) {
    const anyLiveNfl = liveEvents.some(e => e.sport === 'NFL FOOTBALL' && e.isLive);
    const rzStreamInfo = buildSportsGameLinks(
      sportsSched.redzone,
      redzoneCh,
      resolveExactChannelId(redzoneCh, map) || '667',
      activeDomain,
      sportsSched.embedBase,
      []
    );
    liveEvents.unshift({
      id: 'nfl-redzone',
      state: anyLiveNfl ? 'in' : 'pre',
      isLive: anyLiveNfl,
      period: 0,
      displayClock: '',
      awayTeam: 'NFL RedZone',
      homeTeam: 'Every Touchdown Live',
      awayAbbr: 'RZ',
      homeAbbr: 'NFL',
      awayLogo: 'https://a.espncdn.com/i/teamlogos/leagues/500/nfl.png',
      homeLogo: 'https://a.espncdn.com/i/teamlogos/leagues/500/nfl.png',
      awayColor: '#991b1b',
      homeColor: '#1e3a8a',
      awayRecord: '7 Hours',
      homeRecord: 'Commercial-Free',
      awayLinescores: [],
      homeLinescores: [],
      venue: 'NFL RedZone Whip-Around',
      awayScore: 0,
      homeScore: 0,
      scoreDiff: 0,
      isOvertime: false,
      isCloseLate: false,
      sport: 'NFL FOOTBALL',
      network: 'NFL RedZone',
      channelSlug: 'nflredzone',
      matchVerified: true,
      verifiedFeed: 'NFL RedZone',
      time: anyLiveNfl ? 'LIVE • Whip-Around' : 'Sunday 1:00 PM ET',
      title: 'NFL RedZone — Live Whip-Around',
      score: anyLiveNfl ? 'LIVE • REDZONE' : 'NFL REDZONE',
      links: rzStreamInfo.links
    });
  }

  const stateRank = (e) => (e.isLive ? 0 : e.isFinal ? 2 : 1);
  liveEvents.sort((a, b) => stateRank(a) - stateRank(b));

    if (liveEvents.length > 0) {
      sportsResponseCache = { updatedAt: Date.now(), events: liveEvents, staleEvents: liveEvents };
      await upstashRedisCmd(['SET', 'sports-cache-v1', JSON.stringify({ updatedAt: Date.now(), events: liveEvents }), 'EX', 300]).catch(() => null);
      return liveEvents;
    }
    return sportsResponseCache.staleEvents.length > 0
      ? sportsResponseCache.staleEvents
      : (redisStaleEvents.length > 0 ? redisStaleEvents : []);
  });

  return res.json({ events });
});

// Verified TV Show Seeds with 100% live-verified TVMaze, TMDB, IMDb, and Trailer IDs (zero 429 drops, zero wrong-show matches)
const SHOW_SEEDS = [
  { query: 'The Game', year: 2006, mazeId: 333, tmdbId: '211', imdbId: 'tt0772137', network: 'BET', country: 'USA' },
  { query: 'The Game', year: 2021, mazeId: 59231, tmdbId: '138233', imdbId: 'tt4057998', network: 'Paramount+', country: 'USA' },
  { query: 'Abbott Elementary', year: 2021, mazeId: 55350, tmdbId: '125935', imdbId: 'tt14218830', network: 'ABC', country: 'USA', trailerId: 'l4lP8roLz3I' },
  { query: 'Power Book II: Ghost', year: 2020, mazeId: 43170, tmdbId: '97890', imdbId: 'tt10732104', network: 'STARZ', country: 'USA', trailerId: '66vDSStg8GA' },
  { query: 'Snowfall', year: 2017, mazeId: 2415, tmdbId: '71694', imdbId: 'tt6439752', network: 'FX', country: 'USA', trailerId: '0yCoLNmhJWM' },
  { query: 'The Rookie', year: 2018, mazeId: 32938, tmdbId: '79744', imdbId: 'tt7587890', network: 'ABC', country: 'USA' },
  { query: 'Ted Lasso', year: 2020, mazeId: 44458, tmdbId: '97546', imdbId: 'tt10986410', network: 'Apple TV+', country: 'UK', trailerId: '3u7EIiohs6U' },
  { query: 'Dexter', year: 2006, mazeId: 161, tmdbId: '1405', imdbId: 'tt0773262', network: 'HBO', country: 'USA' },
  { query: 'Breaking Bad', year: 2008, mazeId: 169, tmdbId: '1396', imdbId: 'tt0903747', network: 'AMC', country: 'USA', trailerId: 'HhesaQXLuRY' },
  { query: 'Bel-Air', year: 2022, mazeId: 50270, tmdbId: '107365', imdbId: 'tt12878838', network: 'Peacock', country: 'USA' },
  { query: 'S.W.A.T.', year: 2017, mazeId: 21532, tmdbId: '71790', imdbId: 'tt6111130', network: 'CBS', country: 'USA' },
  { query: 'The Office', year: 2005, mazeId: 526, tmdbId: '2316', imdbId: 'tt0386676', network: 'NBC', country: 'USA' },
  { query: 'Insecure', year: 2016, mazeId: 5967, tmdbId: '67883', imdbId: 'tt5024912', network: 'HBO', country: 'USA' },
  { query: 'Atlanta', year: 2016, mazeId: 6508, tmdbId: '65495', imdbId: 'tt4288182', network: 'FX', country: 'USA' },
  { query: 'The Fresh Prince of Bel-Air', year: 1990, mazeId: 582, tmdbId: '1892', imdbId: 'tt0098800', network: 'NBC', country: 'USA' },
  { query: 'Power', year: 2014, mazeId: 299, tmdbId: '54650', imdbId: 'tt3281796', network: 'STARZ', country: 'USA', trailerId: 'w7fuOkF74Zw' },
  { query: 'Power Book III: Raising Kanan', year: 2021, mazeId: 46211, tmdbId: '124394', imdbId: 'tt11761176', network: 'STARZ', country: 'USA' },
  { query: 'Power Book IV: Force', year: 2022, mazeId: 46213, tmdbId: '119845', imdbId: 'tt11761194', network: 'STARZ', country: 'USA' },
  { query: 'The Chi', year: 2018, mazeId: 24371, tmdbId: '72071', imdbId: 'tt6294706', network: 'Showtime', country: 'USA' },
  { query: 'BMF', year: 2021, mazeId: 53266, tmdbId: '101591', imdbId: 'tt3850598', network: 'STARZ', country: 'USA' },
  { query: 'Top Boy', year: 2011, mazeId: 1770, tmdbId: '41889', imdbId: 'tt1830379', network: 'Netflix', country: 'UK' },
  { query: 'Yellowstone', year: 2018, mazeId: 27848, tmdbId: '73586', imdbId: 'tt4236770', network: 'CBS', country: 'USA' },
  { query: 'The Bear', year: 2022, mazeId: 54198, tmdbId: '136315', imdbId: 'tt14452776', network: 'FX', country: 'USA', trailerId: 'y-cqqAJIXhs' },
  { query: 'Severance', year: 2022, mazeId: 44933, tmdbId: '95396', imdbId: 'tt11280740', network: 'Apple TV+', country: 'USA', trailerId: 'xEQP4VVuyrY' },
  { query: 'Tulsa King', year: 2022, mazeId: 59344, tmdbId: '153312', imdbId: 'tt16358384', network: 'Paramount+', country: 'USA' },
  { query: 'Mayor of Kingstown', year: 2021, mazeId: 45840, tmdbId: '97951', imdbId: 'tt11712058', network: 'Paramount+', country: 'USA' }
];

const VERIFIED_MOVIES = [
  { id: '533535', tmdbId: '533535', imdbId: 'tt6263850', type: 'movie', title: 'Deadpool & Wolverine', year: 2024, rating: '84%', ageRating: 'R', genres: ['Action', 'Comedy', 'Sci-Fi'], country: 'USA', network: 'Disney+', cast: ['Ryan Reynolds', 'Hugh Jackman', 'Emma Corrin'], creator: 'Shawn Levy', trailerId: '73_1biulkYk', poster: 'https://image.tmdb.org/t/p/w500/8cdWjvZQUExUUTzyp4t6EDMubfO.jpg', backdrop: 'https://image.tmdb.org/t/p/original/yDHYTfA3R0jFYba16jBB1ef8oIt.jpg', desc: 'A listless Wade Wilson toils away in civilian life with his days as the morally flexible mercenary, Deadpool, behind him.' },
  { id: '912649', tmdbId: '912649', imdbId: 'tt16366836', type: 'movie', title: 'Venom: The Last Dance', year: 2024, rating: '79%', ageRating: 'PG-13', genres: ['Action', 'Sci-Fi'], country: 'USA', network: 'Netflix', cast: ['Tom Hardy', 'Chiwetel Ejiofor', 'Juno Temple'], creator: 'Kelly Marcel', trailerId: '__2bjWbetsA', poster: 'https://image.tmdb.org/t/p/w500/aosm8NMQ3UyoBVpSxyimorCQykC.jpg', backdrop: 'https://image.tmdb.org/t/p/original/3V4kLQg0kSqPLctI5ziYWabAZYF.jpg', desc: 'Eddie and Venom are on the run. Hunted by both of their worlds and with the net closing in, the duo are forced into a devastating decision.' },
  { id: '558449', tmdbId: '558449', imdbId: 'tt9218128', type: 'movie', title: 'Gladiator II', year: 2024, rating: '82%', ageRating: 'R', genres: ['Action', 'Drama'], country: 'USA', network: 'AMC', cast: ['Paul Mescal', 'Denzel Washington', 'Pedro Pascal'], creator: 'Ridley Scott', trailerId: '4rgYUipGJNo', poster: 'https://image.tmdb.org/t/p/w500/2cxhvwyEwRlysAmRH4iodkvo0z5.jpg', backdrop: 'https://image.tmdb.org/t/p/original/euYIwmwkmz95mnXvufEmbL6ovhZ.jpg', desc: 'Years after witnessing the death of the revered hero Maximus at the hands of his uncle, Lucius is forced to enter the Colosseum.' },
  { id: '762441', tmdbId: '762441', imdbId: 'tt13433802', type: 'movie', title: 'A Quiet Place: Day One', year: 2024, rating: '80%', ageRating: 'PG-13', genres: ['Horror', 'Sci-Fi'], country: 'USA', network: 'Netflix', cast: ['Lupita Nyong\'o', 'Joseph Quinn', 'Djimon Hounsou'], creator: 'Michael Sarnoski', poster: 'https://image.tmdb.org/t/p/w500/hU42CRk14JuPEdqZG3AWmagiPAP.jpg', backdrop: 'https://image.tmdb.org/t/p/original/2RVcJbWFmICRDsVxRI8F5xRmRsK.jpg', desc: 'As New York City is invaded by alien creatures who hunt by sound, a woman named Sam fights to survive with her cat.' },
  { id: '519182', tmdbId: '519182', imdbId: 'tt7510222', type: 'movie', title: 'Despicable Me 4', year: 2024, rating: '81%', ageRating: 'PG', genres: ['Comedy', 'Action'], country: 'USA', network: 'Peacock', cast: ['Steve Carell', 'Kristen Wiig', 'Will Ferrell'], creator: 'Chris Renaud', poster: 'https://image.tmdb.org/t/p/w500/wWba3TaojhK7NdycRhoQpsG0FaH.jpg', backdrop: 'https://image.tmdb.org/t/p/original/lgkPzcOSnTvjeMnuFzozRO5HHw1.jpg', desc: 'Gru and Lucy and their girls welcome a new member to the Gru family, Gru Jr., who is intent on tormenting his dad.' },
  { id: '1022789', tmdbId: '1022789', imdbId: 'tt22022452', type: 'movie', title: 'Inside Out 2', year: 2024, rating: '89%', ageRating: 'PG', genres: ['Comedy', 'Drama'], country: 'USA', network: 'Disney+', cast: ['Amy Poehler', 'Maya Hawke', 'Kensington Tallman'], creator: 'Kelsey Mann', trailerId: 'LEjhY15eCx0', poster: 'https://image.tmdb.org/t/p/w500/vpnVM9B6NMmQpWeZvzLvDESb2QY.jpg', backdrop: 'https://image.tmdb.org/t/p/original/xg27NrXi7VXCGUr7MG75UqLl6Vg.jpg', desc: 'Teenager Riley’s mind headquarters is undergoing a sudden demolition to make room for something entirely unexpected: new Emotions!' },
  { id: '573435', tmdbId: '573435', imdbId: 'tt4919268', type: 'movie', title: 'Bad Boys: Ride or Die', year: 2024, rating: '83%', ageRating: 'R', genres: ['Action', 'Comedy', 'Crime'], country: 'USA', network: 'Netflix', cast: ['Will Smith', 'Martin Lawrence', 'Vanessa Hudgens'], creator: 'Adil El Arbi', poster: 'https://image.tmdb.org/t/p/w500/oGythE98MYleE6mZlGs5oBGkux1.jpg', backdrop: 'https://images.metahub.space/background/medium/tt4919268/img', desc: 'After their late former Captain is framed, Lowrey and Burnett try to clear his name, only to end up on the run themselves.' },
  { id: '748783', tmdbId: '748783', imdbId: 'tt5779228', type: 'movie', title: 'The Garfield Movie', year: 2024, rating: '77%', ageRating: 'PG', genres: ['Comedy'], country: 'USA', network: 'Netflix', cast: ['Chris Pratt', 'Samuel L. Jackson', 'Hannah Waddingham'], creator: 'Mark Dindal', poster: 'https://image.tmdb.org/t/p/w500/p6AbOJvMQhBmffd0PIv0u8ghWeY.jpg', backdrop: 'https://images.metahub.space/background/medium/tt5779228/img', desc: 'Garfield, the world-famous, Monday-hating, lasagna-loving indoor cat, is about to have a wild outdoor adventure!' },
  { id: '693134', tmdbId: '693134', imdbId: 'tt15239678', type: 'movie', title: 'Dune: Part Two', year: 2024, rating: '92%', ageRating: 'PG-13', genres: ['Sci-Fi', 'Drama', 'Action'], country: 'USA', network: 'HBO', cast: ['Timothée Chalamet', 'Zendaya', 'Rebecca Ferguson'], creator: 'Denis Villeneuve', trailerId: 'Way9Dexny3w', poster: 'https://image.tmdb.org/t/p/w500/1pdfLvkbY9ohJlCjQH2CZjjYVvJ.jpg', backdrop: 'https://image.tmdb.org/t/p/original/xOMo8BRK7PfcJv9JCnx7s5hj0PX.jpg', desc: 'Follow the mythic journey of Paul Atreides as he unites with Chani and the Fremen while on a warpath of revenge.' },
  { id: '872585', tmdbId: '872585', imdbId: 'tt15398776', type: 'movie', title: 'Oppenheimer', year: 2023, rating: '91%', ageRating: 'R', genres: ['Drama'], country: 'USA', network: 'Peacock', cast: ['Cillian Murphy', 'Emily Blunt', 'Robert Downey Jr.'], creator: 'Christopher Nolan', trailerId: 'uYPbbksJxIg', poster: 'https://image.tmdb.org/t/p/w500/8Gxv8gSFCU0XGDykEGv7zR1n2ua.jpg', backdrop: 'https://image.tmdb.org/t/p/original/fm6KqXpk3M2HVveHwCrBSSBaO0V.jpg', desc: 'The story of American scientist J. Robert Oppenheimer and his role in the development of the atomic bomb.' },
  { id: '299534', tmdbId: '299534', imdbId: 'tt4154796', type: 'movie', title: 'Avengers: Endgame', year: 2019, rating: '94%', ageRating: 'PG-13', genres: ['Action', 'Sci-Fi'], country: 'USA', network: 'Disney+', cast: ['Robert Downey Jr.', 'Chris Evans', 'Scarlett Johansson'], creator: 'Anthony Russo', poster: 'https://image.tmdb.org/t/p/w500/or06FN3Dka5tukK1e9sl16pB3iy.jpg', backdrop: 'https://image.tmdb.org/t/p/original/7RyHsO4yDXtBv1zUU3mTpHeQ0d5.jpg', desc: 'Adrift in space with no food or water, Tony Stark sends a message to Pepper Potts as his oxygen supply starts to dwindle.' },
  { id: '155', tmdbId: '155', imdbId: 'tt0468569', type: 'movie', title: 'The Dark Knight', year: 2008, rating: '96%', ageRating: 'PG-13', genres: ['Action', 'Crime', 'Drama'], country: 'USA', network: 'HBO', cast: ['Christian Bale', 'Heath Ledger', 'Aaron Eckhart'], creator: 'Christopher Nolan', poster: 'https://image.tmdb.org/t/p/w500/qJ2tW6WMUDux911r6m7haRef0WH.jpg', backdrop: 'https://image.tmdb.org/t/p/original/hkBaDkMWbLaf8B1lsWsKX7Ew3Xq.jpg', desc: 'Batman raises the stakes in his war on crime with the help of Lt. Jim Gordon and District Attorney Harvey Dent.' },
  { id: '603692', tmdbId: '603692', imdbId: 'tt10366206', type: 'movie', title: 'John Wick: Chapter 4', year: 2023, rating: '90%', ageRating: 'R', genres: ['Action', 'Crime'], country: 'USA', network: 'STARZ', cast: ['Keanu Reeves', 'Donnie Yen', 'Bill Skarsgård'], creator: 'Chad Stahelski', poster: 'https://image.tmdb.org/t/p/w500/vZloFAK7NmvMGKE7VkF5UHaz0I.jpg', backdrop: 'https://image.tmdb.org/t/p/original/7I6VUdPj6tQECNHdviJkUHD2u89.jpg', desc: 'With the price on his head ever increasing, John Wick uncovers a path to defeating The High Table.' },
  { id: '926393', tmdbId: '926393', imdbId: 'tt17024450', type: 'movie', title: 'The Equalizer 3', year: 2023, rating: '82%', ageRating: 'R', genres: ['Action', 'Crime'], country: 'USA', network: 'Netflix', cast: ['Denzel Washington', 'Dakota Fanning', 'Eugenio Mastrandrea'], creator: 'Antoine Fuqua', poster: 'https://image.tmdb.org/t/p/w500/b0Ej6fnXAP8fK75hlyi2jKqdhHz.jpg', backdrop: 'https://image.tmdb.org/t/p/original/tC78Pck2YCsUAtEdZwuHYUFYtOj.jpg', desc: 'Robert McCall finds himself at home in Southern Italy but he discovers his friends are under the control of local crime bosses.' },
  { id: '677179', tmdbId: '677179', imdbId: 'tt11145118', type: 'movie', title: 'Creed III', year: 2023, rating: '84%', ageRating: 'PG-13', genres: ['Drama', 'Sports'], country: 'USA', network: 'Prime Video', cast: ['Michael B. Jordan', 'Tessa Thompson', 'Jonathan Majors'], creator: 'Michael B. Jordan', poster: 'https://image.tmdb.org/t/p/w500/cvsXj3I9Q2iyyIo95AecSd1tad7.jpg', backdrop: 'https://image.tmdb.org/t/p/original/5i6SjyDbDWqyun8klUuCxrlFbyw.jpg', desc: 'After dominating the boxing world, Adonis Creed has been thriving in both his career and family life until a childhood friend resurfaces.' },
  { id: '569094', tmdbId: '569094', imdbId: 'tt9362722', type: 'movie', title: 'Spider-Man: Across the Spider-Verse', year: 2023, rating: '94%', ageRating: 'PG', genres: ['Action', 'Sci-Fi'], country: 'USA', network: 'Netflix', cast: ['Shameik Moore', 'Hailee Steinfeld', 'Oscar Isaac'], creator: 'Joaquim Dos Santos', poster: 'https://image.tmdb.org/t/p/w500/8Vt6mWEReuy4Of61Lnj5Xj704m8.jpg', backdrop: 'https://image.tmdb.org/t/p/original/4HodYYKEIsGOdinkGi2Ucz6X9i0.jpg', desc: 'After reuniting with Gwen Stacy, Brooklyn’s full-time, friendly neighborhood Spider-Man is catapulted across the Multiverse.' },
  { id: '385687', tmdbId: '385687', imdbId: 'tt5433140', type: 'movie', title: 'Fast X', year: 2023, rating: '76%', ageRating: 'PG-13', genres: ['Action', 'Crime'], country: 'USA', network: 'Peacock', cast: ['Vin Diesel', 'Michelle Rodriguez', 'Jason Momoa'], creator: 'Louis Leterrier', poster: 'https://image.tmdb.org/t/p/w500/fiVW06jE7z9YnO4trhaMEdclSiC.jpg', backdrop: 'https://image.tmdb.org/t/p/original/4XM8DUTQb3lhLemJC51Jx4a2EuA.jpg', desc: 'Over many missions and against impossible odds, Dom Toretto and his family have outsmarted, out-nerved and outdriven every foe.' },
  { id: '502356', tmdbId: '502356', imdbId: 'tt6718170', type: 'movie', title: 'The Super Mario Bros. Movie', year: 2023, rating: '87%', ageRating: 'PG', genres: ['Comedy', 'Action'], country: 'USA', network: 'Netflix', cast: ['Chris Pratt', 'Anya Taylor-Joy', 'Jack Black'], creator: 'Aaron Horvath', poster: 'https://image.tmdb.org/t/p/w500/qNBAXBIQlnOThrVvA6mA2B5ggV6.jpg', backdrop: 'https://image.tmdb.org/t/p/original/9n2tJBplPbgR2ca05hS5CKXwP2c.jpg', desc: 'While working underground to fix a water main, Brooklyn plumbers Mario and brother Luigi are transported down a mysterious pipe.' }
];

let hydratedCatalogCache = { items: null, updatedAt: 0, complete: false };
const episodesCache = new LRUCache({ max: 200, ttl: 6 * 60 * 60 * 1000 });

function stripHtml(text) {
  return String(text || '').replace(/<[^>]+>/g, '').replace(/\s+/g, ' ').trim();
}

function normalizeTitle(str) {
  return String(str || '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim();
}

async function fetchJsonWithRetry(url, { timeoutMs = 5000, retries = 1 } = {}) {
  for (let attempt = 0; attempt <= retries; attempt++) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const r = await fetch(url, {
        signal: controller.signal,
        headers: { 'User-Agent': 'Fubustreams/21.2', 'Accept': 'application/json' }
      });
      clearTimeout(timer);
      if (r.status === 429 && attempt < retries) {
        await new Promise(resolve => setTimeout(resolve, 1100 * (attempt + 1)));
        continue;
      }
      if (!r.ok) return null;
      return await r.json();
    } catch (_) {
      clearTimeout(timer);
      if (attempt < retries) {
        await new Promise(resolve => setTimeout(resolve, 400));
        continue;
      }
      return null;
    }
  }
  return null;
}

function formatTvmazeShow(show, seed = null) {
  const imdb = seed?.imdbId || show?.externals?.imdb || '';
  const tmdbId = seed?.tmdbId || '';
  const mazeNum = show?.id || seed?.mazeId || '';
  return {
    id: tmdbId || imdb || (mazeNum ? `tvmaze-${mazeNum}` : ''),
    tmdbId,
    mazeId: mazeNum,
    imdbId: imdb,
    type: 'tv',
    title: seed?.query || show?.name || 'TV Series',
    year: show?.premiered ? Number(show.premiered.slice(0, 4)) : (seed?.year || 2024),
    rating: show?.rating?.average ? `${Math.round(show.rating.average * 10)}%` : '86%',
    ageRating: 'TV-14',
    genres: show?.genres?.length ? show.genres : ['Drama'],
    country: seed?.country || show?.network?.country?.code || show?.webChannel?.country?.code || 'USA',
    network: seed?.network || show?.network?.name || show?.webChannel?.name || 'TV',
    cast: ['Ensemble Cast'],
    creator: seed?.network || show?.network?.name || show?.webChannel?.name || 'TV Series',
    trailerId: seed?.trailerId || '',
    poster: show?.image?.medium || show?.image?.original || '',
    backdrop: show?.image?.original || show?.image?.medium || '',
    desc: stripHtml(show?.summary) || `Stream full seasons and episodes of ${seed?.query || show?.name || 'this series'} on Fubustreams.`
  };
}

const cinemetaPageCache = new LRUCache({ max: 80, ttl: 3 * 60 * 60 * 1000 });
const ALLOWED_CINEMETA_GENRES = new Set([
  'Action', 'Adventure', 'Animation', 'Biography', 'Comedy', 'Crime', 'Documentary',
  'Drama', 'Family', 'Fantasy', 'History', 'Horror', 'Music', 'Mystery', 'Romance',
  'Sci-Fi', 'Sport', 'Thriller', 'War', 'Western'
]);

function formatCinemetaItem(meta, rankIdx = -1, fallbackType = '') {
  if (!meta || !meta.name) return null;
  const isTv = meta.type === 'series' || (!meta.type && fallbackType === 'tv');
  const imdbId = String(meta.imdb_id || meta.id || '').startsWith('tt') ? String(meta.imdb_id || meta.id) : '';
  const tmdbId = meta.moviedb_id ? String(meta.moviedb_id) : '';
  const rawYear = String(meta.year || meta.releaseInfo || '').match(/\d{4}/);
  const year = rawYear ? Number(rawYear[0]) : new Date().getFullYear();
  const numRating = parseFloat(meta.imdbRating);
  const rating = Number.isFinite(numRating) && numRating > 0 ? `${Math.round(numRating * 10)}%` : '82%';
  const rawGenres = Array.isArray(meta.genres) && meta.genres.length ? meta.genres : (Array.isArray(meta.genre) ? meta.genre : []);
  const genres = rawGenres.slice(0, 4).filter(Boolean);
  const pop = (Number(meta.popularities?.trakt) || 0) + (Number(meta.popularities?.moviedb) || 0) * 6 + (Number(meta.popularities?.stremio) || 0) * 50;
  const trailerSource = Array.isArray(meta.trailers) && meta.trailers[0]?.source ? String(meta.trailers[0].source) : '';
  const directorStr = Array.isArray(meta.director) ? meta.director.filter(Boolean).slice(0, 2).join(', ') : String(meta.director || '');
  const seedMatch = isTv
    ? SHOW_SEEDS.find(s => (imdbId && s.imdbId === imdbId) || (tmdbId && s.tmdbId === tmdbId))
    : VERIFIED_MOVIES.find(m => (imdbId && m.imdbId === imdbId) || (tmdbId && m.tmdbId === tmdbId));

  return {
    id: seedMatch?.tmdbId || tmdbId || imdbId || `cm-${isTv ? 'tv' : 'mv'}-${normalizeTitle(meta.name).replace(/\s+/g, '-')}-${year}`,
    tmdbId: seedMatch?.tmdbId || tmdbId,
    mazeId: seedMatch?.mazeId || '',
    imdbId: seedMatch?.imdbId || imdbId,
    type: isTv ? 'tv' : 'movie',
    title: String(meta.name).trim(),
    year,
    rating,
    ageRating: isTv ? 'TV-MA' : 'PG-13',
    genres: genres.length ? genres : [isTv ? 'Drama' : 'Action'],
    country: String(meta.country || 'USA').split(',')[0].trim() || 'USA',
    network: seedMatch?.network || (isTv ? 'Trending Series' : 'Top Cinema'),
    cast: Array.isArray(meta.cast) && meta.cast.length ? meta.cast.slice(0, 5) : ['Featured Cast'],
    creator: directorStr || seedMatch?.network || (isTv ? 'Trending Series' : 'Featured Film'),
    trailerId: seedMatch?.trailerId || trailerSource,
    poster: meta.poster || seedMatch?.poster || (imdbId ? `https://images.metahub.space/poster/small/${imdbId}/img` : ''),
    backdrop: meta.background || seedMatch?.backdrop || meta.poster || (imdbId ? `https://images.metahub.space/background/medium/${imdbId}/img` : ''),
    desc: stripHtml(meta.description) || `Stream ${meta.name} (${year}) on Fubustreams.`,
    trendingRank: rankIdx >= 0 ? rankIdx + 1 : null,
    popularityScore: Math.round(pop)
  };
}

async function fetchLiveCinemetaCatalog(type = 'movie', { skip = 0, genre = '' } = {}) {
  const cmType = type === 'tv' || type === 'series' ? 'series' : 'movie';
  const cleanSkip = Math.max(0, Math.min(500, Math.floor(Number(skip) / 50) * 50));
  const cleanGenre = ALLOWED_CINEMETA_GENRES.has(genre) ? genre : '';
  const cacheKey = `${cmType}:${cleanSkip}:${cleanGenre}`;
  const cached = cinemetaPageCache.get(cacheKey);
  if (cached) return cached;

  return coalesceInFlight(`cm-${cacheKey}`, async () => {
    const parts = [];
    if (cleanGenre) parts.push(`genre=${encodeURIComponent(cleanGenre)}`);
    if (cleanSkip > 0) parts.push(`skip=${cleanSkip}`);
    const suffix = parts.length ? `/${parts.join('&')}.json` : '.json';
    const url = `https://v3-cinemeta.strem.io/catalog/${cmType}/top${suffix}`;
    const data = await fetchJsonWithRetry(url, { timeoutMs: 6500, retries: 1 });
    const metas = Array.isArray(data?.metas) ? data.metas : [];
    const items = metas
      .map((m, idx) => formatCinemetaItem(m, cleanSkip === 0 && !cleanGenre ? idx : -1, cmType === 'series' ? 'tv' : 'movie'))
      .filter(Boolean);
    if (items.length) cinemetaPageCache.set(cacheKey, items);
    return items;
  });
}

function mergeDedupCatalogItems(...lists) {
  const out = [];
  const seenKey = new Set();
  for (const list of lists) {
    for (const item of list || []) {
      if (!item || !item.title) continue;
      const imdbKey = item.imdbId ? `imdb:${item.imdbId}` : '';
      const tmdbKey = item.tmdbId ? `${item.type}:tmdb:${item.tmdbId}` : '';
      const titleKey = `${item.type}:t:${normalizeTitle(item.title)}:${item.year || ''}`;
      if ((imdbKey && seenKey.has(imdbKey)) || (tmdbKey && seenKey.has(tmdbKey)) || seenKey.has(titleKey)) continue;
      if (imdbKey) seenKey.add(imdbKey);
      if (tmdbKey) seenKey.add(tmdbKey);
      seenKey.add(titleKey);
      out.push(item);
    }
  }
  return out;
}

const NETWORK_POPULAR_ORDER = ['Netflix', 'HBO / Max', 'Apple TV+', 'Paramount+', 'Disney+', 'Peacock', 'Prime Video', 'FX / Hulu', 'ABC', 'CBS', 'NBC', 'FOX', 'BET', 'STARZ', 'AMC'];

function normalizeCatalogNetworkName(raw = '') {
  const s = String(raw || '').trim();
  if (!s || /^(tv|trending series|top cinema|featured)$/i.test(s)) return '';
  if (/^netflix/i.test(s)) return 'Netflix';
  if (/^(hbo|max)\b/i.test(s)) return 'HBO / Max';
  if (/^apple tv/i.test(s)) return 'Apple TV+';
  if (/^(paramount\+|showtime)/i.test(s)) return 'Paramount+';
  if (/^disney\+/i.test(s)) return 'Disney+';
  if (/^peacock/i.test(s)) return 'Peacock';
  if (/^(amazon|prime video)/i.test(s)) return 'Prime Video';
  if (/^(fx|fxx|hulu)/i.test(s)) return 'FX / Hulu';
  if (/^abc$/i.test(s)) return 'ABC';
  if (/^cbs$/i.test(s)) return 'CBS';
  if (/^nbc$/i.test(s)) return 'NBC';
  if (/^fox$/i.test(s)) return 'FOX';
  if (/^bet\b/i.test(s)) return 'BET';
  if (/^starz/i.test(s)) return 'STARZ';
  if (/^amc$/i.test(s)) return 'AMC';
  return s;
}

async function fetchLiveNetworkPopularShows() {
  const urls = [
    'https://api.tvmaze.com/schedule/web',
    'https://api.tvmaze.com/schedule?country=US'
  ];
  const byMazeId = new Map();
  await Promise.all(urls.map(async (u) => {
    const rows = await fetchJsonWithRetry(u, { timeoutMs: 3000, retries: 0 });
    if (!Array.isArray(rows)) return;
    for (const ep of rows) {
      const show = ep?._embedded?.show || ep?.show;
      if (!show?.id || !show?.name || !show?.image) continue;
      const rawNet = show.webChannel?.name || show.network?.name || '';
      const normNet = normalizeCatalogNetworkName(rawNet);
      if (!normNet) continue;
      if (byMazeId.has(show.id)) continue;
      const formatted = formatTvmazeShow(show, null);
      formatted.network = normNet;
      formatted.popularityScore = (Number(show.weight) || 40) * 10 + Math.round((Number(show.rating?.average) || 7) * 15);
      byMazeId.set(show.id, formatted);
    }
  }));
  return [...byMazeId.values()];
}

// Dynamic live trending Top 10 + rich zero-bloat catalog (live Cinemeta charts + curated seeds, 2h TTL + coalesced)
app.get('/api/catalog', async (req, res) => {
  setApiCacheControl(res, 'public, max-age=60, s-maxage=120, stale-while-revalidate=600', 60);
  const now = Date.now();
  const maxAgeMs = hydratedCatalogCache.complete ? 2 * 60 * 60 * 1000 : 60 * 1000;
  if (hydratedCatalogCache.payload && now - hydratedCatalogCache.updatedAt < maxAgeMs) {
    return res.json(hydratedCatalogCache.payload);
  }

  const payload = await coalesceInFlight('catalog-hydrate', async () => {
    // 1. Fetch LIVE Top 50 Movies + LIVE Top 50 Series + Live Network Schedule Popularity in parallel
    const [liveMovies, liveSeries, liveNetworkShows] = await Promise.all([
      fetchLiveCinemetaCatalog('movie', { skip: 0 }),
      fetchLiveCinemetaCatalog('tv', { skip: 0 }),
      fetchLiveNetworkPopularShows().catch(() => [])
    ]);

    // 2. Hydrate curated classic SHOW_SEEDS (fast-pathed on Cloudflare Workers to preserve subrequest & 10ms CPU budgets)
    const hydratedShows = [];
    let hydratedCount = 0;
    if (IS_CF_WORKER) {
      for (const seed of SHOW_SEEDS) {
        const cmMatch = liveSeries.find(s => (seed.imdbId && s.imdbId === seed.imdbId) || (seed.tmdbId && s.tmdbId === seed.tmdbId));
        hydratedShows.push(cmMatch ? { ...formatTvmazeShow(null, seed), poster: cmMatch.poster || (seed.imdbId ? `https://images.metahub.space/poster/small/${seed.imdbId}/img` : ''), backdrop: cmMatch.backdrop || (seed.imdbId ? `https://images.metahub.space/background/medium/${seed.imdbId}/img` : ''), desc: cmMatch.desc || `Stream full seasons and episodes of ${seed.query} on Fubustreams.` } : {
          ...formatTvmazeShow(null, seed),
          poster: seed.imdbId ? `https://images.metahub.space/poster/small/${seed.imdbId}/img` : '',
          backdrop: seed.imdbId ? `https://images.metahub.space/background/medium/${seed.imdbId}/img` : ''
        });
        hydratedCount++;
      }
    } else {
      const BATCH_SIZE = 5;
      for (let i = 0; i < SHOW_SEEDS.length; i += BATCH_SIZE) {
        const batch = SHOW_SEEDS.slice(i, i + BATCH_SIZE);
        const batchResults = await Promise.all(batch.map(async (seed) => {
          let exact = null;
          if (seed.mazeId) {
            exact = await fetchJsonWithRetry(`https://api.tvmaze.com/shows/${seed.mazeId}`, { timeoutMs: 4500, retries: 1 });
          }
          if (!exact && seed.imdbId) {
            exact = await fetchJsonWithRetry(`https://api.tvmaze.com/lookup/shows?imdb=${encodeURIComponent(seed.imdbId)}`, { timeoutMs: 4500, retries: 1 });
          }
          if (exact) hydratedCount++;
          return formatTvmazeShow(exact, seed);
        }));
        hydratedShows.push(...batchResults);
        if (i + BATCH_SIZE < SHOW_SEEDS.length) {
          await new Promise(resolve => setTimeout(resolve, 120));
        }
      }
    }

    // 3. Build TRUE live Top 10 charts (real #1-#10 right now; NEVER hardcoding old seeds at #1!)
    const top10Movies = (liveMovies.length ? liveMovies : VERIFIED_MOVIES).slice(0, 10);
    const top10Series = (liveSeries.length ? liveSeries : hydratedShows).slice(0, 10);
    const top10All = [];
    for (let i = 0; i < 10 && top10All.length < 10; i++) {
      if (top10Movies[i]) top10All.push(top10Movies[i]);
      if (top10All.length < 10 && top10Series[i]) top10All.push(top10Series[i]);
    }

    // Put live trending movies & series first, then live network schedule hits, then curated classics (deduplicated cleanly)
    const items = mergeDedupCatalogItems(liveMovies, liveSeries, liveNetworkShows, VERIFIED_MOVIES, hydratedShows);
    const moviesCount = items.filter(i => i.type === 'movie').length;
    const tvCount = items.filter(i => i.type === 'tv').length;

    // Build Popular by Network map ranked by live trendingRank + TVMaze popularityScore
    const networkBuckets = {};
    for (const item of items) {
      if (item.type !== 'tv') continue;
      const net = normalizeCatalogNetworkName(item.network);
      if (!net) continue;
      if (!networkBuckets[net]) networkBuckets[net] = [];
      networkBuckets[net].push({ ...item, network: net });
    }
    const networkPopular = {};
    const orderedNets = [
      ...NETWORK_POPULAR_ORDER.filter(n => networkBuckets[n]?.length),
      ...Object.keys(networkBuckets).filter(n => !NETWORK_POPULAR_ORDER.includes(n) && networkBuckets[n].length >= 2)
    ];
    for (const net of orderedNets) {
      networkBuckets[net].sort((a, b) => ((a.trendingRank || 9999) - (b.trendingRank || 9999)) || ((b.popularityScore || 0) - (a.popularityScore || 0)));
      networkPopular[net] = networkBuckets[net].slice(0, 12);
    }

    const resultPayload = {
      items,
      trending: {
        all: top10All,
        movie: top10Movies,
        tv: top10Series
      },
      networkPopular,
      trendingSource: liveMovies.length || liveSeries.length ? 'Live Charts (Trakt / TMDB / IMDb)' : 'Curated Fallback',
      counts: { total: items.length, movies: moviesCount, tv: tvCount },
      hasMore: { movie: true, tv: true }
    };

    hydratedCatalogCache = {
      items,
      payload: resultPayload,
      updatedAt: Date.now(),
      complete: Boolean(liveMovies.length && liveSeries.length && hydratedCount >= Math.floor(SHOW_SEEDS.length * 0.8))
    };
    return resultPayload;
  });
  res.json(payload);
});

// Zero-bloat paginated catalog loader: fetches 50 more real Movies or TV Series on demand (with optional genre filter)
app.get('/api/catalog/more', async (req, res) => {
  setApiCacheControl(res, 'public, max-age=180, s-maxage=300, stale-while-revalidate=600', 180);
  const type = req.query.type === 'tv' || req.query.type === 'series' ? 'tv' : 'movie';
  const skip = Math.max(0, Math.min(500, Number(req.query.skip) || 50));
  const genre = typeof req.query.genre === 'string' ? req.query.genre.trim() : '';
  const items = await fetchLiveCinemetaCatalog(type, { skip, genre });
  res.json({
    type,
    skip,
    nextSkip: skip + 50,
    hasMore: items.length >= 25 && skip < 450,
    count: items.length,
    items
  });
});

async function resolveTvmazeShowWithEpisodes({ mazeId, imdbId, title, year }) {
  let resolvedMazeId = /^\d+$/.test(String(mazeId || '')) ? String(mazeId) : '';
  const cleanImdb = imdbId && String(imdbId).startsWith('tt') ? String(imdbId).trim() : '';

  // 1. Check local SHOW_SEEDS first for instant exact match
  if (!resolvedMazeId) {
    const seedMatch = SHOW_SEEDS.find(s =>
      (cleanImdb && s.imdbId === cleanImdb) ||
      (title && normalizeTitle(s.query) === normalizeTitle(title) && (!year || Math.abs(s.year - Number(year)) <= 1))
    );
    if (seedMatch?.mazeId) resolvedMazeId = String(seedMatch.mazeId);
  }

  // 2. If we have mazeId, fetch show + embedded episodes in a SINGLE TVMaze request
  if (resolvedMazeId) {
    const cached = episodesCache.get(resolvedMazeId);
    if (cached && Date.now() - cached.updatedAt < 30 * 60 * 1000) {
      return cached.payload;
    }
    const showData = await fetchJsonWithRetry(`https://api.tvmaze.com/shows/${resolvedMazeId}?embed=episodes`, { timeoutMs: 6500, retries: 2 });
    if (showData) {
      const payload = await enrichEpisodesWithCinemeta(buildEpisodesPayload(showData), cleanImdb);
      episodesCache.set(String(showData.id), { updatedAt: Date.now(), payload });
      return payload;
    }
  }

  // 3. Exact IMDb lookup (prevents ambiguous title mismatches like "The Game" or "Power")
  if (cleanImdb) {
    const lookedUp = await fetchJsonWithRetry(`https://api.tvmaze.com/lookup/shows?imdb=${encodeURIComponent(cleanImdb)}`, { timeoutMs: 5500, retries: 2 });
    if (lookedUp?.id) {
      const cached = episodesCache.get(String(lookedUp.id));
      if (cached && Date.now() - cached.updatedAt < 30 * 60 * 1000) return cached.payload;
      const showData = await fetchJsonWithRetry(`https://api.tvmaze.com/shows/${lookedUp.id}?embed=episodes`, { timeoutMs: 6500, retries: 2 });
      if (showData) {
        const payload = await enrichEpisodesWithCinemeta(buildEpisodesPayload(showData), cleanImdb);
        episodesCache.set(String(showData.id), { updatedAt: Date.now(), payload });
        return payload;
      }
    }
    // Cinemeta-only fallback if TVMaze has no record for this IMDb ID
    const cinemetaOnly = await enrichEpisodesWithCinemeta({ episodes: [], seasons: [], show: null }, cleanImdb);
    if (cinemetaOnly.episodes.length) return cinemetaOnly;
  }

  // 4. Title + year ranked search fallback
  if (title) {
    const searchResults = await fetchJsonWithRetry(`https://api.tvmaze.com/search/shows?q=${encodeURIComponent(title)}`, { timeoutMs: 5500, retries: 2 });
    if (Array.isArray(searchResults) && searchResults.length > 0) {
      const targetNorm = normalizeTitle(title);
      const targetYear = Number(year) || 0;
      const best =
        searchResults.find(({ show }) => normalizeTitle(show.name) === targetNorm && targetYear && show.premiered && Math.abs(Number(show.premiered.slice(0, 4)) - targetYear) <= 1)?.show ||
        searchResults.find(({ show }) => normalizeTitle(show.name) === targetNorm)?.show ||
        searchResults[0]?.show;

      if (best?.id) {
        const cached = episodesCache.get(String(best.id));
        if (cached && Date.now() - cached.updatedAt < 30 * 60 * 1000) return cached.payload;
        const showData = await fetchJsonWithRetry(`https://api.tvmaze.com/shows/${best.id}?embed=episodes`, { timeoutMs: 6500, retries: 2 });
        if (showData) {
          const payload = await enrichEpisodesWithCinemeta(buildEpisodesPayload(showData), cleanImdb);
          episodesCache.set(String(showData.id), { updatedAt: Date.now(), payload });
          return payload;
        }
      }
    }
  }

  return { episodes: [], seasons: [], show: null };
}

async function enrichEpisodesWithCinemeta(payload, fallbackImdb = '') {
  const imdbId = payload?.show?.imdbId || fallbackImdb || '';
  if (!imdbId || !String(imdbId).startsWith('tt')) return payload;
  try {
    const data = await fetchJsonWithRetry(`https://v3-cinemeta.strem.io/meta/series/${encodeURIComponent(imdbId)}.json`, { timeoutMs: 3500, retries: 0 });
    const meta = data?.meta;
    if (!meta) return payload;
    const tmdb = meta.moviedb_id ? String(meta.moviedb_id) : '';
    if (/^\d+$/.test(tmdb)) {
      imdbToTmdbCache.set(`tv:${imdbId}`, tmdb);
      if (payload.show && !payload.show.tmdbId) payload.show.tmdbId = tmdb;
    }
    if (!payload.show && meta.name) {
      payload.show = {
        id: imdbId,
        tmdbId: /^\d+$/.test(tmdb) ? tmdb : '',
        mazeId: '',
        imdbId,
        type: 'tv',
        title: meta.name,
        year: Number(String(meta.releaseInfo || meta.year || '').slice(0, 4)) || 2024,
        rating: meta.imdbRating ? `${Math.min(99, Math.round(Number(meta.imdbRating) * 10))}%` : '86%',
        ageRating: 'TV-14',
        genres: Array.isArray(meta.genres) && meta.genres.length ? meta.genres.slice(0, 3) : ['Series'],
        country: 'USA',
        network: 'TV',
        cast: Array.isArray(meta.cast) && meta.cast.length ? meta.cast.slice(0, 4) : ['Featured Cast'],
        creator: 'Featured',
        poster: meta.poster || '',
        backdrop: meta.background || meta.poster || '',
        desc: meta.description || ''
      };
    }
    const videos = Array.isArray(meta.videos) ? meta.videos : [];
    if (!videos.length) return payload;
    const existing = new Set((payload.episodes || []).map(e => `${e.season}:${e.number}`));
    const merged = [...(payload.episodes || [])];
    const fallbackImg = payload?.show?.backdrop || payload?.show?.poster || meta.background || meta.poster || '';
    for (const v of videos) {
      const s = Number(v?.season);
      const n = Number(v?.episode ?? v?.number);
      if (!Number.isInteger(s) || s < 1 || !Number.isInteger(n) || n < 1) continue;
      if (existing.has(`${s}:${n}`)) continue;
      existing.add(`${s}:${n}`);
      merged.push({
        season: s,
        number: n,
        name: v.title || v.name || `Episode ${n}`,
        runtime: payload?.show?.runtime || 30,
        airdate: v.released ? String(v.released).slice(0, 10) : '',
        image: v.thumbnail || fallbackImg,
        summary: v.overview || 'Episode description unavailable.'
      });
    }
    if (merged.length > (payload.episodes || []).length) {
      merged.sort((a, b) => a.season - b.season || a.number - b.number);
      payload.episodes = merged;
      payload.seasons = [...new Set(merged.map(e => e.season))].sort((a, b) => a - b);
    }
  } catch (_) {}
  return payload;
}

function buildEpisodesPayload(showData) {
  const rawEpisodes = Array.isArray(showData?._embedded?.episodes) ? showData._embedded.episodes : [];
  const episodes = rawEpisodes
    .filter(ep => ep && ep.season != null && ep.number != null)
    .map(ep => ({
      season: Number(ep.season),
      number: Number(ep.number),
      name: ep.name || `Episode ${ep.number}`,
      runtime: ep.runtime || showData.averageRuntime || 42,
      airdate: ep.airdate || '',
      image: ep.image?.medium || ep.image?.original || showData.image?.original || showData.image?.medium || '',
      summary: stripHtml(ep.summary) || 'Episode description unavailable.'
    }));
  const seasons = [...new Set(episodes.map(e => e.season))].sort((a, b) => a - b);
  const seed = SHOW_SEEDS.find(s => String(s.mazeId) === String(showData.id) || (showData.externals?.imdb && s.imdbId === showData.externals.imdb)) || null;
  const show = formatTvmazeShow(showData, seed);
  return { episodes, seasons, show };
}

app.get('/api/episodes', async (req, res) => {
  setApiCacheControl(res, 'public, max-age=120, s-maxage=300, stale-while-revalidate=900', 120);
  const { mazeId = '', imdbId = '', title = '', year = '' } = req.query;
  try {
    const payload = await resolveTvmazeShowWithEpisodes({ mazeId, imdbId, title, year });
    res.json(payload);
  } catch (_) {
    res.json({ episodes: [], seasons: [], show: null });
  }
});

// Unified Search: Queries IMDb + TVMaze in parallel, MERGES metadata (mazeId + imdbId + tmdbId), and ranks exact matches first
app.get('/api/search-shows', async (req, res) => {
  res.setHeader('Cache-Control', 'private, max-age=60');
  const q = (req.query.q || '').trim();
  if (!q) return res.json({ results: [] });

  const qNorm = normalizeTitle(q);
  const firstChar = q[0].toLowerCase().replace(/[^a-z0-9]/g, 'a');

  const [imdbData, tvmazeData, cinemetaMovies, cinemetaSeries] = await Promise.all([
    fetchJsonWithRetry(`https://v3.sg.media-imdb.com/suggestion/${firstChar}/${encodeURIComponent(q)}.json`, { timeoutMs: 4000, retries: 0 }),
    fetchJsonWithRetry(`https://api.tvmaze.com/search/shows?q=${encodeURIComponent(q)}`, { timeoutMs: 4000, retries: 1 }),
    fetchJsonWithRetry(`https://v3-cinemeta.strem.io/catalog/movie/top/search=${encodeURIComponent(q)}.json`, { timeoutMs: 4000, retries: 0 }),
    fetchJsonWithRetry(`https://v3-cinemeta.strem.io/catalog/series/top/search=${encodeURIComponent(q)}.json`, { timeoutMs: 4000, retries: 0 })
  ]);

  const byImdb = new Map();
  const byKey = new Map();
  const list = [];

  const upsertResult = (entry) => {
    const imdbKey = entry.imdbId && entry.imdbId.startsWith('tt') ? entry.imdbId : '';
    const titleKey = `${entry.type}:${normalizeTitle(entry.title)}:${entry.year || ''}`;
    const existing = (imdbKey && byImdb.get(imdbKey)) || byKey.get(titleKey);
    if (existing) {
      if (!existing.mazeId && entry.mazeId) existing.mazeId = entry.mazeId;
      if (!existing.tmdbId && entry.tmdbId) existing.tmdbId = entry.tmdbId;
      if (!existing.imdbId && entry.imdbId) existing.imdbId = entry.imdbId;
      if ((!existing.poster || existing.poster.includes('imdb')) && entry.poster) existing.poster = entry.poster;
      if (!existing.backdrop && entry.backdrop) existing.backdrop = entry.backdrop;
      if (entry.genres?.length && (existing.genres?.length <= 1 && (existing.genres[0] === 'Series' || existing.genres[0] === 'Movie'))) {
        existing.genres = entry.genres;
      }
      if (entry.network && (existing.network === 'TV' || existing.network === 'Cinema')) {
        existing.network = entry.network;
      }
      if (entry.rating && existing.rating === '86%') existing.rating = entry.rating;
      if (entry.desc && entry.desc.length > (existing.desc || '').length) existing.desc = entry.desc;
      if (imdbKey) byImdb.set(imdbKey, existing);
      byKey.set(titleKey, existing);
      return;
    }
    list.push(entry);
    if (imdbKey) byImdb.set(imdbKey, entry);
    byKey.set(titleKey, entry);
  };

  // 1. Seed matches from our verified catalog (guarantees tmdbId + mazeId + imdbId even before catalog hydration completes)
  const catalogItems = hydratedCatalogCache.items || [...SHOW_SEEDS.map(s => formatTvmazeShow(null, s)), ...VERIFIED_MOVIES];
  for (const item of catalogItems) {
    if (normalizeTitle(item.title).includes(qNorm)) {
      upsertResult({ ...item });
    }
  }

  // 2. IMDb Suggestion API (covers Movies & TV Series globally)
  for (const item of imdbData?.d || []) {
    if (!item.id || !item.id.startsWith('tt')) continue;
    if (item.qid !== 'movie' && item.qid !== 'tvSeries' && item.qid !== 'tvMiniSeries') continue;
    const isMovie = item.qid === 'movie';
    const seedMatch = !isMovie ? SHOW_SEEDS.find(s => s.imdbId === item.id) : null;
    const movieMatch = isMovie ? VERIFIED_MOVIES.find(m => m.imdbId === item.id) : null;
    upsertResult({
      id: seedMatch?.tmdbId || movieMatch?.tmdbId || item.id,
      tmdbId: seedMatch?.tmdbId || movieMatch?.tmdbId || '',
      mazeId: seedMatch?.mazeId || '',
      imdbId: item.id,
      type: isMovie ? 'movie' : 'tv',
      title: item.l,
      year: item.y || 2024,
      rating: '86%',
      ageRating: isMovie ? 'PG-13' : 'TV-14',
      genres: [isMovie ? 'Movie' : 'Series'],
      country: 'USA',
      network: seedMatch?.network || movieMatch?.network || (isMovie ? 'Cinema' : 'TV'),
      cast: item.s ? item.s.split(',').map(x => x.trim()) : ['Featured Cast'],
      creator: seedMatch?.network || 'Featured',
      poster: item.i?.imageUrl ? item.i.imageUrl.replace('._V1_.jpg', '._V1_UX400_.jpg') : '',
      backdrop: item.i?.imageUrl || '',
      desc: `${item.l} (${item.y || ''}) — Starring ${item.s || 'featured cast'}.`
    });
  }

  // 3. TVMaze Search API (enriches IMDb TV results with exact mazeId, genres, network, rating & plot)
  for (const { show } of (Array.isArray(tvmazeData) ? tvmazeData : []).slice(0, 15)) {
    const imdb = show.externals?.imdb || '';
    const seedMatch = SHOW_SEEDS.find(s => String(s.mazeId) === String(show.id) || (imdb && s.imdbId === imdb)) || null;
    upsertResult(formatTvmazeShow(show, seedMatch));
  }

  // 3b. Cinemeta Movies & Series Catalog Search (broadest coverage of global movies & shows)
  const ingestCinemeta = (metas, isMovie) => {
    for (const m of (Array.isArray(metas) ? metas : []).slice(0, 18)) {
      const imdbId = m?.imdb_id && String(m.imdb_id).startsWith('tt') ? String(m.imdb_id) : (m?.id && String(m.id).startsWith('tt') ? String(m.id) : '');
      if (!m?.name) continue;
      const yearNum = Number(String(m.releaseInfo || m.year || '').slice(0, 4)) || 2024;
      upsertResult({
        id: imdbId || String(m.id || m.name),
        tmdbId: m.moviedb_id ? String(m.moviedb_id) : '',
        mazeId: '',
        imdbId,
        type: isMovie ? 'movie' : 'tv',
        title: m.name,
        year: yearNum,
        rating: m.imdbRating ? `${Math.min(99, Math.round(Number(m.imdbRating) * 10))}%` : '86%',
        ageRating: isMovie ? 'PG-13' : 'TV-14',
        genres: Array.isArray(m.genres) && m.genres.length ? m.genres.slice(0, 3) : [isMovie ? 'Movie' : 'Series'],
        country: 'USA',
        network: isMovie ? 'Cinema' : 'TV',
        cast: Array.isArray(m.cast) && m.cast.length ? m.cast.slice(0, 4) : ['Featured Cast'],
        creator: Array.isArray(m.director) && m.director[0] ? m.director[0] : 'Featured',
        poster: m.poster || '',
        backdrop: m.background || m.poster || '',
        desc: m.description || `${m.name} (${yearNum}).`
      });
    }
  };
  ingestCinemeta(cinemetaMovies?.metas, true);
  ingestCinemeta(cinemetaSeries?.metas, false);

  // 4. Rank exact title matches first, then prefix matches, then items with rich metadata
  const scoreItem = (item) => {
    const t = normalizeTitle(item.title);
    let score = 0;
    if (t === qNorm) score += 1000;
    else if (t.startsWith(qNorm + ' ') || t.startsWith(qNorm)) score += 400;
    else if (t.includes(qNorm)) score += 150;
    if (item.tmdbId) score += 80;
    if (item.mazeId) score += 50;
    if (item.poster) score += 30;
    if (item.imdbId) score += 20;
    return score;
  };
  list.sort((a, b) => scoreItem(b) - scoreItem(a));

  res.json({ results: list.slice(0, 36) });
});

const imdbToTmdbCache = new LRUCache({ max: 1000, ttl: 24 * 60 * 60 * 1000 });

async function resolveTmdbFromCinemeta(imdbId, isTv) {
  if (!imdbId || !String(imdbId).startsWith('tt')) return '';
  const key = `${isTv ? 'tv' : 'movie'}:${imdbId}`;
  if (imdbToTmdbCache.has(key)) return imdbToTmdbCache.get(key);
  const metaType = isTv ? 'series' : 'movie';
  const data = await fetchJsonWithRetry(`https://v3-cinemeta.strem.io/meta/${metaType}/${encodeURIComponent(imdbId)}.json`, { timeoutMs: 4500, retries: 1 });
  const tmdb = data?.meta?.moviedb_id ? String(data.meta.moviedb_id) : '';
  if (/^\d+$/.test(tmdb)) {
    imdbToTmdbCache.set(key, tmdb);
    return tmdb;
  }
  return '';
}

const vodHlsCache = new LRUCache({ max: 250, ttl: 10 * 60 * 1000 });
async function getVidRockStreamsCached({ type = 'movie', tmdbId = '', season = 1, episode = 1 }) {
  const cleanId = /^\d+$/.test(String(tmdbId)) ? String(tmdbId) : '';
  if (!cleanId) return [];
  const isTv = type === 'tv';
  const s = Math.max(1, Number(season) || 1);
  const e = Math.max(1, Number(episode) || 1);
  const key = isTv ? `tv:${cleanId}:${s}:${e}` : `movie:${cleanId}`;
  const cached = vodHlsCache.get(key);
  if (cached) return cached;
  const streams = await extractors.resolveVidRockStreams({
    type: isTv ? 'tv' : 'movie',
    tmdbId: cleanId,
    season: s,
    episode: e,
    isBlockedPrivateHost
  });
  if (streams.length) vodHlsCache.set(key, streams);
  return streams;
}

app.get('/api/vod-hls', async (req, res) => {
  applyStreamProxyCorsHeaders(res, { stripCsp: true });
  const type = req.query.type === 'tv' ? 'tv' : 'movie';
  const tmdbId = /^\d+$/.test(String(req.query.tmdbId || '')) ? String(req.query.tmdbId) : '';
  const season = Math.max(1, Number(req.query.season) || 1);
  const episode = Math.max(1, Number(req.query.episode) || 1);
  const srv = String(req.query.srv || 'Nova').replace(/[^A-Za-z0-9_-]/g, '').slice(0, 24);
  if (!tmdbId) return res.status(400).send('Invalid tmdbId');
  try {
    const streams = await getVidRockStreamsCached({ type, tmdbId, season, episode });
    const match = streams.find(x => x.server.toLowerCase() === srv.toLowerCase()) || streams[0];
    if (!match) return res.status(503).send('Ad-free VOD stream temporarily unavailable');
    const hdrParam = encodeURIComponent(extractors.encodeHeaderParam({
      Referer: 'https://vidrock.net/',
      Origin: 'https://vidrock.net'
    }));
    const needsCb = true;
    const rawCt = typeof req.query?.ct === 'string' && verifyCastStreamToken(req.query.ct, getCastScopeKey('/vod-hls', req.query)) ? req.query.ct.trim() : '';
    const ctParam = rawCt ? `&ct=${encodeURIComponent(signCastStreamToken(`hls:${match.url}`))}` : '';
    return res.redirect(302, `/api/hls-proxy?url=${encodeURIComponent(match.url)}&h=${hdrParam}${needsCb ? '&cb=1' : ''}${ctParam}`);
  } catch (err) {
    return res.status(503).send('Ad-free VOD stream unavailable');
  }
});

const vodLinksCache = new LRUCache({ max: 250, ttl: 10 * 60 * 1000 });
app.get('/api/vod-links', async (req, res) => {
  const { type = 'movie', tmdbId = '', imdbId = '', mazeId = '', title = '', year = '', season = 1, episode = 1 } = req.query;
  const isTv = type === 'tv';
  let cleanTmdb = /^\d+$/.test(String(tmdbId)) ? String(tmdbId) : '';
  let cleanImdb = imdbId && String(imdbId).startsWith('tt') ? String(imdbId).trim() : '';
  const cleanMaze = /^\d+$/.test(String(mazeId)) ? String(mazeId) : '';
  const titleNorm = normalizeTitle(title);
  const targetYear = Number(year) || 0;

  // 1. Lock against verified local seeds FIRST (prevents stale/wrong cached TMDB IDs like old 4601 for "The Game")
  const verifiedSeed = isTv
    ? SHOW_SEEDS.find(s =>
        (cleanImdb && s.imdbId === cleanImdb) ||
        (cleanMaze && String(s.mazeId) === cleanMaze) ||
        (titleNorm && normalizeTitle(s.query) === titleNorm && (!targetYear || Math.abs(s.year - targetYear) <= 1))
      )
    : VERIFIED_MOVIES.find(m =>
        (cleanImdb && m.imdbId === cleanImdb) ||
        (titleNorm && normalizeTitle(m.title) === titleNorm && (!targetYear || Math.abs(m.year - targetYear) <= 1))
      );

  if (verifiedSeed) {
    cleanTmdb = verifiedSeed.tmdbId;
    cleanImdb = verifiedSeed.imdbId;
  } else {
    // 2. For non-seed TV shows, resolve exact IMDb ID from TVMaze (prefer exact mazeId, then exact title+year match)
    if (!cleanImdb && isTv) {
      let show = null;
      if (cleanMaze) {
        show = await fetchJsonWithRetry(`https://api.tvmaze.com/shows/${cleanMaze}`, { timeoutMs: 4000, retries: 0 });
      } else if (titleNorm) {
        const results = await fetchJsonWithRetry(`https://api.tvmaze.com/search/shows?q=${encodeURIComponent(title)}`, { timeoutMs: 4000, retries: 0 });
        if (Array.isArray(results) && results.length) {
          show =
            results.find(r => normalizeTitle(r.show?.name) === titleNorm && targetYear && r.show?.premiered && Math.abs(Number(r.show.premiered.slice(0, 4)) - targetYear) <= 1)?.show ||
            results.find(r => normalizeTitle(r.show?.name) === titleNorm)?.show ||
            results[0]?.show || null;
        }
      }
      if (show?.externals?.imdb) cleanImdb = show.externals.imdb;
    }

    // 3. Always cross-verify/resolve exact TMDB ID from IMDb via Cinemeta so no wrong-show numeric ID is ever passed
    if (cleanImdb) {
      const verifiedTmdb = await resolveTmdbFromCinemeta(cleanImdb, isTv);
      if (verifiedTmdb) cleanTmdb = verifiedTmdb;
    }
  }

  const primaryTmdbOrImdb = cleanTmdb || cleanImdb;
  const primaryImdbOrTmdb = cleanImdb || cleanTmdb;
  if (!primaryTmdbOrImdb) return res.status(400).json({ error: 'Missing TMDB or IMDb ID', links: [] });

  const s = Number(season) || 1;
  const e = Number(episode) || 1;
  const vodCacheKey = `${isTv ? 'tv' : 'movie'}:${cleanTmdb || ''}:${cleanImdb || ''}:${s}:${e}`;
  const cachedVod = vodLinksCache.get(vodCacheKey);
  if (cachedVod) {
    setApiCacheControl(res, 'public, max-age=120, s-maxage=300', 60);
    return res.json(cachedVod);
  }
  const rawRedisVod = await withDeadline(upstashRedisCmd(['GET', `vod-links-v1:${vodCacheKey}`]), null, 700);
  if (typeof rawRedisVod === 'string' && rawRedisVod) {
    try {
      const parsedVod = JSON.parse(rawRedisVod);
      if (Array.isArray(parsedVod?.links) && parsedVod.links.length > 0) {
        vodLinksCache.set(vodCacheKey, parsedVod);
        setApiCacheControl(res, 'public, max-age=120, s-maxage=300', 60);
        return res.json(parsedVod);
      }
    } catch (_) {}
  }

  await withDeadline(sourceHealthMgr.hydrateFromRedis(), 0, 700);

  // Rank most reliable VOD engines FIRST (Ad-Free VidRock HLS -> VidLink Pro -> VSEmbed HD -> 2Embed HD -> AutoEmbed HD -> VidSrc Pro; VidFast blocked ERR_BLOCKED_BY_RESPONSE)
  let directVodHlsLinks = [];
  if (cleanTmdb && !isMeteredOriginHost()) {
    const vrStreams = await withDeadline(getVidRockStreamsCached({ type: isTv ? 'tv' : 'movie', tmdbId: cleanTmdb, season: s, episode: e }), [], 1800);
    directVodHlsLinks = vrStreams.map(st => {
      const vodHlsUrl = `/api/vod-hls?type=${isTv ? 'tv' : 'movie'}&tmdbId=${cleanTmdb}${isTv ? `&season=${s}&episode=${e}` : ''}&srv=${encodeURIComponent(st.server)}`;
      return {
        label: `${st.server} HD (Ad-Free HLS)`,
        url: vodHlsUrl,
        iframeUrl: `/api/hls-player?src=${encodeURIComponent(vodHlsUrl)}`,
        directUrl: vodHlsUrl,
        isHls: true,
        adFreeExtracted: true,
        sandboxSafe: true,
        sourceType: 'hls',
        tag: 'Ad-Free'
      };
    });
  }

  const candidateLinks = [
    ...directVodHlsLinks,
    ...(isTv
    ? [
        ...(cleanTmdb ? [
          { label: 'VidLink Pro', url: `https://vidlink.pro/tv/${cleanTmdb}/${s}/${e}?autoplay=1`, sandboxSafe: false, sourceType: 'clean-embed', tag: 'Clean' },
          { label: 'VSEmbed HD', url: `https://vsembed.su/embed/tv/${cleanTmdb}/${s}/${e}?autoplay=1`, sandboxSafe: false, sourceType: 'embed' }
        ] : []),
        { label: '2Embed HD', url: `https://www.2embed.cc/embedtv/${primaryImdbOrTmdb}&s=${s}&e=${e}`, sandboxSafe: true, sourceType: 'embed' },
        { label: 'AutoEmbed HD', url: `https://player.autoembed.co/embed/tv/${primaryTmdbOrImdb}/${s}/${e}?autoplay=1`, sandboxSafe: false, sourceType: 'embed' },
        {
          label: 'VidSrc Pro',
          url: cleanImdb
            ? `https://vidsrc.me/embed/tv?imdb=${cleanImdb}&season=${s}&episode=${e}&autoplay=1`
            : `https://vidsrc.me/embed/tv?tmdb=${cleanTmdb}&season=${s}&episode=${e}&autoplay=1`,
          sandboxSafe: false,
          sourceType: 'embed'
        },
        ...(cleanTmdb ? [
          { label: 'VidSrc.pm HD', url: `https://vidsrc.pm/embed/tv/${cleanTmdb}/${s}/${e}`, sandboxSafe: false, sourceType: 'embed' },
          { label: 'NontonGo HD', url: `https://www.nontongo.win/embed/tv/${cleanTmdb}/${s}/${e}`, sandboxSafe: false, sourceType: 'embed' }
        ] : [])
      ]
    : [
        ...(cleanTmdb ? [
          { label: 'VidLink Pro', url: `https://vidlink.pro/movie/${cleanTmdb}?autoplay=1`, sandboxSafe: false, sourceType: 'clean-embed', tag: 'Clean' },
          { label: 'VSEmbed HD', url: `https://vsembed.su/embed/movie/${cleanTmdb}?autoplay=1`, sandboxSafe: false, sourceType: 'embed' }
        ] : []),
        { label: '2Embed HD', url: `https://www.2embed.cc/embed/${primaryImdbOrTmdb}`, sandboxSafe: true, sourceType: 'embed' },
        { label: 'AutoEmbed HD', url: `https://player.autoembed.co/embed/movie/${primaryTmdbOrImdb}?autoplay=1`, sandboxSafe: false, sourceType: 'embed' },
        {
          label: 'VidSrc Pro',
          url: cleanImdb
            ? `https://vidsrc.me/embed/movie?imdb=${cleanImdb}&autoplay=1`
            : `https://vidsrc.me/embed/movie?tmdb=${cleanTmdb}&autoplay=1`,
          sandboxSafe: false,
          sourceType: 'embed'
        },
        ...(cleanTmdb ? [
          { label: 'VidSrc.pm HD', url: `https://vidsrc.pm/embed/movie/${cleanTmdb}`, sandboxSafe: false, sourceType: 'embed' },
          { label: 'NontonGo HD', url: `https://www.nontongo.win/embed/movie/${cleanTmdb}`, sandboxSafe: false, sourceType: 'embed' }
        ] : [])
      ])];

  // Probe candidate embed sources in parallel, capped at 1800ms so cold Workers never stall
  const DEAD_EMBED_RE = /(?:video\s+(?:not\s+found|is\s+unavailable)|media\s+(?:unavailable|not\s+found)|404\s+not\s+found|this\s+file\s+(?:no\s+longer\s+exists|was\s+deleted)|content\s+has\s+been\s+removed|no\s+sources?\s+found|we\s+are\s+unable\s+to\s+find|sorry,\s+we\s+couldn'?t\s+find)/i;
  const fallbackProbeResults = candidateLinks.map(link => ({ link, status: link.isHls ? 'verified' : 'unknown' }));
  const probeResults = await withDeadline(Promise.all(candidateLinks.map(async (link) => {
    if (link.isHls) return { link, status: 'verified' };
    try {
      const r = await extractors.safeFetch(link.url, {
        headers: {
          'User-Agent': extractors.DEFAULT_UA,
          'Accept': 'text/html,application/xhtml+xml,*/*',
          'Referer': 'https://fubustreams.app/',
          'Sec-Fetch-Dest': 'iframe',
          'Sec-Fetch-Mode': 'navigate',
          'Sec-Fetch-Site': 'cross-site'
        },
        timeoutMs: 1800,
        maxRedirects: 2,
        isBlockedPrivateHost
      });
      if (r.status === 404 || r.status === 410 || r.status === 451 || r.status >= 500) {
        try { await r.body?.cancel(); } catch (_) {}
        return { link, status: 'dead' };
      }
      if (!r.ok) {
        try { await r.body?.cancel(); } catch (_) {}
        return { link, status: 'unknown' };
      }
      const snippet = await readBoundedText(r, 16384);
      if (DEAD_EMBED_RE.test(snippet)) return { link, status: 'dead' };
      return { link, status: 'verified' };
    } catch (_) {
      return { link, status: 'unknown' };
    }
  })), fallbackProbeResults, 1800);

  const verifiedLinks = probeResults.filter(x => x.status === 'verified').map(x => x.link);
  const fallbackLinks = probeResults.filter(x => x.status === 'unknown').map(x => x.link);
  let links = verifiedLinks.length
    ? [...verifiedLinks, ...fallbackLinks.slice(0, 2)]
    : (fallbackLinks.length ? fallbackLinks : candidateLinks.slice(0, 2));
  if (links.length && !links[0]?.isHls) {
    const addonUrl = String(req.query.addon || req.headers['x-fubu-stremio-addon'] || process.env.FUBU_STREMIO_ADDON || '').trim();
    if (addonUrl && cleanImdb) {
      const stremioStreams = await withDeadline(stremioDebrid.resolveStreams({
        addonUrl,
        type: cleanType,
        imdbId: cleanImdb,
        season: cleanSeason,
        episode: cleanEp
      }), [], 1800);
      if (stremioStreams.length) {
        links = [...stremioStreams, ...links];
      }
    }
  }
  if (links.length && !links[0]?.isHls) {
    const firstEmbed = links.find(l => l?.url && !l.isHls);
    if (firstEmbed) {
      const extracted = await withDeadline(nativeExtractor.extractDirectStream(firstEmbed.url, { timeoutMs: 1800 }), null, 1800);
      if (extracted?.url) {
        const proxied = extracted.type === 'hls' ? `/api/hls-proxy?url=${encodeURIComponent(extracted.url)}` : extracted.url;
        links = [{
          label: `${firstEmbed.label.split(' ')[0]} Direct (Ad-Free)`,
          url: proxied,
          rawUrl: extracted.url,
          iframeUrl: extracted.type === 'hls' ? `/api/hls-player?src=${encodeURIComponent(proxied)}` : proxied,
          directUrl: extracted.url,
          isHls: extracted.type === 'hls',
          adFreeExtracted: true,
          sourceType: extracted.type
        }, ...links];
      }
    }
  }
  links = sourceHealthMgr.rankLinks(links);

  const payload = { links, resolvedIds: { tmdbId: cleanTmdb, imdbId: cleanImdb, mazeId: verifiedSeed?.mazeId || cleanMaze } };
  if (links.length) {
    vodLinksCache.set(vodCacheKey, payload);
    Promise.resolve()
      .then(() => upstashRedisCmd(['SET', `vod-links-v1:${vodCacheKey}`, JSON.stringify(payload), 'EX', 600]))
      .catch(() => null);
  }
  setApiCacheControl(res, 'public, max-age=120, s-maxage=300', 60);
  res.json(payload);
});

// Free Keyless Subtitles Lookup (OpenSubtitles v3 Stremio API, cached 30m)
const subtitleCache = new LRUCache({ max: 200, ttl: 30 * 60 * 1000 });
const SUB_LANG_LABELS = { eng: 'English', en: 'English', fre: 'French', fra: 'French', fr: 'French', spa: 'Spanish', es: 'Spanish', por: 'Portuguese', pt: 'Portuguese', ger: 'German', deu: 'German', de: 'German', ita: 'Italian', it: 'Italian', ara: 'Arabic', ar: 'Arabic' };
app.get('/api/subtitles', async (req, res) => {
  setApiCacheControl(res, 'public, max-age=300, s-maxage=900, stale-while-revalidate=1800', 300);
  const imdbId = /^tt\d+$/i.test(String(req.query.imdbId || '')) ? String(req.query.imdbId) : '';
  if (!imdbId) return res.json({ subtitles: [] });

  const season = /^\d+$/.test(String(req.query.season || '')) ? String(req.query.season) : '';
  const episode = /^\d+$/.test(String(req.query.episode || '')) ? String(req.query.episode) : '';
  const isTv = Boolean(season && episode);
  const cacheKey = `${imdbId}:${season}:${episode}`;
  const cached = subtitleCache.get(cacheKey);
  if (cached) return res.json({ subtitles: cached });

  try {
    const endpoint = isTv
      ? `https://opensubtitles-v3.strem.io/subtitles/series/${encodeURIComponent(imdbId)}:${season}:${episode}.json`
      : `https://opensubtitles-v3.strem.io/subtitles/movie/${encodeURIComponent(imdbId)}.json`;
    const r = await extractors.safeFetch(endpoint, {
      headers: { 'User-Agent': extractors.DEFAULT_UA, 'Accept': 'application/json' },
      timeoutMs: 5000,
      maxRedirects: 2,
      isBlockedPrivateHost
    });
    if (!r.ok) return res.json({ subtitles: [] });
    const raw = JSON.parse(await readBoundedText(r, 1024 * 1024));
    const preferred = new Set(['eng', 'en', 'fre', 'fra', 'fr', 'spa', 'es', 'por', 'pt', 'ger', 'deu', 'de', 'ita', 'it', 'ara', 'ar']);
    const seenLang = {};
    const list = [];
    for (const s of Array.isArray(raw?.subtitles) ? raw.subtitles : []) {
      const code = String(s?.lang || '').toLowerCase();
      if (!s?.url || !/^https?:\/\//i.test(s.url) || !preferred.has(code)) continue;
      const langName = SUB_LANG_LABELS[code] || code.toUpperCase();
      seenLang[langName] = (seenLang[langName] || 0) + 1;
      if (seenLang[langName] > 3) continue;
      list.push({
        id: String(s.id || list.length),
        language: code,
        label: `${langName}${seenLang[langName] > 1 ? ` #${seenLang[langName]}` : ''}`,
        format: 'srt',
        url: String(s.url),
        source: 'OpenSubtitles'
      });
      if (list.length >= 15) break;
    }
    subtitleCache.set(cacheKey, list);
    res.json({ subtitles: list });
  } catch (_) {
    res.json({ subtitles: [] });
  }
});

// Fallback lineups for non-daypart specialty channels (major sports/broadcast/news use EPG_DAYPARTS below)
const EPG_LINEUPS = {
  disney: ['Big City Greens', 'Phineas and Ferb', 'Kiff', 'Bluey Marathon', 'Wizards Beyond Waverly Place', 'Disney Channel Original Movie'],
  disneyxd: ['Gravity Falls', 'DuckTales', 'Marvel Spidey & Friends', 'Star vs. the Forces of Evil', 'Beyblade X', 'Amphibia'],
  disneyjr: ['Bluey', 'Mickey Mouse Clubhouse', 'Spidey and His Amazing Friends', 'SuperKitties', 'Pupstruction', 'Doc McStuffins'],
  cartoonnetwork: ['Teen Titans Go!', 'The Amazing World of Gumball', 'Adventure Time', 'Regular Show', 'We Bare Bears', 'Steven Universe'],
  nickelodeon: ['SpongeBob SquarePants', 'The Loud House', 'Rugrats Classics', 'Hey Arnold!', 'Avatar: The Last Airbender', 'iCarly'],
  nicktoons: ['SpongeBob Marathon', 'The Fairly OddParents', 'Danny Phantom', 'Jimmy Neutron', 'Teenage Mutant Ninja Turtles', 'Avatar Classics'],
  adultswim: ['Rick and Morty', 'Family Guy', 'Bob’s Burgers', 'American Dad!', 'Robot Chicken', 'Smiling Friends'],
  bet: ['The Game', 'Martin', 'House of Payne', 'Sistas', 'BET Hip Hop Countdown', 'BET Movie Showcase'],
  hgtv: ['House Hunters', 'Fixer Upper', 'Property Brothers', 'Home Town', 'Love It or List It', 'My Lottery Dream Home'],
  foodnetwork: ['Chopped', 'Beat Bobby Flay', 'Diners, Drive-Ins and Dives', 'Guy’s Grocery Games', 'Tournament of Champions', 'Iron Chef America'],
  id: ['See No Evil', 'Evil Lives Here', 'On the Case with Paula Zahn', 'Disappeared', 'The First 48', 'Homicide Hunter'],
  hallmark: ['Hallmark Original Movie', 'When Calls the Heart', 'The Golden Girls', 'Hallmark Mystery Feature', 'Good Witch', 'Hallmark Encore'],
  amc: ['AMC Thrillers Feature', 'The Walking Dead Universe', 'Breaking Bad Encore', 'Better Call Saul', 'AMC Blockbuster Night', 'Stories by AMC'],
  hbo: ['HBO Feature Presentation', 'The Sopranos', 'The Wire', 'Succession', 'House of the Dragon', 'Last Week Tonight']
};

// Daypart-aware broadcast fallbacks so overnight/morning/afternoon/primetime never show impossible time-of-day titles
const EPG_DAYPARTS = {
  espn: {
    overnight: ['SportsCenter Overnight', 'SportsCenter Replay', 'ESPN Films Encore'],
    morning: ['SportsCenter Morning', 'Get Up', 'First Take'],
    afternoon: ['The Pat McAfee Show', 'NBA Today', 'NFL Live', 'Around the Horn', 'Pardon the Interruption'],
    primetime: ['SportsCenter Live', 'ESPN Primetime Live', 'SportsCenter Late']
  },
  espn2: {
    overnight: ['SportsCenter Overnight', '30 for 30 Encore', 'UFC Unleashed Replay'],
    morning: ['SportsCenter AM', 'First Take Replay', 'ESPN2 Morning Studio'],
    afternoon: ['ESPN2 Live Studio', 'NFL Live Replay', 'Pardon the Interruption Encore'],
    primetime: ['ESPN2 Primetime Event', 'UFC Unleashed', 'SportsCenter Rewind']
  },
  tnt: {
    overnight: ['Inside the NBA Encore', 'TNT Late Movie', 'NBA on TNT Replay'],
    morning: ['TNT Morning Drama', 'Charmed Encore', 'Supernatural Encore'],
    afternoon: ['TNT Afternoon Movie', 'Bones Encore', 'Lucifer Encore'],
    primetime: ['TNT Pregame Show', 'NBA on TNT Showcase', 'Inside the NBA']
  },
  nbatv: {
    overnight: ['NBA GameTime Encore', 'NBA Hardwood Classics', 'NBA TV Overnight'],
    morning: ['NBA GameTime Morning', 'NBA Action', 'NBA Hardwood Classics'],
    afternoon: ['NBA Today Encore', 'Open Court', 'NBA Courtside'],
    primetime: ['NBA GameTime Live', 'NBA TV Showcase', 'Shaqtin a Fool']
  },
  tsn1: {
    overnight: ['SportsCentre Overnight', 'SC With Jay Onrait Encore', 'TSN Late Replay'],
    morning: ['SportsCentre Morning', 'TSN Morning Loop', 'First Up Highlights'],
    afternoon: ['SportsCentre Afternoon', 'OverDrive Live', 'That’s Hockey'],
    primetime: ['SportsCentre', 'TSN Hockey Tonight', 'SC With Jay Onrait']
  },
  tsn2: {
    overnight: ['SportsCentre Overnight', 'TSN Rewind', 'TSN2 Late Replay'],
    morning: ['SportsCentre Morning', 'TSN2 Morning Replay', 'NBA Highlights'],
    afternoon: ['Pardon the Interruption', 'Around the Horn', 'TSN2 Afternoon Studio'],
    primetime: ['TSN2 Live Event', 'SportsCentre', 'TSN2 Late Desk']
  },
  tsn3: {
    overnight: ['SportsCentre Overnight', 'NHL On TSN Replay', 'TSN3 Late Replay'],
    morning: ['SportsCentre Morning', 'TSN3 Morning Loop', 'SportsCentre Top 10'],
    afternoon: ['That’s Hockey', 'OverDrive Live', 'TSN Feature'],
    primetime: ['SportsCentre Live', 'NHL On TSN', 'Late SportsCentre']
  },
  tsn4: {
    overnight: ['SportsCentre Overnight', 'Leafs / Raptors Replay', 'TSN4 Late Replay'],
    morning: ['SportsCentre Morning', 'OverDrive Encore', 'TSN4 Morning Desk'],
    afternoon: ['TSN4 Live Desk', 'OverDrive', 'Leafs / Raptors Coverage'],
    primetime: ['TSN4 Primetime Live', 'SportsCentre', 'SportsCentre Late']
  },
  tsn5: {
    overnight: ['SportsCentre Overnight', 'Formula 1 Replay', 'TSN5 Late Replay'],
    morning: ['SportsCentre Morning', 'TSN5 Morning Loop', 'ESPN 30 for 30'],
    afternoon: ['TSN5 Sports Desk', 'OverDrive Live', 'Hockey Night Feature'],
    primetime: ['TSN5 Primetime Live', 'SportsCentre', 'TSN Late']
  },
  sportsnet: {
    overnight: ['Sportsnet Central Overnight', 'NHL Highlights Encore', 'Sportsnet Late Replay'],
    morning: ['Sportsnet Central Morning', 'SN Plays of the Month', 'Blue Jays / Raptors Replay'],
    afternoon: ['Sportsnet Afternoon Desk', 'Tim & Friends', 'Hockey Central'],
    primetime: ['Sportsnet Central', 'Hockey Central Live', 'Sportsnet Late']
  },
  sportsnet1: {
    overnight: ['Sportsnet Central Overnight', 'Sportsnet One Encore', 'NHL Highlights Replay'],
    morning: ['Sportsnet Central Morning', 'NBA Courtside Encore', 'Misplays of the Month'],
    afternoon: ['Sportsnet One Live', 'Blue Jays / Raptors Central', 'SN Rewind'],
    primetime: ['Sportsnet One Primetime', 'Sportsnet Central', 'Sportsnet One Late']
  },
  sportsnet360: {
    overnight: ['Sportsnet Central Overnight', 'Sportsnet 360 Encore', 'WWE / UFC Replay'],
    morning: ['Sportsnet Central Morning', 'Top 50 Plays', 'Sportsnet 360 Desk'],
    afternoon: ['Sportsnet 360 Live Desk', 'Hockey Central', 'SN Rewind'],
    primetime: ['WWE / UFC Tonight', 'Sportsnet Central', 'Sportsnet 360 Late']
  },
  skysports: {
    overnight: ['Sky Sports News Overnight', 'Premier League Replay', 'Sky Sports Highlights'],
    morning: ['Good Morning Sports Fans', 'Sky Sports News HQ', 'Premier League Review'],
    afternoon: ['Sky Sports News Live', 'F1 Show', 'Golf Central'],
    primetime: ['Sky Sports Main Event Live', 'Premier League Review', 'Sky Sports Tonight']
  },
  fs1: {
    overnight: ['FS1 Overnight Encore', 'FS1 Sports Highlights', 'TMZ Sports Replay'],
    morning: ['The Carton Show', 'First Things First', 'Undisputed'],
    afternoon: ['The Herd with Colin Cowherd', 'Speak', 'NASCAR Race Hub'],
    primetime: ['FS1 Live Event', 'FS1 Primetime Desk', 'TMZ Sports']
  },
  yes: {
    overnight: ['Yankees Classics', 'YES Overnight Encore', 'Brooklyn Nets Replay'],
    morning: ['YES Morning Encore', 'Yankees Classics', 'YES CenterStage'],
    afternoon: ['The Michael Kay Show', 'Brooklyn Nets Magazine', 'YES Pregame'],
    primetime: ['YES Live Broadcast', 'Nets / Yankees Live', 'YES Postgame']
  },
  msg: {
    overnight: ['MSG Vault', 'Classic Knicks Moments', 'MSG Overnight Replay'],
    morning: ['MSG Morning Encore', 'Beginnings', 'MSG 150 Replay'],
    afternoon: ['MSG PM', 'MSG 150', 'Beginnings'],
    primetime: ['Knicks / Rangers Live', 'MSG Postgame', 'MSG Vault']
  },
  nflnet: {
    overnight: ['NFL Total Access Encore', 'NFL Classics', 'NFL Network Overnight'],
    morning: ['Good Morning Football', 'NFL Total Access Replay', 'NFL Films Presents'],
    afternoon: ['NFL Now', 'The Insiders', 'A Football Life'],
    primetime: ['NFL Total Access', 'NFL Primetime Replay', 'NFL GameDay']
  },
  mlbnet: {
    overnight: ['Quick Pitch Encore', 'MLB Network Presents', 'MLB Classics'],
    morning: ['Hot Stove', 'MLB Central', 'Quick Pitch'],
    afternoon: ['High Heat', 'MLB Now', 'Intentional Talk'],
    primetime: ['MLB Tonight', 'Quick Pitch', 'MLB Network Showcase']
  },
  nhlnet: {
    overnight: ['On The Fly Encore', 'NHL Classics', 'NHL Network Overnight'],
    morning: ['On The Fly', 'NHL Tonight Replay', 'NHL Network Originals'],
    afternoon: ['NHL Now', 'NHL Tonight Preview', 'NHL Classics'],
    primetime: ['NHL Tonight', 'On The Fly', 'NHL Network Showcase']
  },
  abc: {
    overnight: ['ABC News Overnight', 'Nightline Encore', 'World News Now'],
    morning: ['Good Morning America', 'The View', 'ABC News Live'],
    afternoon: ['GMA3', 'General Hospital', 'ABC News Live'],
    primetime: ['World News Tonight', 'ABC Primetime', 'Nightline']
  },
  cbs: {
    overnight: ['CBS News Overnight', 'The Late Show Encore', 'CBS News 24/7'],
    morning: ['CBS Mornings', 'The Price Is Right', 'CBS News 24/7'],
    afternoon: ['The Talk', 'CBS News Live', 'CBS Afternoon'],
    primetime: ['CBS Evening News', '60 Minutes', 'CBS Primetime']
  },
  nbc: {
    overnight: ['NBC News Overnight', 'The Tonight Show Encore', 'Early Today'],
    morning: ['TODAY Live', 'TODAY with Hoda & Jenna', 'NBC News NOW'],
    afternoon: ['NBC News Daily', 'NBC Afternoon', 'NBC News NOW'],
    primetime: ['NBC Nightly News', 'NBC Primetime', 'The Tonight Show']
  },
  fox: {
    overnight: ['FOX LiveNOW Overnight', 'FOX Late Encore', 'FOX Weather Live'],
    morning: ['FOX Morning News', 'FOX LiveNOW', 'FOX Daytime'],
    afternoon: ['FOX LiveNOW', 'FOX Afternoon', 'FOX Local News'],
    primetime: ['FOX Prime Showcase', 'Local News at 10', 'FOX Late Night']
  },
  cnn: {
    overnight: ['CNN Newsroom Live', 'CNN International', 'CNN Headlines'],
    morning: ['CNN This Morning', 'CNN News Central', 'Inside Politics'],
    afternoon: ['CNN News Central', 'The Lead with Jake Tapper', 'The Situation Room'],
    primetime: ['Erin Burnett OutFront', 'Anderson Cooper 360', 'The Source with Kaitlan Collins']
  },
  cnbc: {
    overnight: ['CNBC Overnight', 'Worldwide Exchange', 'Shark Tank Encore'],
    morning: ['Squawk Box', 'Squawk on the Street', 'Money Movers'],
    afternoon: ['Power Lunch', 'Closing Bell', 'Fast Money'],
    primetime: ['Mad Money', 'Shark Tank', 'American Greed']
  },
  foxnews: {
    overnight: ['Fox News @ Night Encore', 'Fox News Live', 'Fox & Friends First'],
    morning: ['Fox & Friends', 'America’s Newsroom', 'The Faulkner Focus'],
    afternoon: ['Outnumbered', 'America Reports', 'The Five'],
    primetime: ['Special Report', 'Jesse Watters Primetime', 'Hannity', 'Fox News @ Night']
  },
  icitele: {
    overnight: ['Le Téléjournal Montréal (Reprise)', 'Cinéma ICI Télé', 'ICI RDI en direct'],
    morning: ['ICI RDI Matin', 'Médium large / Matinée', 'Le Téléjournal Midi'],
    afternoon: ['ICI Télé Après-midi', 'La semaine verte / Enquête', 'Le Téléjournal 18 h'],
    primetime: ['STAT', 'Indéfendable / Infoman', 'Tout le monde en parle', 'Le Téléjournal 22 h']
  },
  icirdi: {
    overnight: ['Le Téléjournal (Reprise)', 'RDI Nuit en continu', '24•60 (Reprise)'],
    morning: ["D'abord l'info", 'RDI Matin', 'RDI en direct'],
    afternoon: ['Mordus de politique', 'RDI Direct', 'Zone Info'],
    primetime: ['Le Téléjournal avec Céline Galipeau', '24•60', 'Les coulisses du pouvoir']
  },
  tva: {
    overnight: ['TVA Nouvelles Nuit', 'Cinéma TVA', 'Salut Bonjour (Reprise)'],
    morning: ['Salut Bonjour', 'Ça finit bien la semaine', 'TVA Nouvelles Midi'],
    afternoon: ['TVA Après-midi', 'La Poule aux œufs d’or', 'TVA Nouvelles 17 h'],
    primetime: ['Indéfendable', 'Chanteurs masqués / La Voix', 'TVA Nouvelles 22 h']
  },
  lcn: {
    overnight: ['LCN Nuit en continu', 'La Joute (Reprise)', 'TVA Nouvelles (Reprise)'],
    morning: ['LCN Matin', 'Mario Dumont en direct', 'Le Bilan (Reprise)'],
    afternoon: ['LCN Maintenant', 'La Joute', 'TVA Nouvelles 17 h'],
    primetime: ['Le Bilan', 'TVA Nouvelles 22 h', 'LCN Soirée']
  },
  noovo: {
    overnight: ['Noovo Info (Reprise)', 'Cinéma Noovo', 'Un souper presque parfait (Reprise)'],
    morning: ['Noovo Le Fil Matin', 'Occupation Double (Reprise)', 'Noovo Midi'],
    afternoon: ['Un souper presque parfait', 'La semaine des 4 Julie', 'Noovo Info 17 h'],
    primetime: ['Big Brother Célébrités / OD', 'Les Traîtres', 'Noovo Info 22 h']
  },
  rdsinfo: {
    overnight: ['Sports 30 en boucle', 'Le 5 à 7 (Reprise)', 'L’Antichambre (Reprise)'],
    morning: ['Sports 30 Matin', 'On jase en direct', 'Sports 30 Midi'],
    afternoon: ['Sports 30 Direct', 'Le 5 à 7', 'Hockey 360'],
    primetime: ['Sports 30 Soirée', 'L’Antichambre', 'Sports 30 Express']
  },
  globalmontreal: {
    overnight: ['Global News Montreal Replay', 'Global Overnight', 'ET Canada Encore'],
    morning: ['Global News Morning Montreal', 'The Morning Show', 'Global News at Noon'],
    afternoon: ['Days of Our Lives', 'Global News Montreal Live', 'Global News at 5:30'],
    primetime: ['Global News at 6 Montreal', 'Global National', 'Global News at 11 Montreal']
  },
  citytv: {
    overnight: ['CityNews Montreal Encore', 'Late Night on Citytv', 'Citytv Overnight'],
    morning: ['Breakfast Television Montreal', 'Cityline', 'CityNews at Noon'],
    afternoon: ['Citytv Afternoon', 'Hudson & Rex', 'CityNews Montreal'],
    primetime: ['Law & Order Toronto', 'Chicago Fire / Med', 'CityNews Tonight']
  },
  savoirmedia: {
    overnight: ['Documentaires Savoir média', 'Conférences Montréal', 'Science & Société'],
    morning: ['Savoir Matin', 'Économie & Innovation', 'Histoire du Québec'],
    afternoon: ['Culture & Idées', 'Université en direct', 'Documentaires Québec'],
    primetime: ['Grands Entretiens', 'Docu-série Savoir', 'Regards sur Montréal']
  },
  icimontreal: {
    overnight: ['ICI Montréal Nuit', 'Musique & Culture Montréal', 'Rediffusion ICI'],
    morning: ['Bonjour Montréal', 'Communautés en direct', 'Journal ICI Midi'],
    afternoon: ['Montréal Multiculturel', 'Magazines ICI', 'ICI Infos Montréal'],
    primetime: ['Édition du soir Montréal', 'Cinéma du Monde', 'Soirée ICI Montréal']
  }
};

function getDayOfWeekInTimeZone(dateObj, timeZone = 'America/New_York') {
  try {
    const wk = new Intl.DateTimeFormat('en-US', { timeZone, weekday: 'short' }).format(dateObj);
    const map = { Sun: 0, Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6 };
    return map[wk] ?? dateObj.getDay();
  } catch (_) {
    return dateObj.getDay();
  }
}

function getDaypartKey(hour24) {
  const h = ((Number(hour24) || 0) % 24 + 24) % 24;
  if (h >= 23 || h < 6) return 'overnight';
  if (h >= 6 && h < 12) return 'morning';
  if (h >= 12 && h < 17) return 'afternoon';
  return 'primetime';
}

function resolveDaypartProgram(ch, slotHour24, dayOfWeek) {
  const h = ((Number(slotHour24) || 0) % 24 + 24) % 24;
  const daypart = getDaypartKey(h);

  // Exact-time / exact-weekday broadcast guards
  if (ch.slug === 'sportsnet1' && h === 12) return 'Hockey Central at Noon';
  if (ch.slug === 'skysports' && dayOfWeek === 1 && h >= 19 && h <= 21) return 'Monday Night Football';
  if (ch.slug === 'espn' && dayOfWeek === 6 && h >= 9 && h <= 11) return 'College GameDay';
  if (ch.slug === 'icirdi') {
    const isWeekday = dayOfWeek >= 1 && dayOfWeek <= 5;
    if (h >= 6 && h <= 8) return isWeekday ? "D'abord l'info" : 'RDI Matin Week-end';
    if (h >= 9 && h <= 11) return isWeekday ? 'RDI Matin' : 'RDI Matin Week-end';
    if (h === 12) return isWeekday ? 'Mordus de politique' : 'RDI en direct';
  }

  const dp = EPG_DAYPARTS[ch.slug];
  if (dp && Array.isArray(dp[daypart]) && dp[daypart].length) {
    const list = dp[daypart];
    return list[h % list.length];
  }

  const generic = EPG_LINEUPS[ch.slug];
  if (generic && generic.length) {
    return generic[h % generic.length];
  }

  if (daypart === 'overnight') {
    const ov = [`${ch.name} Overnight`, `${ch.name} Late Replay`, `${ch.name} Encore`];
    return ov[h % ov.length];
  }
  const fallback = [`${ch.name} Live Broadcast`, `${ch.name} Prime Edition`, `${ch.name} Showcase`];
  return fallback[h % fallback.length];
}

function sanitizeTimeZone(tzInput) {
  const candidate = String(tzInput || '').trim();
  if (candidate && candidate.length <= 64) {
    try {
      new Intl.DateTimeFormat('en-US', { timeZone: candidate }).format(0);
      return candidate;
    } catch (_) {}
  }
  return 'America/New_York';
}

function formatClock(dateObj, timeZone = 'America/New_York') {
  try {
    return new Intl.DateTimeFormat('en-US', {
      timeZone,
      hour: 'numeric',
      minute: '2-digit',
      hour12: true
    }).format(dateObj);
  } catch (_) {
    let h = dateObj.getHours();
    const m = String(dateObj.getMinutes()).padStart(2, '0');
    const ampm = h >= 12 ? 'PM' : 'AM';
    h = h % 12 || 12;
    return `${h}:${m} ${ampm}`;
  }
}

function getHourInTimeZone(dateObj, timeZone = 'America/New_York') {
  try {
    const parts = new Intl.DateTimeFormat('en-US', {
      timeZone,
      hour: 'numeric',
      hour12: false
    }).formatToParts(dateObj);
    const hr = Number(parts.find(p => p.type === 'hour')?.value);
    return Number.isFinite(hr) ? (hr % 24) : dateObj.getHours();
  } catch (_) {
    return dateObj.getHours();
  }
}

function getDateIsoInTimeZone(ms, timeZone = 'America/New_York') {
  try {
    return new Intl.DateTimeFormat('en-CA', {
      timeZone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit'
    }).format(new Date(ms));
  } catch (_) {
    return new Date(ms).toISOString().slice(0, 10);
  }
}

// Hybrid Cloud Storage (Vercel Private Blob in Production + Async Atomic Local Disk Fallback)
const localStorePath = IS_CF_WORKER
  ? ''
  : process.env.VERCEL
  ? path.join(os.tmpdir(), 'fubustreams-store.json')
  : path.join(__dirname, '.fubustreams-store.json');
const memKvStore = new LRUCache({ max: 2000, ttl: 30 * 24 * 60 * 60 * 1000 });

function loadLocalStoreMap() {
  if (IS_CF_WORKER || !localStorePath) return;
  try {
    if (fs.existsSync(localStorePath)) {
      const parsed = JSON.parse(fs.readFileSync(localStorePath, 'utf8'));
      for (const [k, v] of Object.entries(parsed || {})) memKvStore.set(k, v);
    }
  } catch (_) {}
}
loadLocalStoreMap();

let persistTimer = null;
let persistInFlight = false;
let persistPending = false;
async function flushLocalStoreAsync() {
  if (IS_CF_WORKER || !localStorePath) return;
  if (persistInFlight) { persistPending = true; return; }
  persistInFlight = true;
  try {
    const obj = {};
    for (const [k, v] of memKvStore.entries()) obj[k] = v;
    const tmpPath = `${localStorePath}.${process.pid}.tmp`;
    await fs.promises.writeFile(tmpPath, JSON.stringify(obj), 'utf8');
    await fs.promises.rename(tmpPath, localStorePath);
  } catch (_) {
  } finally {
    persistInFlight = false;
    if (persistPending) {
      persistPending = false;
      flushLocalStoreAsync().catch(() => {});
    }
  }
}

function persistLocalStore() {
  if (IS_CF_WORKER || !localStorePath) return;
  if (persistTimer) return;
  persistTimer = setTimeout(() => {
    persistTimer = null;
    flushLocalStoreAsync().catch(() => {});
  }, 250);
}

async function readStreamToString(stream) {
  const chunks = [];
  for await (const chunk of stream) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return Buffer.concat(chunks).toString('utf8');
}

async function upstashRedisCmd(commandArr) {
  const url = String(process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/+$/, '');
  const token = String(process.env.UPSTASH_REDIS_REST_TOKEN || '').trim();
  if (!url || !token || !Array.isArray(commandArr) || !commandArr.length) return null;
  try {
    const r = await fetch(url, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${token}`,
        'Content-Type': 'application/json'
      },
      body: JSON.stringify(commandArr),
      signal: AbortSignal.timeout(2500)
    });
    if (!r.ok) return null;
    const json = await r.json().catch(() => null);
    return json ? json.result : null;
  } catch (_) {
    return null;
  }
}

async function kvGet(key) {
  if (process.env.UPSTASH_REDIS_REST_URL && process.env.UPSTASH_REDIS_REST_TOKEN) {
    const raw = await upstashRedisCmd(['GET', `fubustreams:${key}`]);
    if (typeof raw === 'string' && raw) {
      try {
        const parsed = JSON.parse(raw);
        memKvStore.set(key, parsed);
        return parsed;
      } catch (_) {}
    }
  }
  const cfKv = globalThis.__FUBU_KV__;
  if (cfKv && typeof cfKv.get === 'function') {
    try {
      const raw = await cfKv.get(`fubustreams:${key}`, 'json');
      if (raw !== null && raw !== undefined) {
        memKvStore.set(key, raw);
        return raw;
      }
    } catch (_) {}
  }
  if (vercelBlob && process.env.BLOB_READ_WRITE_TOKEN && Date.now() >= blobQuotaBlockedUntil) {
    try {
      const res = await vercelBlob.get(`fubustreams/${key}.json`, { access: 'private', useCache: false });
      if (res && res.statusCode === 200 && res.stream) {
        const txt = await readStreamToString(res.stream);
        const parsed = JSON.parse(txt);
        memKvStore.set(key, parsed);
        return parsed;
      }
      return null;
    } catch (err) {
      if (/403|402|forbidden|quota|limit/i.test(String(err?.message || ''))) {
        blobQuotaBlockedUntil = Date.now() + 10 * 60 * 1000;
      }
      return memKvStore.get(key) || null;
    }
  }
  return memKvStore.get(key) || null;
}

async function kvSet(key, value) {
  memKvStore.set(key, value);
  if (process.env.UPSTASH_REDIS_REST_URL && process.env.UPSTASH_REDIS_REST_TOKEN) {
    const ok = await upstashRedisCmd(['SET', `fubustreams:${key}`, JSON.stringify(value)]);
    if (ok === 'OK') return 'Upstash Redis (Distributed)';
  }
  const cfKv = globalThis.__FUBU_KV__;
  if (cfKv && typeof cfKv.put === 'function') {
    try {
      await cfKv.put(`fubustreams:${key}`, JSON.stringify(value));
      return 'Cloudflare KV (Edge)';
    } catch (_) {}
  }
  if (vercelBlob && process.env.BLOB_READ_WRITE_TOKEN && Date.now() >= blobQuotaBlockedUntil) {
    try {
      await vercelBlob.put(`fubustreams/${key}.json`, JSON.stringify(value), {
        access: 'private',
        allowOverwrite: true,
        addRandomSuffix: false,
        cacheControlMaxAge: 0,
        contentType: 'application/json'
      });
      return 'Vercel Blob (Cloud)';
    } catch (err) {
      if (/403|402|forbidden|quota|limit/i.test(String(err?.message || ''))) {
        blobQuotaBlockedUntil = Date.now() + 10 * 60 * 1000;
      }
      persistLocalStore();
      return 'Local Store (Fallback)';
    }
  }
  persistLocalStore();
  return 'Local Store';
}

// Local SVG QR Generator (zero third-party tracking/404s)
app.get('/api/qr.svg', async (req, res) => {
  const data = String(req.query.data || '').trim().slice(0, 600);
  if (!data) return res.status(400).send('Missing data');
  try {
    const svg = QRCode
      ? await QRCode.toString(data, { type: 'svg', margin: 1, color: { dark: '#07080f', light: '#ffffff' } })
      : `<svg xmlns="http://www.w3.org/2000/svg" width="140" height="140"><rect width="100%" height="100%" fill="#fff"/><text x="50%" y="50%" text-anchor="middle" font-size="12">QR Ready</text></svg>`;
    res.setHeader('Content-Type', 'image/svg+xml; charset=utf-8');
    res.setHeader('Cache-Control', 'public, max-age=300');
    res.send(svg);
  } catch (err) {
    res.status(500).send('QR error');
  }
});

function isExplicitOwner(req) {
  if (req.fubuAuth?.valid && req.fubuAuth.role === 'owner') return true;
  const cookies = parseCookies(req);
  const session = verifySessionToken(cookies[SESSION_COOKIE_NAME]);
  if (session?.role === 'owner') return true;
  const headerKey = String(req.headers['x-admin-key'] || '').trim();
  const activeAdminKey = getAdminKey();
  return Boolean(activeAdminKey && headerKey && timingSafeStrEqual(headerKey, activeAdminKey));
}

// Multi-User 6-Digit Cloud Sync PIN API (Protected with writeToken / session ownership)
app.post('/api/cloud-sync', async (req, res) => {
  const { profile, pin = '', label = '', writeToken = '' } = req.body || {};
  if (!profile || typeof profile !== 'object') {
    return res.status(400).json({ error: 'Missing profile payload' });
  }
  const serialized = JSON.stringify(profile);
  if (serialized.length > 260000) {
    return res.status(413).json({ error: 'Profile payload too large' });
  }
  const providedWriteToken = String(writeToken || req.headers['x-fubu-write-token'] || '').trim();
  const callerOwner = req.fubuAuth?.valid ? String(req.fubuAuth.code || '') : '';

  let cleanPin = String(pin || '').replace(/\D/g, '');
  let existing = null;
  if (/^\d{6}$/.test(cleanPin)) {
    existing = await kvGet(`sync-${cleanPin}`);
    if (existing) {
      const tokenMatches = Boolean(existing.writeToken && providedWriteToken && timingSafeStrEqual(providedWriteToken, existing.writeToken));
      const sessionMatches = Boolean(callerOwner && existing.ownerCode && callerOwner === existing.ownerCode);
      const isOwnerAdmin = isExplicitOwner(req);
      // Require valid writeToken, matching authenticated invite code, or explicit Owner auth to overwrite an existing PIN
      if (!tokenMatches && !sessionMatches && !isOwnerAdmin && (existing.writeToken || existing.ownerCode)) {
        return res.status(403).json({ error: 'This Cloud PIN belongs to another device. Clear the PIN to create your own.' });
      }
    }
  } else {
    for (let attempt = 0; attempt < 8; attempt++) {
      const candidate = String(crypto.randomInt(100000, 1000000));
      if (!memKvStore.has(`sync-${candidate}`) && !(await kvGet(`sync-${candidate}`))) {
        cleanPin = candidate;
        break;
      }
    }
    if (!/^\d{6}$/.test(cleanPin)) cleanPin = String(crypto.randomInt(100000, 1000000));
  }

  const activeWriteToken = existing?.writeToken || crypto.randomBytes(16).toString('hex');
  const record = {
    pin: cleanPin,
    label: String(label || profile.profileName || 'Fubustreams Profile').slice(0, 32),
    writeToken: activeWriteToken,
    ownerCode: existing?.ownerCode || callerOwner || '',
    updatedAt: Date.now(),
    profile
  };
  const storage = await kvSet(`sync-${cleanPin}`, record);
  res.json({
    ok: true,
    pin: cleanPin,
    formattedPin: `${cleanPin.slice(0, 3)}-${cleanPin.slice(3)}`,
    writeToken: activeWriteToken,
    label: record.label,
    storage,
    updatedAt: record.updatedAt
  });
});

app.get('/api/cloud-sync/:pin', cloudReadLimiter, async (req, res) => {
  const cleanPin = String(req.params.pin || '').replace(/\D/g, '');
  if (!/^\d{6}$/.test(cleanPin)) {
    return res.status(400).json({ error: 'Enter a valid 6-digit Sync PIN (e.g. 849-201)' });
  }
  const record = await kvGet(`sync-${cleanPin}`);
  if (!record || !record.profile) {
    return res.status(404).json({ error: 'No cloud profile found for that 6-digit PIN' });
  }
  // When Private Beta Gate is enabled, prevent other testers from enumerating and reading someone else's profile/M3U URLs
  if (isAccessGateEnabled() && record.ownerCode) {
    const callerOwner = req.fubuAuth?.valid ? String(req.fubuAuth.code || '') : '';
    const providedToken = String(req.query.token || req.headers['x-fubu-write-token'] || '').trim();
    const tokenMatches = Boolean(record.writeToken && providedToken && timingSafeStrEqual(providedToken, record.writeToken));
    if (callerOwner !== record.ownerCode && !isExplicitOwner(req) && !tokenMatches) {
      return res.status(403).json({ error: 'This Cloud PIN belongs to another beta account.' });
    }
  }
  res.json({
    ok: true,
    pin: cleanPin,
    formattedPin: `${cleanPin.slice(0, 3)}-${cleanPin.slice(3)}`,
    label: record.label || 'Fubustreams Profile',
    updatedAt: record.updatedAt,
    profile: record.profile
  });
});

// Phone-to-TV Companion Remote & Instant Cast Relay (2-hour TTL + roomToken / session ownership)
const TV_ROOM_TTL_MS = 2 * 60 * 60 * 1000;
const tvRoomStore = new LRUCache({ max: 500, ttl: TV_ROOM_TTL_MS });

function isTvRoomAuthorized(req, room, providedToken = '') {
  if (!room) return false;
  if (isExplicitOwner(req)) return true;
  if (room.roomToken && providedToken && timingSafeStrEqual(providedToken, room.roomToken)) return true;
  const callerOwner = req.fubuAuth?.valid ? String(req.fubuAuth.code || '') : '';
  if (callerOwner && room.ownerCode && callerOwner === room.ownerCode) return true;
  // Legacy room without roomToken in unlocked local dev
  if (!isAccessGateEnabled() && !room.roomToken) return true;
  return false;
}

const hasPersistentTvKv = () => Boolean(globalThis.__FUBU_KV__ || (process.env.VERCEL && vercelBlob && process.env.BLOB_READ_WRITE_TOKEN));

async function loadTvRoom(code) {
  const mem = tvRoomStore.get(code);
  if (mem) {
    if (mem.expiresAt && Date.now() > mem.expiresAt) {
      tvRoomStore.delete(code);
      return null;
    }
    return mem;
  }
  if (!hasPersistentTvKv()) return null;
  const persisted = await kvGet(`tv-${code}`);
  if (!persisted || typeof persisted !== 'object') return null;
  if (persisted.expiresAt && Date.now() > persisted.expiresAt) {
    memKvStore.delete(`tv-${code}`);
    return null;
  }
  tvRoomStore.set(code, persisted);
  return persisted;
}

async function saveTvRoom(code, room) {
  tvRoomStore.set(code, room);
  if (hasPersistentTvKv()) {
    await kvSet(`tv-${code}`, room);
    try {
      const idx = (await kvGet('tv-devices-index')) || {};
      const now = Date.now();
      const nextIdx = {};
      for (const [k, exp] of Object.entries(idx)) {
        if (exp && exp > now) nextIdx[k] = exp;
      }
      nextIdx[code] = room.expiresAt || (now + TV_ROOM_TTL_MS);
      await kvSet('tv-devices-index', nextIdx);
    } catch (_) {}
    return globalThis.__FUBU_KV__ ? 'Cloudflare KV (2h TTL)' : 'Vercel Blob (2h TTL)';
  }
  return 'Memory (2h TTL)';
}

const castHlsStore = new LRUCache({ max: 200, ttl: 2 * 60 * 60 * 1000 });
async function saveCastSession(token, data) {
  castHlsStore.set(token, data);
  if (globalThis.__FUBU_KV__) {
    try { await kvSet(`cast-${token}`, data); } catch (_) {}
  }
}
async function loadCastSession(token) {
  const mem = castHlsStore.get(token);
  if (mem) return mem;
  if (globalThis.__FUBU_KV__) {
    const kv = await kvGet(`cast-${token}`);
    if (kv && (!kv.expiresAt || Date.now() <= kv.expiresAt)) {
      castHlsStore.set(token, kv);
      return kv;
    }
  }
  return null;
}

async function resolveCastPlaylistToSession({ rawUrl, req, hostUrl }) {
  // Resolve /api/vod-hls, /api/clean-hls, or /api/hls-proxy into a concrete media playlist + segment list
  let targetUrl = '';
  let headers = { 'User-Agent': extractors.DEFAULT_UA, 'Accept': '*/*' };

  if (/^\/api\/vod-hls\b/i.test(rawUrl)) {
    const u = new URL(rawUrl, 'https://fubustreams.local');
    const type = u.searchParams.get('type') === 'tv' ? 'tv' : 'movie';
    const tmdbId = /^\d+$/.test(String(u.searchParams.get('tmdbId') || '')) ? String(u.searchParams.get('tmdbId')) : '';
    const season = Math.max(1, Number(u.searchParams.get('season')) || 1);
    const episode = Math.max(1, Number(u.searchParams.get('episode')) || 1);
    const srv = String(u.searchParams.get('srv') || 'Nova').replace(/[^A-Za-z0-9_-]/g, '').slice(0, 24);
    if (tmdbId) {
      const streams = await getVidRockStreamsCached({ type, tmdbId, season, episode });
      const match = streams.find(x => x.server.toLowerCase() === srv.toLowerCase()) || streams[0];
      if (match?.url) {
        targetUrl = match.url;
        headers.Referer = 'https://vidrock.net/';
        headers.Origin = 'https://vidrock.net';
      }
    }
  } else if (/^\/api\/clean-hls\b/i.test(rawUrl)) {
    const u = new URL(rawUrl, 'https://fubustreams.local');
    const provider = String(u.searchParams.get('p') || '').trim().toLowerCase();
    const target = await resolveCleanHlsTarget(provider, {
      slug: u.searchParams.get('slug') || '',
      name: u.searchParams.get('n') || '',
      code: u.searchParams.get('c') || '',
      d: u.searchParams.get('d') || '0',
      id: u.searchParams.get('id') || ''
    }, false);
    if (target?.m3u8Url) {
      targetUrl = target.m3u8Url;
      if (target.referer) headers.Referer = target.referer;
      if (target.origin) headers.Origin = target.origin;
    }
  } else if (/^\/api\/hls-proxy\b/i.test(rawUrl)) {
    const u = new URL(rawUrl, 'https://fubustreams.local');
    const rawU = u.searchParams.get('url') || '';
    const parsedInput = extractors.parseStreamInput(rawU);
    targetUrl = parsedInput.url;
    const decH = extractors.decodeHeaderParam(u.searchParams.get('h'), targetUrl, isBlockedPrivateHost);
    const san = extractors.sanitizeCustomHeaders({ ...parsedInput.headers, ...decH }, targetUrl, isBlockedPrivateHost);
    headers = { ...headers, ...san.upstreamHeaders };
  }

  if (!targetUrl || !/^https?:\/\//i.test(targetUrl)) return null;

  const fetchM3u8 = async (urlToFetch) => {
    const r = await extractors.safeFetch(urlToFetch, { headers, timeoutMs: 9000, maxRedirects: 3, isBlockedPrivateHost });
    if (!r.ok) { try { await r.body?.cancel(); } catch (_) {} return null; }
    const txt = await readBoundedText(r, 2 * 1024 * 1024);
    if (!txt.trimStart().startsWith('#EXTM3U')) return null;
    return { txt, finalUrl: r.finalUrl || urlToFetch };
  };

  let fetched = await fetchM3u8(targetUrl);
  if (!fetched) return null;

  // If Master Playlist, pick the best H.264 / <=1080p variant so Chromecast hardware decoder never hangs
  if (fetched.txt.includes('#EXT-X-STREAM-INF')) {
    const lines = fetched.txt.split(/\r?\n/);
    const variants = [];
    for (let i = 0; i < lines.length; i++) {
      if (lines[i].trim().startsWith('#EXT-X-STREAM-INF') && i + 1 < lines.length) {
        const bwM = lines[i].match(/BANDWIDTH=(\d+)/i);
        const resM = lines[i].match(/RESOLUTION=\d+x(\d+)/i);
        const nextLine = (lines[i + 1] || '').trim();
        if (nextLine && !nextLine.startsWith('#')) {
          variants.push({
            bw: bwM ? Number(bwM[1]) : 0,
            h: resM ? Number(resM[1]) : 720,
            url: new URL(nextLine, fetched.finalUrl).href
          });
        }
      }
    }
    if (variants.length) {
      const safe = variants.filter(v => v.h <= 1080).sort((a, b) => b.bw - a.bw)[0] || variants[0];
      const sub = await fetchM3u8(safe.url);
      if (sub) fetched = sub;
    }
  }

  const base = new URL(fetched.finalUrl);
  const segUrls = [];
  const keyUrls = [];
  const lines = fetched.txt.split(/\r?\n/);
  const isLive = !fetched.txt.includes('#EXT-X-ENDLIST');
  const token = crypto.randomBytes(12).toString('hex');
  const templateLines = [];

  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    const trimmed = line.trim();
    if (!trimmed) { templateLines.push(line); continue; }
    if (trimmed.startsWith('#')) {
      if (isAdTrackerUrl(trimmed)) continue;
      if (/URI="([^"]+)"/i.test(trimmed)) {
        templateLines.push(trimmed.replace(/URI="([^"]+)"/gi, (_m, uri) => {
          try {
            const abs = new URL(uri, base).href;
            const kIdx = keyUrls.push(abs) - 1;
            return `URI="__ORIGIN__/api/cast-hls/${token}/key/${kIdx}"`;
          } catch (_) { return `URI="${uri}"`; }
        }));
      } else {
        templateLines.push(line);
      }
      continue;
    }
    try {
      const abs = new URL(trimmed, base).href;
      if (isAdTrackerUrl(abs)) continue;
      const sIdx = segUrls.push(abs) - 1;
      const ext = /\.m4s(\?|$)/i.test(abs) ? 'm4s' : 'ts';
      templateLines.push(`__ORIGIN__/api/cast-hls/${token}/seg/${sIdx}.${ext}`);
    } catch (_) {
      templateLines.push(line);
    }
  }

  if (!segUrls.length) return null;
  const sessionData = {
    token,
    mediaPlaylistUrl: fetched.finalUrl,
    headers,
    isLive,
    playlistTemplate: templateLines.join('\n'),
    segUrls,
    segBaseOffset: 0,
    keyUrls,
    expiresAt: Date.now() + 2 * 60 * 60 * 1000
  };
  await saveCastSession(token, sessionData);
  return { token, signedUrl: `/api/cast-hls/${token}/playlist.m3u8` };
}

app.get('/api/cast-hls/:token/playlist.m3u8', async (req, res) => {
  applyStreamProxyCorsHeaders(res, { stripCsp: true });
  const sess = await loadCastSession(String(req.params.token || ''));
  if (!sess) return res.status(404).send('Cast session expired');
  const proto = req.headers['x-forwarded-proto'] ? String(req.headers['x-forwarded-proto']).split(',')[0].trim() : (req.secure ? 'https' : 'http');
  const host = req.headers['x-forwarded-host'] || req.headers.host || '';
  const origin = host ? `${proto}://${host}` : '';

  // For live streams, refresh segment list from mediaPlaylistUrl using a rolling window so in-flight segment fetches never 404
  if (sess.isLive && sess.mediaPlaylistUrl) {
    try {
      const r = await extractors.safeFetch(sess.mediaPlaylistUrl, { headers: sess.headers, timeoutMs: 6000, maxRedirects: 2, isBlockedPrivateHost });
      if (r.ok) {
        const txt = await readBoundedText(r, 1024 * 1024);
        if (txt.trimStart().startsWith('#EXTM3U')) {
          const base = new URL(r.finalUrl || sess.mediaPlaylistUrl);
          if (!Array.isArray(sess.segUrls)) sess.segUrls = [];
          if (!Number.isInteger(sess.segBaseOffset) || sess.segBaseOffset < 0) sess.segBaseOffset = 0;
          if (!Array.isArray(sess.keyUrls)) sess.keyUrls = [];
          const out = [];
          for (const line of txt.split(/\r?\n/)) {
            const tr = line.trim();
            if (!tr) { out.push(line); continue; }
            if (tr.startsWith('#')) {
              if (isAdTrackerUrl(tr)) continue;
              if (/URI="([^"]+)"/i.test(tr)) {
                out.push(tr.replace(/URI="([^"]+)"/gi, (_m, u) => {
                  try {
                    const absKey = new URL(u, base).href;
                    let kIdx = sess.keyUrls.indexOf(absKey);
                    if (kIdx === -1) kIdx = sess.keyUrls.push(absKey) - 1;
                    return `URI="${origin}/api/cast-hls/${sess.token}/key/${kIdx}"`;
                  } catch (_) { return `URI="${u}"`; }
                }));
              } else out.push(line);
              continue;
            }
            try {
              const abs = new URL(tr, base).href;
              if (isAdTrackerUrl(abs)) continue;
              let localIdx = sess.segUrls.indexOf(abs);
              if (localIdx === -1) localIdx = sess.segUrls.push(abs) - 1;
              const sIdx = sess.segBaseOffset + localIdx;
              const ext = /\.m4s(\?|$)/i.test(abs) ? 'm4s' : 'ts';
              out.push(`${origin}/api/cast-hls/${sess.token}/seg/${sIdx}.${ext}`);
            } catch (_) { out.push(line); }
          }
          const MAX_SEG_WINDOW = 60;
          if (sess.segUrls.length > MAX_SEG_WINDOW) {
            const drop = sess.segUrls.length - MAX_SEG_WINDOW;
            sess.segUrls.splice(0, drop);
            sess.segBaseOffset += drop;
          }
          await saveCastSession(sess.token, sess);
          res.setHeader('Content-Type', 'application/x-mpegURL; charset=utf-8');
          res.setHeader('Cache-Control', 'no-store');
          return res.send(out.join('\n'));
        }
      }
    } catch (_) {}
  }

  const body = sess.playlistTemplate.replace(/__ORIGIN__/g, origin);
  res.setHeader('Content-Type', 'application/x-mpegURL; charset=utf-8');
  res.setHeader('Cache-Control', 'private, max-age=10');
  return res.send(body);
});

app.get('/api/cast-hls/:token/seg/:segFile', async (req, res) => {
  applyStreamProxyCorsHeaders(res, { stripCsp: true });
  const sess = await loadCastSession(String(req.params.token || ''));
  if (!sess) return res.status(404).send('Cast session expired');
  const idx = parseInt(String(req.params.segFile || '').split('.')[0], 10);
  const baseOffset = Number.isInteger(sess.segBaseOffset) && sess.segBaseOffset >= 0 ? sess.segBaseOffset : 0;
  const localIdx = idx - baseOffset;
  const segUrl = (Number.isInteger(idx) && localIdx >= 0 && localIdx < (sess.segUrls?.length || 0)) ? sess.segUrls[localIdx] : '';
  if (!segUrl) return res.status(404).send('Segment not found');
  try {
    const hdrs = { ...sess.headers };
    if (req.headers.range) hdrs.Range = req.headers.range;
    let up = await extractors.safeFetch(segUrl, { headers: hdrs, timeoutMs: 12000, maxRedirects: 3, isBlockedPrivateHost });
    if (up.status === 403 && (hdrs.Referer || hdrs.Origin)) {
      try { await up.body?.cancel(); } catch (_) {}
      const cleanHdrs = { 'User-Agent': extractors.DEFAULT_UA };
      if (req.headers.range) cleanHdrs.Range = req.headers.range;
      up = await extractors.safeFetch(segUrl, { headers: cleanHdrs, timeoutMs: 12000, maxRedirects: 3, isBlockedPrivateHost });
    }
    if (!up.ok && up.status !== 206) {
      try { await up.body?.cancel(); } catch (_) {}
      // On Oracle VM, fall back to /usr/bin/curl with DNS-pinned --resolve when CDNs return 403 to Node undici
      const parsedSegUrl = new URL(segUrl);
      if (up.status === 403 && !IS_CF_WORKER && !isBlockedPrivateHost(parsedSegUrl.hostname)) {
        const dnsPromises = require('dns').promises;
        const resolved = await dnsPromises.lookup(parsedSegUrl.hostname, { all: false }).catch(() => null);
        const pinnedIp = resolved?.address || '';
        if (pinnedIp && !isBlockedPrivateHost(pinnedIp)) {
          const port = parsedSegUrl.port || (parsedSegUrl.protocol === 'https:' ? '443' : '80');
          const resolveArg = `${parsedSegUrl.hostname}:${port}:${pinnedIp}`;
          const { execFile } = require('child_process');
          const tryCurl = (withRef) => new Promise((resolve) => {
            const args = ['-sS', '--max-redirs', '0', '--proto', '=http,https', '--max-time', '12', '--resolve', resolveArg, '-A', extractors.DEFAULT_UA];
            if (withRef && hdrs.Referer) args.push('-H', `Referer: ${hdrs.Referer}`);
            if (withRef && hdrs.Cookie) args.push('-H', `Cookie: ${hdrs.Cookie}`);
            args.push(segUrl);
            execFile('/usr/bin/curl', args, { encoding: 'buffer', maxBuffer: 15 * 1024 * 1024 }, (err, stdout) => {
              if (!err && stdout && stdout.length > 512 && stdout[0] !== 0x3c) return resolve(stdout);
              resolve(null);
            });
          });
          const buf = (await tryCurl(true)) || (await tryCurl(false));
          if (buf) {
            const ct = /\.m4s$/i.test(String(req.params.segFile)) ? 'video/iso.segment' : 'video/mp2t';
            res.status(200);
            res.setHeader('Content-Type', ct);
            res.setHeader('Content-Length', String(buf.length));
            res.setHeader('Accept-Ranges', 'bytes');
            setApiCacheControl(res, 'public, max-age=60, s-maxage=60', 30);
            return res.send(buf);
          }
        }
      }
      return res.status(up.status).send(`Upstream HTTP ${up.status}`);
    }
    const ct = /\.m4s$/i.test(String(req.params.segFile)) ? 'video/iso.segment' : 'video/mp2t';
    res.status(up.status);
    res.setHeader('Content-Type', ct);
    const cl = up.headers.get('content-length');
    const cr = up.headers.get('content-range');
    if (cl) res.setHeader('Content-Length', cl);
    if (cr) res.setHeader('Content-Range', cr);
    res.setHeader('Accept-Ranges', 'bytes');
    setApiCacheControl(res, 'public, max-age=60, s-maxage=60', 30);
    if (up.body) {
      const nodeStream = Readable.fromWeb(up.body);
      req.on('close', () => nodeStream.destroy());
      pipeline(nodeStream, res, () => {});
      return;
    }
    return res.status(502).send('Empty segment');
  } catch (err) {
    if (!res.headersSent) return res.status(502).send(err.message);
  }
});

app.get('/api/cast-hls/:token/key/:idx', async (req, res) => {
  applyStreamProxyCorsHeaders(res, { stripCsp: true });
  const sess = await loadCastSession(String(req.params.token || ''));
  if (!sess) return res.status(404).send('Cast session expired');
  const idx = parseInt(String(req.params.idx || ''), 10);
  const keyUrl = Number.isInteger(idx) && idx >= 0 ? sess.keyUrls?.[idx] : '';
  if (!keyUrl) return res.status(404).send('Key not found');
  try {
    const up = await extractors.safeFetch(keyUrl, { headers: sess.headers, timeoutMs: 8000, maxRedirects: 2, isBlockedPrivateHost });
    if (!up.ok) return res.status(up.status).send('Key fetch failed');
    const buf = Buffer.from(await up.arrayBuffer());
    res.setHeader('Content-Type', 'application/octet-stream');
    return res.send(buf);
  } catch (err) {
    return res.status(502).send(err.message);
  }
});

app.post('/api/cast/sign-url', async (req, res) => {
  const rawUrl = String(req.body?.url || '').trim();
  if (!rawUrl) return res.status(400).json({ error: 'Missing url' });
  try {
    const resolved = await resolveCastPlaylistToSession({ rawUrl, req });
    if (resolved?.signedUrl) {
      return res.json({ ok: true, signedUrl: resolved.signedUrl });
    }
  } catch (_) {}
  if (/^\/api\/(clean-hls|hls-proxy|vod-hls)\b/i.test(rawUrl)) {
    const ct = signCastStreamToken(getCastScopeFromPath(rawUrl));
    const sep = rawUrl.includes('?') ? '&' : '?';
    return res.json({ ok: true, signedUrl: `${rawUrl}${sep}ct=${encodeURIComponent(ct)}&ext=.m3u8` });
  }
  return res.json({ ok: true, signedUrl: rawUrl });
});

const sniffedHlsCache = new LRUCache({ max: 120, ttl: 25 * 60 * 1000 });
let sniffActivePromise = null;
let sharedSniffBrowser = null;
let sharedSniffContext = null;
let sharedSniffIdleTimer = null;

function bumpSniffIdleTimer() {
  clearTimeout(sharedSniffIdleTimer);
  sharedSniffIdleTimer = setTimeout(async () => {
    const b = sharedSniffBrowser;
    sharedSniffBrowser = null;
    sharedSniffContext = null;
    if (b) await b.close().catch(() => {});
  }, 30 * 1000);
}

async function getSharedSniffContext() {
  if (IS_CF_WORKER) return null;
  bumpSniffIdleTimer();
  if (sharedSniffContext && sharedSniffBrowser?.isConnected?.()) return sharedSniffContext;
  let pw = null;
  try {
    if (!process.env.PLAYWRIGHT_BROWSERS_PATH) process.env.PLAYWRIGHT_BROWSERS_PATH = '/opt/ms-playwright';
    pw = require('playwright');
  } catch (_) { return null; }
  sharedSniffBrowser = await pw.chromium.launch({
    headless: true,
    args: ['--no-sandbox', '--disable-dev-shm-usage', '--disable-gpu', '--mute-audio', '--no-zygote']
  });
  sharedSniffContext = await sharedSniffBrowser.newContext({ userAgent: extractors.DEFAULT_UA });
  bumpSniffIdleTimer();
  return sharedSniffContext;
}

async function sniffStreamWithBrowser(targetUrl) {
  if (IS_CF_WORKER || !/^https?:\/\//i.test(targetUrl)) return null;
  try {
    const u = new URL(targetUrl);
    if (isBlockedPrivateHost(u.hostname)) return null;
  } catch (_) { return null; }

  const cached = sniffedHlsCache.get(targetUrl);
  if (cached) return cached;

  const runSniff = async () => {
    let page = null;
    try {
      const ctx = await getSharedSniffContext();
      if (!ctx) return null;
      page = await ctx.newPage();
      await page.route('**/*', (route) => {
        const type = route.request().resourceType();
        const rUrl = route.request().url();
        if (type === 'image' || type === 'font' || isAdTrackerUrl(rUrl)) return route.abort().catch(() => {});
        return route.continue().catch(() => {});
      });

      let hit = null;
      page.on('response', async (res) => {
        if (hit) return;
        const rUrl = res.url();
        if (isAdTrackerUrl(rUrl)) return;
        const ct = (res.headers()['content-type'] || '').toLowerCase();
        const status = res.status();
        if (status < 200 || status >= 400) return;
        if (ct.includes('mpegurl') || /\.m3u8(\?|$)/i.test(rUrl)) {
          const reqHdrs = res.request().headers();
          let cookieStr = '';
          try {
            const cks = await ctx.cookies(rUrl);
            if (cks.length) cookieStr = cks.map(c => `${c.name}=${c.value}`).join('; ');
          } catch (_) {}
          hit = {
            url: rUrl,
            referer: reqHdrs.referer || targetUrl,
            origin: reqHdrs.origin || '',
            cookie: cookieStr
          };
        } else if (ct.includes('text/plain') || ct.includes('octet-stream')) {
          try {
            const txt = await res.text();
            if (txt && txt.trimStart().startsWith('#EXTM3U')) {
              const reqHdrs = res.request().headers();
              let cookieStr = '';
              try {
                const cks = await ctx.cookies(rUrl);
                if (cks.length) cookieStr = cks.map(c => `${c.name}=${c.value}`).join('; ');
              } catch (_) {}
              hit = {
                url: rUrl,
                referer: reqHdrs.referer || targetUrl,
                origin: reqHdrs.origin || '',
                cookie: cookieStr
              };
            }
          } catch (_) {}
        }
      });

      await page.goto(targetUrl, { waitUntil: 'domcontentloaded', timeout: 10000 }).catch(() => {});
      for (let step = 0; step < 3 && !hit; step++) {
        await page.waitForTimeout(2400);
        if (!hit && step < 2) {
          await page.mouse.click(640, 360).catch(() => {});
        }
      }
      await page.close().catch(() => {});
      if (hit) sniffedHlsCache.set(targetUrl, hit);
      return hit;
    } catch (_) {
      return null;
    } finally {
      if (page) await page.close().catch(() => {});
      bumpSniffIdleTimer();
    }
  };

  // Serialize headless sniffer calls so 945MB Oracle VM never spawns concurrent Chromium instances
  const prev = sniffActivePromise || Promise.resolve();
  const next = prev.catch(() => {}).then(runSniff);
  sniffActivePromise = next;
  try { return await next; } finally { if (sniffActivePromise === next) sniffActivePromise = null; }
}

app.post('/api/cast/extract-hls', async (req, res) => {
  const urls = Array.isArray(req.body?.urls) ? req.body.urls.slice(0, 6) : [];

  // Allow workers.dev (which cannot run Chromium) to delegate headless sniffing to Oracle VM via shared admin key
  if (IS_CF_WORKER && req.headers['x-fubu-sniff-relay'] !== '1' && getAdminKey()) {
    const cleanUrls = urls.map(u => String(u || '').trim()).filter(Boolean);
    if (cleanUrls.length) {
      try {
        const relay = await extractors.safeFetch('https://fubustreams.duckdns.org/api/cast/extract-hls', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'x-fubu-sniff-relay': '1',
            'x-fubu-sniff-key': getAdminKey()
          },
          body: JSON.stringify({ urls: cleanUrls }),
          timeoutMs: 16000,
          isBlockedPrivateHost
        });
        if (relay.ok) {
          const rd = await relay.json().catch(() => ({}));
          if (rd?.ok && rd?.rawStream?.url) {
            const hdrObj = { Referer: rd.rawStream.referer };
            if (rd.rawStream.origin) hdrObj.Origin = rd.rawStream.origin;
            if (rd.rawStream.cookie) hdrObj.Cookie = rd.rawStream.cookie;
            const hdrParam = encodeURIComponent(extractors.encodeHeaderParam(hdrObj));
            const proxiedRaw = `/api/hls-proxy?cb=1&url=${encodeURIComponent(rd.rawStream.url)}&h=${hdrParam}`;
            const sess = await resolveCastPlaylistToSession({ rawUrl: proxiedRaw, req }).catch(() => null);
            const scopedCt = signCastStreamToken(`hls:${rd.rawStream.url}`);
            return res.json({
              ok: true,
              signedUrl: sess?.signedUrl || `${proxiedRaw}&ct=${encodeURIComponent(scopedCt)}&ext=.m3u8`,
              extractedFrom: rd.extractedFrom || 'oracle-sniffer'
            });
          }
        }
      } catch (_) {}
    }
  }

  const scanHtmlForM3u8 = (html, baseUrl) => {
    if (!html) return null;
    const direct = html.match(/https?:\/\/[^\s"'<>\\`]+\.m3u8(?:\?[^\s"'<>\\`]*)?/i);
    if (direct) return direct[0];
    const b64Matches = html.matchAll(/atob\(\s*['"]([A-Za-z0-9+/=]{16,})['"]\s*\)/g);
    for (const bm of b64Matches) {
      try {
        const decoded = Buffer.from(bm[1], 'base64').toString('utf8');
        const m = decoded.match(/https?:\/\/[^\s"'<>\\`]+\.m3u8(?:\?[^\s"'<>\\`]*)?/i);
        if (m) return m[0];
      } catch (_) {}
    }
    const iframeMatch = html.match(/<iframe[^>]+src=["']([^"']+)["']/i);
    if (iframeMatch && iframeMatch[1]) {
      try {
        return { followIframe: new URL(iframeMatch[1], baseUrl).href };
      } catch (_) {}
    }
    return null;
  };

  for (const rawInput of urls) {
    const raw = String(rawInput || '').trim();
    if (!raw) continue;
    let targetUrl = raw;
    if (raw.startsWith('/api/stream-frame?')) {
      try {
        const u = new URL(raw, 'https://fubustreams.local');
        targetUrl = u.searchParams.get('url') || '';
      } catch (_) { targetUrl = ''; }
    }
    if (!/^https?:\/\//i.test(targetUrl)) continue;
    try {
      const nativeHit = await nativeExtractor.extractDirectStream(targetUrl, { timeoutMs: 2500 }).catch(() => null);
      if (nativeHit?.url) {
        if (nativeHit.type === 'mp4') {
          return res.json({ ok: true, signedUrl: nativeHit.url, contentType: 'video/mp4', extractedFrom: 'native-extractor' });
        }
        const origin = new URL(targetUrl).origin;
        const hdrParam = encodeURIComponent(extractors.encodeHeaderParam({ Referer: nativeHit.referer || `${origin}/`, Origin: origin }));
        const proxiedRaw = `/api/hls-proxy?cb=1&url=${encodeURIComponent(nativeHit.url)}&h=${hdrParam}`;
        const sess = await resolveCastPlaylistToSession({ rawUrl: proxiedRaw, req }).catch(() => null);
        const scopedCt = signCastStreamToken(`hls:${nativeHit.url}`);
        return res.json({
          ok: true,
          signedUrl: sess?.signedUrl || `${proxiedRaw}&ct=${encodeURIComponent(scopedCt)}&ext=.m3u8`,
          extractedFrom: 'native-extractor'
        });
      }
      const origin = new URL(targetUrl).origin;
      const r = await extractors.safeFetch(targetUrl, {
        headers: { 'User-Agent': extractors.DEFAULT_UA, 'Referer': `${origin}/`, 'Origin': origin },
        timeoutMs: 3500,
        maxRedirects: 3,
        isBlockedPrivateHost
      });
      if (!r.ok) { try { await r.body?.cancel(); } catch (_) {} continue; }
      const html = await readBoundedText(r, 256 * 1024);
      let found = scanHtmlForM3u8(html, r.finalUrl || targetUrl);
      let refererUsed = targetUrl;
      if (found && typeof found === 'object' && found.followIframe) {
        const r2 = await extractors.safeFetch(found.followIframe, {
          headers: { 'User-Agent': extractors.DEFAULT_UA, 'Referer': targetUrl, 'Origin': origin },
          timeoutMs: 3000,
          maxRedirects: 2,
          isBlockedPrivateHost
        });
        if (r2.ok) {
          const html2 = await readBoundedText(r2, 256 * 1024);
          const inner = scanHtmlForM3u8(html2, r2.finalUrl || found.followIframe);
          if (typeof inner === 'string') {
            refererUsed = found.followIframe;
            found = inner;
          } else {
            found = null;
          }
        } else {
          found = null;
        }
      }
      if (typeof found === 'string' && /\.m3u8/i.test(found)) {
        const hdrParam = encodeURIComponent(extractors.encodeHeaderParam({
          Referer: refererUsed,
          Origin: new URL(refererUsed).origin
        }));
        const rawProxy = `/api/hls-proxy?cb=1&url=${encodeURIComponent(found)}&h=${hdrParam}`;
        const sess = await resolveCastPlaylistToSession({ rawUrl: rawProxy, req }).catch(() => null);
        const scopedCt = signCastStreamToken(`hls:${found}`);
        return res.json({
          ok: true,
          signedUrl: sess?.signedUrl || `${rawProxy}&ct=${encodeURIComponent(scopedCt)}&ext=.m3u8`,
          rawStream: { url: found, referer: refererUsed, origin: new URL(refererUsed).origin },
          extractedFrom: targetUrl
        });
      }
    } catch (_) {}
  }

  // Headless Chromium network sniffer fallback (runs on Oracle VM for JS-encrypted embeds like dlstreams)
  if (!IS_CF_WORKER) {
    for (const rawInput of urls.slice(0, 3)) {
      const raw = String(rawInput || '').trim();
      let targetUrl = raw;
      if (raw.startsWith('/api/stream-frame?')) {
        try { targetUrl = new URL(raw, 'https://fubustreams.local').searchParams.get('url') || ''; } catch (_) { targetUrl = ''; }
      }
      if (!/^https?:\/\//i.test(targetUrl)) continue;
      const sniffed = await sniffStreamWithBrowser(targetUrl);
      if (sniffed?.url) {
        const hdrObj = { Referer: sniffed.referer };
        if (sniffed.origin) hdrObj.Origin = sniffed.origin;
        if (sniffed.cookie) hdrObj.Cookie = sniffed.cookie;
        const hdrParam = encodeURIComponent(extractors.encodeHeaderParam(hdrObj));
        const rawProxy = `/api/hls-proxy?cb=1&url=${encodeURIComponent(sniffed.url)}&h=${hdrParam}`;
        const sess = await resolveCastPlaylistToSession({ rawUrl: rawProxy, req }).catch(() => null);
        const scopedCt = signCastStreamToken(`hls:${sniffed.url}`);
        return res.json({
          ok: true,
          signedUrl: sess?.signedUrl || `${rawProxy}&ct=${encodeURIComponent(scopedCt)}&ext=.m3u8`,
          rawStream: sniffed,
          extractedFrom: targetUrl
        });
      }
    }
  }

  return res.json({ ok: false, signedUrl: '' });
});

app.get('/api/tv-pair/devices', async (req, res) => {
  const now = Date.now();
  const seenCodes = new Set(tvRoomStore.keys());
  if (hasPersistentTvKv()) {
    try {
      const idx = (await kvGet('tv-devices-index')) || {};
      for (const c of Object.keys(idx)) seenCodes.add(c);
    } catch (_) {}
  }
  const devices = [];
  for (const code of seenCodes) {
    const room = await loadTvRoom(code);
    if (!room || (room.expiresAt && now > room.expiresAt)) continue;
    if (!isTvRoomAuthorized(req, room, '')) continue;
    devices.push({
      code,
      tvName: room.tvName || 'Living Room TV',
      roomToken: room.roomToken || '',
      updatedAt: room.updatedAt || now,
      seq: Number(room.seq) || 0
    });
  }
  devices.sort((a, b) => (b.updatedAt || 0) - (a.updatedAt || 0));
  res.json({ ok: true, devices });
});

app.post('/api/tv-pair/create', async (req, res) => {
  const { existingCode = '', existingToken = '', tvName = 'TCL Google TV' } = req.body || {};
  const callerOwner = req.fubuAuth?.valid ? String(req.fubuAuth.code || '') : '';
  let code = String(existingCode || '').replace(/\D/g, '');
  let existing = /^\d{4}$/.test(code) ? await loadTvRoom(code) : null;

  // Never allow hijacking someone else's active 4-digit TV room
  if (existing && !isTvRoomAuthorized(req, existing, String(existingToken || ''))) {
    code = '';
    existing = null;
  }

  if (!/^\d{4}$/.test(code)) {
    for (let attempt = 0; attempt < 12; attempt++) {
      const candidate = String(crypto.randomInt(1000, 10000));
      if (!tvRoomStore.has(candidate)) {
        code = candidate;
        break;
      }
    }
    if (!/^\d{4}$/.test(code)) code = String(crypto.randomInt(1000, 10000));
  }

  const roomToken = existing?.roomToken || crypto.randomBytes(12).toString('hex');
  const now = Date.now();
  const room = {
    code,
    roomToken,
    ownerCode: existing?.ownerCode || callerOwner || '',
    tvName: String(tvName || 'Living Room TV').slice(0, 32),
    seq: existing?.seq || 0,
    lastCommand: existing?.lastCommand || null,
    updatedAt: now,
    expiresAt: now + TV_ROOM_TTL_MS
  };
  const storage = await saveTvRoom(code, room);
  res.json({ ok: true, code, roomToken, seq: room.seq, tvName: room.tvName, expiresAt: room.expiresAt, storage });
});

app.post('/api/tv-pair/:code/send', async (req, res) => {
  const code = String(req.params.code || '').replace(/\D/g, '');
  if (!/^\d{4}$/.test(code)) return res.status(400).json({ error: 'Enter a valid 4-digit TV Pairing Code' });
  const { type = '', payload = {}, senderName = 'Phone Remote', roomToken = '' } = req.body || {};
  if (!type) return res.status(400).json({ error: 'Missing remote command type' });
  if (JSON.stringify(payload || {}).length > 16384) {
    return res.status(413).json({ error: 'Remote command payload too large' });
  }

  const existing = await loadTvRoom(code);
  if (!existing) {
    return res.status(404).json({ error: 'TV room expired or not found. Generate a new code on your TV.' });
  }
  const providedToken = String(roomToken || req.headers['x-fubu-room-token'] || '').trim();
  if (!isTvRoomAuthorized(req, existing, providedToken)) {
    return res.status(403).json({ error: 'Room authorization required. Scan the TV QR code or use the same beta account.' });
  }

  const nextSeq = (Number(existing.seq) || 0) + 1;
  const now = Date.now();
  const cmd = {
    seq: nextSeq,
    type: String(type).slice(0, 32),
    payload,
    senderName: String(senderName).slice(0, 28),
    sentAt: now
  };
  const room = { ...existing, code, seq: nextSeq, lastCommand: cmd, updatedAt: now, expiresAt: now + TV_ROOM_TTL_MS };
  await saveTvRoom(code, room);
  res.json({ ok: true, code, seq: nextSeq, tvName: room.tvName });
});

app.get('/api/tv-pair/:code/poll', async (req, res) => {
  const code = String(req.params.code || '').replace(/\D/g, '');
  const since = Number(req.query.since || 0);
  if (!/^\d{4}$/.test(code)) return res.status(400).json({ error: 'Invalid code' });
  const room = await loadTvRoom(code);
  if (!room) return res.json({ ok: true, seq: since, command: null, expired: true });
  const providedToken = String(req.query.token || req.headers['x-fubu-room-token'] || '').trim();
  if (!isTvRoomAuthorized(req, room, providedToken)) {
    return res.status(403).json({ error: 'Unauthorized room poll' });
  }
  const hasNew = room.lastCommand && Number(room.seq) > since;
  res.json({
    ok: true,
    seq: Number(room.seq) || 0,
    tvName: room.tvName || 'Paired TV',
    command: hasNew ? room.lastCommand : null
  });
});

// Real Live US/CA Broadcast Schedule Cache (TVMaze Live US + CA Schedule + Optional Custom XMLTV)
const TVMAZE_NETWORK_TO_SLUG = {
  'espn': 'espn',
  'espn2': 'espn2',
  'tnt': 'tnt',
  'nba tv': 'nbatv',
  'tsn': 'tsn1',
  'sportsnet': 'sportsnet',
  'sportsnet one': 'sportsnet1',
  'sportsnet 360': 'sportsnet360',
  'sky sports main event': 'skysports',
  'fox sports 1': 'fs1',
  'fs1': 'fs1',
  'yes network': 'yes',
  'msg': 'msg',
  'abc': 'abc',
  'cbs': 'cbs',
  'nbc': 'nbc',
  'fox': 'fox',
  'disney channel': 'disney',
  'disney xd': 'disneyxd',
  'disney junior': 'disneyjr',
  'cartoon network': 'cartoonnetwork',
  'nickelodeon': 'nickelodeon',
  'nicktoons': 'nicktoons',
  'adult swim': 'adultswim',
  'bet': 'bet',
  'hgtv': 'hgtv',
  'food network': 'foodnetwork',
  'investigation discovery': 'id',
  'hallmark channel': 'hallmark',
  'amc': 'amc',
  'hbo': 'hbo',
  'cnn': 'cnn',
  'cnbc': 'cnbc',
  'fox news channel': 'foxnews',
  'fox news': 'foxnews',
  'msnbc': 'msnbc',
  'bbc news': 'bbcnews',
  'bloomberg tv': 'bloomberg',
  'sky news': 'skynews',
  'the cw': 'cw',
  'cw': 'cw',
  'fx': 'fx',
  'fxx': 'fxx',
  'usa network': 'usa',
  'bravo': 'bravo',
  'syfy': 'syfy',
  'comedy central': 'comedycentral',
  'paramount network': 'paramount',
  'a&e': 'ae',
  'tbs': 'tbs',
  'trutv': 'trutv',
  'lifetime': 'lifetime',
  'tlc': 'tlc',
  'discovery channel': 'discovery',
  'history': 'history',
  'national geographic': 'natgeo',
  'animal planet': 'animalplanet',
  'showtime': 'showtime',
  'starz': 'starz',
  'cinemax': 'cinemax',
  'turner classic movies': 'tcm',
  'nick jr.': 'nickjr',
  'mtv': 'mtv',
  'vh1': 'vh1',
  'cmt': 'cmt',
  'cbc': 'cbc',
  'ctv': 'ctv',
  'nfl network': 'nflnet',
  'mlb network': 'mlbnet',
  'nhl network': 'nhlnet',
  'fox sports 2': 'fs2',
  'espnu': 'espnu',
  'golf channel': 'golf',
  'rds': 'rds',
  'rds info': 'rdsinfo',
  'tva sports': 'tvasports',
  'ici radio-canada télé': 'icitele',
  'ici télé': 'icitele',
  'ici rdi': 'icirdi',
  'tva': 'tva',
  'lcn': 'lcn',
  'noovo': 'noovo',
  'global': 'globalmontreal',
  'citytv': 'citytv',
  'savoir média': 'savoirmedia',
  'le canal nouvelles': 'lcn',
  'le canal nouvelles tva': 'lcn',
  'tsn 1': 'tsn1',
  'tsn 2': 'tsn2',
  'tsn 3': 'tsn3',
  'tsn 4': 'tsn4',
  'tsn 5': 'tsn5',
  'sportsnet east': 'sportsnet',
  'sportsnet ontario': 'sportsnet',
  'espn 2': 'espn2'
};

let epgshareCache = { updatedAt: 0, bySlug: {} };
let plutoEpgCache = { updatedAt: 0, bySlug: {} };

function matchChannelDisplayToSlug(rawDisp) {
  const disp = String(rawDisp || '')
    .toLowerCase()
    .replace(/\b(us|usa|ca|uk|hd|sd|fhd|4k|east|west|pacific|atlantic|feed|dt)\b/g, '')
    .replace(/[()]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
  if (!disp) return '';
  if (TVMAZE_NETWORK_TO_SLUG[disp]) return TVMAZE_NETWORK_TO_SLUG[disp];
  const exact = VERIFIED_CHANNELS.find(c => {
    const n = c.name.toLowerCase();
    return n === disp || (c.aliases || []).some(a => a.toLowerCase() === disp);
  });
  return exact?.slug || '';
}

async function fetchPlutoEpg() {
  const nowMs = Date.now();
  if (nowMs - plutoEpgCache.updatedAt < 30 * 60 * 1000 && Object.keys(plutoEpgCache.bySlug).length > 0) {
    return plutoEpgCache.bySlug;
  }
  return coalesceInFlight('fetchPlutoEpg', async () => {
    try {
      const startIso = new Date(nowMs - 3600000).toISOString();
      const stopIso = new Date(nowMs + 4 * 3600000).toISOString();
      const r = await extractors.safeFetch(
        `https://api.pluto.tv/v2/channels?start=${encodeURIComponent(startIso)}&stop=${encodeURIComponent(stopIso)}`,
        { timeoutMs: 4500, maxRedirects: 2, isBlockedPrivateHost, headers: { 'User-Agent': extractors.DEFAULT_UA } }
      );
      if (!r.ok) return plutoEpgCache.bySlug;
      const list = JSON.parse(await readBoundedText(r, 4 * 1024 * 1024));
      if (!Array.isArray(list)) return plutoEpgCache.bySlug;
      const bySlug = {};
      for (const pch of list) {
        const slug = matchChannelDisplayToSlug(pch?.name);
        if (!slug || !Array.isArray(pch?.timelines)) continue;
        for (const tl of pch.timelines) {
          const startMs = Date.parse(tl?.start || '');
          const endMs = Date.parse(tl?.stop || '');
          const title = String(tl?.title || tl?.episode?.series?.name || '').trim();
          if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || !title) continue;
          if (!bySlug[slug]) bySlug[slug] = [];
          bySlug[slug].push({
            title,
            desc: String(tl?.episode?.description || '').trim().slice(0, 140),
            startMs,
            endMs,
            source: 'pluto-epg'
          });
        }
      }
      for (const s of Object.keys(bySlug)) bySlug[s].sort((a, b) => a.startMs - b.startMs);
      plutoEpgCache = { updatedAt: Date.now(), bySlug };
      return bySlug;
    } catch (_) {
      return plutoEpgCache.bySlug;
    }
  });
}

async function syncEpgshareXmltv() {
  const nowMs = Date.now();
  if (nowMs - epgshareCache.updatedAt < 60 * 60 * 1000 && Object.keys(epgshareCache.bySlug).length > 0) {
    return epgshareCache.bySlug;
  }
  if (IS_CF_WORKER) {
    return coalesceInFlight('epgshareWorkerFetch', async () => {
      try {
        const r = await fetch('https://fubustreams.duckdns.org/api/epg-cache', { signal: AbortSignal.timeout(3000) });
        if (r.ok) {
          const d = await r.json();
          if (d?.bySlug && Object.keys(d.bySlug).length > 0) {
            epgshareCache = { updatedAt: Date.now(), bySlug: d.bySlug };
          }
        }
      } catch (_) {}
      return epgshareCache.bySlug;
    });
  }
  return coalesceInFlight('syncEpgshareXmltv', async () => {
    const zlib = require('zlib');
    const bySlug = {};
    const decodeXml = (s) => String(s || '').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&apos;/g, "'").replace(/&quot;/g, '"');
    for (const code of ['CA2', 'US2', 'UK1']) {
      try {
        const r = await fetch(`https://epgshare01.online/epgshare01/epg_ripper_${code}.xml.gz`, {
          headers: { 'User-Agent': 'Fubustreams/24.0' },
          signal: AbortSignal.timeout(12000)
        });
        if (!r.ok) continue;
        const buf = Buffer.from(await r.arrayBuffer());
        let xml = zlib.gunzipSync(buf).toString('utf8');
        const chIdToSlug = new Map();
        const chRe = /<channel id="([^"]+)">([\s\S]*?)<\/channel>/g;
        let cm;
        while ((cm = chRe.exec(xml)) !== null) {
          const chId = cm[1];
          const dnRe = /<display-name[^>]*>([^<]+)<\/display-name>/g;
          let dm;
          while ((dm = dnRe.exec(cm[2])) !== null) {
            const slug = matchChannelDisplayToSlug(decodeXml(dm[1]));
            if (slug) { chIdToSlug.set(chId, slug); break; }
          }
        }
        const progRe = /<programme\s+([^>]+)>([\s\S]*?)<\/programme>/g;
        let pm;
        const tNow = Date.now();
        while ((pm = progRe.exec(xml)) !== null) {
          const attrs = pm[1];
          const chM = attrs.match(/channel="([^"]+)"/);
          const slug = chM ? chIdToSlug.get(chM[1]) : '';
          if (!slug) continue;
          const stM = attrs.match(/start="([^"]+)"/);
          const spM = attrs.match(/stop="([^"]+)"/);
          const startMs = parseXmltvDate(stM?.[1]);
          const endMs = parseXmltvDate(spM?.[1]);
          if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs < tNow - 3600000 || startMs > tNow + 6 * 3600000) continue;
          const body = pm[2];
          const tm = body.match(/<title[^>]*>([^<]+)<\/title>/);
          if (!tm) continue;
          const title = decodeXml(tm[1]).trim();
          if (!title) continue;
          const dsm = body.match(/<desc[^>]*>([^<]+)<\/desc>/);
          const desc = dsm ? decodeXml(dsm[1]).trim().slice(0, 140) : '';
          if (!bySlug[slug]) bySlug[slug] = [];
          bySlug[slug].push({ title, desc, startMs, endMs, source: `epgshare-${code.toLowerCase()}` });
        }
        xml = null;
      } catch (_) {}
    }
    for (const s of Object.keys(bySlug)) bySlug[s].sort((a, b) => a.startMs - b.startMs);
    if (Object.keys(bySlug).length > 0) {
      epgshareCache = { updatedAt: Date.now(), bySlug };
    }
    return epgshareCache.bySlug;
  });
}

if (!IS_CF_WORKER) {
  setTimeout(() => { syncEpgshareXmltv().catch(() => {}); }, 2500);
  setInterval(() => { syncEpgshareXmltv().catch(() => {}); }, 55 * 60 * 1000);
}

let realEpgCache = { updatedAt: 0, bySlug: {}, sourceCount: 0 };
const xmltvCache = new LRUCache({ max: 40, ttl: 30 * 60 * 1000 });

async function syncRealBroadcastSchedule() {
  const nowMs = Date.now();
  const easternToday = getDateIsoInTimeZone(nowMs, 'America/New_York');
  if (
    nowMs - realEpgCache.updatedAt < 20 * 60 * 1000 &&
    realEpgCache.sourceCount > 0 &&
    realEpgCache.dateKey === easternToday
  ) {
    return realEpgCache.bySlug;
  }
  return coalesceInFlight(`real-epg:${easternToday}`, async () => {
    // Fetch BOTH US/CA Eastern today AND tomorrow so late-night broadcasts (10 PM–1 AM ET) never drop at UTC midnight!
    const easternTomorrow = getDateIsoInTimeZone(nowMs + 24 * 60 * 60 * 1000, 'America/New_York');
    const [usToday, caToday, usNext, caNext] = await Promise.all([
      fetchJsonWithRetry(`https://api.tvmaze.com/schedule?country=US&date=${easternToday}`, { timeoutMs: 3500, retries: 0 }),
      fetchJsonWithRetry(`https://api.tvmaze.com/schedule?country=CA&date=${easternToday}`, { timeoutMs: 3500, retries: 0 }),
      fetchJsonWithRetry(`https://api.tvmaze.com/schedule?country=US&date=${easternTomorrow}`, { timeoutMs: 3500, retries: 0 }),
      fetchJsonWithRetry(`https://api.tvmaze.com/schedule?country=CA&date=${easternTomorrow}`, { timeoutMs: 3500, retries: 0 })
    ]);
    const bySlug = {};
    const seenKeys = new Set();
    let count = 0;
    for (const ep of [
      ...(Array.isArray(usToday) ? usToday : []),
      ...(Array.isArray(caToday) ? caToday : []),
      ...(Array.isArray(usNext) ? usNext : []),
      ...(Array.isArray(caNext) ? caNext : [])
    ]) {
      const netName = (ep.show?.network?.name || '').toLowerCase().trim();
      const slug = TVMAZE_NETWORK_TO_SLUG[netName];
      if (!slug) continue;
      const startMs = ep.airstamp ? Date.parse(ep.airstamp) : NaN;
      if (!Number.isFinite(startMs)) continue;
      const durMins = Number(ep.runtime || ep.show?.averageRuntime || 60);
      const endMs = startMs + durMins * 60000;
      const showName = ep.show?.name || 'Live Broadcast';
      const epTitle = ep.name && ep.name !== showName ? `${showName}: ${ep.name}` : showName;
      const dedupKey = `${slug}|${startMs}|${epTitle}`;
      if (seenKeys.has(dedupKey)) continue;
      seenKeys.add(dedupKey);
      if (!bySlug[slug]) bySlug[slug] = [];
      bySlug[slug].push({
        title: epTitle,
        desc: stripHtml(ep.summary || ep.show?.summary || '').slice(0, 140),
        startMs,
        endMs,
        source: 'live-tv-guide'
      });
      count++;
    }
    for (const slug of Object.keys(bySlug)) {
      bySlug[slug].sort((a, b) => a.startMs - b.startMs);
    }
    if (count > 0) {
      realEpgCache = { updatedAt: Date.now(), dateKey: easternToday, bySlug, sourceCount: count };
    }
    return realEpgCache.bySlug;
  });
}

function parseXmltvDate(str) {
  const m = String(str || '').match(/^(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})\s*([+-]\d{4})?/);
  if (!m) return NaN;
  const tz = m[7] ? `${m[7].slice(0, 3)}:${m[7].slice(3)}` : 'Z';
  return Date.parse(`${m[1]}-${m[2]}-${m[3]}T${m[4]}:${m[5]}:${m[6]}${tz}`);
}

async function fetchXmltvGuide(xmltvUrl) {
  const cleanUrl = String(xmltvUrl || '').trim();
  if (!/^https?:\/\//i.test(cleanUrl)) return {};
  let parsed;
  try { parsed = new URL(cleanUrl); } catch (_) { return {}; }
  if (isBlockedPrivateHost(parsed.hostname)) return {};
  const cached = xmltvCache.get(cleanUrl);
  if (cached && Date.now() - cached.updatedAt < 30 * 60 * 1000) return cached.bySlug;

  return coalesceInFlight(`xmltv:${cleanUrl}`, async () => {
    try {
      const r = await extractors.safeFetch(cleanUrl, {
        timeoutMs: 7000,
        maxRedirects: 3,
        isBlockedPrivateHost,
        headers: { 'User-Agent': 'Fubustreams/21.4' }
      });
      if (!r.ok) return {};
      const buf = await readBoundedBuffer(r, 10 * 1024 * 1024);
      const isGzip = cleanUrl.endsWith('.gz') || (buf.length >= 2 && buf[0] === 0x1f && buf[1] === 0x8b);
      const xml = isGzip
        ? (await gunzipBounded(buf, 25 * 1024 * 1024)).toString('utf8')
        : buf.toString('utf8');

      // Parse cleanly with NaturalIntelligence/fast-xml-parser
      const doc = xmltvParser.parse(xml);
      const tvRoot = doc?.tv || {};
      const toArr = (v) => (Array.isArray(v) ? v : v ? [v] : []);
      const readText = (node) => {
        if (!node) return '';
        if (typeof node === 'string' || typeof node === 'number') return String(node);
        if (Array.isArray(node)) return readText(node[0]);
        return String(node['#text'] || '');
      };

      const chIdToSlug = new Map();
      for (const ch of toArr(tvRoot.channel)) {
        const chId = ch?.['@_id'];
        if (!chId) continue;
        const names = toArr(ch['display-name']).map(readText);
        for (const rawDisp of names) {
          const disp = rawDisp.toLowerCase().replace(/\b(us|usa|ca|hd|east|west)\b/g, '').replace(/\s+/g, ' ').trim();
          const slug = TVMAZE_NETWORK_TO_SLUG[disp] || VERIFIED_CHANNELS.find(c => c.name.toLowerCase() === disp || (c.aliases || []).includes(disp))?.slug;
          if (slug) {
            chIdToSlug.set(String(chId), slug);
            break;
          }
        }
      }

      const nowMs = Date.now();
      const bySlug = {};
      for (const prog of toArr(tvRoot.programme)) {
        const slug = chIdToSlug.get(String(prog?.['@_channel'] || ''));
        if (!slug) continue;
        const startMs = parseXmltvDate(prog?.['@_start']);
        const endMs = parseXmltvDate(prog?.['@_stop']);
        if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || endMs < nowMs - 3600000 || startMs > nowMs + 12 * 3600000) continue;
        const title = readText(prog.title).trim();
        if (!title) continue;
        const desc = readText(prog.desc).trim().slice(0, 140);
        if (!bySlug[slug]) bySlug[slug] = [];
        bySlug[slug].push({ title, desc, startMs, endMs, source: 'xmltv' });
      }
      for (const slug of Object.keys(bySlug)) bySlug[slug].sort((a, b) => a.startMs - b.startMs);
      xmltvCache.set(cleanUrl, { updatedAt: Date.now(), bySlug });
      return bySlug;
    } catch (_) {
      return {};
    }
  });
}

app.get('/api/epg-cache', (req, res) => {
  setApiCacheControl(res, 'public, max-age=300, s-maxage=600', 300);
  res.json({ updatedAt: epgshareCache.updatedAt, channels: Object.keys(epgshareCache.bySlug).length, bySlug: epgshareCache.bySlug });
});

app.get('/api/epg', async (req, res) => {
  setApiCacheControl(res, 'public, max-age=30, s-maxage=60, stale-while-revalidate=300', 30);
  const userTimeZone = sanitizeTimeZone(req.query.tz);
  const now = new Date();
  const nowMs = now.getTime();
  const slotMs = 60 * 60 * 1000;
  const slotStartMs = Math.floor(nowMs / slotMs) * slotMs;
  const elapsedMs = nowMs - slotStartMs;
  const defaultProgressPct = Math.max(5, Math.min(98, Math.round((elapsedMs / slotMs) * 100)));
  const defaultRemainingMins = Math.max(1, Math.round((slotMs - elapsedMs) / 60000));
  const hourIndex = getHourInTimeZone(now, userTimeZone);
  const nowDayOfWeek = getDayOfWeekInTimeZone(new Date(slotStartMs), userTimeZone);
  const nextDayOfWeek = getDayOfWeekInTimeZone(new Date(slotStartMs + slotMs), userTimeZone);
  const laterDayOfWeek = getDayOfWeekInTimeZone(new Date(slotStartMs + slotMs * 2), userTimeZone);

  const startLabel = formatClock(new Date(slotStartMs), userTimeZone);
  const nextLabel = formatClock(new Date(slotStartMs + slotMs), userTimeZone);
  const laterLabel = formatClock(new Date(slotStartMs + slotMs * 2), userTimeZone);
  const slot3Label = formatClock(new Date(slotStartMs + slotMs * 3), userTimeZone);
  const slot4Label = formatClock(new Date(slotStartMs + slotMs * 4), userTimeZone);

  const customXmltvUrl = String(req.query.xmltv || '').trim();
  const epgCacheKey = !customXmltvUrl ? `${userTimeZone}:${slotStartMs}` : '';
  if (epgCacheKey) {
    const cachedEpg = await epgCache.getCachedEpg(epgCacheKey).catch(() => null);
    if (cachedEpg) return res.json(cachedEpg);
  }

  // Fetch Live ESPN games (shared 30s cached scoreboard) + Real TVMaze US/CA Broadcast Schedule (+ optional custom XMLTV) in parallel
  const liveSportsBySlug = {};
  const [realScheduleBySlug, xmltvBySlug, plutoBySlug, epgshareBySlug, espnLeagues] = await Promise.all([
    syncRealBroadcastSchedule().catch(() => ({})),
    customXmltvUrl ? fetchXmltvGuide(customXmltvUrl).catch(() => ({})) : Promise.resolve({}),
    fetchPlutoEpg().catch(() => ({})),
    Promise.race([syncEpgshareXmltv().catch(() => ({})), new Promise(r => setTimeout(() => r(epgshareCache.bySlug), 3500))]),
    fetchEspnScoreboards().catch(() => [])
  ]);
  for (const lg of espnLeagues) {
    for (const ev of lg.events || []) {
      const comp = ev.competitions?.[0];
      if (!comp) continue;
      const st = ev.status?.type?.state;
      // ONLY stamp a game onto a channel's "ON NOW" EPG when it is genuinely LIVE right now (never Sunday/Monday 'pre' games!)
      if (st !== 'in') continue;
      const away = comp.competitors?.find(c => c.homeAway === 'away');
      const home = comp.competitors?.find(c => c.homeAway === 'home');
      const bNames = (comp.broadcasts || []).flatMap(b => b.names || []);
      // Only populate channel EPG when the game explicitly airs on that linear channel (never overwrite ESPN with ESPN+ or NBA TV with League Pass!)
      const targetCh = resolveBroadcastChannel(bNames.join(' '), null);
      if (!targetCh) continue;
      if (!liveSportsBySlug[targetCh.slug]) {
        liveSportsBySlug[targetCh.slug] = {
          title: `${away?.team?.shortDisplayName || 'Away'} @ ${home?.team?.shortDisplayName || 'Home'}`,
          detail: ev.status?.type?.shortDetail || 'Live',
          isLive: true
        };
      }
    }
  }

  let realLiveMatchedCount = 0;
  // Match real TVMaze/XMLTV upcoming programs within the next 4 hours for rich per-time-slot guide
  const maxUpcomingWindowMs = 4 * 60 * 60 * 1000;
  const epg = {};
  for (const ch of VERIFIED_CHANNELS) {
    const baseNow = resolveDaypartProgram(ch, hourIndex, nowDayOfWeek);
    const baseNext = resolveDaypartProgram(ch, (hourIndex + 1) % 24, nextDayOfWeek);
    const baseLater = resolveDaypartProgram(ch, (hourIndex + 2) % 24, laterDayOfWeek);
    const liveGame = liveSportsBySlug[ch.slug];

    // Check custom XMLTV -> epgshare01 real broadcast XMLTV -> Pluto TV official EPG -> TVMaze US/CA schedule
    const schedList =
      (xmltvBySlug[ch.slug]?.length ? xmltvBySlug[ch.slug] :
       epgshareBySlug[ch.slug]?.length ? epgshareBySlug[ch.slug] :
       plutoBySlug[ch.slug]?.length ? plutoBySlug[ch.slug] :
       realScheduleBySlug[ch.slug]) || [];
    const currentProg = schedList.find(p => p.startMs <= nowMs && p.endMs > nowMs) || null;
    const upcomingProgs = schedList.filter(p => p.startMs > nowMs && (p.startMs - nowMs) <= maxUpcomingWindowMs);
    const nextProg = upcomingProgs[0] || null;
    const laterProg = upcomingProgs[1] || null;

    let progPct = defaultProgressPct;
    let remMins = defaultRemainingMins;
    let stTime = startLabel;
    let nxTime = nextLabel;
    let ltTime = laterLabel;
    let source = 'lineup';

    if (currentProg) {
      const span = Math.max(60000, currentProg.endMs - currentProg.startMs);
      progPct = Math.max(5, Math.min(98, Math.round(((nowMs - currentProg.startMs) / span) * 100)));
      remMins = Math.max(1, Math.round((currentProg.endMs - nowMs) / 60000));
      const nxMs = nextProg ? nextProg.startMs : currentProg.endMs;
      stTime = formatClock(new Date(currentProg.startMs), userTimeZone);
      nxTime = formatClock(new Date(nxMs), userTimeZone);
      ltTime = formatClock(new Date(laterProg ? laterProg.startMs : (nxMs + slotMs)), userTimeZone);
      source = currentProg.source || 'live-tv-guide';
      realLiveMatchedCount++;
    } else if (nextProg) {
      nxTime = formatClock(new Date(nextProg.startMs), userTimeZone);
      ltTime = formatClock(new Date(laterProg ? laterProg.startMs : (nextProg.startMs + slotMs)), userTimeZone);
      source = nextProg.source || 'live-tv-guide';
      realLiveMatchedCount++;
    }

    if (liveGame?.isLive) source = 'espn';

    const baseSlot3 = resolveDaypartProgram(ch, (hourIndex + 3) % 24, getDayOfWeekInTimeZone(new Date(slotStartMs + slotMs * 3), userTimeZone));
    const baseSlot4 = resolveDaypartProgram(ch, (hourIndex + 4) % 24, getDayOfWeekInTimeZone(new Date(slotStartMs + slotMs * 4), userTimeZone));
    const slot3Prog = upcomingProgs[2] || null;
    const slot4Prog = upcomingProgs[3] || null;
    const timeline = [
      {
        slotLabel: stTime,
        startTime: stTime,
        endTime: nxTime,
        title: liveGame ? `LIVE: ${liveGame.title}` : (currentProg ? currentProg.title : baseNow),
        desc: liveGame ? liveGame.detail : (currentProg?.desc || ''),
        isLive: Boolean(liveGame?.isLive),
        isReal: Boolean(liveGame || currentProg)
      },
      {
        slotLabel: nxTime,
        startTime: nxTime,
        endTime: ltTime,
        title: nextProg ? nextProg.title : baseNext,
        desc: nextProg?.desc || '',
        isLive: false,
        isReal: Boolean(nextProg)
      },
      {
        slotLabel: ltTime,
        startTime: ltTime,
        endTime: slot3Prog ? formatClock(new Date(slot3Prog.startMs), userTimeZone) : slot3Label,
        title: laterProg ? laterProg.title : baseLater,
        desc: laterProg?.desc || '',
        isLive: false,
        isReal: Boolean(laterProg)
      },
      {
        slotLabel: slot3Prog ? formatClock(new Date(slot3Prog.startMs), userTimeZone) : slot3Label,
        startTime: slot3Prog ? formatClock(new Date(slot3Prog.startMs), userTimeZone) : slot3Label,
        endTime: slot4Prog ? formatClock(new Date(slot4Prog.startMs), userTimeZone) : slot4Label,
        title: slot3Prog ? slot3Prog.title : baseSlot3,
        desc: slot3Prog?.desc || '',
        isLive: false,
        isReal: Boolean(slot3Prog)
      },
      {
        slotLabel: slot4Prog ? formatClock(new Date(slot4Prog.startMs), userTimeZone) : slot4Label,
        startTime: slot4Prog ? formatClock(new Date(slot4Prog.startMs), userTimeZone) : slot4Label,
        endTime: formatClock(new Date(slotStartMs + slotMs * 5), userTimeZone),
        title: slot4Prog ? slot4Prog.title : baseSlot4,
        desc: slot4Prog?.desc || '',
        isLive: false,
        isReal: Boolean(slot4Prog)
      }
    ];

    epg[ch.slug] = {
      slug: ch.slug,
      name: ch.name,
      now: liveGame ? `LIVE: ${liveGame.title}` : (currentProg ? currentProg.title : baseNow),
      nowSubtitle: liveGame ? liveGame.detail : `${stTime} – ${nxTime}`,
      // Never leak an upcoming program's description onto a daypart fallback show (e.g. First Take desc on ESPN Films Encore)
      desc: liveGame ? '' : (currentProg?.desc || ''),
      next: liveGame ? (nextProg ? nextProg.title : baseNext) : (nextProg ? nextProg.title : baseNext),
      later: laterProg ? laterProg.title : baseLater,
      startTime: stTime,
      nextTime: nxTime,
      laterTime: ltTime,
      progressPct: progPct,
      remainingMins: remMins,
      isLiveGame: Boolean(liveGame?.isLive),
      timeline,
      source
    };
  }

  const liveGamesByChannel = {};
  for (const [slugKey, g] of Object.entries(liveSportsBySlug)) {
    liveGamesByChannel[slugKey] = {
      id: slugKey,
      matchup: g.title,
      scoreText: g.detail,
      clock: g.detail,
      channelSlug: slugKey
    };
  }
  const epgPayload = {
    updatedAt: now.toISOString(),
    timeZone: userTimeZone,
    slots: [startLabel, nextLabel, laterLabel],
    extendedSlots: [startLabel, nextLabel, laterLabel, slot3Label, slot4Label],
    progressPct: defaultProgressPct,
    remainingMins: defaultRemainingMins,
    realScheduleMatched: realLiveMatchedCount,
    liveGamesByChannel,
    epg
  };
  if (epgCacheKey) {
    epgCache.setCachedEpg(epgCacheKey, epgPayload, 120).catch(() => {});
  }
  res.json(epgPayload);
});

// Smart "More Like This" similar shows & movies recommender (franchise + genre + network + type scoring)
const FRANCHISE_GROUPS = [
  ['power', 'power book ii: ghost', 'power book iii: raising kanan', 'power book iv: force', 'bmf', 'snowfall', 'the chi', 'top boy', 'the wire', 'tulsa king', 'mayor of kingstown'],
  ['abbott elementary', 'the office', 'ted lasso', 'the fresh prince of bel-air', 'bel-air', 'insecure', 'atlanta', 'the game'],
  ['breaking bad', 'dexter', 'severance', 'the bear', 'yellowstone', 'mayor of kingstown'],
  ['deadpool & wolverine', 'avengers: endgame', 'spider-man: across the spider-verse', 'the dark knight', 'venom: the last dance'],
  ['john wick: chapter 4', 'the equalizer 3', 'bad boys: ride or die', 'fast x', 'gladiator ii'],
  ['dune: part two', 'oppenheimer', 'a quiet place: day one', 'gladiator ii']
];

app.get('/api/similar', async (req, res) => {
  setApiCacheControl(res, 'public, max-age=120, s-maxage=300, stale-while-revalidate=900', 120);
  const { id = '', type = '', title = '', genres = '', network = '' } = req.query;
  const pool = hydratedCatalogCache.items || [...SHOW_SEEDS.map(s => formatTvmazeShow(null, s)), ...VERIFIED_MOVIES];

  const targetTitleNorm = normalizeTitle(title);
  const targetGenres = String(genres || '').split(',').map(g => g.trim().toLowerCase()).filter(Boolean);
  const targetNetwork = String(network || '').trim().toLowerCase();
  const targetGroup = FRANCHISE_GROUPS.find(grp => grp.some(name => normalizeTitle(name) === targetTitleNorm || targetTitleNorm.includes(normalizeTitle(name))));

  const scored = pool
    .filter(item => String(item.id) !== String(id) && normalizeTitle(item.title) !== targetTitleNorm)
    .map(item => {
      let score = 0;
      const reasons = [];
      const itemNorm = normalizeTitle(item.title);
      const itemGenres = (item.genres || []).map(g => g.toLowerCase());

      if (targetGroup && targetGroup.some(name => normalizeTitle(name) === itemNorm)) {
        score += 120;
        reasons.push(itemNorm.startsWith('power') && targetTitleNorm.startsWith('power') ? 'Power Universe' : 'Top Similar Pick');
      }
      if (type && item.type === type) {
        score += 35;
      }
      const sharedGenres = itemGenres.filter(g => targetGenres.includes(g));
      if (sharedGenres.length > 0) {
        score += sharedGenres.length * 28;
        reasons.push(sharedGenres[0].replace(/^\w/, c => c.toUpperCase()));
      }
      if (targetNetwork && item.network && item.network.toLowerCase() === targetNetwork) {
        score += 22;
        reasons.push(item.network);
      }
      score += (parseInt(item.rating, 10) || 80) * 0.25;

      const matchPct = Math.min(99, Math.max(76, Math.round(74 + Math.min(score, 170) * 0.14)));
      const matchReason = reasons.slice(0, 2).join(' • ') || `${matchPct}% Match`;
      return { ...item, matchPct, matchReason, _score: score };
    })
    .sort((a, b) => b._score - a._score)
    .slice(0, 10)
    .map(({ _score, ...rest }) => rest);

  res.json({ items: scored });
});

// Startup-Stack Observability & Transactional Helpers (Sentry + PostHog + Resend, env-gated)
const recentErrorsRing = [];
const analyticsCounts = new Map();
const sentryDedupMap = new Map();

function parseSentryDsn(dsn = '') {
  try {
    const u = new URL(String(dsn).trim());
    const projectId = u.pathname.replace(/^\/+|\/+$/g, '');
    const publicKey = u.username;
    if (!projectId || !publicKey) return null;
    return {
      envelopeUrl: `${u.protocol}//${u.host}/api/${projectId}/envelope/`,
      authHeader: `Sentry sentry_version=7, sentry_key=${publicKey}, sentry_client=fubustreams/${APP_VERSION}`
    };
  } catch (_) {
    return null;
  }
}

async function reportSentryError(err, context = {}) {
  const msg = String(err?.message || err || 'Unknown error').slice(0, 400);
  const stack = String(err?.stack || '').slice(0, 2000);
  const entry = { ts: new Date().toISOString(), message: msg, source: String(context.source || 'server').slice(0, 40), path: String(context.path || '').slice(0, 120) };
  recentErrorsRing.push(entry);
  if (recentErrorsRing.length > 25) recentErrorsRing.shift();

  const dsnCfg = parseSentryDsn(process.env.SENTRY_DSN || '');
  if (!dsnCfg) return false;
  const dedupKey = `${entry.source}:${msg.slice(0, 80)}`;
  const now = Date.now();
  if (now - (sentryDedupMap.get(dedupKey) || 0) < 15000) return false;
  sentryDedupMap.set(dedupKey, now);
  if (sentryDedupMap.size > 100) sentryDedupMap.clear();

  const eventId = crypto.randomUUID().replace(/-/g, '');
  const envelope = [
    JSON.stringify({ event_id: eventId, sent_at: entry.ts }),
    JSON.stringify({ type: 'event' }),
    JSON.stringify({
      event_id: eventId,
      timestamp: now / 1000,
      platform: 'node',
      level: 'error',
      release: `fubustreams@${APP_VERSION}`,
      environment: IS_CF_WORKER ? 'cloudflare-workers' : (process.env.NODE_ENV || 'production'),
      exception: { values: [{ type: String(err?.name || 'Error'), value: msg }] },
      extra: { stack, ...context }
    })
  ].join('\n');

  try {
    await fetch(dsnCfg.envelopeUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-sentry-envelope', 'X-Sentry-Auth': dsnCfg.authHeader },
      body: envelope,
      signal: AbortSignal.timeout(2500)
    });
    return true;
  } catch (_) {
    return false;
  }
}

async function capturePosthogEvent(event, distinctId = 'anonymous', props = {}) {
  if (event) analyticsCounts.set(event, (analyticsCounts.get(event) || 0) + 1);
  const apiKey = String(process.env.POSTHOG_KEY || '').trim();
  if (!apiKey || !event) return false;
  const host = String(process.env.POSTHOG_HOST || 'https://us.i.posthog.com').replace(/\/+$/, '');
  try {
    await fetch(`${host}/capture/`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        api_key: apiKey,
        event: String(event).slice(0, 64),
        distinct_id: String(distinctId || 'anonymous').slice(0, 64),
        properties: { ...props, app_version: APP_VERSION, $lib: 'fubustreams-server' }
      }),
      signal: AbortSignal.timeout(2500)
    });
    return true;
  } catch (_) {
    return false;
  }
}

async function sendResendEmail({ to, subject, html }) {
  const apiKey = String(process.env.RESEND_API_KEY || '').trim();
  const from = String(process.env.RESEND_FROM || 'Fubustreams <onboarding@resend.dev>').trim();
  if (!apiKey || !to || !subject || !html) return { ok: false, error: 'Resend not configured' };
  const r = await fetch('https://api.resend.com/emails', {
    method: 'POST',
    headers: { Authorization: `Bearer ${apiKey}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ from, to: Array.isArray(to) ? to : [String(to).trim()], subject: String(subject).slice(0, 140), html: String(html) }),
    signal: AbortSignal.timeout(5000)
  });
  const data = await r.json().catch(() => ({}));
  return r.ok ? { ok: true, id: data.id || null } : { ok: false, error: data.message || `HTTP ${r.status}` };
}

app.post('/api/telemetry/error', requireSameOriginMutation, (req, res) => {
  const msg = String(req.body?.message || '').trim().slice(0, 400);
  if (!msg) return res.status(400).json({ ok: false });
  const errObj = new Error(msg);
  errObj.name = String(req.body?.name || 'ClientError').slice(0, 60);
  errObj.stack = String(req.body?.stack || '').slice(0, 2000);
  reportSentryError(errObj, {
    source: 'client',
    path: String(req.body?.path || '/').slice(0, 120),
    ua: String(req.headers['user-agent'] || '').slice(0, 160)
  }).catch(() => {});
  res.json({ ok: true });
});

app.post('/api/telemetry/event', requireSameOriginMutation, (req, res) => {
  const event = String(req.body?.event || '').replace(/[^a-zA-Z0-9_.-]/g, '').slice(0, 64);
  if (!event) return res.status(400).json({ ok: false });
  const distinctId = String(req.body?.distinctId || 'anon').replace(/[^a-zA-Z0-9_.-]/g, '').slice(0, 64);
  const props = (req.body?.props && typeof req.body.props === 'object' && !Array.isArray(req.body.props)) ? req.body.props : {};
  if (event === 'source_failover' && typeof props.url === 'string' && /^https?:\/\//i.test(props.url)) {
    sourceHealthMgr.recordOutcome(props.url, false, 9999, true);
  }
  capturePosthogEvent(event, distinctId, props).catch(() => {});
  res.json({ ok: true });
});

app.post('/api/admin/send-invite-email', async (req, res) => {
  if (!isAdminAuthorized(req)) return res.status(401).json({ error: 'Unauthorized' });
  const to = String(req.body?.to || '').trim();
  const code = String(req.body?.code || '').trim();
  if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(to) || !code) {
    return res.status(400).json({ error: 'Valid email (to) and invite code required' });
  }
  const result = await sendResendEmail({
    to,
    subject: 'Your Fubustreams Beta Invite',
    html: `<div style="font-family:sans-serif;background:#0a0a0c;color:#f4f4f5;padding:24px;border-radius:12px"><h2>Welcome to Fubustreams</h2><p>Your beta invite code is: <strong style="font-size:18px;letter-spacing:1px">${escapeHtml(code)}</strong></p></div>`
  }).catch(e => ({ ok: false, error: e.message }));
  if (!result.ok) return res.status(503).json(result);
  res.json(result);
});

app.get('/api/search-instant', (req, res) => {
  const q = String(req.query.q || '').trim();
  if (!q) return res.json({ items: [], stats: unifiedSearch.stats() });
  if (unifiedSearch.stats().count === 0) {
    unifiedSearch.buildIndex({
      channels: VERIFIED_CHANNELS,
      sports: [],
      catalog: typeof VERIFIED_MOVIES !== 'undefined' ? VERIFIED_MOVIES : []
    });
  }
  setApiCacheControl(res, 'public, max-age=30, s-maxage=60', 30);
  res.json({ items: unifiedSearch.search(q, 24), stats: unifiedSearch.stats() });
});

app.get('/api/img-proxy', async (req, res) => {
  const rawUrl = String(req.query.url || '').trim();
  if (!/^https?:\/\//i.test(rawUrl)) return res.status(400).send('Invalid url');
  let u;
  try { u = new URL(rawUrl); } catch (_) { return res.status(400).send('Malformed url'); }
  if (isBlockedPrivateHost(u.hostname)) return res.status(403).send('Forbidden host');
  try {
    const r = await extractors.safeFetch(u.href, {
      headers: { 'User-Agent': extractors.DEFAULT_UA, Accept: 'image/webp,image/avif,image/*,*/*;q=0.8' },
      timeoutMs: 4500,
      maxRedirects: 2,
      isBlockedPrivateHost
    });
    if (!r.ok) return res.status(r.status).send('Upstream error');
    const ct = r.headers.get('content-type') || 'image/jpeg';
    const buf = await readBoundedBuffer(r, 5 * 1024 * 1024);
    res.setHeader('Content-Type', ct);
    res.setHeader('Cache-Control', 'public, max-age=86400, s-maxage=604800');
    res.send(buf);
  } catch (_) {
    res.status(502).send('Image proxy error');
  }
});

app.get('/api/profiles', async (req, res) => {
  const name = ['Main', 'Sports', 'Kids'].includes(String(req.query.name || '')) ? String(req.query.name) : 'Main';
  const profile = await kvGet(`profile-${name}`).catch(() => null);
  res.json({ ok: true, name, profile: profile || { name, favorites: [], continueWatching: [] } });
});

app.post('/api/profiles', requireSameOriginMutation, async (req, res) => {
  const name = ['Main', 'Sports', 'Kids'].includes(String(req.body?.name || '')) ? String(req.body.name) : 'Main';
  const favorites = Array.isArray(req.body?.favorites) ? req.body.favorites.slice(0, 200) : [];
  const continueWatching = Array.isArray(req.body?.continueWatching) ? req.body.continueWatching.slice(0, 50) : [];
  const storage = await kvSet(`profile-${name}`, { name, favorites, continueWatching, updatedAt: Date.now() });
  res.json({ ok: true, name, storage });
});

app.get('/api/admin/diagnostics', (req, res) => {
  if (!isAdminAuthorized(req)) return res.status(401).json({ error: 'Unauthorized' });
  res.json({
    ok: true,
    version: APP_VERSION,
    integrations: {
      cloudflare: true,
      github: true,
      upstashRedis: Boolean(process.env.UPSTASH_REDIS_REST_URL && process.env.UPSTASH_REDIS_REST_TOKEN),
      sentry: Boolean(process.env.SENTRY_DSN),
      posthog: Boolean(process.env.POSTHOG_KEY),
      resend: Boolean(process.env.RESEND_API_KEY)
    },
    analyticsCounts: Object.fromEntries(analyticsCounts.entries()),
    recentErrors: recentErrorsRing.slice(-15).reverse()
  });
});

app.get('*', (req, res) => {
  res.setHeader('X-Frame-Options', 'SAMEORIGIN');
  if (IS_CF_WORKER) {
    return res.status(404).send('Not Found');
  }
  res.sendFile(path.join(staticDir, 'index.html'));
});

// Global Express 4 error handler (catches forwarded async rejections & malformed JSON bodies cleanly)
app.use((err, req, res, next) => {
  if (res.headersSent) return next(err);
  const status = err?.status || err?.statusCode || (err?.type === 'entity.parse.failed' ? 400 : 500);
  if (status >= 500) reportSentryError(err, { source: 'express', path: req.path }).catch(() => {});
  if (req.path.startsWith('/api/')) {
    return res.status(status).json({ error: status >= 500 ? 'Internal server error' : (err?.message || 'Bad request') });
  }
  return res.status(status).send(status >= 500 ? 'Internal server error' : (err?.message || 'Bad request'));
});

process.on('unhandledRejection', (reason) => {
  console.error('[Fubustreams] Unhandled promise rejection:', reason?.message || reason);
  reportSentryError(reason instanceof Error ? reason : new Error(String(reason || 'UnhandledRejection')), { source: 'unhandledRejection' }).catch(() => {});
});

const sourceHealthMgr = createSourceHealthManager({
  upstashRedisCmd,
  safeFetch: extractors.safeFetch,
  isBlockedPrivateHost,
  isServerless: Boolean(IS_CF_WORKER || process.env.VERCEL || process.env.RENDER)
});
const nativeExtractor = createNativeExtractor({
  safeFetch: extractors.safeFetch,
  isBlockedPrivateHost,
  upstashRedisCmd,
  defaultUa: extractors.DEFAULT_UA
});
const epgCache = createEpgCache({ upstashRedisCmd, maxEntries: 100, defaultTtlSec: 120 });
const unifiedSearch = createUnifiedSearch({ upstashRedisCmd });
const stremioDebrid = createStremioDebridResolver({
  safeFetch: extractors.safeFetch,
  isBlockedPrivateHost,
  defaultUa: extractors.DEFAULT_UA
});
const cacheWarmer = createCacheWarmer({
  port: PORT,
  isServerless: Boolean(IS_CF_WORKER || process.env.VERCEL || process.env.RENDER),
  reportSentryError
});

if (require.main === module) {
  unifiedSearch.buildIndex({
    channels: VERIFIED_CHANNELS,
    sports: [],
    catalog: typeof VERIFIED_MOVIES !== 'undefined' ? VERIFIED_MOVIES : []
  });
  cacheWarmer.start(15000, 10 * 60 * 1000);
  sourceHealthMgr.startBackgroundProbe(async () => {
    const hlsMap = await syncFamelackHls().catch(() => ({}));
    return Object.values(hlsMap).flat().map(x => x?.url).filter(Boolean).slice(0, 80);
  }, 10 * 60 * 1000);
  app.listen(PORT, '0.0.0.0', () => {
    console.log(`Fubustreams v${APP_VERSION} (Zero-Origin-Video Direct CDN + ${VERIFIED_CHANNELS.length} Live Channels + EPG) live on http://0.0.0.0:${PORT}`);
  });
}

module.exports = app;
