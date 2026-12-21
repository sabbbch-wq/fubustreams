'use strict';

// First-party stream resolver, SSRF-safe DNS/redirect fetcher & custom-header sanitizer for Fubustreams.
// Handles Kodi/VLC pipe headers, M3U #EXTVLCOPT metadata, allowlisted upstream headers
// (User-Agent, Referer, Origin, Accept, Accept-Language), format detection, DNS+redirect
// SSRF protection, and bounded prefix reads.

const dns = require('dns');
const dnsPromises = dns.promises;
const net = require('net');
const crypto = require('crypto');
const IS_CF_WORKER = Boolean(typeof navigator !== 'undefined' && navigator?.userAgent === 'Cloudflare-Workers');
const dnsLookupCache = new Map();
const DNS_CACHE_TTL_MS = 10 * 60 * 1000;
let UndiciAgent = null;
let undiciFetch = null;
if (!IS_CF_WORKER) {
  try {
    const undiciMod = require('undici');
    if (typeof undiciMod?.Agent === 'function' && typeof undiciMod?.fetch === 'function') {
      UndiciAgent = undiciMod.Agent;
      undiciFetch = undiciMod.fetch;
    }
  } catch (_) {}
}

const DEFAULT_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36';

const ALLOWED_HEADER_MAP = Object.freeze({
  'user-agent': 'User-Agent',
  'referer': 'Referer',
  'referrer': 'Referer',
  'origin': 'Origin',
  'accept': 'Accept',
  'accept-language': 'Accept-Language'
});

const MAX_HEADER_VALUE_LEN = 512;
const MAX_ENCODED_HEADERS_LEN = 1024;
const REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);

class SsrfBlockedError extends Error {
  constructor(message = 'Forbidden private or loopback host') {
    super(message);
    this.name = 'SsrfBlockedError';
    this.status = 403;
  }
}

function isBlockedPrivateHost(hostname) {
  let h = String(hostname || '').toLowerCase().replace(/^\[|\]$/g, '').trim();
  if (
    !h ||
    h === 'localhost' ||
    h.endsWith('.localhost') ||
    h === '::1' ||
    h === '0.0.0.0' ||
    h === '::' ||
    /^0(:0){1,7}$/.test(h) ||
    h.endsWith('.local') ||
    h.endsWith('.internal')
  ) {
    return true;
  }
  // Unwrap IPv4-mapped IPv6 addresses (short ::ffff:..., or expanded 0:0:0:0:0:ffff:...)
  const v4Mapped = h.match(/^(?:::ffff:|(?:0{1,4}:){5}ffff:)(.+)$/i);
  if (v4Mapped) {
    const rest = v4Mapped[1];
    const hexPair = rest.match(/^([0-9a-f]{1,4}):([0-9a-f]{1,4})$/i);
    if (hexPair) {
      const hi = parseInt(hexPair[1], 16);
      const lo = parseInt(hexPair[2], 16);
      h = `${(hi >> 8) & 255}.${hi & 255}.${(lo >> 8) & 255}.${lo & 255}`;
    } else {
      h = rest;
    }
  }
  if (/^0\./.test(h) || /^127\./.test(h) || /^10\./.test(h) || /^192\.168\./.test(h) || /^169\.254\./.test(h)) return true;
  if (/^172\.(1[6-9]|2\d|3[0-1])\./.test(h)) return true;
  if (/^100\.(6[4-9]|[7-9]\d|1[0-1]\d|12[0-7])\./.test(h)) return true; // CGNAT 100.64.0.0/10
  if (/^(22[4-9]|23\d|24\d|25[0-5])\./.test(h)) return true; // IPv4 multicast & reserved (224.0.0.0/4 - 255.255.255.255)
  if (/^(fc|fd)[0-9a-f]{2}:/i.test(h) || /^fe[89ab][0-9a-f]:/i.test(h)) return true; // IPv6 ULA & link-local
  if (/^ff[0-9a-f]{2}:/i.test(h) || /^64:ff9b::/i.test(h)) return true; // IPv6 multicast & NAT64
  return false;
}

// Shared DNS-pinned undici dispatcher: validates resolved A/AAAA records on the exact socket lookup
// so a TTL=0 DNS-rebinding domain cannot switch to 127.0.0.1 or 169.254.169.254 between check and connect.
const ssrfSafeDispatcher = UndiciAgent
  ? new UndiciAgent({
      connect: {
        lookup(hostname, options, callback) {
          const cb = typeof options === 'function' ? options : callback;
          const opts = typeof options === 'object' && options ? options : {};
          const cleanHost = String(hostname || '').replace(/^\[|\]$/g, '').trim();
          if (!cleanHost || isBlockedPrivateHost(cleanHost)) {
            return cb(new SsrfBlockedError('Forbidden private or loopback host'));
          }
          const ipVer = net.isIP(cleanHost);
          if (ipVer) {
            return opts.all
              ? cb(null, [{ address: cleanHost, family: ipVer }])
              : cb(null, cleanHost, ipVer);
          }
          const lookupOpts = { all: true, verbatim: true };
          if (opts.family === 4 || opts.family === 6) lookupOpts.family = opts.family;
          dns.lookup(cleanHost, lookupOpts, (err, records) => {
            if (err) return cb(err);
            const list = Array.isArray(records) ? records : [];
            if (!list.length) return cb(new Error(`No DNS records for ${cleanHost}`));
            for (const rec of list) {
              if (rec?.address && isBlockedPrivateHost(rec.address)) {
                return cb(new SsrfBlockedError('Forbidden private DNS target'));
              }
            }
            if (opts.all) return cb(null, list);
            return cb(null, list[0].address, list[0].family);
          });
        }
      }
    })
  : null;

/**
 * Validate literal host AND all DNS-resolved IPv4/IPv6 addresses before any outbound request.
 */
async function assertPublicHostname(hostname, customBlockFn = null) {
  const cleanHost = String(hostname || '').replace(/^\[|\]$/g, '').trim();
  const blockCheck = typeof customBlockFn === 'function'
    ? (h) => isBlockedPrivateHost(h) || customBlockFn(h)
    : isBlockedPrivateHost;

  if (!cleanHost || blockCheck(cleanHost)) {
    throw new SsrfBlockedError('Forbidden private or loopback host');
  }

  // Literal IP already validated above
  if (net.isIP(cleanHost)) return;

  // Cloudflare Workers edge fetch natively blocks all private/RFC1918/loopback/metadata IPs at the network layer,
  // and skipping DoH dnsPromises.lookup preserves the 50-subrequest per-request budget.
  if (IS_CF_WORKER) return;

  const now = Date.now();
  const cached = dnsLookupCache.get(cleanHost);
  if (cached && now - cached.at < DNS_CACHE_TTL_MS) {
    for (const addr of cached.addrs) {
      if (blockCheck(addr)) throw new SsrfBlockedError('Forbidden private DNS target');
    }
    return;
  }

  let records;
  try {
    records = await dnsPromises.lookup(cleanHost, { all: true, verbatim: true });
  } catch (_) {
    // Allow DNS resolution errors to surface cleanly as upstream fetch errors rather than 403
    return;
  }

  if (Array.isArray(records)) {
    const addrs = [];
    for (const rec of records) {
      if (rec?.address) {
        if (blockCheck(rec.address)) {
          throw new SsrfBlockedError('Forbidden private DNS target');
        }
        addrs.push(rec.address);
      }
    }
    if (dnsLookupCache.size > 500) dnsLookupCache.clear();
    dnsLookupCache.set(cleanHost, { at: now, addrs });
  }
}

/**
 * SSRF-safe fetch wrapper: resolves DNS and validates every redirect hop manually
 * (`redirect: 'manual'`, up to `maxRedirects` hops) BEFORE making each outbound request.
 */
async function safeFetch(rawUrl, options = {}) {
  const {
    method = 'GET',
    headers = {},
    timeoutMs = 10000,
    maxRedirects = 3,
    isBlockedPrivateHost: customBlockFn = null
  } = options;

  let currentUrl = String(rawUrl || '').trim();
  let currentMethod = method;
  let currentHeaders = { ...(headers || {}) };

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), Math.min(25000, Math.max(1000, Number(timeoutMs) || 10000)));

  try {
    for (let hop = 0; hop <= maxRedirects; hop++) {
      let parsed;
      try {
        parsed = new URL(currentUrl);
      } catch (_) {
        const err = new Error('Malformed URL');
        err.status = 400;
        throw err;
      }
      if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
        const err = new Error('Only http:// and https:// URLs are allowed');
        err.status = 400;
        throw err;
      }

      await assertPublicHostname(parsed.hostname, customBlockFn);

      const fetchImpl = (undiciFetch && ssrfSafeDispatcher) ? undiciFetch : fetch;
      const fetchOpts = {
        method: currentMethod,
        headers: currentHeaders,
        redirect: 'manual',
        signal: controller.signal
      };
      if (undiciFetch && ssrfSafeDispatcher) fetchOpts.dispatcher = ssrfSafeDispatcher;
      let response;
      try {
        response = await fetchImpl(parsed.href, fetchOpts);
      } catch (fetchErr) {
        if (fetchErr?.cause instanceof SsrfBlockedError || fetchErr?.cause?.status === 403) {
          throw fetchErr.cause;
        }
        throw fetchErr;
      }

      if (REDIRECT_STATUSES.has(response.status)) {
        const loc = response.headers.get('location');
        if (!loc) return Object.assign(response, { finalUrl: parsed.href });
        if (hop === maxRedirects) {
          const err = new Error('Too many redirects');
          err.status = 502;
          throw err;
        }
        // Drain/cancel redirect body so socket is released cleanly
        try { await response.body?.cancel(); } catch (_) {}
        const nextUrl = new URL(loc, parsed.href);
        if (nextUrl.origin !== parsed.origin) {
          // Strip sensitive headers across cross-origin redirects
          const stripped = {};
          for (const [k, v] of Object.entries(currentHeaders)) {
            if (!/^(cookie|authorization|proxy-authorization)$/i.test(k)) stripped[k] = v;
          }
          currentHeaders = stripped;
        }
        if (response.status === 303 && currentMethod !== 'GET' && currentMethod !== 'HEAD') {
          currentMethod = 'GET';
        }
        currentUrl = nextUrl.href;
        continue;
      }

      try {
        Object.defineProperty(response, 'finalUrl', { value: parsed.href, enumerable: true, configurable: true });
      } catch (_) {}
      return response;
    }
    throw new Error('Too many redirects');
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Safely read at most `maxBytes` of UTF-8 text from a fetch Response without ever buffering an unbounded body.
 */
async function readPrefixText(response, maxBytes = 4096) {
  if (!response?.body || typeof response.body.getReader !== 'function') {
    return String(await response.text()).slice(0, maxBytes);
  }
  const reader = response.body.getReader();
  const chunks = [];
  let total = 0;
  let reachedEnd = false;
  try {
    while (total < maxBytes) {
      const { done, value } = await reader.read();
      if (done) {
        reachedEnd = true;
        break;
      }
      const remaining = maxBytes - total;
      if (value.byteLength > remaining) {
        chunks.push(Buffer.from(value.subarray(0, remaining)));
        total += remaining;
        break;
      }
      chunks.push(Buffer.from(value));
      total += value.byteLength;
    }
  } finally {
    if (!reachedEnd) {
      try { await reader.cancel(); } catch (_) {}
    }
    try { reader.releaseLock(); } catch (_) {}
  }
  return Buffer.concat(chunks, total).toString('utf8');
}

function cleanHeaderValue(val) {
  return String(val ?? '')
    .replace(/[\r\n\0]+/g, ' ')
    .trim()
    .slice(0, MAX_HEADER_VALUE_LEN);
}

function safeDecodeComponent(str) {
  try {
    return decodeURIComponent(str);
  } catch (_) {
    return str;
  }
}

/**
 * Parse a plain stream URL or Kodi/VLC pipe-delimited URL:
 * e.g. "https://cdn.example.com/live.m3u8|Referer=https://example.com/&Origin=https://example.com&User-Agent=MyAgent"
 */
function parseStreamInput(rawInput) {
  const input = typeof rawInput === 'string' ? rawInput.trim() : '';
  if (!input) return { url: '', headers: {} };

  const pipeIdx = input.indexOf('|');
  if (pipeIdx < 0) {
    return { url: input, headers: {} };
  }

  const url = input.slice(0, pipeIdx).trim();
  const headerSegment = input.slice(pipeIdx + 1).trim();
  const headers = {};

  if (headerSegment) {
    for (const pair of headerSegment.split('&')) {
      if (!pair) continue;
      const eqIdx = pair.indexOf('=');
      if (eqIdx <= 0) continue;
      const rawKey = safeDecodeComponent(pair.slice(0, eqIdx)).trim().toLowerCase();
      const canonicalKey = ALLOWED_HEADER_MAP[rawKey];
      if (!canonicalKey) continue;
      const rawVal = safeDecodeComponent(pair.slice(eqIdx + 1));
      const cleanVal = cleanHeaderValue(rawVal);
      if (cleanVal) headers[canonicalKey] = cleanVal;
    }
  }

  return { url, headers };
}

function normalizeUpstreamUserAgent(rawUa = '') {
  const clean = cleanHeaderValue(rawUa);
  if (!clean) return DEFAULT_UA;
  // Strip Android System WebView / Smart TV browser tokens ("; wv)", WebView, TV Bro, BrowseHere) that upstream CDNs reject
  if (/;\s*wv\b|\bWebView\b|TV\s*Bro|BrowseHere|Version\/4\.0\s+Chrome/i.test(clean)) {
    return DEFAULT_UA;
  }
  return clean;
}

/**
 * Validate and normalize custom upstream headers against a strict allowlist.
 * Returns both merged `headers` (with sensible defaults) and `customHeaders`
 * (only explicitly provided safe overrides).
 */
function sanitizeCustomHeaders(rawHeaders = {}, targetUrl = '', customBlockFn = null) {
  const customHeaders = {};
  const entries = rawHeaders && typeof rawHeaders === 'object' ? Object.entries(rawHeaders) : [];
  const blockCheck = typeof customBlockFn === 'function'
    ? (h) => isBlockedPrivateHost(h) || customBlockFn(h)
    : isBlockedPrivateHost;

  for (const [key, value] of entries) {
    const canonicalKey = ALLOWED_HEADER_MAP[String(key || '').trim().toLowerCase()];
    if (!canonicalKey) continue;
    const cleanVal = cleanHeaderValue(value);
    if (!cleanVal) continue;

    if (canonicalKey === 'Referer' || canonicalKey === 'Origin') {
      let parsedHeaderUrl;
      try {
        parsedHeaderUrl = new URL(cleanVal);
      } catch (_) {
        continue;
      }
      if (parsedHeaderUrl.protocol !== 'http:' && parsedHeaderUrl.protocol !== 'https:') {
        continue;
      }
      if (blockCheck(parsedHeaderUrl.hostname)) {
        continue;
      }
      customHeaders[canonicalKey] = canonicalKey === 'Origin' ? parsedHeaderUrl.origin : parsedHeaderUrl.href;
    } else if (canonicalKey === 'User-Agent') {
      customHeaders[canonicalKey] = normalizeUpstreamUserAgent(cleanVal);
    } else {
      customHeaders[canonicalKey] = cleanVal;
    }
  }

  let defaultOrigin = '';
  if (targetUrl) {
    try {
      const parsedTarget = new URL(targetUrl);
      if ((parsedTarget.protocol === 'http:' || parsedTarget.protocol === 'https:') && !blockCheck(parsedTarget.hostname)) {
        defaultOrigin = parsedTarget.origin;
      }
    } catch (_) {}
  }

  const headers = {
    'User-Agent': normalizeUpstreamUserAgent(customHeaders['User-Agent'] || DEFAULT_UA),
    'Accept': customHeaders.Accept || '*/*'
  };
  if (customHeaders.Referer) headers.Referer = customHeaders.Referer;
  else if (defaultOrigin) headers.Referer = `${defaultOrigin}/`;
  if (customHeaders.Origin) headers.Origin = customHeaders.Origin;
  else if (defaultOrigin) headers.Origin = defaultOrigin;
  if (customHeaders['Accept-Language']) headers['Accept-Language'] = customHeaders['Accept-Language'];

  return { headers, customHeaders };
}

/**
 * Encode sanitized custom headers into a compact base64url query parameter.
 * Returns empty string when no custom headers are present.
 */
function encodeHeaderParam(customHeaders = {}) {
  const keys = Object.keys(customHeaders || {});
  if (!keys.length) return '';
  try {
    const encoded = Buffer.from(JSON.stringify(customHeaders), 'utf8').toString('base64url');
    if (encoded.length > MAX_ENCODED_HEADERS_LEN) return '';
    return encoded;
  } catch (_) {
    return '';
  }
}

/**
 * Decode a base64url `?h=` query parameter and re-sanitize it.
 */
function decodeHeaderParam(encoded = '', targetUrl = '', customBlockFn = null) {
  if (typeof encoded !== 'string') return {};
  const trimmed = encoded.trim();
  if (!trimmed || trimmed.length > MAX_ENCODED_HEADERS_LEN) return {};
  try {
    const parsed = JSON.parse(Buffer.from(trimmed, 'base64url').toString('utf8'));
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return {};
    return sanitizeCustomHeaders(parsed, targetUrl, customBlockFn).customHeaders;
  } catch (_) {
    return {};
  }
}

/**
 * Extract safe HTTP headers from an `iptv-playlist-parser` item (`item.http`,
 * `#EXTVLCOPT` lines inside `item.raw`, and any Kodi pipe suffix on `item.url`).
 */
function extractM3uEntryHeaders(item = {}, customBlockFn = null) {
  const { url, headers: pipeHeaders } = parseStreamInput(String(item.url || '').trim());
  const collected = { ...pipeHeaders };

  if (item.http && typeof item.http === 'object') {
    if (item.http.referrer && !collected.Referer) collected.Referer = item.http.referrer;
    if (item.http.referer && !collected.Referer) collected.Referer = item.http.referer;
    if (item.http['user-agent'] && !collected['User-Agent']) collected['User-Agent'] = item.http['user-agent'];
    if (item.http.origin && !collected.Origin) collected.Origin = item.http.origin;
  }

  if (typeof item.raw === 'string' && item.raw.includes('#EXTVLCOPT:')) {
    for (const line of item.raw.split(/\r?\n/)) {
      const m = line.trim().match(/^#EXTVLCOPT:http-(referrer|referer|user-agent|origin)=(.+)$/i);
      if (!m) continue;
      const k = m[1].toLowerCase();
      const v = m[2].trim();
      if ((k === 'referrer' || k === 'referer') && !collected.Referer) collected.Referer = v;
      else if (k === 'user-agent' && !collected['User-Agent']) collected['User-Agent'] = v;
      else if (k === 'origin' && !collected.Origin) collected.Origin = v;
    }
  }

  const { customHeaders } = sanitizeCustomHeaders(collected, url, customBlockFn);
  return { url, headers: customHeaders };
}

/**
 * Classify stream transport format from URL and Content-Type (plus optional body snippet).
 */
function detectStreamFormat(url = '', contentType = '', bodyPrefix = '') {
  const lowerUrl = String(url || '').toLowerCase();
  const lowerCt = String(contentType || '').toLowerCase();
  const prefix = String(bodyPrefix || '').trimStart();

  if (
    prefix.startsWith('#EXTM3U') ||
    /\.m3u8?(\?|$)/i.test(lowerUrl) ||
    lowerCt.includes('mpegurl') ||
    lowerCt.includes('x-mpegurl')
  ) {
    return 'hls';
  }
  if (
    (prefix.startsWith('<?xml') && /<MPD\b/i.test(prefix)) ||
    prefix.startsWith('<MPD') ||
    /\.mpd(\?|$)/i.test(lowerUrl) ||
    lowerCt.includes('dash+xml')
  ) {
    return 'dash';
  }
  if (
    /\.ts(\?|$)/i.test(lowerUrl) ||
    lowerCt.includes('mp2t') ||
    lowerCt.includes('mpegts')
  ) {
    return 'mpegts';
  }
  if (
    /\.(mp4|m4v|webm)(\?|$)/i.test(lowerUrl) ||
    lowerCt.startsWith('video/mp4') ||
    lowerCt.startsWith('video/webm')
  ) {
    return 'mp4';
  }
  return 'embed';
}

/**
 * Build an internal `/api/hls-proxy` URL preserving optional custom headers.
 */
function buildProxyUrl(streamUrl, customHeaders = {}, options = {}) {
  const { isLive = false, isMixedContent = false, extProxy = '' } = options;
  const params = [];
  if (isLive) params.push('live=1');
  if (isMixedContent) params.push('mc=1');
  params.push(`url=${encodeURIComponent(streamUrl)}`);
  const hParam = encodeHeaderParam(customHeaders);
  if (hParam) params.push(`h=${encodeURIComponent(hParam)}`);
  if (extProxy) params.push(`extProxy=${encodeURIComponent(extProxy)}`);
  return `/api/hls-proxy?${params.join('&')}`;
}

/**
 * Resolve a stream URL + optional custom headers with DNS+redirect SSRF checks,
 * bounded Range-GET sniffing, format detection, and proxy URL generation.
 */
async function resolveStreamSource(rawInput, options = {}) {
  const {
    headers: explicitHeaders = {},
    timeoutMs = 8000,
    isBlockedPrivateHost: customBlockFn = null,
    probe = true
  } = options;

  const { url: parsedRawUrl, headers: pipeHeaders } = parseStreamInput(rawInput);
  if (!parsedRawUrl || !/^https?:\/\//i.test(parsedRawUrl)) {
    return { ok: false, status: 400, error: 'Stream URL must start with http:// or https://' };
  }

  let parsedUrl;
  try {
    parsedUrl = new URL(parsedRawUrl);
  } catch (_) {
    return { ok: false, status: 400, error: 'Malformed stream URL' };
  }

  try {
    await assertPublicHostname(parsedUrl.hostname, customBlockFn);
  } catch (err) {
    return { ok: false, status: 403, error: err.message || 'Forbidden private or loopback host' };
  }

  const mergedInputHeaders = { ...pipeHeaders, ...(explicitHeaders && typeof explicitHeaders === 'object' ? explicitHeaders : {}) };
  const { headers, customHeaders } = sanitizeCustomHeaders(mergedInputHeaders, parsedUrl.href, customBlockFn);

  let finalUrl = parsedUrl.href;
  let contentType = '';
  let bodyPrefix = '';
  let upstreamStatus = null;

  if (probe) {
    try {
      const r = await safeFetch(parsedUrl.href, {
        method: 'HEAD',
        headers,
        timeoutMs,
        maxRedirects: 3,
        isBlockedPrivateHost: customBlockFn
      });
      upstreamStatus = r.status;
      finalUrl = r.finalUrl || r.url || parsedUrl.href;
      contentType = r.headers.get('content-type') || '';

      if (!r.ok && [400, 403, 404, 405, 501].includes(r.status)) {
        const rangeRes = await safeFetch(parsedUrl.href, {
          method: 'GET',
          headers: { ...headers, Range: 'bytes=0-511' },
          timeoutMs,
          maxRedirects: 3,
          isBlockedPrivateHost: customBlockFn
        });
        upstreamStatus = rangeRes.status;
        finalUrl = rangeRes.finalUrl || rangeRes.url || finalUrl;
        contentType = rangeRes.headers.get('content-type') || contentType;
        if (rangeRes.ok) {
          bodyPrefix = await readPrefixText(rangeRes, 4096);
        } else {
          try { await rangeRes.body?.cancel(); } catch (_) {}
        }
      }
    } catch (err) {
      if (err instanceof SsrfBlockedError || err?.status === 403) {
        return { ok: false, status: 403, error: err.message || 'Forbidden redirect host' };
      }
      // Fall back to static URL format detection if upstream probe times out
    }
  }

  const format = detectStreamFormat(finalUrl, contentType, bodyPrefix);
  const proxyUrl = (format === 'hls' || format === 'dash' || format === 'mpegts')
    ? buildProxyUrl(finalUrl, customHeaders, { isLive: format === 'mpegts' })
    : finalUrl;
  const iframeUrl = format === 'hls'
    ? `/api/hls-player?src=${encodeURIComponent(proxyUrl)}`
    : finalUrl;

  return {
    ok: true,
    status: 200,
    upstreamStatus,
    url: parsedUrl.href,
    finalUrl,
    format,
    contentType,
    headers: customHeaders,
    proxyUrl,
    iframeUrl
  };
}

const VIDROCK_AES_KEY = Buffer.from('7f3e9c2a8b5d1f4e6a9c3b7d2e5f8a1c4b6d9e2f5a8c1b4d7e9f2a5c8b1d4e7f', 'hex');

function decryptVidRockUrl(enc) {
  if (!enc || typeof enc !== 'string') return '';
  try {
    let b64 = enc.replace(/-/g, '+').replace(/_/g, '/');
    const pad = b64.length % 4;
    if (pad === 2) b64 += '==';
    else if (pad === 3) b64 += '=';
    const raw = Buffer.from(b64, 'base64');
    if (raw.length < 28) return '';
    const iv = raw.subarray(0, 12);
    const ctAndTag = raw.subarray(12);
    const ct = ctAndTag.subarray(0, ctAndTag.length - 16);
    const tag = ctAndTag.subarray(ctAndTag.length - 16);
    const decipher = crypto.createDecipheriv('aes-256-gcm', VIDROCK_AES_KEY, iv);
    decipher.setAuthTag(tag);
    return decipher.update(ct, null, 'utf8') + decipher.final('utf8');
  } catch (_) {
    return '';
  }
}

async function resolveVidRockStreams({ type = 'movie', tmdbId = '', season = 1, episode = 1, isBlockedPrivateHost: hostGuard } = {}) {
  const cleanId = /^\d+$/.test(String(tmdbId)) ? String(tmdbId) : '';
  if (!cleanId) return [];
  const isTv = type === 'tv';
  const apiUrl = isTv
    ? `https://vidrock.net/api/tv/${cleanId}/${Math.max(1, Number(season) || 1)}/${Math.max(1, Number(episode) || 1)}`
    : `https://vidrock.net/api/movie/${cleanId}`;
  try {
    const res = await safeFetch(apiUrl, {
      headers: {
        'User-Agent': DEFAULT_UA,
        'Accept': 'application/json',
        'Referer': 'https://vidrock.net/',
        'Origin': 'https://vidrock.net'
      },
      timeoutMs: 4500,
      maxRedirects: 2,
      isBlockedPrivateHost: hostGuard || isBlockedPrivateHost
    });
    if (!res.ok) return [];
    const text = await readPrefixText(res, 64 * 1024);
    const data = JSON.parse(text);
    if (!data || typeof data !== 'object') return [];
    const out = [];
    for (const [server, entry] of Object.entries(data)) {
      if (!entry?.url || typeof entry.url !== 'string') continue;
      if (/^(atlas|astra|nova)$/i.test(server)) continue;
      const decrypted = decryptVidRockUrl(entry.url);
      if (!/^https:\/\//i.test(decrypted)) continue;
      if (/doomsday\.mom|tiktokcdn\.com|planetaryodyssey\.xyz/i.test(decrypted)) continue;
      try {
        const parsed = new URL(decrypted);
        if ((hostGuard || isBlockedPrivateHost)(parsed.hostname)) continue;
      } catch (_) {
        continue;
      }
      out.push({
        server: String(server).replace(/[^A-Za-z0-9_-]/g, '').slice(0, 24) || 'HLS',
        url: decrypted,
        language: entry.language || 'English',
        type: entry.type || 'hls'
      });
    }
    return out;
  } catch (_) {
    return [];
  }
}

module.exports = {
  DEFAULT_UA,
  ALLOWED_HEADER_MAP,
  SsrfBlockedError,
  isBlockedPrivateHost,
  assertPublicHostname,
  safeFetch,
  readPrefixText,
  parseStreamInput,
  normalizeUpstreamUserAgent,
  sanitizeCustomHeaders,
  encodeHeaderParam,
  decodeHeaderParam,
  extractM3uEntryHeaders,
  detectStreamFormat,
  buildProxyUrl,
  resolveStreamSource,
  decryptVidRockUrl,
  resolveVidRockStreams
};
