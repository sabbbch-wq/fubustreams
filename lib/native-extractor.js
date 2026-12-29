'use strict';

/**
 * Native embed-to-direct-stream extractor for Fubustreams.
 * Zero external dependencies; safely fetches embed HTML via `safeFetch`,
 * extracts direct `.m3u8` / `.mp4` media URLs, filters ad/tracker domains,
 * and caches results in memory + Upstash Redis (20m TTL).
 */

let nodeCrypto = null;
try {
  nodeCrypto = require('crypto');
} catch (_) {}

const DEFAULT_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36';
const CACHE_TTL_MS = 20 * 60 * 1000; // 20 minutes
const CACHE_TTL_SECONDS = 20 * 60;
const MAX_MEMORY_CACHE = 1000;
const MAX_BODY_BYTES = 512 * 1024; // 512 KB cap for embed HTML scanning

const AD_TRACKER_DOMAINS = [
  'doubleclick.net',
  'googlesyndication.com',
  'google-analytics.com',
  'googletagmanager.com',
  'googleadservices.com',
  'facebook.net',
  'adsrvr.org',
  'adnxs.com',
  'popads.net',
  'popcash.net',
  'propellerads.com',
  'exoclick.com',
  'trafficjunky.com',
  'juicyads.com',
  'histats.com',
  'mc.yandex.ru',
  'taboola.com',
  'outbrain.com',
  'criteo.com',
  'scorecardresearch.com',
  'quantserve.com',
  'hotjar.com',
  'clarity.ms',
  'sentry.io',
  'amazon-adsystem.com',
  'adservice.google.com',
  'adskeeper.com',
  'mgid.com',
  'revcontent.com',
  'clickadu.com',
  'hilltopads.net',
  'monetag.com'
];

const AD_PATH_HINTS = /\/(?:ads?|vast|vpaid|preroll|tracker|pixel|beacon|telemetry|analytics)\b/i;
const NON_MEDIA_EXT = /\.(?:jpe?g|png|webp|gif|svg|ico|css|woff2?|ttf|eot)(?:\?|#|$)/i;

function hashUrl(url) {
  const input = String(url || '');
  if (nodeCrypto && typeof nodeCrypto.createHash === 'function') {
    return nodeCrypto.createHash('sha256').update(input).digest('hex').slice(0, 24);
  }
  let h1 = 0x811c9dc5;
  let h2 = 0x811c9dc5;
  for (let i = 0; i < input.length; i++) {
    const c = input.charCodeAt(i);
    h1 ^= c;
    h1 = Math.imul(h1, 0x01000193);
    h2 ^= c + i;
    h2 = Math.imul(h2, 0x01000193);
  }
  return `${(h1 >>> 0).toString(16).padStart(8, '0')}${(h2 >>> 0).toString(16).padStart(8, '0')}`;
}

function unescapeCandidate(raw) {
  return String(raw || '')
    .trim()
    .replace(/\\\//g, '/')
    .replace(/\\u002f/gi, '/')
    .replace(/\\u0026/gi, '&')
    .replace(/\\u003d/gi, '=')
    .replace(/\\u003f/gi, '?')
    .replace(/&amp;/gi, '&')
    .replace(/^['"]+|['"]+$/g, '');
}

function isAdOrTrackerHost(hostname, fullUrl) {
  const host = String(hostname || '').toLowerCase();
  if (!host) return true;
  for (const domain of AD_TRACKER_DOMAINS) {
    if (host === domain || host.endsWith(`.${domain}`)) return true;
  }
  if (/^(?:ads?|tracker|pixel|analytics|telemetry)\./i.test(host)) return true;
  if (AD_PATH_HINTS.test(String(fullUrl || ''))) return true;
  return false;
}

function detectMediaType(parsedUrl) {
  const pathAndQuery = `${parsedUrl.pathname}${parsedUrl.search}`.toLowerCase();
  if (NON_MEDIA_EXT.test(parsedUrl.pathname)) return null;
  if (/\.m3u8(?:\?|&|$)/i.test(pathAndQuery) || /\.m3u8\b/i.test(parsedUrl.pathname)) return 'hls';
  if (/\.mp4(?:\?|&|$)/i.test(pathAndQuery) || /\.mp4\b/i.test(parsedUrl.pathname)) return 'mp4';
  return null;
}

async function readBoundedText(response, maxBytes = MAX_BODY_BYTES) {
  if (!response?.body || typeof response.body.getReader !== 'function') {
    const txt = await response.text();
    return String(txt || '').slice(0, maxBytes);
  }
  const reader = response.body.getReader();
  const chunks = [];
  let total = 0;
  try {
    while (total < maxBytes) {
      const { done, value } = await reader.read();
      if (done || !value) break;
      const remaining = maxBytes - total;
      const slice = value.byteLength > remaining ? value.subarray(0, remaining) : value;
      chunks.push(slice);
      total += slice.byteLength;
      if (total >= maxBytes) break;
    }
  } finally {
    try { await reader.cancel(); } catch (_) {}
  }
  if (typeof Buffer !== 'undefined') {
    return Buffer.concat(chunks.map((c) => Buffer.from(c))).toString('utf8');
  }
  const decoder = new TextDecoder('utf-8', { fatal: false });
  return chunks.map((c) => decoder.decode(c, { stream: true })).join('') + decoder.decode();
}

function createNativeExtractor({
  safeFetch = null,
  isBlockedPrivateHost = null,
  upstashRedisCmd = null,
  defaultUa = DEFAULT_UA
} = {}) {
  const memCache = new Map();

  function setMemoryCache(key, value) {
    if (memCache.has(key)) {
      memCache.delete(key);
    } else if (memCache.size >= MAX_MEMORY_CACHE) {
      const oldest = memCache.keys().next().value;
      if (oldest !== undefined) memCache.delete(oldest);
    }
    memCache.set(key, {
      value,
      expiresAt: Date.now() + CACHE_TTL_MS
    });
  }

  function getMemoryCache(key) {
    const entry = memCache.get(key);
    if (!entry) return undefined;
    if (Date.now() > entry.expiresAt) {
      memCache.delete(key);
      return undefined;
    }
    return entry.value;
  }

  function validateMediaCandidate(rawCandidate, baseUrl) {
    const cleaned = unescapeCandidate(rawCandidate);
    if (!cleaned || cleaned.length < 8 || cleaned.length > 2048) return null;
    if (/^(?:javascript|data|blob|about):/i.test(cleaned)) return null;

    let parsed;
    try {
      parsed = new URL(cleaned, baseUrl);
    } catch (_) {
      return null;
    }

    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') return null;
    if (typeof isBlockedPrivateHost === 'function' && isBlockedPrivateHost(parsed.hostname)) {
      return null;
    }
    if (isAdOrTrackerHost(parsed.hostname, parsed.href)) return null;

    const mediaType = detectMediaType(parsed);
    if (!mediaType) return null;

    return { url: parsed.href, type: mediaType };
  }

  function scanForStreamUrls(html, baseUrl) {
    const candidates = [];
    const seen = new Set();

    function addCandidate(raw) {
      const validated = validateMediaCandidate(raw, baseUrl);
      if (validated && !seen.has(validated.url)) {
        seen.add(validated.url);
        candidates.push(validated);
      }
    }

    // Normalize JSON-escaped slashes across a copy so regexes match cleanly
    const normalized = String(html || '')
      .replace(/\\\//g, '/')
      .replace(/\\u002f/gi, '/')
      .replace(/\\u0026/gi, '&');

    // 1. Player config key-value patterns: file:"...", source:"...", hls:"...", src:"..."
    const configPattern = /\b(?:file|source|sources|src|hls|stream|url|playlist|manifest)\s*[:=]\s*["']([^"'\s<>]{8,2048})["']/gi;
    let m;
    while ((m = configPattern.exec(normalized)) !== null) {
      addCandidate(m[1]);
    }

    // 2. Direct HTTP(S) .m3u8 or .mp4 URLs anywhere in HTML/JS
    const directUrlPattern = /https?:\/\/[^\s"'<>\\`]+?\.(?:m3u8|mp4)(?:\?[^\s"'<>\\`]*)?/gi;
    while ((m = directUrlPattern.exec(normalized)) !== null) {
      addCandidate(m[0]);
    }

    if (candidates.length === 0) return null;

    // Prefer HLS (.m3u8) over MP4
    const hlsMatch = candidates.find((c) => c.type === 'hls');
    return hlsMatch || candidates[0];
  }

  async function extractDirectStream(embedUrl, { timeoutMs = 4500 } = {}) {
    try {
      const rawUrl = String(embedUrl || '').trim();
      if (!rawUrl) return null;

      let parsedEmbed;
      try {
        parsedEmbed = new URL(rawUrl);
      } catch (_) {
        return null;
      }

      if (parsedEmbed.protocol !== 'http:' && parsedEmbed.protocol !== 'https:') return null;
      if (typeof isBlockedPrivateHost === 'function' && isBlockedPrivateHost(parsedEmbed.hostname)) {
        return null;
      }

      const cacheKey = `fubustreams:native_ext:${hashUrl(parsedEmbed.href)}`;

      // 1. Check in-memory cache
      const memHit = getMemoryCache(cacheKey);
      if (memHit !== undefined) return memHit;

      // 2. Check Upstash Redis cache
      if (typeof upstashRedisCmd === 'function') {
        try {
          const rawCached = await upstashRedisCmd(['GET', cacheKey]);
          if (typeof rawCached === 'string' && rawCached) {
            const parsed = JSON.parse(rawCached);
            if (parsed && typeof parsed.url === 'string' && (parsed.type === 'hls' || parsed.type === 'mp4')) {
              setMemoryCache(cacheKey, parsed);
              return parsed;
            }
          }
        } catch (_) {}
      }

      // 3. Fetch embed page safely
      const fetchOpts = {
        method: 'GET',
        headers: {
          'User-Agent': defaultUa || DEFAULT_UA,
          'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
          'Accept-Language': 'en-US,en;q=0.9',
          'Referer': `${parsedEmbed.origin}/`
        },
        timeoutMs: Math.max(1000, Number(timeoutMs) || 4500),
        maxRedirects: 2,
        isBlockedPrivateHost
      };

      let res;
      if (typeof safeFetch === 'function') {
        res = await safeFetch(parsedEmbed.href, fetchOpts);
      } else {
        res = await fetch(parsedEmbed.href, {
          method: 'GET',
          headers: fetchOpts.headers,
          redirect: 'follow',
          signal: AbortSignal.timeout(fetchOpts.timeoutMs)
        });
      }

      if (!res || !res.ok) {
        try { await res?.body?.cancel?.(); } catch (_) {}
        return null;
      }

      const finalUrl = res.finalUrl || parsedEmbed.href;
      const bodyText = await readBoundedText(res, MAX_BODY_BYTES);
      if (!bodyText) return null;

      const found = scanForStreamUrls(bodyText, finalUrl);
      if (!found) return null;

      const result = {
        url: found.url,
        type: found.type,
        referer: finalUrl
      };

      setMemoryCache(cacheKey, result);

      if (typeof upstashRedisCmd === 'function') {
        Promise.resolve()
          .then(() => upstashRedisCmd(['SET', cacheKey, JSON.stringify(result), 'EX', CACHE_TTL_SECONDS]))
          .catch(() => null);
      }

      return result;
    } catch (_) {
      return null;
    }
  }

  return {
    extractDirectStream
  };
}

module.exports = {
  createNativeExtractor
};
