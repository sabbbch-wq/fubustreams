'use strict';

// First-party stream resolver & custom-header sanitizer for Fubustreams.
// Handles Kodi/VLC pipe headers, M3U #EXTVLCOPT metadata, allowlisted upstream
// headers (User-Agent, Referer, Origin, Accept, Accept-Language), format
// detection (HLS/DASH/MPEG-TS/MP4/Embed), and SSRF-safe redirect probing.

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

/**
 * Validate and normalize custom upstream headers against a strict allowlist.
 * Returns both merged `headers` (with sensible defaults) and `customHeaders`
 * (only explicitly provided safe overrides).
 */
function sanitizeCustomHeaders(rawHeaders = {}, targetUrl = '', isBlockedPrivateHost = null) {
  const customHeaders = {};
  const entries = rawHeaders && typeof rawHeaders === 'object' ? Object.entries(rawHeaders) : [];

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
      if (typeof isBlockedPrivateHost === 'function' && isBlockedPrivateHost(parsedHeaderUrl.hostname)) {
        continue;
      }
      customHeaders[canonicalKey] = canonicalKey === 'Origin' ? parsedHeaderUrl.origin : parsedHeaderUrl.href;
    } else {
      customHeaders[canonicalKey] = cleanVal;
    }
  }

  const headers = {
    'User-Agent': customHeaders['User-Agent'] || DEFAULT_UA,
    'Accept': customHeaders.Accept || '*/*'
  };
  if (customHeaders.Referer) headers.Referer = customHeaders.Referer;
  if (customHeaders.Origin) headers.Origin = customHeaders.Origin;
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
function decodeHeaderParam(encoded = '', targetUrl = '', isBlockedPrivateHost = null) {
  if (typeof encoded !== 'string') return {};
  const trimmed = encoded.trim();
  if (!trimmed || trimmed.length > MAX_ENCODED_HEADERS_LEN) return {};
  try {
    const parsed = JSON.parse(Buffer.from(trimmed, 'base64url').toString('utf8'));
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return {};
    return sanitizeCustomHeaders(parsed, targetUrl, isBlockedPrivateHost).customHeaders;
  } catch (_) {
    return {};
  }
}

/**
 * Extract safe HTTP headers from an `iptv-playlist-parser` item (`item.http`,
 * `#EXTVLCOPT` lines inside `item.raw`, and any Kodi pipe suffix on `item.url`).
 */
function extractM3uEntryHeaders(item = {}, isBlockedPrivateHost = null) {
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

  const { customHeaders } = sanitizeCustomHeaders(collected, url, isBlockedPrivateHost);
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
    prefix.startsWith('<?xml') && /<MPD\b/i.test(prefix) ||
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
 * Resolve a stream URL + optional custom headers with SSRF checks, redirect
 * validation, format detection, and proxy URL generation.
 */
async function resolveStreamSource(rawInput, options = {}) {
  const {
    headers: explicitHeaders = {},
    timeoutMs = 8000,
    isBlockedPrivateHost = null,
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

  if (typeof isBlockedPrivateHost === 'function' && isBlockedPrivateHost(parsedUrl.hostname)) {
    return { ok: false, status: 403, error: 'Forbidden private or loopback host' };
  }

  const mergedInputHeaders = { ...pipeHeaders, ...(explicitHeaders && typeof explicitHeaders === 'object' ? explicitHeaders : {}) };
  const { headers, customHeaders } = sanitizeCustomHeaders(mergedInputHeaders, parsedUrl.href, isBlockedPrivateHost);

  let finalUrl = parsedUrl.href;
  let contentType = '';
  let bodyPrefix = '';
  let upstreamStatus = null;

  if (probe) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), Math.min(12000, Math.max(1500, Number(timeoutMs) || 8000)));
    try {
      let r = await fetch(parsedUrl.href, {
        method: 'HEAD',
        signal: controller.signal,
        redirect: 'follow',
        headers
      });
      upstreamStatus = r.status;
      finalUrl = r.url || parsedUrl.href;
      contentType = r.headers.get('content-type') || '';

      const finalHost = (() => { try { return new URL(finalUrl).hostname; } catch (_) { return parsedUrl.hostname; } })();
      if (typeof isBlockedPrivateHost === 'function' && isBlockedPrivateHost(finalHost)) {
        return { ok: false, status: 403, error: 'Forbidden redirect host' };
      }

      if (!r.ok && [400, 403, 404, 405, 501].includes(r.status)) {
        const rangeRes = await fetch(parsedUrl.href, {
          method: 'GET',
          signal: controller.signal,
          redirect: 'follow',
          headers: { ...headers, Range: 'bytes=0-511' }
        });
        upstreamStatus = rangeRes.status;
        finalUrl = rangeRes.url || finalUrl;
        contentType = rangeRes.headers.get('content-type') || contentType;

        const rHost = (() => { try { return new URL(finalUrl).hostname; } catch (_) { return parsedUrl.hostname; } })();
        if (typeof isBlockedPrivateHost === 'function' && isBlockedPrivateHost(rHost)) {
          return { ok: false, status: 403, error: 'Forbidden redirect host' };
        }
        if (rangeRes.ok) {
          bodyPrefix = (await rangeRes.text()).slice(0, 512);
        }
      }
    } catch (_) {
      // Fall back to static URL format detection if upstream probe times out
    } finally {
      clearTimeout(timer);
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

module.exports = {
  DEFAULT_UA,
  ALLOWED_HEADER_MAP,
  parseStreamInput,
  sanitizeCustomHeaders,
  encodeHeaderParam,
  decodeHeaderParam,
  extractM3uEntryHeaders,
  detectStreamFormat,
  buildProxyUrl,
  resolveStreamSource
};
