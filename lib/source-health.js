'use strict';

/**
 * Per-source health scoring, ranking, and background probing for Fubustreams.
 * Zero external dependencies; uses injected `upstashRedisCmd` with in-memory Map fallback.
 */

let nodeCrypto = null;
try {
  nodeCrypto = require('crypto');
} catch (_) {}

const DEFAULT_TTL_SECONDS = 6 * 60 * 60; // 6 hours
const RECENT_WINDOW_MS = 15 * 60 * 1000; // 15 minutes
const DEFAULT_PROBE_INTERVAL_MS = 10 * 60 * 1000; // 10 minutes
const PROBE_CONCURRENCY = 2;
const PROBE_TIMEOUT_MS = 4000;
const MAX_MEMORY_ENTRIES = 2000;

function hashUrl(url) {
  const input = String(url || '');
  if (nodeCrypto && typeof nodeCrypto.createHash === 'function') {
    return nodeCrypto.createHash('sha256').update(input).digest('hex').slice(0, 24);
  }
  // FNV-1a 64-bit fallback if crypto is unavailable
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

function normalizeUrl(rawUrl) {
  const s = String(rawUrl || '').trim();
  if (!s) return '';
  try {
    const u = new URL(s);
    if (u.protocol !== 'http:' && u.protocol !== 'https:') return '';
    return u.href;
  } catch (_) {
    return '';
  }
}

function extractLinkUrl(item) {
  if (typeof item === 'string') return item;
  if (item && typeof item === 'object') {
    return item.url || item.href || item.src || '';
  }
  return '';
}

function isHlsLink(item, url) {
  if (item && typeof item === 'object') {
    const t = String(item.type || item.format || '').toLowerCase();
    if (t === 'hls' || t === 'm3u8') return true;
  }
  return /\.m3u8(?:\?|#|$)/i.test(String(url || ''));
}

function createSourceHealthManager({
  upstashRedisCmd = null,
  safeFetch = null,
  isBlockedPrivateHost = null,
  isServerless = false
} = {}) {
  const store = new Map();

  function setMemoryRecord(url, record) {
    if (store.has(url)) {
      store.delete(url);
    } else if (store.size >= MAX_MEMORY_ENTRIES) {
      const oldestKey = store.keys().next().value;
      if (oldestKey !== undefined) store.delete(oldestKey);
    }
    store.set(url, record);
  }

  function recordOutcome(rawUrl, ok, latencyMs = null, isFailover = false) {
    const url = normalizeUrl(rawUrl);
    if (!url) return null;

    const now = Date.now();
    const prev = store.get(url) || {
      okCount: 0,
      failCount: 0,
      avgLatencyMs: null,
      lastFailAt: null,
      lastOkAt: null,
      failoverPenalties: 0
    };

    const next = { ...prev };
    if (ok) {
      next.okCount += 1;
      next.lastOkAt = now;
      const lat = Number(latencyMs);
      if (latencyMs !== null && Number.isFinite(lat) && lat >= 0) {
        const clamped = Math.min(30000, Math.round(lat));
        next.avgLatencyMs = next.avgLatencyMs === null
          ? clamped
          : Math.round(next.avgLatencyMs * 0.7 + clamped * 0.3);
      }
    } else {
      next.failCount += 1;
      next.lastFailAt = now;
    }

    if (isFailover) {
      next.failoverPenalties += 1;
    }

    setMemoryRecord(url, next);

    if (typeof upstashRedisCmd === 'function') {
      const h = hashUrl(url);
      const redisKey = `fubustreams:src_health:${h}`;
      const payload = JSON.stringify({ ...next, url });
      Promise.resolve()
        .then(() => Promise.all([
          upstashRedisCmd(['SET', redisKey, payload, 'EX', DEFAULT_TTL_SECONDS]),
          upstashRedisCmd(['HSET', 'fubustreams:src_health:all', h, payload]),
          upstashRedisCmd(['EXPIRE', 'fubustreams:src_health:all', DEFAULT_TTL_SECONDS])
        ]))
        .catch(() => null);
    }

    return next;
  }

  function isRecentlyDegraded(rec, now = Date.now()) {
    if (!rec) return false;
    if (rec.failCount < 2 || !rec.lastFailAt) return false;
    const withinWindow = (now - rec.lastFailAt) <= RECENT_WINDOW_MS;
    const failedAfterOk = !rec.lastOkAt || rec.lastFailAt > rec.lastOkAt;
    return withinWindow && failedAfterOk;
  }

  function getScore(rawUrl) {
    const url = normalizeUrl(rawUrl);
    if (!url) return 0;

    const rec = store.get(url);
    if (!rec) return 0;

    const now = Date.now();
    let score = 0;

    // Reward proven successes (capped to avoid runaway dominance)
    score += Math.min(40, rec.okCount * 4);

    // Baseline failure drag
    score -= Math.min(25, rec.failCount * 2);

    // Penalize recent failures within 15 minutes
    if (rec.lastFailAt && (now - rec.lastFailAt) <= RECENT_WINDOW_MS) {
      const failedAfterOk = !rec.lastOkAt || rec.lastFailAt > rec.lastOkAt;
      score -= failedAfterOk ? 50 : 20;
      if (failedAfterOk && rec.failCount >= 2) {
        score -= Math.min(40, rec.failCount * 10);
      }
    }

    // Penalize recent failovers within 15 minutes (or unresolved since last OK)
    if (rec.failoverPenalties > 0) {
      const recentFailover = rec.lastFailAt && (now - rec.lastFailAt) <= RECENT_WINDOW_MS;
      const unresolved = !rec.lastOkAt || (rec.lastFailAt && rec.lastFailAt > rec.lastOkAt);
      if (recentFailover || unresolved) {
        score -= Math.min(60, rec.failoverPenalties * 15);
      }
    }

    // Reward fast TTFF (<800ms), penalize very slow sources
    if (rec.avgLatencyMs !== null && Number.isFinite(rec.avgLatencyMs)) {
      if (rec.avgLatencyMs < 800) {
        score += Math.max(5, Math.round((800 - rec.avgLatencyMs) / 35));
      } else if (rec.avgLatencyMs >= 2500) {
        score -= 10;
      }
    }

    return score;
  }

  function rankLinks(links = []) {
    if (!Array.isArray(links) || links.length === 0) return [];

    const now = Date.now();
    const annotated = links.map((item, idx) => {
      const rawUrl = extractLinkUrl(item);
      const url = normalizeUrl(rawUrl);
      const rec = url ? store.get(url) : null;
      const score = url ? getScore(url) : 0;
      const degraded = isRecentlyDegraded(rec, now);
      const healthy = Boolean(rec && rec.okCount > 0 && (!rec.lastFailAt || (rec.lastOkAt && rec.lastOkAt >= rec.lastFailAt)));
      const status = degraded ? 'degraded' : (healthy ? 'healthy' : 'unknown');

      // Boost healthy/fast HLS links while preserving exact tie order for unmeasured links
      const hlsBoost = (!degraded && score > 0 && isHlsLink(item, url)) ? 10 : 0;
      const sortScore = score + hlsBoost;

      const healthMeta = {
        status,
        score,
        avgLatencyMs: rec ? rec.avgLatencyMs : null,
        okCount: rec ? rec.okCount : 0,
        failCount: rec ? rec.failCount : 0
      };

      const outItem = (item && typeof item === 'object')
        ? { ...item, health: healthMeta }
        : item;

      return { outItem, degraded, sortScore, idx };
    });

    annotated.sort((a, b) => {
      // Push recently-failed (degraded) links to the back, keeping at least 1 fallback
      if (a.degraded !== b.degraded) return a.degraded ? 1 : -1;
      if (b.sortScore !== a.sortScore) return b.sortScore - a.sortScore;
      return a.idx - b.idx;
    });

    return annotated.map((entry) => entry.outItem);
  }

  async function probeSingleUrl(rawUrl) {
    const url = normalizeUrl(rawUrl);
    if (!url) return;

    try {
      const parsed = new URL(url);
      if (typeof isBlockedPrivateHost === 'function' && isBlockedPrivateHost(parsed.hostname)) {
        return;
      }
    } catch (_) {
      return;
    }

    const start = Date.now();
    try {
      let res;
      if (typeof safeFetch === 'function') {
        res = await safeFetch(url, {
          method: 'GET',
          headers: { Range: 'bytes=0-1023' },
          timeoutMs: PROBE_TIMEOUT_MS,
          maxRedirects: 2,
          isBlockedPrivateHost
        });
      } else {
        res = await fetch(url, {
          method: 'GET',
          headers: { Range: 'bytes=0-1023' },
          redirect: 'follow',
          signal: AbortSignal.timeout(PROBE_TIMEOUT_MS)
        });
      }
      const latency = Date.now() - start;
      const ok = Boolean(res && (res.ok || res.status === 206));
      try { await res?.body?.cancel?.(); } catch (_) {}
      recordOutcome(url, ok, ok ? latency : null, false);
    } catch (_) {
      recordOutcome(url, false, null, false);
    }
  }

  function startBackgroundProbe(getProbeTargets, intervalMs = DEFAULT_PROBE_INTERVAL_MS) {
    if (isServerless || typeof getProbeTargets !== 'function') {
      return { stop() {}, isRunning: () => false };
    }

    let timer = null;
    let running = true;
    let probing = false;

    async function runOnce() {
      if (!running || probing) return;
      probing = true;
      try {
        const rawTargets = await Promise.resolve(getProbeTargets());
        const seen = new Set();
        const targets = [];
        for (const t of (Array.isArray(rawTargets) ? rawTargets : [])) {
          const u = normalizeUrl(extractLinkUrl(t));
          if (u && !seen.has(u) && isHlsLink(t, u)) {
            seen.add(u);
            targets.push(u);
          }
        }

        for (let i = 0; i < targets.length; i += PROBE_CONCURRENCY) {
          if (!running) break;
          const batch = targets.slice(i, i + PROBE_CONCURRENCY);
          await Promise.all(batch.map((u) => probeSingleUrl(u)));
          if (i + PROBE_CONCURRENCY < targets.length && running) {
            await new Promise((r) => setTimeout(r, 150));
          }
        }
      } catch (_) {
        // Never crash background probe loop
      } finally {
        probing = false;
      }
    }

    const safeInterval = Math.max(60 * 1000, Number(intervalMs) || DEFAULT_PROBE_INTERVAL_MS);
    timer = setInterval(runOnce, safeInterval);
    if (typeof timer.unref === 'function') timer.unref();

    return {
      stop() {
        running = false;
        if (timer) {
          clearInterval(timer);
          timer = null;
        }
      },
      isRunning: () => running,
      runOnce
    };
  }

  let hydratedAt = 0;
  let hydrateInFlight = null;

  async function hydrateFromRedis(urls = null, { force = false, ttlMs = 5 * 60 * 1000 } = {}) {
    if (typeof upstashRedisCmd !== 'function') return 0;
    const now = Date.now();
    if (!force && hydratedAt && (now - hydratedAt) < ttlMs && (!Array.isArray(urls) || urls.length === 0)) {
      return store.size;
    }
    if (hydrateInFlight && !Array.isArray(urls)) return hydrateInFlight;
    const run = async () => {
      try {
        if (Array.isArray(urls) && urls.length > 0) {
          const cleanUrls = [...new Set(urls.map(normalizeUrl).filter(Boolean))].filter(u => !store.has(u)).slice(0, 200);
          if (!cleanUrls.length) return store.size;
          const keys = cleanUrls.map(u => `fubustreams:src_health:${hashUrl(u)}`);
          const rows = await upstashRedisCmd(['MGET', ...keys]);
          if (Array.isArray(rows)) {
            for (let i = 0; i < cleanUrls.length; i++) {
              const raw = rows[i];
              if (typeof raw !== 'string' || !raw) continue;
              try {
                const parsed = JSON.parse(raw);
                if (parsed && typeof parsed === 'object') setMemoryRecord(cleanUrls[i], parsed);
              } catch (_) {}
            }
          }
          hydratedAt = Date.now();
          return store.size;
        }
        const rawAll = await upstashRedisCmd(['HGETALL', 'fubustreams:src_health:all']);
        if (Array.isArray(rawAll)) {
          for (let i = 0; i + 1 < rawAll.length; i += 2) {
            try {
              const parsed = JSON.parse(rawAll[i + 1]);
              const u = normalizeUrl(parsed?.url);
              if (u && !store.has(u)) setMemoryRecord(u, parsed);
            } catch (_) {}
          }
        } else if (rawAll && typeof rawAll === 'object') {
          for (const val of Object.values(rawAll)) {
            try {
              const parsed = typeof val === 'string' ? JSON.parse(val) : val;
              const u = normalizeUrl(parsed?.url);
              if (u && !store.has(u)) setMemoryRecord(u, parsed);
            } catch (_) {}
          }
        }
        hydratedAt = Date.now();
      } catch (_) {}
      return store.size;
    };
    if (Array.isArray(urls) && urls.length > 0) return run();
    hydrateInFlight = run().finally(() => { hydrateInFlight = null; });
    return hydrateInFlight;
  }

  return {
    recordOutcome,
    getScore,
    rankLinks,
    hydrateFromRedis,
    startBackgroundProbe
  };
}

module.exports = {
  createSourceHealthManager
};
