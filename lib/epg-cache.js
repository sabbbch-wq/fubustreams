'use strict';

/**
 * EPG Cache & Live Sports Channel Map
 *
 * Provides a two-tier cache (in-memory LRU + Upstash Redis with 15m default TTL)
 * for EPG payloads, plus a helper to map channel slugs to currently-live games.
 */

const REDIS_PREFIX = 'fubustreams:epg:';
const DEFAULT_TTL_SEC = 900;
const DEFAULT_MAX_ENTRIES = 200;

const SLUG_ALIASES = {
  sn1: 'sportsnet1',
  sportsnet1: 'sn1',
  sn360: 'sportsnet360',
  sportsnet360: 'sn360',
  sn: 'sportsnet',
  sportsnet: 'sn',
};

const NETWORK_MATCHERS = [
  ['nfl redzone', 'nflredzone'],
  ['redzone', 'nflredzone'],
  ['nfl net', 'nflnet'],
  ['nhl net', 'nhlnet'],
  ['mlb net', 'mlbnet'],
  ['cbs sports', 'cbssn'],
  ['cbssn', 'cbssn'],
  ['espn2', 'espn2'],
  ['espn 2', 'espn2'],
  ['espnu', 'espnu'],
  ['espn u', 'espnu'],
  ['espnews', 'espnews'],
  [/\bespn\b/, 'espn'],
  ['trutv', 'trutv'],
  [/\btbs\b/, 'tbs'],
  [/\btnt\b/, 'tnt'],
  ['nba tv', 'nbatv'],
  ['nbatv', 'nbatv'],
  ['fs2', 'fs2'],
  ['fox sports 2', 'fs2'],
  ['fs1', 'fs1'],
  ['fox sports', 'fs1'],
  ['rds 2', 'rds2'],
  ['rds2', 'rds2'],
  [/\brds\b/, 'rds'],
  ['tva sports 2', 'tvasports2'],
  ['tva sports', 'tvasports'],
  ['sportsnet 360', 'sn360'],
  ['sn360', 'sn360'],
  ['sportsnet one', 'sn1'],
  ['sn1', 'sn1'],
  ['sportsnet', 'sportsnet'],
  ['tsn5', 'tsn5'],
  ['tsn 5', 'tsn5'],
  ['tsn4', 'tsn4'],
  ['tsn 4', 'tsn4'],
  ['tsn3', 'tsn3'],
  ['tsn 3', 'tsn3'],
  ['tsn2', 'tsn2'],
  ['tsn 2', 'tsn2'],
  ['tsn1', 'tsn1'],
  ['tsn 1', 'tsn1'],
  [/\btsn\b/, 'tsn1'],
  [/\bnesn\b/, 'nesn'],
  [/\byes\b/, 'yes'],
  [/\bmsg\b/, 'msg'],
  [/\babc\b/, 'abc'],
  [/\bcbs\b/, 'cbs'],
  [/\bnbc\b/, 'nbc'],
  [/\bfox\b/, 'fox'],
];

function resolveSlugFromNetwork(networkStr) {
  const cleaned = String(networkStr || '')
    .toLowerCase()
    .replace(/\bespn\s*\+|\bespn\s+plus\b/g, ' ')
    .replace(/\bpeacock\b|\bprime\s+video\b|\bleague\s+pass\b/g, ' ');
  if (!cleaned.trim()) return '';
  for (const [pattern, slug] of NETWORK_MATCHERS) {
    if (typeof pattern === 'string' ? cleaned.includes(pattern) : pattern.test(cleaned)) {
      return slug;
    }
  }
  return '';
}

function isEventLive(ev) {
  if (!ev || typeof ev !== 'object') return false;
  if (ev.isLive === true) return true;
  const status = String(ev.status || ev.state || '').trim().toUpperCase();
  return status === 'LIVE' || status === 'IN';
}

function buildChannelLiveGameMap(sportsEvents = []) {
  const map = Object.create(null);
  if (!Array.isArray(sportsEvents) || sportsEvents.length === 0) return map;

  for (const ev of sportsEvents) {
    if (!isEventLive(ev)) continue;

    const rawSlug = String(ev.channelSlug || '').trim().toLowerCase();
    const channelSlug = rawSlug || resolveSlugFromNetwork(ev.network || ev.broadcast || ev.verifiedFeed);
    if (!channelSlug) continue;

    const matchup = String(
      ev.matchup ||
      ev.title ||
      (ev.awayTeam && ev.homeTeam ? `${ev.awayTeam} @ ${ev.homeTeam}` : '') ||
      (ev.awayAbbr && ev.homeAbbr ? `${ev.awayAbbr} @ ${ev.homeAbbr}` : '')
    ).trim();

    const hasNumericScores = ev.awayScore !== undefined && ev.homeScore !== undefined;
    const scoreText = String(
      ev.scoreText ||
      ev.score ||
      (hasNumericScores
        ? `${ev.awayAbbr || ev.awayTeam || 'AWAY'} ${ev.awayScore} - ${ev.homeScore} ${ev.homeAbbr || ev.homeTeam || 'HOME'}`
        : '')
    ).trim();

    const entry = {
      id: ev.id != null ? String(ev.id) : '',
      matchup,
      scoreText,
      clock: String(ev.clock || ev.displayClock || ev.time || '').trim(),
      league: String(ev.league || ev.sport || '').trim(),
      channelSlug,
    };

    if (!map[channelSlug]) {
      map[channelSlug] = entry;
    }
    const alias = SLUG_ALIASES[channelSlug];
    if (alias && !map[alias]) {
      map[alias] = entry;
    }
  }

  return map;
}

function createEpgCache({
  upstashRedisCmd,
  maxEntries = DEFAULT_MAX_ENTRIES,
  defaultTtlSec = DEFAULT_TTL_SEC,
} = {}) {
  const lru = new Map();
  const capacity = Math.max(1, Number(maxEntries) || DEFAULT_MAX_ENTRIES);
  const baseTtlSec = Math.max(1, Number(defaultTtlSec) || DEFAULT_TTL_SEC);

  function memGet(key) {
    const entry = lru.get(key);
    if (!entry) return null;
    if (Date.now() >= entry.expiresAt) {
      lru.delete(key);
      return null;
    }
    // Refresh recency
    lru.delete(key);
    lru.set(key, entry);
    return entry.data;
  }

  function memSet(key, data, ttlSec) {
    const ttlMs = Math.max(1, Number(ttlSec) || baseTtlSec) * 1000;
    if (lru.has(key)) lru.delete(key);
    lru.set(key, { data, expiresAt: Date.now() + ttlMs });
    while (lru.size > capacity) {
      const oldestKey = lru.keys().next().value;
      lru.delete(oldestKey);
    }
  }

  async function getCachedEpg(key) {
    const k = String(key || '').trim();
    if (!k) return null;

    const memHit = memGet(k);
    if (memHit !== null) return memHit;

    if (typeof upstashRedisCmd === 'function') {
      try {
        const raw = await upstashRedisCmd(['GET', `${REDIS_PREFIX}${k}`]);
        if (typeof raw === 'string' && raw) {
          const parsed = JSON.parse(raw);
          memSet(k, parsed, baseTtlSec);
          return parsed;
        }
      } catch (_) {
        // Fall through to null on Redis or parse error
      }
    }
    return null;
  }

  async function setCachedEpg(key, data, ttlSec = baseTtlSec) {
    const k = String(key || '').trim();
    if (!k || data === undefined) return false;

    const ttl = Math.max(1, Number(ttlSec) || baseTtlSec);
    memSet(k, data, ttl);

    if (typeof upstashRedisCmd === 'function') {
      try {
        await upstashRedisCmd(['SET', `${REDIS_PREFIX}${k}`, JSON.stringify(data), 'EX', ttl]);
      } catch (_) {
        // In-memory LRU already updated
      }
    }
    return true;
  }

  return {
    getCachedEpg,
    setCachedEpg,
    buildChannelLiveGameMap,
  };
}

module.exports = {
  createEpgCache,
  buildChannelLiveGameMap,
};
