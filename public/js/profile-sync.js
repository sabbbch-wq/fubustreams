(function (global) {
  'use strict';

  const KEYS = {
    PIN: 'fubu_auto_sync_pin',
    TOKEN: 'fubu_auto_sync_token',
    ENABLED: 'fubu_auto_sync_enabled',
    CW: 'fubu_cw',
    FAVORITES: 'fubu_favorites',
    WATCHED_EPS: 'fubu_watched_eps',
    HISTORY: 'fubu_history',
    UPDATED_AT: 'fubu_auto_sync_updated_at'
  };

  const DEBOUNCE_MS = 4000;
  const VISIBILITY_COOLDOWN_MS = 15000;
  const MAX_PAYLOAD_BYTES = 240000;

  let syncTimer = null;
  let syncInFlight = false;
  let pendingPushAfterFlight = false;
  let lastPullAt = 0;

  function isEnabled() {
    try {
      return global.localStorage.getItem(KEYS.ENABLED) !== '0';
    } catch (_) {
      return false;
    }
  }

  function readJson(key, fallback) {
    try {
      const raw = global.localStorage.getItem(key);
      if (!raw) return fallback;
      const parsed = JSON.parse(raw);
      return parsed !== null && parsed !== undefined ? parsed : fallback;
    } catch (_) {
      return fallback;
    }
  }

  function writeJson(key, value) {
    try {
      global.localStorage.setItem(key, JSON.stringify(value));
      return true;
    } catch (_) {
      return false;
    }
  }

  function getPin() {
    try {
      const pin = String(global.localStorage.getItem(KEYS.PIN) || '').replace(/\D/g, '');
      return /^\d{6}$/.test(pin) ? pin : '';
    } catch (_) {
      return '';
    }
  }

  function getToken() {
    try {
      return String(global.localStorage.getItem(KEYS.TOKEN) || '').trim();
    } catch (_) {
      return '';
    }
  }

  function setCredentials(pin, token) {
    try {
      if (/^\d{6}$/.test(String(pin || ''))) {
        global.localStorage.setItem(KEYS.PIN, String(pin));
      }
      if (token) {
        global.localStorage.setItem(KEYS.TOKEN, String(token));
      }
    } catch (_) {}
  }

  function itemKey(item) {
    if (!item || typeof item !== 'object') return '';
    return String(item.id || item.slug || item.url || item.title || '').trim();
  }

  function itemTimestamp(item) {
    if (!item || typeof item !== 'object') return 0;
    const ts = Number(item.updatedAt || item.ts || item.watchedAt || item.addedAt || 0);
    return Number.isFinite(ts) ? ts : 0;
  }

  function mergeTimestampedList(localList, remoteList, maxItems) {
    const map = new Map();
    const ingest = (list) => {
      if (!Array.isArray(list)) return;
      for (const entry of list) {
        const key = itemKey(entry);
        if (!key) continue;
        const existing = map.get(key);
        if (!existing) {
          map.set(key, { ...entry });
        } else {
          const existingTs = itemTimestamp(existing);
          const incomingTs = itemTimestamp(entry);
          if (incomingTs >= existingTs) {
            map.set(key, { ...existing, ...entry });
          } else {
            map.set(key, { ...entry, ...existing });
          }
        }
      }
    };

    ingest(remoteList);
    ingest(localList);

    const merged = Array.from(map.values());
    merged.sort((a, b) => itemTimestamp(b) - itemTimestamp(a));
    return merged.slice(0, maxItems);
  }

  function mergeWatchedEpisodes(localMap, remoteMap) {
    const localObj = localMap && typeof localMap === 'object' && !Array.isArray(localMap) ? localMap : {};
    const remoteObj = remoteMap && typeof remoteMap === 'object' && !Array.isArray(remoteMap) ? remoteMap : {};
    const merged = { ...remoteObj };

    for (const [k, localVal] of Object.entries(localObj)) {
      const remoteVal = merged[k];
      if (remoteVal === undefined) {
        merged[k] = localVal;
      } else if (Array.isArray(localVal) && Array.isArray(remoteVal)) {
        merged[k] = Array.from(new Set([...remoteVal, ...localVal]));
      } else if (
        localVal && typeof localVal === 'object' &&
        remoteVal && typeof remoteVal === 'object'
      ) {
        const localTs = itemTimestamp(localVal);
        const remoteTs = itemTimestamp(remoteVal);
        merged[k] = localTs >= remoteTs ? { ...remoteVal, ...localVal } : { ...localVal, ...remoteVal };
      } else {
        merged[k] = localVal || remoteVal;
      }
    }
    return merged;
  }

  function compactItem(it) {
    if (!it || typeof it !== 'object') return null;
    const out = {
      id: it.id,
      title: it.title,
      type: it.type || 'tv',
      year: it.year || '',
      network: it.network || '',
      rating: it.rating || '',
      imdbId: it.imdbId || '',
      mazeId: it.mazeId || '',
      poster: it.poster || '',
      backdrop: it.backdrop || ''
    };
    if (it.slug) out.slug = it.slug;
    if (it.url) out.url = it.url;
    if (it.lastSeason) out.lastSeason = it.lastSeason;
    if (it.lastEpisode) out.lastEpisode = it.lastEpisode;
    if (it.lastEpisodeName) out.lastEpisodeName = it.lastEpisodeName;
    if (it.progressPct !== undefined) out.progressPct = it.progressPct;
    const ts = itemTimestamp(it);
    if (ts) out.updatedAt = ts;
    return out;
  }

  function readLocalProfile() {
    const cw = readJson(KEYS.CW, []);
    const favorites = readJson(KEYS.FAVORITES, []);
    const watchedEpisodes = readJson(KEYS.WATCHED_EPS, {});
    const history = readJson(KEYS.HISTORY, []);

    return {
      v: 15,
      ts: Date.now(),
      continueWatching: (Array.isArray(cw) ? cw : []).slice(0, 20).map(compactItem).filter(Boolean),
      favorites: (Array.isArray(favorites) ? favorites : []).slice(0, 60).map(compactItem).filter(Boolean),
      watchedEpisodes: watchedEpisodes && typeof watchedEpisodes === 'object' ? watchedEpisodes : {},
      history: (Array.isArray(history) ? history : []).slice(0, 50).map(compactItem).filter(Boolean)
    };
  }

  function applyMergedProfileToLocal(remoteProfile) {
    if (!remoteProfile || typeof remoteProfile !== 'object') return false;

    const localCw = readJson(KEYS.CW, []);
    const localFavs = readJson(KEYS.FAVORITES, []);
    const localWatched = readJson(KEYS.WATCHED_EPS, {});
    const localHistory = readJson(KEYS.HISTORY, []);

    const mergedCw = mergeTimestampedList(localCw, remoteProfile.continueWatching, 20);
    const mergedFavs = mergeTimestampedList(localFavs, remoteProfile.favorites, 60);
    const mergedWatched = mergeWatchedEpisodes(localWatched, remoteProfile.watchedEpisodes);
    const mergedHistory = mergeTimestampedList(localHistory, remoteProfile.history, 50);

    writeJson(KEYS.CW, mergedCw);
    writeJson(KEYS.FAVORITES, mergedFavs);
    writeJson(KEYS.WATCHED_EPS, mergedWatched);
    writeJson(KEYS.HISTORY, mergedHistory);

    // Sync live in-memory state if present without requiring tight coupling
    if (global.state && typeof global.state === 'object') {
      if (Array.isArray(global.state.continueWatching)) global.state.continueWatching = mergedCw;
      if (Array.isArray(global.state.favorites)) global.state.favorites = mergedFavs;
      if (global.state.watchedEpisodes && typeof global.state.watchedEpisodes === 'object') {
        global.state.watchedEpisodes = mergedWatched;
      }
      if (Array.isArray(global.state.history)) global.state.history = mergedHistory;
    }

    try {
      global.dispatchEvent(new CustomEvent('fubu:profile-synced', {
        detail: {
          continueWatching: mergedCw,
          favorites: mergedFavs,
          watchedEpisodes: mergedWatched,
          history: mergedHistory
        }
      }));
    } catch (_) {}

    return true;
  }

  async function pushSync() {
    if (!isEnabled()) return { ok: false, skipped: true };
    if (syncInFlight) {
      pendingPushAfterFlight = true;
      return { ok: false, queued: true };
    }

    syncInFlight = true;
    try {
      const profile = readLocalProfile();
      if (JSON.stringify(profile).length > MAX_PAYLOAD_BYTES) {
        profile.history = profile.history.slice(0, 20);
        profile.favorites = profile.favorites.slice(0, 40);
      }

      const pin = getPin();
      const writeToken = getToken();
      const res = await fetch('/api/cloud-sync', {
        method: 'POST',
        credentials: 'same-origin',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          profile,
          pin,
          writeToken,
          label: 'Auto-Sync Profile'
        })
      });

      const data = await res.json().catch(() => ({}));
      if (!res.ok || !data.pin) {
        return { ok: false, status: res.status, error: data.error || 'Sync failed' };
      }

      setCredentials(data.pin, data.writeToken || writeToken);
      try {
        global.localStorage.setItem(KEYS.UPDATED_AT, String(data.updatedAt || Date.now()));
      } catch (_) {}

      return { ok: true, pin: data.pin, updatedAt: data.updatedAt };
    } catch (err) {
      return { ok: false, error: err && err.message ? err.message : 'Network error' };
    } finally {
      syncInFlight = false;
      if (pendingPushAfterFlight) {
        pendingPushAfterFlight = false;
        scheduleSync();
      }
    }
  }

  async function pullLatest(options) {
    if (!isEnabled()) return { ok: false, skipped: true };
    const pin = getPin();
    if (!pin) return { ok: false, noPin: true };

    const force = Boolean(options && options.force);
    const now = Date.now();
    if (!force && now - lastPullAt < VISIBILITY_COOLDOWN_MS) {
      return { ok: false, throttled: true };
    }
    lastPullAt = now;

    try {
      const token = getToken();
      const qs = token ? `?token=${encodeURIComponent(token)}` : '';
      const res = await fetch(`/api/cloud-sync/${encodeURIComponent(pin)}${qs}`, {
        method: 'GET',
        credentials: 'same-origin'
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok || !data.profile) {
        return { ok: false, status: res.status, error: data.error || 'Pull failed' };
      }

      applyMergedProfileToLocal(data.profile);
      try {
        global.localStorage.setItem(KEYS.UPDATED_AT, String(data.updatedAt || Date.now()));
      } catch (_) {}

      return { ok: true, pin: data.pin, updatedAt: data.updatedAt };
    } catch (err) {
      return { ok: false, error: err && err.message ? err.message : 'Network error' };
    }
  }

  function scheduleSync() {
    if (!isEnabled()) return;
    if (syncTimer) global.clearTimeout(syncTimer);
    syncTimer = global.setTimeout(() => {
      syncTimer = null;
      pushSync();
    }, DEBOUNCE_MS);
  }

  function getPairingQrUrl() {
    const pin = getPin();
    const token = getToken();
    if (!pin) return '';
    const url = new URL(global.location.href);
    url.searchParams.set('syncPin', pin);
    if (token) {
      url.searchParams.set('syncToken', token);
    } else {
      url.searchParams.delete('syncToken');
    }
    return `/api/qr.svg?data=${encodeURIComponent(url.toString())}`;
  }

  function applySyncParamsFromUrl() {
    try {
      const url = new URL(global.location.href);
      const rawPin = String(url.searchParams.get('syncPin') || '').replace(/\D/g, '');
      const rawToken = String(url.searchParams.get('syncToken') || '').trim();
      if (!/^\d{6}$/.test(rawPin)) return false;

      setCredentials(rawPin, rawToken);
      url.searchParams.delete('syncPin');
      url.searchParams.delete('syncToken');

      const cleanPath = `${url.pathname}${url.search}${url.hash}`;
      if (global.history && typeof global.history.replaceState === 'function') {
        global.history.replaceState(null, global.document ? global.document.title : '', cleanPath);
      }

      pullLatest({ force: true });
      return true;
    } catch (_) {
      return false;
    }
  }

  function init() {
    const appliedFromUrl = applySyncParamsFromUrl();
    if (!appliedFromUrl && getPin()) {
      pullLatest({ force: true });
    }
    if (global.document && typeof global.document.addEventListener === 'function') {
      global.document.addEventListener('visibilitychange', () => {
        if (global.document.visibilityState === 'visible') {
          pullLatest({ force: false });
        }
      });
    }
  }

  // Low-priority stream/manifest prefetcher with 60s per-URL cooldown
  const PREFETCH_COOLDOWN_MS = 60000;
  const prefetchedSet = new Set();
  const prefetchTimestamps = new Map();

  function isPrefetchableUrl(url) {
    if (typeof url !== 'string' || !url.trim()) return false;
    return url.startsWith('/api/vod-links') || url.startsWith('/api/hls-proxy');
  }

  function prefetchStream(url) {
    if (!isPrefetchableUrl(url)) return false;
    const now = Date.now();
    const lastTs = prefetchTimestamps.get(url) || 0;
    if (prefetchedSet.has(url) && now - lastTs < PREFETCH_COOLDOWN_MS) {
      return false;
    }

    prefetchedSet.add(url);
    prefetchTimestamps.set(url, now);

    if (global.document && global.document.head) {
      try {
        const existing = global.document.head.querySelector(`link[rel="prefetch"][href="${url.replace(/"/g, '\\"')}"]`);
        if (!existing) {
          const link = global.document.createElement('link');
          link.rel = 'prefetch';
          link.as = 'fetch';
          link.href = url;
          global.document.head.appendChild(link);
        }
      } catch (_) {}
    }

    if (typeof global.fetch === 'function') {
      try {
        global.fetch(url, {
          method: 'GET',
          priority: 'low',
          credentials: 'same-origin'
        }).catch(() => {});
      } catch (_) {
        try {
          global.fetch(url, { method: 'GET', credentials: 'same-origin' }).catch(() => {});
        } catch (_) {}
      }
    }
    return true;
  }

  global.FubuProfileSync = {
    scheduleSync,
    pullLatest,
    pushSync,
    getPairingQrUrl,
    applySyncParamsFromUrl,
    getPin,
    getToken
  };

  global.FubuPrefetch = {
    prefetchStream
  };

  if (global.document && global.document.readyState === 'loading') {
    global.document.addEventListener('DOMContentLoaded', init, { once: true });
  } else {
    init();
  }
})(typeof window !== 'undefined' ? window : globalThis);
