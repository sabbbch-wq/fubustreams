(function () {
  if (typeof window === 'undefined') return;

  const BACKUP_ORIGINS = [
    'https://fubustreams.duckdns.org',
    'https://fubustreams.fubustreams.workers.dev'
  ];

  // 1. Resilient Multi-Origin API Fetcher
  async function fubuFetch(path, opts = {}) {
    try {
      const r = await fetch(path, opts);
      if (r.status < 500) return r;
      throw new Error(`HTTP ${r.status}`);
    } catch (err) {
      if ((opts.method || 'GET').toUpperCase() !== 'GET' || !String(path).startsWith('/api/')) {
        throw err;
      }
      const curOrigin = window.location.origin;
      const alt = BACKUP_ORIGINS.find(o => o !== curOrigin);
      if (!alt) throw err;
      return fetch(`${alt}${path}`, { ...opts, mode: 'cors' });
    }
  }

  // 2. 1-Tap Previous Channel Flip
  function flipPreviousChannel() {
    const st = window.state;
    if (!st || !Array.isArray(st.channels)) return false;
    const prevSlug = st.prevChannelSlug || st.lastChannelSlug;
    if (!prevSlug) {
      window.showToast?.('No previous channel yet', 1800);
      return false;
    }
    const idx = st.channels.findIndex(c => c.slug === prevSlug);
    if (idx >= 0 && typeof window.playChannelByIndex === 'function') {
      window.playChannelByIndex(idx);
      return true;
    }
    return false;
  }

  // 3. Smart Close-Game / 4th Quarter Live Sports Alert
  const alertedGames = new Set();
  function checkCloseGames(sports = []) {
    if (!Array.isArray(sports) || !sports.length) return;
    for (let i = 0; i < sports.length; i++) {
      const ev = sports[i];
      if (!ev || !ev.isLive || alertedGames.has(ev.id)) continue;
      const detail = String(ev.clock || ev.time || ev.statusText || '');
      const isLate = /\b(4th|Q4|OT|3rd|Final\s*2|2:00|1:\d\d|0:\d\d)\b/i.test(detail);
      if (!isLate) continue;
      const scores = String(ev.score || '').match(/\d+/g);
      if (scores && scores.length >= 2) {
        const diff = Math.abs(Number(scores[0]) - Number(scores[1]));
        if (diff <= 6) {
          alertedGames.add(ev.id);
          window.showToast?.(`Close game: ${ev.title} (${detail})`, 4200);
          break;
        }
      }
    }
  }

  // 4. Multi-User Profiles (Main / Sports / Kids)
  function getActiveProfile() {
    try { return localStorage.getItem('fubu_active_profile') || 'Main'; } catch (_) { return 'Main'; }
  }

  async function switchProfile(name) {
    const clean = ['Main', 'Sports', 'Kids'].includes(name) ? name : 'Main';
    try { localStorage.setItem('fubu_active_profile', clean); } catch (_) {}
    try {
      const r = await fetch(`/api/profiles?name=${encodeURIComponent(clean)}`);
      if (r.ok) {
        const d = await r.json();
        if (d.profile && window.state) {
          if (Array.isArray(d.profile.favorites)) {
            window.state.favorites = d.profile.favorites;
            localStorage.setItem('fubu_favorites', JSON.stringify(d.profile.favorites));
          }
          if (Array.isArray(d.profile.continueWatching)) {
            window.state.continueWatching = d.profile.continueWatching;
            localStorage.setItem('fubu_cw', JSON.stringify(d.profile.continueWatching));
          }
          window.renderView?.();
        }
      }
    } catch (_) {}
    window.showToast?.(`Profile: ${clean}`, 2000);
  }

  async function saveActiveProfile() {
    const name = getActiveProfile();
    const st = window.state;
    if (!st) return;
    try {
      await fetch('/api/profiles', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          name,
          favorites: st.favorites || [],
          continueWatching: (st.continueWatching || []).slice(0, 20)
        })
      });
    } catch (_) {}
  }

  // 5. Offline Episode Caching (Cache Storage)
  async function cacheEpisodeOffline(url, label) {
    if (!('caches' in window) || !url) {
      window.showToast?.('Offline caching requires HTTPS browser storage', 2500);
      return false;
    }
    try {
      const cache = await caches.open('fubustreams-offline-v1');
      await cache.add(url);
      window.showToast?.(`Saved offline: ${label || 'Episode'}`, 2500);
      return true;
    } catch (_) {
      window.showToast?.('Stream host blocked direct offline download', 2600);
      return false;
    }
  }

  // 6. Stremio Addon URL Persistence
  function getStremioAddonUrl() {
    try { return localStorage.getItem('fubu_stremio_addon') || ''; } catch (_) { return ''; }
  }
  function setStremioAddonUrl(url) {
    try {
      const clean = String(url || '').trim();
      if (clean) localStorage.setItem('fubu_stremio_addon', clean);
      else localStorage.removeItem('fubu_stremio_addon');
    } catch (_) {}
  }

  window.FubuPlatform = {
    fubuFetch,
    flipPreviousChannel,
    checkCloseGames,
    getActiveProfile,
    switchProfile,
    saveActiveProfile,
    cacheEpisodeOffline,
    getStremioAddonUrl,
    setStremioAddonUrl
  };
})();
