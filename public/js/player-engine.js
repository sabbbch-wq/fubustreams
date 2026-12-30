(function () {
  if (typeof window === 'undefined') return;

  let watchdogTimer = null;
  let lastWatchdogTime = -1;
  let staleTicks = 0;
  let wakeLockSentinel = null;
  const prewarmedUrls = new Set();

  function getDeviceClass() {
    const ua = navigator.userAgent || '';
    if (/FubustreamsTV|Android TV|AFT|BRAVIA|GoogleTV|SMART-TV|Tizen|Web0S/i.test(ua) || window.state?.leanbackMode) {
      return 'tv';
    }
    if (/Mobi|Android|iPhone|iPad/i.test(ua) || window.innerWidth < 768) {
      return 'mobile';
    }
    return 'desktop';
  }

  function getTunedHlsConfig(baseCfg = {}) {
    const cls = getDeviceClass();
    if (cls === 'tv') {
      return {
        ...baseCfg,
        maxBufferLength: 14,
        maxMaxBufferLength: 28,
        backBufferLength: 120,
        capLevelToPlayerSize: true,
        startLevel: -1,
        fragLoadingMaxRetry: 4,
        manifestLoadingMaxRetry: 3
      };
    }
    if (cls === 'mobile') {
      return {
        ...baseCfg,
        maxBufferLength: 18,
        maxMaxBufferLength: 36,
        backBufferLength: 180,
        capLevelToPlayerSize: true,
        fragLoadingMaxRetry: 4
      };
    }
    return {
      ...baseCfg,
      maxBufferLength: 30,
      maxMaxBufferLength: 60,
      backBufferLength: 600, // 10-minute live pause/rewind DVR window on desktop
      capLevelToPlayerSize: false,
      fragLoadingMaxRetry: 5
    };
  }

  function startWatchdog(video, getHls, onStallFailover) {
    stopWatchdog();
    if (!video) return;
    lastWatchdogTime = video.currentTime || 0;
    staleTicks = 0;
    watchdogTimer = setInterval(() => {
      if (!video || video.classList.contains('hidden') || video.paused || video.ended) {
        staleTicks = 0;
        return;
      }
      const curT = video.currentTime || 0;
      if (Math.abs(curT - lastWatchdogTime) < 0.05) {
        staleTicks++;
        if (staleTicks === 2) {
          try { getHls?.()?.startLoad?.(); } catch (_) {}
        } else if (staleTicks >= 3) {
          staleTicks = 0;
          stopWatchdog();
          onStallFailover?.('Stream stalled (frozen playback)');
        }
      } else {
        lastWatchdogTime = curT;
        staleTicks = 0;
      }
    }, 5000);
  }

  function stopWatchdog() {
    if (watchdogTimer) {
      clearInterval(watchdogTimer);
      watchdogTimer = null;
    }
    staleTicks = 0;
  }

  async function acquireWakeLock() {
    try {
      if ('wakeLock' in navigator && !wakeLockSentinel && document.visibilityState === 'visible') {
        wakeLockSentinel = await navigator.wakeLock.request('screen');
        wakeLockSentinel.addEventListener('release', () => { wakeLockSentinel = null; });
      }
    } catch (_) {}
  }

  async function releaseWakeLock() {
    try {
      if (wakeLockSentinel) {
        await wakeLockSentinel.release();
        wakeLockSentinel = null;
      }
    } catch (_) {}
  }

  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState === 'visible' && !document.getElementById('playerSection')?.classList.contains('hidden')) {
      acquireWakeLock();
    }
  });

  function updateMediaSession({ title, artist, artwork, onPrev, onNext }) {
    try {
      if (!('mediaSession' in navigator)) return;
      const art = artwork && /^https?:\/\//i.test(artwork)
        ? [{ src: artwork, sizes: '512x512', type: 'image/png' }]
        : [{ src: '/icon-192.png', sizes: '192x192', type: 'image/png' }];
      navigator.mediaSession.metadata = new MediaMetadata({
        title: title || 'Fubustreams',
        artist: artist || 'Live & On Demand',
        album: 'Fubustreams',
        artwork: art
      });
      const video = document.getElementById('hlsVideoPlayer');
      navigator.mediaSession.setActionHandler('play', () => video?.play?.().catch(() => {}));
      navigator.mediaSession.setActionHandler('pause', () => video?.pause?.());
      navigator.mediaSession.setActionHandler('previoustrack', onPrev || null);
      navigator.mediaSession.setActionHandler('nexttrack', onNext || null);
    } catch (_) {}
  }

  function getSavedSubLang() {
    try { return localStorage.getItem('fubu_sub_lang') || 'eng'; } catch (_) { return 'eng'; }
  }

  function setSavedSubLang(lang) {
    try { localStorage.setItem('fubu_sub_lang', String(lang || 'eng')); } catch (_) {}
  }

  function applyPreferredAudioAndSubtitles(hls) {
    if (!hls) return;
    try {
      const pref = getSavedSubLang();
      if (Array.isArray(hls.subtitleTracks) && hls.subtitleTracks.length > 0) {
        const matchIdx = hls.subtitleTracks.findIndex(t => (t.lang || '').toLowerCase().startsWith(pref.slice(0, 2).toLowerCase()));
        if (matchIdx >= 0) hls.subtitleTrack = matchIdx;
      }
    } catch (_) {}
  }

  function prewarmChannelManifest(url) {
    if (!url || prewarmedUrls.has(url)) return;
    if (!url.startsWith('/api/hls-proxy') && !url.startsWith('/api/clean-hls')) return;
    prewarmedUrls.add(url);
    setTimeout(() => prewarmedUrls.delete(url), 45000);
    fetch(url, { priority: 'low', credentials: 'same-origin' }).catch(() => {});
  }

  window.FubuPlayerEngine = {
    getDeviceClass,
    getTunedHlsConfig,
    startWatchdog,
    stopWatchdog,
    acquireWakeLock,
    releaseWakeLock,
    updateMediaSession,
    getSavedSubLang,
    setSavedSubLang,
    applyPreferredAudioAndSubtitles,
    prewarmChannelManifest
  };
})();
