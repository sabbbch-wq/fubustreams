(function () {
  if (typeof window === 'undefined' || typeof document === 'undefined') return;

  // 1. Shimmer Skeleton & Micro-Feedback CSS
  const style = document.createElement('style');
  style.textContent = `
    @keyframes fubuShimmer {
      0% { background-position: -200% 0; }
      100% { background-position: 200% 0; }
    }
    .fubu-shimmer {
      background: linear-gradient(90deg, #19191b 25%, #262629 50%, #19191b 75%);
      background-size: 200% 100%;
      animation: fubuShimmer 1.4s infinite linear;
    }
    @keyframes fubuPop {
      0% { transform: scale(1); }
      45% { transform: scale(1.14); }
      100% { transform: scale(1); }
    }
    .fubu-pop { animation: fubuPop 240ms cubic-bezier(0.22, 1, 0.36, 1); }
  `;
  document.head.appendChild(style);

  // 2. Network Offline / Reconnect Banner + Auto-Retry HLS
  let netBanner = null;
  function ensureNetBanner() {
    if (netBanner) return netBanner;
    netBanner = document.createElement('div');
    netBanner.id = 'fubuNetBanner';
    netBanner.className = 'hidden fixed top-3 left-1/2 -translate-x-1/2 z-[120] px-4 py-2 rounded-full bg-rose-600/95 text-white text-xs font-medium shadow-lg backdrop-blur flex items-center gap-2';
    netBanner.innerHTML = '<span class="w-2 h-2 rounded-full bg-white animate-pulse"></span><span>Connection lost — waiting to reconnect...</span>';
    document.body.appendChild(netBanner);
    return netBanner;
  }
  window.addEventListener('offline', () => {
    ensureNetBanner().classList.remove('hidden');
  });
  window.addEventListener('online', () => {
    if (netBanner) netBanner.classList.add('hidden');
    if (typeof window.showToast === 'function') window.showToast('Back online', 2000);
    if (window.state?.currentStream && typeof window.restartCurrentStream === 'function') {
      const video = document.getElementById('hlsVideoPlayer');
      if (video && !video.classList.contains('hidden') && video.paused) {
        window.restartCurrentStream();
      }
    }
  });

  // 3. Channel Surf OSD Pill
  let surfTimer = null;
  function showChannelSurfOsd(ch, epgInfo) {
    if (!ch) return;
    let el = document.getElementById('fubuChannelSurfOsd');
    if (!el) {
      el = document.createElement('div');
      el.id = 'fubuChannelSurfOsd';
      el.className = 'hidden fixed top-16 right-4 z-[95] px-3.5 py-2.5 rounded-xl bg-[#141415]/95 border border-white/15 shadow-2xl backdrop-blur max-w-xs pointer-events-none transition-opacity duration-200';
      document.body.appendChild(el);
    }
    const nowTitle = (epgInfo && epgInfo.now) ? epgInfo.now : `Live ${ch.category || 'TV'}`;
    el.innerHTML = '';
    const row = document.createElement('div');
    row.className = 'flex items-center gap-2.5';
    const badge = document.createElement('span');
    badge.className = 'px-1.5 py-0.5 rounded bg-white/10 text-[11px] font-mono text-[#ededed]';
    badge.textContent = ch.id ? `CH ${ch.id}` : 'LIVE';
    const info = document.createElement('div');
    info.className = 'min-w-0';
    const t1 = document.createElement('div');
    t1.className = 'text-xs font-semibold text-white truncate';
    t1.textContent = ch.name || '';
    const t2 = document.createElement('div');
    t2.className = 'text-[11px] text-[#a1a1a6] truncate';
    t2.textContent = nowTitle;
    info.appendChild(t1);
    info.appendChild(t2);
    row.appendChild(badge);
    row.appendChild(info);
    el.appendChild(row);
    el.classList.remove('hidden');
    el.style.opacity = '1';
    clearTimeout(surfTimer);
    surfTimer = setTimeout(() => {
      el.style.opacity = '0';
      setTimeout(() => el.classList.add('hidden'), 200);
    }, 2400);
  }

  // 4. Double-Tap Left/Right Seek (-15s / +15s) for Touch VOD
  let lastTapTime = 0;
  let lastTapSide = '';
  document.addEventListener('touchend', (e) => {
    const box = document.getElementById('playerMediaBox');
    const video = document.getElementById('hlsVideoPlayer');
    if (!box || !video || video.classList.contains('hidden')) return;
    if (!box.contains(e.target) || window.state?.currentStream?.kind !== 'vod') return;
    const touch = e.changedTouches && e.changedTouches[0];
    if (!touch) return;
    const rect = box.getBoundingClientRect();
    const relX = (touch.clientX - rect.left) / Math.max(1, rect.width);
    const side = relX < 0.35 ? 'left' : (relX > 0.65 ? 'right' : '');
    if (!side) return;
    const now = Date.now();
    if (now - lastTapTime < 320 && lastTapSide === side) {
      const delta = side === 'left' ? -15 : 15;
      try {
        video.currentTime = Math.max(0, Math.min(video.duration || Infinity, (video.currentTime || 0) + delta));
        if (typeof window.showToast === 'function') window.showToast(delta < 0 ? '↺ -15s' : '+15s ↻', 1100);
      } catch (_) {}
      lastTapTime = 0;
    } else {
      lastTapTime = now;
      lastTapSide = side;
    }
  }, { passive: true });

  // 5. Desktop Keyboard Shortcuts (/, M, F, K, J, L)
  document.addEventListener('keydown', (e) => {
    const tag = (e.target && e.target.tagName) || '';
    if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || e.target?.isContentEditable) return;
    if (e.metaKey || e.ctrlKey || e.altKey) return;
    const key = e.key;
    if (key === '/') {
      const input = document.getElementById('globalSearchInput') || document.getElementById('liveChannelSearchInput');
      if (input) {
        e.preventDefault();
        input.focus();
        input.select?.();
      }
      return;
    }
    const playerOpen = !document.getElementById('playerSection')?.classList.contains('hidden');
    if (!playerOpen) return;
    const video = document.getElementById('hlsVideoPlayer');
    if (key === 'm' || key === 'M') {
      if (video && !video.classList.contains('hidden')) {
        video.muted = !video.muted;
        window.showToast?.(video.muted ? 'Muted' : 'Unmuted', 1200);
      }
    } else if (key === 'f' || key === 'F') {
      window.toggleFullscreen?.();
    } else if ((key === 'k' || key === 'K') && video && !video.classList.contains('hidden')) {
      e.preventDefault();
      if (video.paused) video.play().catch(() => {});
      else video.pause();
    } else if ((key === 'j' || key === 'J') && video && !video.classList.contains('hidden') && window.state?.currentStream?.kind === 'vod') {
      video.currentTime = Math.max(0, (video.currentTime || 0) - 15);
      window.showToast?.('↺ -15s', 1000);
    } else if ((key === 'l' || key === 'L') && video && !video.classList.contains('hidden') && window.state?.currentStream?.kind === 'vod') {
      video.currentTime = Math.min(video.duration || Infinity, (video.currentTime || 0) + 15);
      window.showToast?.('+15s ↻', 1000);
    }
  });

  // 6. Scroll Position Memory per View
  const viewScrollMap = new Map();
  window.FubuUiPolish = {
    showChannelSurfOsd,
    saveViewScroll(viewName) {
      if (viewName) viewScrollMap.set(viewName, window.scrollY || 0);
    },
    restoreViewScroll(viewName) {
      const y = viewScrollMap.get(viewName);
      if (typeof y === 'number' && y > 0) {
        requestAnimationFrame(() => window.scrollTo({ top: y, behavior: 'auto' }));
      }
    },
    popElement(el) {
      if (!el) return;
      el.classList.remove('fubu-pop');
      void el.offsetWidth;
      el.classList.add('fubu-pop');
    },
    saveGuideCategory(cat) {
      try { sessionStorage.setItem('fubu_guide_cat', String(cat || 'All')); } catch (_) {}
    },
    getGuideCategory() {
      try { return sessionStorage.getItem('fubu_guide_cat') || 'All'; } catch (_) { return 'All'; }
    }
  };
})();
