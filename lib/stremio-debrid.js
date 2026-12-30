function createStremioDebridResolver({ safeFetch, isBlockedPrivateHost, defaultUa } = {}) {
  async function resolveStreams({ addonUrl = '', type = 'movie', imdbId = '', season = 1, episode = 1 } = {}) {
    const cleanAddon = String(addonUrl || '').trim().replace(/\/manifest\.json$/i, '').replace(/\/+$/, '');
    if (!cleanAddon || !/^https?:\/\//i.test(cleanAddon) || !/^tt\d+$/i.test(String(imdbId || ''))) {
      return [];
    }
    try {
      const u = new URL(cleanAddon);
      if (typeof isBlockedPrivateHost === 'function' && isBlockedPrivateHost(u.hostname)) return [];
    } catch (_) {
      return [];
    }

    const stremioType = type === 'tv' ? 'series' : 'movie';
    const idSeg = type === 'tv' ? `${imdbId}:${Number(season) || 1}:${Number(episode) || 1}` : imdbId;
    const endpoint = `${cleanAddon}/stream/${stremioType}/${encodeURIComponent(idSeg)}.json`;

    try {
      const r = await safeFetch(endpoint, {
        headers: { 'User-Agent': defaultUa || 'Mozilla/5.0', Accept: 'application/json' },
        timeoutMs: 3500,
        maxRedirects: 2,
        isBlockedPrivateHost
      });
      if (!r.ok) return [];
      const data = await r.json().catch(() => null);
      const streams = Array.isArray(data?.streams) ? data.streams : [];
      const out = [];
      for (const st of streams.slice(0, 6)) {
        const directUrl = String(st?.url || '').trim();
        if (!/^https?:\/\//i.test(directUrl)) continue;
        const isHls = /\.m3u8(\?|$)/i.test(directUrl);
        const rawTitle = String(st?.title || st?.name || 'Stremio 4K').replace(/\s+/g, ' ').trim().slice(0, 48);
        out.push({
          label: `${rawTitle} (Direct)`,
          url: isHls ? `/api/hls-proxy?url=${encodeURIComponent(directUrl)}` : directUrl,
          rawUrl: directUrl,
          iframeUrl: isHls ? `/api/hls-player?src=${encodeURIComponent(`/api/hls-proxy?url=${encodeURIComponent(directUrl)}`)}` : directUrl,
          directUrl,
          isHls,
          adFreeExtracted: true,
          sourceType: isHls ? 'hls' : 'mp4',
          sandboxSafe: true
        });
      }
      return out;
    } catch (_) {
      return [];
    }
  }

  return { resolveStreams };
}

module.exports = { createStremioDebridResolver };
