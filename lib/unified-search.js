function createUnifiedSearch({ upstashRedisCmd } = {}) {
  let indexItems = [];
  let builtAt = 0;

  function normalize(str = '') {
    return String(str || '').toLowerCase().replace(/[^a-z0-9\s]/g, ' ').replace(/\s+/g, ' ').trim();
  }

  function buildIndex({ channels = [], sports = [], catalog = [] } = {}) {
    const items = [];
    for (let i = 0; i < channels.length; i++) {
      const ch = channels[i];
      if (!ch || !ch.slug) continue;
      items.push({
        kind: 'channel',
        id: ch.slug,
        idx: i,
        title: ch.name || ch.slug,
        subtitle: ch.category || 'Live TV',
        logo: ch.logo || '',
        searchText: normalize(`${ch.name} ${ch.slug} ${ch.category} ${ch.id || ''}`)
      });
    }
    for (let i = 0; i < sports.length; i++) {
      const ev = sports[i];
      if (!ev || !ev.id) continue;
      items.push({
        kind: 'sport',
        id: ev.id,
        idx: i,
        title: ev.title || ev.matchup || '',
        subtitle: `${ev.sport || ''} ${ev.network || ''} ${ev.score || ev.time || ''}`.trim(),
        isLive: Boolean(ev.isLive),
        searchText: normalize(`${ev.title} ${ev.sport} ${ev.network} ${ev.awayTeam || ''} ${ev.homeTeam || ''}`)
      });
    }
    for (const vod of catalog) {
      if (!vod || !vod.id) continue;
      items.push({
        kind: 'vod',
        id: String(vod.id),
        type: vod.type || 'movie',
        title: vod.title || '',
        year: vod.year || '',
        poster: vod.poster || '',
        searchText: normalize(`${vod.title} ${vod.year || ''} ${(vod.genres || []).join(' ')} ${(vod.cast || []).join(' ')} ${vod.creator || ''}`)
      });
    }
    indexItems = items;
    builtAt = Date.now();
    if (typeof upstashRedisCmd === 'function' && items.length > 0) {
      Promise.resolve()
        .then(() => upstashRedisCmd(['SET', 'fubustreams:search_index_meta', JSON.stringify({ count: items.length, builtAt }), 'EX', 1800]))
        .catch(() => null);
    }
    return items.length;
  }

  function search(query = '', limit = 24) {
    const q = normalize(query);
    if (!q) return [];
    const tokens = q.split(' ').filter(Boolean);
    const scored = [];
    for (const item of indexItems) {
      const text = item.searchText;
      if (!tokens.every(t => text.includes(t))) continue;
      const titleNorm = normalize(item.title);
      let score = 10;
      if (titleNorm === q) score += 100;
      else if (titleNorm.startsWith(q)) score += 60;
      else if (titleNorm.includes(q)) score += 30;
      if (item.kind === 'sport' && item.isLive) score += 20;
      if (item.kind === 'channel') score += 5;
      scored.push({ item, score });
    }
    scored.sort((a, b) => b.score - a.score);
    return scored.slice(0, limit).map(x => {
      const { searchText, ...pub } = x.item;
      return pub;
    });
  }

  return {
    buildIndex,
    search,
    stats: () => ({ count: indexItems.length, builtAt })
  };
}

module.exports = { createUnifiedSearch };
