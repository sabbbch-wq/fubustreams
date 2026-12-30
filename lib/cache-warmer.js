function createCacheWarmer({ port, isServerless, reportSentryError } = {}) {
  let timer = null;

  async function warmOnce() {
    if (isServerless) return;
    const base = `http://127.0.0.1:${port || 3000}`;
    const paths = ['/api/health', '/api/channels', '/api/sports', '/api/epg', '/api/catalog'];
    const summary = {};
    for (const p of paths) {
      try {
        const r = await fetch(`${base}${p}`, {
          headers: { 'x-fubu-admin-key': process.env.FUBU_ADMIN_KEY || '' },
          signal: AbortSignal.timeout(12000)
        });
        summary[p] = r.status;
        if (r.status >= 500 && typeof reportSentryError === 'function') {
          reportSentryError(new Error(`Warmup check failed: ${p} -> HTTP ${r.status}`), { source: 'cache-warmer', path: p }).catch(() => {});
        }
      } catch (err) {
        summary[p] = 'ERR';
      }
    }
    return summary;
  }

  function start(initialDelayMs = 15000, intervalMs = 10 * 60 * 1000) {
    if (isServerless) return;
    const bootTimer = setTimeout(() => { warmOnce().catch(() => {}); }, initialDelayMs);
    if (typeof bootTimer.unref === 'function') bootTimer.unref();
    timer = setInterval(() => { warmOnce().catch(() => {}); }, intervalMs);
    if (typeof timer.unref === 'function') timer.unref();
  }

  return { start, warmOnce };
}

module.exports = { createCacheWarmer };
