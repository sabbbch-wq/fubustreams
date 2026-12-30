const CACHE_NAME = 'fubustreams-shell-v69';
const SHELL_ASSETS = [
  '/',
  '/manifest.json',
  '/ts-ad-detector.js',
  '/js/profile-sync.js',
  '/js/tv-bridge.js',
  '/js/ui-polish.js',
  '/js/player-engine.js',
  '/js/platform-features.js',
  '/icon-192.png',
  '/icon-512.png',
  '/icon.svg'
];

self.addEventListener('install', (event) => {
  event.waitUntil(
    caches.open(CACHE_NAME)
      .then((cache) => cache.addAll(SHELL_ASSETS))
      .then(() => self.skipWaiting())
      .catch(() => self.skipWaiting())
  );
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys().then((keys) =>
      Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k)))
    ).then(() => self.clients.claim())
  );
});

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return;

  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;

  // Workbox-style Stale-While-Revalidate for crisp vector channel logos (/api/logo/*.svg)
  if (url.pathname.startsWith('/api/logo/')) {
    event.respondWith(
      caches.open(CACHE_NAME).then(async (cache) => {
        const cached = await cache.match(req);
        const netPromise = fetch(req).then((res) => {
          if (res && res.ok) cache.put(req, res.clone()).catch(() => {});
          return res;
        }).catch(() => cached);
        event.waitUntil(netPromise.catch(() => {}));
        return cached || netPromise;
      })
    );
    return;
  }

  // Network-First (with cache fallback) for modular JS (/js/*.js) so fresh HTML never pairs with stale JS
  if (url.pathname.startsWith('/js/')) {
    event.respondWith(
      fetch(req)
        .then((res) => {
          if (res && res.ok) {
            const clone = res.clone();
            event.waitUntil(caches.open(CACHE_NAME).then((cache) => cache.put(req, clone)).catch(() => {}));
          }
          return res;
        })
        .catch(() => caches.match(req).then((cached) => cached || Response.error()))
    );
    return;
  }

  // Strictly bypass auth, admin, live streams, dynamic JSON APIs, and URLs with query params (never cache ?invite= codes!)
  if (url.pathname.startsWith('/api/') || url.pathname.startsWith('/stream/') || url.search) return;

  // Network-first with 6s timeout and offline cache fallback (only fall back to '/' on document navigations)
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), 6000);
  event.respondWith(
    fetch(req, { signal: controller.signal })
      .then((res) => {
        clearTimeout(timeoutId);
        if (res && res.ok && res.type === 'basic') {
          const clone = res.clone();
          event.waitUntil(caches.open(CACHE_NAME).then((cache) => cache.put(req, clone)).catch(() => {}));
        }
        return res;
      })
      .catch(() => {
        clearTimeout(timeoutId);
        return caches.match(req).then((cached) => {
          if (cached) return cached;
          return req.mode === 'navigate' ? caches.match('/') : Response.error();
        });
      })
  );
});
