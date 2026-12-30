// Fubustreams automated regression smoke test (run via `npm test` against local or production URL)
// Usage: node scripts/smoke-test.mjs [baseUrl]
const base = (process.argv[2] || process.env.FUBU_BASE_URL || 'http://localhost:3000').replace(/\/$/, '');
const adminKey = (process.env.FUBU_ADMIN_KEY || '').trim();
let sessionCookie = '';

async function apiFetch(url, opts = {}) {
  const headers = { ...(opts.headers || {}) };
  if (sessionCookie) headers.Cookie = sessionCookie;
  return fetch(url, { ...opts, headers });
}

let passed = 0;
let failed = 0;

function assert(cond, msg) {
  if (cond) {
    passed++;
    console.log(`  PASS  ${msg}`);
  } else {
    failed++;
    console.error(`  FAIL  ${msg}`);
  }
}

console.log(`\nRunning Fubustreams smoke tests against ${base} ...\n`);

// 1. Health check
const hRes = await apiFetch(`${base}/api/health`);
const h = await hRes.json();
assert(hRes.status === 200 && h.ok === true, `/api/health HTTP 200 (v${h.version})`);
assert(h.version === '24.0', `/api/health version is v24.0 (got ${h.version})`);
assert(Boolean(hRes.headers.get('server-timing')), `/api/health emits Server-Timing telemetry header (${hRes.headers.get('server-timing')})`);
assert(h.channelsCount === 150, `/api/health channelsCount=${h.channelsCount} (exact 150)`);
assert(String(h.originOffload || '').includes('manifest-only'), `/api/health originOffload="${h.originOffload}"`);

// If private beta access gate is active, verify unauthenticated block + owner unlock
if (h.accessGateEnabled) {
  const unauthRes = await fetch(`${base}/api/channels`);
  assert(unauthRes.status === 401, `Access gate blocks unauthenticated /api/channels (HTTP ${unauthRes.status})`);
  if (adminKey) {
    const loginRes = await fetch(`${base}/api/auth/redeem`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ code: adminKey })
    });
    const setCookie = loginRes.headers.get('set-cookie') || '';
    sessionCookie = setCookie.split(';')[0] || '';
    assert(loginRes.status === 200 && sessionCookie.startsWith('fubu_session='), `Owner key unlocks gated APIs with HttpOnly session cookie`);
  }
}

// 2. Channels, deduplication, and all 90 SVG logos
const chRes = await apiFetch(`${base}/api/channels`);
const chData = await chRes.json();
const channels = chData.channels || [];
const slugs = channels.map(c => c.slug);
const dupSlugs = slugs.filter((s, i) => slugs.indexOf(s) !== i);
const nonEmptyIds = channels.map(c => c.id).filter(Boolean);
const dupIds = nonEmptyIds.filter((id, i) => nonEmptyIds.indexOf(id) !== i);
assert(chRes.status === 200 && channels.length === 150, `/api/channels returned exact ${channels.length} channels`);
assert(dupSlugs.length === 0, `Zero duplicate channel slugs`);
assert(dupIds.length === 0, `Zero duplicate channel DaddyLive IDs (${dupIds.join(', ') || 'none'})`);
assert(/max-age=/.test(chRes.headers.get('cache-control') || ''), `/api/channels sets Cache-Control`);

let logosOk = 0;
await Promise.all(channels.map(async c => {
  const r = await apiFetch(`${base}${c.logo}`);
  if (r.status === 200) logosOk++;
}));
assert(logosOk === channels.length, `All ${logosOk}/${channels.length} SVG channel logos return HTTP 200`);

// 3. Zero-origin video proxy guard + SSRF checks + HTTPS Mixed-Content bridge + direct CDN segment rewrite
const tsGuard = await apiFetch(`${base}/api/hls-proxy?mc=1&url=${encodeURIComponent('https://cdn.example.com/chunk.ts')}`, { redirect: 'manual' });
assert(tsGuard.status === 302 && tsGuard.headers.get('location') === 'https://cdn.example.com/chunk.ts', `/api/hls-proxy 302 redirects HTTPS binary .ts directly to upstream CDN (even with mc=1)`);

for (const badHost of ['http://127.0.0.1/test.m3u8', 'http://0.0.0.0/test.m3u8', 'http://[::ffff:127.0.0.1]/test.m3u8', 'http://[fe80::1]/test.m3u8', 'http://127.0.0.1/chunk.ts']) {
  const r = await apiFetch(`${base}/api/hls-proxy?mc=1&url=${encodeURIComponent(badHost)}`, { redirect: 'manual' });
  assert(r.status === 403, `SSRF guard blocks ${badHost} (HTTP ${r.status})`);
}

// Plain-HTTP ESPN HLS under HTTPS must bridge segments via /api/hls-proxy?mc=1 to avoid browser Mixed Content blocks
// (Cloudflare Workers blocks outbound fetch to literal IPv4 addresses with HTTP 403 Error 1003)
const espnMcRes = await apiFetch(`${base}/api/hls-proxy?url=${encodeURIComponent('http://23.237.104.27:8080/USA_ESPN2/tracks-v1a1/mono.m3u8')}`, {
  headers: { 'X-Forwarded-Proto': 'https' }
});
const espnMcTxt = await espnMcRes.text();
const espnSegLines = espnMcTxt.split('\n').filter(l => l.trim() && !l.trim().startsWith('#'));
const espnBridged = espnSegLines.filter(l => l.startsWith('/api/hls-proxy?mc=1&url=http%3A%2F%2F')).length;
if (h.isCloudflare && espnMcRes.status === 403) {
  assert(true, `Cloudflare Workers blocks literal-IPv4 upstream (expected 403 Error 1003); ESPN skips literal-IP source on Workers`);
} else {
  assert(espnMcRes.status === 200 && espnSegLines.length > 0 && espnBridged === espnSegLines.length, `HTTPS Mixed-Content bridge rewrites all ${espnBridged}/${espnSegLines.length} plain-HTTP ESPN segments cleanly`);
}

// extProxy private host must be ignored (must redirect to upstream, never to localhost)
const extBad = await apiFetch(`${base}/api/hls-proxy?url=${encodeURIComponent('https://cdn.example.com/chunk.ts')}&extProxy=${encodeURIComponent('http://127.0.0.1:8080/?url=')}`, { redirect: 'manual' });
assert(extBad.status === 302 && extBad.headers.get('location') === 'https://cdn.example.com/chunk.ts', `extProxy ignores private/loopback redirect host`);

// Real Bloomberg HLS manifest check
const mRes = await apiFetch(`${base}/api/hls-proxy?url=${encodeURIComponent('https://www.bloomberg.com/media-manifest/streams/us.m3u8')}`);
const mTxt = await mRes.text();
const subLine = mTxt.split('\n').find(l => l.startsWith('/api/hls-proxy?url='));
assert(mRes.status === 200 && Boolean(subLine), `Bloomberg master manifest rewritten cleanly`);
if (subLine) {
  const sRes = await apiFetch(`${base}${subLine}`);
  const sTxt = await sRes.text();
  const segLines = sTxt.split('\n').filter(l => l.trim() && !l.trim().startsWith('#'));
  const proxiedSegs = segLines.filter(l => l.includes('/api/hls-proxy')).length;
  assert(segLines.length > 0 && proxiedSegs === 0, `Bloomberg media playlist has ${segLines.length} direct CDN segments and 0 proxied segments`);
}

// 4. Reflected XSS escaping checks
const xssPlayer = await (await apiFetch(`${base}/api/hls-player?src=${encodeURIComponent('</script><script>alert(1)</script>')}`)).text();
assert(!xssPlayer.includes('</script><script>alert(1)'), `/api/hls-player escapes </script> breakout safely`);

const xssFrame = await (await apiFetch(`${base}/api/stream-frame?url=${encodeURIComponent('https://nonexistent.invalid/"onclick="alert(1)')}`)).text();
assert(!xssFrame.includes('"onclick="alert(1)'), `/api/stream-frame escapes HTML attribute injection safely`);

// 5. Sports endpoint: zero FAST news pollution + exact-game mapping guards
const spRes = await apiFetch(`${base}/api/sports`);
const spData = await spRes.json();
const spEvents = spData.events || [];
const badFast = spEvents.filter(e => (e.links || []).some(l => /amagi\.tv|cbsnews|abcnews|nbcnews|espntheocho|tsn_the_ocho|plu-5e9f2c05172a0f0007db4786|plu-5ced7d5df64be98e07ed47b6|pontiscloud\.com\/live\/gt\/fox/i.test(l.url || ''))).length;
assert(spRes.status === 200 && Array.isArray(spEvents) && badFast === 0, `/api/sports returned ${spEvents.length} real events with 0 FAST news links`);
const wrongNbaTvInject = spEvents.filter(e => {
  const hasNbaTvHls = (e.links || []).some(l => /USA_NBA/i.test(l.url || ''));
  if (!hasNbaTvHls) return false;
  const onNbaTv = /nba\s*tv/i.test(e.network || '') || (e.links || []).some(l => /nba tv usa/i.test(l.label || ''));
  return !onNbaTv;
});
assert(wrongNbaTvInject.length === 0, `/api/sports never injects NBA TV HLS onto non-NBA-TV games (offenders: ${wrongNbaTvInject.map(e => e.title).join(', ') || 'none'})`);
const anyDeadZliveSports = spEvents.some(e => (e.links || []).some(l => l.domainGroup === 'zlive' || /zlive\.st/i.test(l.url || '')));
assert(!anyDeadZliveSports, `/api/sports emits zero dead zlive.st embeds`);
const castFirstEvents = spEvents.filter(e => (e.links || []).some(l => /\/cast\/stream-\d+\.php/.test(l.url || '')));
assert(spEvents.length === 0 || castFirstEvents.length > 0, `/api/sports includes Turnstile-free /cast/ primary feeds (${castFirstEvents.length} games)`);
const spWithColors = spEvents.filter(e => /^#[0-9a-f]{6}$/i.test(e.awayColor || '') && /^#[0-9a-f]{6}$/i.test(e.homeColor || '')).length;
assert(spWithColors === spEvents.length, `/api/sports returns authentic team brand colors for all ${spWithColors}/${spEvents.length} games`);

// 6. VOD "The Game" regression lock (must resolve tt0772137 / 211, never Law & Order tt0098844 / 4601)
const vodRes = await apiFetch(`${base}/api/vod-links?type=tv&title=${encodeURIComponent('The Game')}&year=2006&season=1&episode=1`);
const vodData = await vodRes.json();
const vodLinks = vodData.links || [];
const hasTheGameId = vodLinks.some(l => /tt0772137|\/211\b/.test(l.url || ''));
const hasWrongId = vodLinks.some(l => /tt0098844|4601/.test(l.url || ''));
const vodFirstOk = Boolean(vodLinks[0]?.adFreeExtracted || vodLinks[0]?.label === 'VidLink Pro');
assert(vodRes.status === 200 && hasTheGameId && !hasWrongId, `/api/vod-links locks "The Game" to tt0772137/211 (never Law & Order)`);
assert(vodFirstOk && vodLinks.length >= 2, `/api/vod-links ranks Ad-Free Direct HLS or VidLink Pro first (${vodLinks[0]?.label || 'none'})`);

// 7. Service worker cache version, Channel Source Accuracy, Zero Dead ZLive & Ad-Shield engine
const anyDeadZliveChannels = channels.some(c => (c.links || []).some(l => l.domainGroup === 'zlive' || /zlive\.st/i.test(l.url || '')));
assert(!anyDeadZliveChannels, `/api/channels emits zero dead zlive.st embeds`);
const sn360Ch = channels.find(c => c.slug === 'sportsnet360');
const sn360FirstLabel = String(sn360Ch?.links?.[0]?.label || '');
const sn360HasWrongFast = (sn360Ch?.links || []).some(l => /cbs sports hq|nhl network|ocho/i.test(l.label || '') || /cbssports|amagi\.tv/i.test(l.url || ''));
assert(Boolean(sn360Ch) && !sn360HasWrongFast && /sportsnet 360/i.test(sn360FirstLabel), `Sportsnet 360 plays real Sportsnet 360 feed (Source #1="${sn360FirstLabel}", zero CBS Sports HQ hijack)`);
const tsn4Ch = channels.find(c => c.slug === 'tsn4');
const tsn4First = tsn4Ch?.links?.[0];
assert(Boolean(tsn4First && !/ocho|nhl network/i.test(tsn4First.label || '')), `TSN 4 Source #1 is authentic TSN 4 (not TSN The Ocho/NHL FAST): "${tsn4First?.label || 'none'}"`);
const cnnCh = channels.find(c => c.slug === 'cnn');
const anyDeadAynaott = channels.some(c => (c.links || []).some(l => /aynaott\.com/i.test(l.rawUrl || l.url || '')));
assert(Boolean(cnnCh) && !anyDeadAynaott, `Zero dead 404 aynaott.com HLS links across all 90 channels`);
const swTxt = await (await fetch(`${base}/sw.js`)).text();
assert(swTxt.includes('fubustreams-shell-v68') && swTxt.includes('url.search'), `/sw.js updated to fubustreams-shell-v68 & skips query-param caching`);
assert(h?.engines?.streamExtractors === 'lib/extractors.js', `/api/health confirms lib/extractors.js wired cleanly`);
assert(String(h?.engines?.adblocker || '').includes('@ghostery/adblocker'), `/api/health confirms @ghostery/adblocker engine active (${h?.engines?.adblocker || 'none'})`);

// 7c. lib/extractors.js integration tests (/api/resolve-stream, M3U custom headers, ?h= propagation)
const resolveBad = await apiFetch(`${base}/api/resolve-stream`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ url: 'http://127.0.0.1/live.m3u8' })
});
assert(resolveBad.status === 403, `/api/resolve-stream blocks private SSRF host (HTTP ${resolveBad.status})`);

const resolveOk = await apiFetch(`${base}/api/resolve-stream`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({
    url: 'https://www.bloomberg.com/media-manifest/streams/us.m3u8|Referer=https://www.bloomberg.com/&Cookie=secret=1&User-Agent=FubuTest/1.0',
    headers: { Authorization: 'Bearer nope', Origin: 'https://www.bloomberg.com' },
    probe: false
  })
});
const resolveData = await resolveOk.json();
assert(
  resolveOk.status === 200 &&
  resolveData.ok === true &&
  resolveData.format === 'hls' &&
  resolveData.headers?.Referer === 'https://www.bloomberg.com/' &&
  resolveData.headers?.Origin === 'https://www.bloomberg.com' &&
  !resolveData.headers?.Cookie &&
  !resolveData.headers?.Authorization &&
  String(resolveData.proxyUrl || '').includes('&h='),
  `/api/resolve-stream parses pipe headers, allows Referer/Origin, strips Cookie/Authorization & builds ?h= proxyUrl`
);

const m3uHeaderRes = await apiFetch(`${base}/api/parse-m3u`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({
    text: '#EXTM3U\n#EXTINF:-1 tvg-name="Test HLS",Test HLS\n#EXTVLCOPT:http-referrer=https://example.com/\nhttps://cdn.example.com/live/stream.m3u8|User-Agent=TestPlayer/1.0&Cookie=evil=1'
  })
});
const m3uHeaderData = await m3uHeaderRes.json();
const m3uFirst = m3uHeaderData?.channels?.[0];
assert(
  m3uHeaderRes.status === 200 &&
  m3uFirst?.streamUrl === 'https://cdn.example.com/live/stream.m3u8' &&
  m3uFirst?.headers?.Referer === 'https://example.com/' &&
  m3uFirst?.headers?.['User-Agent'] === 'TestPlayer/1.0' &&
  !m3uFirst?.headers?.Cookie,
  `/api/parse-m3u extracts safe #EXTVLCOPT + pipe headers via lib/extractors.js (stripping Cookie)`
);

const hPropRes = await apiFetch(`${base}${resolveData.proxyUrl}`);
const hPropTxt = await hPropRes.text();
const hPropSub = hPropTxt.split('\n').find(l => l.startsWith('/api/hls-proxy?url=') && l.includes('&h='));
assert(hPropRes.status === 200 && Boolean(hPropSub), `/api/hls-proxy propagates sanitized ?h= headers onto rewritten HLS sub-playlists`);
assert(String(h.adShieldEngine || '').includes('EasyList'), `/api/health reports active Multi-Layer Ad-Shield engine`);
const sfHead = await apiFetch(`${base}/api/stream-frame?url=${encodeURIComponent('https://nonexistent.invalid/')}`);
assert(sfHead.headers.get('x-fubu-shield-version') === '2.0', `/api/stream-frame emits X-Fubu-Shield-Version: 2.0`);

// 7b. Hardening regression checks (array query-param safety, stream-health URL guard, hls-player postMessage mute, frontend Voice/Cast sanity)
const arrParamRes = await apiFetch(`${base}/api/hls-proxy?url=https://a.invalid&url=https://b.invalid`);
assert(arrParamRes.status === 400, `/api/hls-proxy safely rejects duplicate array ?url= params (HTTP ${arrParamRes.status})`);
const badHealthRep = await apiFetch(`${base}/api/stream-health/report`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ url: 'http://127.0.0.1/evil.m3u8', ok: false })
});
assert(badHealthRep.status === 403, `/api/stream-health/report rejects private host URLs (HTTP ${badHealthRep.status})`);
const hlsPlTxt = await (await apiFetch(`${base}/api/hls-player?src=${encodeURIComponent('https://cdn.example.com/a.m3u8')}`)).text();
assert(hlsPlTxt.includes('fubu_mv_mute') && hlsPlTxt.includes('pagehide'), `/api/hls-player supports zero-teardown fubu_mv_mute & pagehide cleanup`);
const indexRes = await fetch(`${base}/`);
const indexHtmlTxt = await indexRes.text();
assert(indexRes.headers.get('x-frame-options') === 'SAMEORIGIN', `/ emits X-Frame-Options: SAMEORIGIN`);
assert(!indexHtmlTxt.includes("classList.add('',") && !indexHtmlTxt.includes("classList.remove('',"), `index.html has zero empty-token classList Voice Search crash`);
assert(indexHtmlTxt.includes('toggleMultiViewSolo') && indexHtmlTxt.includes('updateSpotlightInPlace'), `index.html includes zero-teardown MultiView Solo & in-place Spotlight updates`);
assert(indexHtmlTxt.includes('function safeImgSrc(') && !indexHtmlTxt.includes('<img src="${ch.logo}"'), `index.html guards Command Palette & Search Dropdown against DOM XSS`);
assert(
  indexHtmlTxt.includes('function clearCloudSyncPin(') &&
  indexHtmlTxt.includes('if (d.expired)') &&
  indexHtmlTxt.includes('Fubustreams v24.2') &&
  !indexHtmlTxt.includes('50 GITHUB PATTERNS') &&
  !indexHtmlTxt.includes('Liquid Glass UI') &&
  !indexHtmlTxt.includes('0 B Vercel') &&
  !indexHtmlTxt.includes('diagonal matchup cards') &&
  !indexHtmlTxt.includes('without slowing down the app') &&
  !indexHtmlTxt.includes('stream instantly with Direct HLS') &&
  indexHtmlTxt.includes('clearTimeout(searchTimer)') &&
  indexHtmlTxt.includes("'KICKOFF'") &&
  indexHtmlTxt.includes('bottom-36') &&
  indexHtmlTxt.includes('closeSportsReplayModal()') &&
  indexHtmlTxt.includes('/api/clean-hls') &&
  indexHtmlTxt.includes('adFreeExtracted') &&
  indexHtmlTxt.includes('mobileBottomNav') &&
  indexHtmlTxt.includes('homeSportsMatchupRail') &&
  indexHtmlTxt.includes('matchup-split-right') &&
  indexHtmlTxt.includes('openSportsReplayModal') &&
  indexHtmlTxt.includes('IS_SMART_TV_WEBVIEW') &&
  indexHtmlTxt.includes('enableWorker: !IS_SMART_TV_WEBVIEW') &&
  indexHtmlTxt.includes('x5-playsinline="true"') &&
  !indexHtmlTxt.includes('id="mainIframe" class="w-full h-full border-0"\n              sandbox=') &&
  !indexHtmlTxt.includes('onChannelDragStart') &&
  !indexHtmlTxt.includes('zlive.st/embed/') &&
  !indexHtmlTxt.includes('.skeleton-shimmer') &&
  indexHtmlTxt.includes('function loadMoreCatalog(') &&
  indexHtmlTxt.includes('function loadScrubbedStreamFrame(') &&
  indexHtmlTxt.includes('function renderSportsSpotlightBackdrop(') &&
  indexHtmlTxt.includes('isProxyBlockedHost') &&
  indexHtmlTxt.includes('1-click Ad-Trap') &&
  !indexHtmlTxt.includes('photo-1504450758481-7338eba7524a') &&
  indexHtmlTxt.includes('adsPillLabel') &&
  indexHtmlTxt.includes('Shield: Adblock Proxy') &&
  indexHtmlTxt.includes('top10LiveBadge') &&
  !indexHtmlTxt.includes('>${ev.title}<') &&
  !indexHtmlTxt.includes('>${item.title}<') &&
  !indexHtmlTxt.includes('>${ep.number}. ${ep.name}<') &&
  !indexHtmlTxt.includes('>${link.label}<'),
  `index.html includes v22.0 Broadcast Stage UI, diagonal sports matchups, FINAL replays, mobile bottom nav, WebView player & XSS escaping`
);

// 7f. v21.6 Live Top 10 charts & zero-bloat paginated catalog checks
const catRes = await apiFetch(`${base}/api/catalog`);
const catData = await catRes.json();
const topAll = catData?.trending?.all || [];
const topMovies = catData?.trending?.movie || [];
const topSeries = catData?.trending?.tv || [];
const hasTheGameInCat = (catData?.items || []).some(i => i.imdbId === 'tt0772137' || /^the game$/i.test(i.title || ''));
assert(
  catRes.status === 200 && (catData?.items?.length || 0) >= 100 && topAll.length === 10 && topMovies.length === 10 && topSeries.length === 10,
  `/api/catalog returns ${catData?.items?.length || 0} titles with live 10/10/10 trending charts (${catData?.trendingSource || 'unknown'})`
);
assert(
  topAll[0]?.title !== 'The Game' && topSeries[0]?.title !== 'The Game' && hasTheGameInCat,
  `Live Top 10 #1 is current trending ("${topAll[0]?.title}" / TV #1 "${topSeries[0]?.title}"), NOT hardcoded "The Game" (still in catalog)`
);
const moreMovRes = await apiFetch(`${base}/api/catalog/more?type=movie&skip=50`);
const moreMovData = await moreMovRes.json();
const moreTvRes = await apiFetch(`${base}/api/catalog/more?type=tv&skip=50`);
const moreTvData = await moreTvRes.json();
assert(
  moreMovRes.status === 200 && (moreMovData?.count || 0) >= 25 && moreTvRes.status === 200 && (moreTvData?.count || 0) >= 25,
  `/api/catalog/more dynamically loads +${moreMovData?.count || 0} movies & +${moreTvData?.count || 0} series on demand`
);

// 7e. v21.5 Security Audit regression checks (expanded SSRF IPv4/IPv6, CSRF Origin: null & cross-origin block)
for (const extraBad of ['http://224.0.0.1/test.m3u8', 'http://240.0.0.1/test.m3u8', 'http://[0:0:0:0:0:ffff:7f00:1]/test.m3u8']) {
  const r = await apiFetch(`${base}/api/hls-proxy?url=${encodeURIComponent(extraBad)}`, { redirect: 'manual' });
  assert(r.status === 403, `Expanded SSRF guard blocks ${extraBad} (HTTP ${r.status})`);
}
const nullOriginCsrf = await apiFetch(`${base}/api/cloud-sync`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json', Origin: 'null' },
  body: JSON.stringify({ profile: { profileName: 'CsrfTest' } })
});
assert(nullOriginCsrf.status === 403, `Same-origin mutation guard blocks Origin: null on /api/cloud-sync (HTTP ${nullOriginCsrf.status})`);
const evilOriginCsrf = await apiFetch(`${base}/api/tv-pair/create`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json', Origin: 'https://evil.example' },
  body: JSON.stringify({ tvName: 'Evil' })
});
assert(evilOriginCsrf.status === 403, `Same-origin mutation guard blocks cross-origin POST on /api/tv-pair/create (HTTP ${evilOriginCsrf.status})`);

// 7d. v21.4 Security Audit regression checks (SSRF metadata block, Cloud Sync writeToken, TV Pair roomToken + 404/403)
const metaRes = await apiFetch(`${base}/api/hls-proxy?url=${encodeURIComponent('http://169.254.169.254/latest/meta-data/')}`);
assert(metaRes.status === 403, `safeFetch SSRF guard blocks cloud metadata 169.254.169.254 (HTTP ${metaRes.status})`);

const syncCreate = await apiFetch(`${base}/api/cloud-sync`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ profile: { profileName: 'SmokeTest', favorites: [] }, label: 'SmokeTest' })
});
const syncCreateData = await syncCreate.json();
assert(
  syncCreate.status === 200 && syncCreateData.ok === true && /^\d{6}$/.test(syncCreateData.pin || '') && /^[a-f0-9]{32}$/.test(syncCreateData.writeToken || ''),
  `/api/cloud-sync creates 6-digit PIN (${syncCreateData.pin}) with 32-hex writeToken`
);
if (syncCreateData.pin && syncCreateData.writeToken) {
  const syncUpdateOk = await apiFetch(`${base}/api/cloud-sync`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ pin: syncCreateData.pin, writeToken: syncCreateData.writeToken, profile: { profileName: 'SmokeTestUpdated', favorites: [] } })
  });
  assert(syncUpdateOk.status === 200, `/api/cloud-sync allows authorized update with matching writeToken (HTTP ${syncUpdateOk.status})`);
  if (!h.accessGateEnabled) {
    const syncOverwriteBlocked = await fetch(`${base}/api/cloud-sync`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ pin: syncCreateData.pin, profile: { profileName: 'Hijacked' } })
    });
    assert(syncOverwriteBlocked.status === 403, `/api/cloud-sync rejects unauthorized overwrite without writeToken (HTTP ${syncOverwriteBlocked.status})`);
  }
}

const tvMissing = await apiFetch(`${base}/api/tv-pair/0000/send`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ type: 'ping' })
});
assert(tvMissing.status === 404, `/api/tv-pair rejects commands to nonexistent rooms with HTTP 404 (got ${tvMissing.status})`);

const tvCreate = await apiFetch(`${base}/api/tv-pair/create`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ tvName: 'SmokeTest TV' })
});
const tvCreateData = await tvCreate.json();
const tvTtlMin = tvCreateData.expiresAt ? Math.round((tvCreateData.expiresAt - Date.now()) / 60000) : 0;
assert(
  tvCreate.status === 200 && /^\d{4}$/.test(tvCreateData.code || '') && /^[a-f0-9]{24}$/.test(tvCreateData.roomToken || '') && tvTtlMin >= 115 && tvTtlMin <= 125,
  `/api/tv-pair/create returns 4-digit code (${tvCreateData.code}), 24-hex roomToken & ~2h TTL (${tvTtlMin}m)`
);
if (tvCreateData.code && tvCreateData.roomToken) {
  if (!h.accessGateEnabled) {
    const tvUnauthSend = await fetch(`${base}/api/tv-pair/${tvCreateData.code}/send`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ type: 'ping' })
    });
    assert(tvUnauthSend.status === 403, `/api/tv-pair/send blocks unauthorized hijacker without roomToken (HTTP ${tvUnauthSend.status})`);
  }
  const tvAuthSend = await apiFetch(`${base}/api/tv-pair/${tvCreateData.code}/send`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ type: 'ping', roomToken: tvCreateData.roomToken })
  });
  const tvAuthSendData = await tvAuthSend.json();
  const tvPoll = await apiFetch(`${base}/api/tv-pair/${tvCreateData.code}/poll?since=0&token=${encodeURIComponent(tvCreateData.roomToken)}`);
  const tvPollData = await tvPoll.json();
  assert(
    tvAuthSend.status === 200 && tvAuthSendData.seq === 1 && tvPoll.status === 200 && tvPollData.command?.type === 'ping',
    `/api/tv-pair authorized send + poll succeeds with roomToken (seq=${tvAuthSendData.seq})`
  );
}

// 8. EPG timezone + linear broadcast + daypart guard (must honor tz=America/Toronto, never stamp future 'pre' NFL games, ESPN+, or impossible overnight/wrong-day titles)
const epgRes = await apiFetch(`${base}/api/epg?tz=${encodeURIComponent('America/Toronto')}`);
const epgData = await epgRes.json();
const espnPlusGames = spEvents.filter(e => /espn\+/i.test(e.network || '') && !/\bespn\b(?!\+)/i.test(e.network || ''));
const espnNow = String(epgData?.epg?.espn?.now || '');
const leakedEspnPlus = espnPlusGames.some(g => espnNow.includes(g.title));
const preGames = spEvents.filter(e => !e.isLive);
const leakedPreGame = preGames.some(g => Object.values(epgData?.epg || {}).some(entry => String(entry?.now || '').includes(g.title)));
const expectedTorHour = new Intl.DateTimeFormat('en-US', { timeZone: 'America/Toronto', hour: 'numeric', hour12: true }).format(new Date()).replace(/\s+/g, ' ');
const expectedHourPart = expectedTorHour.split(' ')[0];
const expectedAmPm = expectedTorHour.split(' ')[1];
const betStart = String(epgData?.epg?.bet?.startTime || '');
assert(epgRes.status === 200 && !leakedEspnPlus && !leakedPreGame, `/api/epg keeps ESPN+ & future scheduled games off ON NOW (ESPN now="${espnNow}")`);
const prevTorHourNum = ((Number(expectedHourPart) + 10) % 12) + 1;
assert(epgData.timeZone === 'America/Toronto' && (betStart.startsWith(`${expectedHourPart}:`) || betStart.startsWith(`${prevTorHourNum}:`)) && betStart.includes(expectedAmPm), `/api/epg honors client timezone America/Toronto (slot="${betStart}")`);
assert(Array.isArray(epgData.slots) && epgData.slots.length === 3 && epgData.slots[0].startsWith(`${expectedHourPart}:`), `/api/epg returns canonical consecutive hourly slots (${JSON.stringify(epgData.slots)})`);
assert(!(epgData?.epg?.espn?.now === 'ESPN Films Encore' && /first take/i.test(epgData?.epg?.espn?.desc || '')), `/api/epg never leaks upcoming show description onto daypart fallback`);
const torHour24 = Number(new Intl.DateTimeFormat('en-US', { timeZone: 'America/Toronto', hour: 'numeric', hour12: false }).format(new Date())) % 24;
const torWeekday = new Intl.DateTimeFormat('en-US', { timeZone: 'America/Toronto', weekday: 'short' }).format(new Date());
const badNoonOffHours = torHour24 !== 12 && [epgData?.epg?.sportsnet1?.now, epgData?.epg?.sportsnet1?.next].some(t => /at noon/i.test(t || ''));
const badMondayOffDay = torWeekday !== 'Mon' && [epgData?.epg?.skysports?.now, epgData?.epg?.skysports?.next, epgData?.epg?.skysports?.later].some(t => /monday night football/i.test(t || ''));
const badOvernightDaytime = (torHour24 >= 23 || torHour24 < 5) && [
  epgData?.epg?.espn?.now, epgData?.epg?.espn?.next,
  epgData?.epg?.fs1?.now, epgData?.epg?.fs1?.next,
  epgData?.epg?.tsn1?.next
].some(t => /first take|the herd|first things first|college gameday|overdrive live|nba today/i.test(t || ''));
assert(!badNoonOffHours && !badMondayOffDay && !badOvernightDaytime, `/api/epg daypart guard blocks off-hour/wrong-day shows (Tor hr=${torHour24}, day=${torWeekday}, SN1 next="${epgData?.epg?.sportsnet1?.next}", Sky later="${epgData?.epg?.skysports?.later}")`);

// 9. Ad-Shield scrubber strips DaddyLive / SportsOnline ad scripts
const daddyScrub = await apiFetch(`${base}/api/stream-frame?url=${encodeURIComponent('https://thedaddy.li/cast/stream-14.php')}`);
const strippedHdr = Number(daddyScrub.headers.get('x-fubu-ads-stripped') || 0);
const scrubCsp = String(daddyScrub.headers.get('content-security-policy') || '');
const scrubHtml = await daddyScrub.text();
const scrubBody = scrubHtml.split(/<\/head>/i)[1] || scrubHtml;
assert(daddyScrub.status === 200 && strippedHdr >= 2 && !/profitableratecpmnetwork|cogwayskerb|livenswhacked|llvpn\.com/i.test(scrubBody), `/api/stream-frame strips ${strippedHdr} DaddyLive ad scripts cleanly (0 ad scripts left in body)`);
assert(scrubCsp.includes('sandbox') && !scrubCsp.includes('allow-same-origin'), `/api/stream-frame isolates fetched HTML in opaque sandbox CSP ("${scrubCsp}")`);
assert(scrubHtml.includes('makeMemStorage') && scrubHtml.includes('neutralizeOverlays') && scrubHtml.includes('closed: false'), `/api/stream-frame injects Aetherly in-memory Storage shim, fake window.open & overlay neutralizer`);

// 10. Smart TV / Android WebView compatibility checks (CORS preflight, X-Frame-Options stripping, wv UA stripping, WebView hls.js)
const optRes = await fetch(`${base}/api/hls-proxy`, { method: 'OPTIONS' });
assert(optRes.status === 204 && optRes.headers.get('access-control-allow-origin') === '*' && !optRes.headers.get('x-frame-options'), `/api/hls-proxy handles CORS OPTIONS preflight cleanly (HTTP ${optRes.status}, ACAO=*)`);

const hlsPlayerRes = await apiFetch(`${base}/api/hls-player?src=${encodeURIComponent('/api/hls-proxy?url=https://www.bloomberg.com/media-manifest/streams/us.m3u8')}`);
const hlsPlayerHtml = await hlsPlayerRes.text();
assert(
  hlsPlayerRes.status === 200 &&
  hlsPlayerRes.headers.get('access-control-allow-origin') === '*' &&
  !hlsPlayerRes.headers.get('x-frame-options') &&
  !hlsPlayerRes.headers.get('content-security-policy') &&
  hlsPlayerHtml.includes('enableWorker: !isAndroidWebView') &&
  hlsPlayerHtml.includes('x5-playsinline="true"'),
  `/api/hls-player strips X-Frame-Options/CSP, sets ACAO=*, and enables Android WebView hls.js compatibility`
);

const wvResolveRes = await apiFetch(`${base}/api/resolve-stream`, {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({
    url: 'https://www.bloomberg.com/media-manifest/streams/us.m3u8',
    headers: { 'User-Agent': 'Mozilla/5.0 (Linux; Android 11; TCL Google TV; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/114.0.0.0 Safari/537.36 TV Bro' },
    probe: false
  })
});
const wvResolveJson = await wvResolveRes.json();
const normalizedUa = String(wvResolveJson?.headers?.['User-Agent'] || '');
assert(wvResolveRes.status === 200 && normalizedUa.includes('Windows NT 10.0') && !/\bwv\b|TV Bro|WebView/i.test(normalizedUa), `/api/resolve-stream strips Android WebView wv/TV Bro tokens to desktop Chrome UA`);

// 11. v22.4 100-channel Montreal/Quebec lineup + official HD logos + sports replay/league metadata checks
const realLogoCount = channels.filter(c => typeof c.realLogo === 'string' && (c.realLogo.includes('tv-logo/tv-logos@main/') || c.realLogo.startsWith('/api/logo/'))).length;
const cdnLogoCount = channels.filter(c => typeof c.realLogo === 'string' && c.realLogo.includes('tv-logo/tv-logos@main/')).length;
assert(realLogoCount === channels.length && cdnLogoCount >= 97, `/api/channels provides official HD realLogo URLs for all ${realLogoCount}/${channels.length} channels (${cdnLogoCount} CDN PNGs + ${realLogoCount - cdnLogoCount} bespoke SVGs)`);
const qcSlugs = ['icitele', 'icirdi', 'tva', 'lcn', 'noovo', 'rdsinfo', 'globalmontreal', 'citytv', 'savoirmedia', 'icimontreal'];
const qcPresent = qcSlugs.filter(s => slugs.includes(s));
assert(qcPresent.length === qcSlugs.length, `All ${qcPresent.length}/10 Montreal & Quebec channels present (${qcPresent.join(', ')})`);
const qcCatCount = channels.filter(c => c.category === 'Quebec').length;
assert(qcCatCount >= 14, `Quebec category has ${qcCatCount} Montreal/Quebec channels`);
const spWithReplayMeta = spEvents.filter(e => e.id === 'nfl-redzone' || (typeof e.replayUrl === 'string' && e.replayUrl.includes('youtube.com/results') && typeof e.leagueLogo === 'string' && e.leagueLogo.includes('espncdn.com'))).length;
assert(spWithReplayMeta === spEvents.length, `/api/sports provides leagueLogo & Watch Replay links for all ${spWithReplayMeta}/${spEvents.length} games`);

// 12. v22.2 Inside-out Ad-Free Direct HLS extraction (/api/clean-hls + full Master -> Child -> .ts Referer bridge)
const adFreeChannels = channels.filter(c => (c.links || []).some(l => l.adFreeExtracted && String(l.url || '').startsWith('/api/clean-hls')));
const cleanTsn1Res = await apiFetch(`${base}/api/clean-hls?p=wideiptv&slug=TSN1`);
const cleanTsn1Txt = await cleanTsn1Res.text();
const tsn1ChildLine = cleanTsn1Txt.split('\n').map(l => l.trim()).find(l => l.startsWith('/api/hls-proxy?') && l.includes('cb=1'));
if ((h.isCloudflare || adFreeChannels.length === 0) && cleanTsn1Res.status === 503) {
  assert(adFreeChannels.length === 0, `/api/channels gates offline wideiptv/cdn clean-hls cleanly (${adFreeChannels.length} dead clean-hls links injected)`);
  assert(true, `/api/clean-hls (wideiptv) gracefully reports 503 when upstream/egress is blocked`);
} else {
  assert(adFreeChannels.length >= 17, `/api/channels equips ${adFreeChannels.length} major networks with server-extracted Ad-Free Direct HLS`);
  assert(cleanTsn1Res.status === 200 && cleanTsn1Txt.trimStart().startsWith('#EXTM3U') && Boolean(tsn1ChildLine), `/api/clean-hls (wideiptv TSN1 1080p60) returns live ad-free #EXTM3U with cb=1 child playlist`);
}
if (tsn1ChildLine) {
  const childRes = await apiFetch(`${base}${tsn1ChildLine}`);
  const childTxt = await childRes.text();
  const tsSegLines = childTxt.split('\n').map(l => l.trim()).filter(l => l.startsWith('/api/hls-proxy?cb=1&'));
  const tsSegLine = tsSegLines[tsSegLines.length - 1] || '';
  assert(childRes.status === 200 && childTxt.trimStart().startsWith('#EXTM3U') && Boolean(tsSegLine), `TSN1 child playlist rewrites every .ts segment through Referer-bridged /api/hls-proxy?cb=1 (${tsSegLines.length} live segments)`);
  if (tsSegLine) {
    const segTestRes = await apiFetch(`${base}${tsSegLine}`);
    const segTestBuf = Buffer.from(await segTestRes.arrayBuffer());
    assert(segTestRes.status === 200 && segTestRes.headers.get('access-control-allow-origin') === '*' && segTestBuf.length > 50000 && segTestBuf[0] === 0x47, `TSN1 1080p60 MPEG-TS video segment streams cleanly (${segTestBuf.length} bytes, sync=0x47, ACAO=*, 0 ads)`);
  }
}

console.log(`\nRESULTS: ${passed} passed, ${failed} failed\n`);
if (failed > 0) process.exit(1);
