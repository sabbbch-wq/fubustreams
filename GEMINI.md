# GEMINI.md — Fubustreams Project Rules & Architecture Guardrails

## 1. Strict Directory & File Rules (No Duplicate Folders)
- **Canonical Project Root**: All work MUST stay inside this repository root (`c:\Users\thatg\Downloads\Fubustreams-fixed\Fubustreams-fixed`).
- **NEVER create duplicate folders** (e.g., nested `Fubustreams-fixed/`, `fubustreams-new/`, `src-copy/`, `backup/`, etc.) or duplicate copies of `server.js`, `index.html`, `package.json`, or `vercel.json`.
- **Canonical File Layout**:
  - `server.js` — Express API server, live channel/sports/VOD resolvers, HLS player & stream proxy.
  - `lib/extractors.js` — First-party stream resolver, DNS-pinned SSRF guard (`safeFetch`), and allowlisted header sanitizer.
  - `public/index.html` — Single-page frontend UI (Tailwind CSS + `hls.js`).
  - `package.json` — Dependencies and `start` script (`node server.js`).
  - `vercel.json` — Vercel routing (`/api/*`, `/stream/*` → `server.js`; `/` → `public/index.html`).
  - `.gitignore` — Must continue ignoring `node_modules/`, `.env`, `.env.*`, `.vercel/`.
- **Secrets Hygiene**: Never commit `.env`, `.env.local`, `QUICK-ACCESS.md`, API keys, or credentials to Git or GitHub.
- **Local Access Reference (`QUICK-ACCESS.md`)**: Keep the local-only `QUICK-ACCESS.md` file (gitignored and vercelignored) updated whenever new beta invite codes are generated, revoked, or rotated — and **never** expose invite codes, Owner keys, or links from `QUICK-ACCESS.md` inside the Fubustreams app UI.

## 2. Protected Working Features (DO NOT BREAK)
Every edit must preserve the behavior, UI controls, API contracts, and `localStorage` persistence of these working features:

1. **4-Stream Grid (`4-Cam MultiView`)**:
   - View: `state.view === 'multiview'` with 4 slots (`state.multiViewSlots` persisted in `localStorage` key `fubu_multiview`).
   - Controls: Per-slot channel selector (`assignChannelToSlot`), per-slot source/mirror switcher (`switchMultiViewLink`), solo audio focus (`state.soloAudioSlot`), Clear All button, and Send-to-MultiView button (`addToMultiViewFromCurrent`) in the main player.
2. **Favorites & User State**:
   - Favorite toggling (`toggleFavoriteById`, `favoriteCurrentItem`) persisted under `fubu_favorites` (with `fubu_watchlist` legacy migration intact).
   - Header favorite counter (`#favBadgeDot`, `#favCountMenu`), Favorites tab (`favorites`), Continue Watching (`fubu_cw`), Watch History (`fubu_history`), Watched Episodes (`fubu_watched_eps`), Spoiler Mode (`fubu_spoiler`), Popup Shield (`fubu_shield`), Residential Tunnel URL (`fubu_tunnel_url`), and Profile Backup JSON export (`exportProfileJson`).
3. **Sports Scoreboard & Live Ticker**:
   - Backend endpoint `/api/sports` pulling live NBA, NHL, and NFL scoreboards from ESPN with resilient fallback events and accurate broadcast-to-channel mapping (ESPN, ESPN 2, TNT, NBA TV, ABC, CBS, NBC, FOX, FS1, TSN, Sportsnet).
   - Frontend top live ticker (`#sportsTicker` / `#tickerItems`), `sports` view with sport filter pills (`ALL`, `NBA BASKETBALL`, `NHL HOCKEY`, `NFL FOOTBALL`), live score display, and one-click `playSportsByIndex`.
4. **WatchSeries VOD (Movies & TV Series)**:
   - Backend endpoints `/api/catalog` (exact-title + year TVMaze hydration + `VERIFIED_MOVIES`), `/api/episodes`, `/api/search-shows` (unified IMDb + TVMaze search), and `/api/vod-links` (multi-engine embeds: AutoEmbed HD, 2Embed HD, VidSrc CC, VidSrc.me, Embed.su).
   - Frontend views: `home`, `movies`, `series`, `details` (hero, seasons/episodes list, watched badges, "More like this"), `Next Episode` button, and live search dropdown + full search page.
5. **Player & TV Guide Essentials**:
   - Side-by-side player (`#playerSection`) with HLS (`#hlsVideoPlayer`) and iframe (`#mainIframe`) modes, source pills, Auto-Failover toggle, `+6dB` Audio Boost, Aspect Ratio cycling, PiP, Fullscreen, `CH +`, Direct Tab, and Interactive 24/7 TV Guide (`tvguide`).

## 3. Streaming, Playback & Verification Standards
- **Channel Mappings**: Maintain accurate channel IDs, slugs, aliases, logos, and M3U/HLS matching keys — especially for ESPN, ESPN 2, TNT, NBA TV, BET, Food Network, Nickelodeon, and major US/CA networks. Avoid overly loose M3U substring matches that map a channel to the wrong stream.
- **HLS.js Error Recovery & Domain Fallbacks**:
  - Implement proper `Hls.Events.ERROR` recovery (`hls.startLoad()` for network errors, `hls.recoverMediaError()` / `hls.swapAudioCodec()` for media errors with bounded retries) before failing over to backup HLS sources or mirror domains.
  - Support automatic domain fallback across active streaming mirrors and provide a clean HLS proxy endpoint (`/api/hls-proxy`) when cross-origin headers block direct browser HLS playback.
- **Verification Before Completion (Strict Ship-Ready Protocol)**:
  - **Root-Cause Audit First**: Before editing, trace the entire flow end-to-end across every layer (Service Worker `sw.js`, frontend UI/state, D-pad/event listeners, backend APIs, proxy/CORS headers, and player/receiver engine) so all blockers are fixed together instead of piecemeal patches.
  - **Test Every Live Origin**: Verify on **both** `https://fubustreams.duckdns.org` (Oracle Cloud) and `https://fubustreams.fubustreams.workers.dev` (Cloudflare Workers) after every deploy, plus Desktop (`1440×900`), Mobile (`390×844`, `0px` horizontal overflow), and TV (`1280×720`, `FubustreamsTV` UA).
  - **Real Input Replay (No Synthetic Shortcuts)**: Never claim a UI or D-pad fix works using `page.evaluate()` alone. Test real Playwright key presses (`ArrowDown`, `ArrowUp`, `ArrowLeft`, `ArrowRight`, `Enter`, `Escape`, `0`) **while a Live TV channel, Sports game, Movie, and TV Series are actively playing** to verify the user can move down to Player Controls, toggle **Mouse**, open **Options (`•••`)**, and switch **Sources** without focus being stolen back.
  - **Source-Lock & Full Cast Chain**:
    - When switching to a non-default source (e.g. Source #2 or Link #7), verify **that exact source** loads on TV and is used for Casting (never silently reverting to Link #1).
    - For **Wi-Fi Chromecast**, verify: zero `302` redirects on `/api/cast/sign-url`, 100% absolute `https://` segment/sub-playlist URLs in both `/api/vod-hls` and `/api/clean-hls`, `video/mp2t` `Content-Type` on disguised segments, `Access-Control-Allow-Origin: *`, and unauthenticated **Shaka Player** (`shaka.Player`) playback reaching `readyState === 4` with `0` errors.
    - For **Local / Account TV Pairing** (`/api/tv-pair/*`), verify `create` → `devices` → `send` → `poll` succeeds via `FUBU_KV` on `workers.dev`.
  - **Automated Smoke Gate**: Run `scripts/smoke-test.mjs` against production after every deploy and require **`0 failed`** (`100%` pass) before reporting completion.
- **Mandatory Multi-Channel, Multi-Source & All-Shield-Level Testing Rule**:
  - Whenever modifying playback, ad-blocking, sandboxing, proxies, or stream resolvers, ALWAYS test **multiple Live TV channels** (at least 3–4 channels spanning both Direct HLS and embed-first networks like ESPN, Sportsnet 360, TNT/NBA TV, BET/CNN) AND **multiple VOD titles** (at least 1 Movie + 1 TV Series), testing **multiple sources per item** (`Source #1`, `#2`, `#3`) across **every Shield level**:
    1. **`Shield: Strict`** (default browser-kernel sandbox)
    2. **`Shield: Adblock Proxy`** (partially relaxed / routed through `@ghostery/adblocker` + Aetherly Guard `/api/stream-frame`)
    3. **`Direct (Click-Trap)`** (sandbox disabled with click-trap active)
    4. **Popup Shield OFF** (shield completely disabled — verify popup/ad exposure and confirm re-enabling restores zero-popup protection)
  - Record real playback status, broken/blank frames, exact popup tab counts, and blocked ad counts honestly before shipping or claiming an upgrade works.

## 4. Installed Skills (`.agents/skills/`)
Read and follow the matching local `SKILL.md` under `.agents/skills/` automatically based on the task:

- **Editing `server.js` or `public/index.html`**: Always use **`planning-with-files`** (`.agents/skills/planning-with-files/SKILL.md`) for structured multi-step tracking and **`systematic-debugging`** (`.agents/skills/systematic-debugging/SKILL.md`) to isolate root causes before changing code.
- **UI & Visual Upgrades**: Always use **`frontend-design`** (`.agents/skills/frontend-design/SKILL.md`) when designing or polishing layouts, controls, cards, or responsive views in `public/index.html`.
- **Browser & Viewport Testing**: Always use **`webapp-testing`** (`.agents/skills/webapp-testing/SKILL.md`) alongside **`verification-before-completion`** (`.agents/skills/verification-before-completion/SKILL.md`) for Desktop (`1440x900`) and Mobile (`390x844`) verification before claiming completion.
- **Pre-Push & Production Deployments**: Always consult **`deploy-to-vercel`** (`.agents/skills/deploy-to-vercel/SKILL.md`) before pushing changes to GitHub `main` so Vercel builds, routing, and serverless constraints stay clean.
- **Planning & Design Alignment**: Use **`grill-me`** (`.agents/skills/grill-me/SKILL.md`) to resolve open design decisions and **`writing-plans`** (`.agents/skills/writing-plans/SKILL.md`) to map complex feature plans before implementation.
