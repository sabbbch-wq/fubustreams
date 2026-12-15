import { httpServerHandler } from 'cloudflare:node';
import app from './server.js';
const handler = httpServerHandler(app);
export default { async fetch(request, env, ctx) { for (const k of ['FUBU_ACCESS_GATE','FUBU_ADMIN_KEY','FUBU_ACCESS_SECRET','FUBU_INVITE_CODES','FUBU_REVOKED_CODES']) if (env[k]) process.env[k] = env[k]; if (env.FUBU_KV) globalThis.__FUBU_KV__ = env.FUBU_KV; const u = new URL(request.url); if (!u.pathname.startsWith('/api/')) { const r = await env.ASSETS.fetch(request); const h = new Headers(r.headers); h.set('X-Frame-Options','SAMEORIGIN'); return new Response(r.body, { status: r.status, headers: h }); } return handler.fetch(request, env, ctx); } };
