import { httpServerHandler } from 'cloudflare:node';
import http from 'node:http';
import app from './server.js';
http.createServer(app).listen(8080);
const handler = httpServerHandler({ port: 8080 });
export default { async fetch(request, env, ctx) { for (const k of ['FUBU_ACCESS_GATE','FUBU_ADMIN_KEY','FUBU_ACCESS_SECRET','FUBU_INVITE_CODES','FUBU_REVOKED_CODES','UPSTASH_REDIS_REST_URL','UPSTASH_REDIS_REST_TOKEN','SENTRY_DSN','POSTHOG_KEY','POSTHOG_HOST','RESEND_API_KEY','RESEND_FROM']) if (env[k]) process.env[k] = env[k]; if (env.FUBU_KV) globalThis.__FUBU_KV__ = env.FUBU_KV; const u = new URL(request.url); if (!u.pathname.startsWith('/api/')) { const r = await env.ASSETS.fetch(request); const h = new Headers(r.headers); h.set('X-Frame-Options','SAMEORIGIN'); return new Response(r.body, { status: r.status, headers: h }); } return handler.fetch(request, env, ctx); } };

