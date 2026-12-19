import { cors } from 'hono/cors';
import { Hono } from 'hono';

import { configRoutes } from './routes/config.js';
import { strategyRoutes } from './routes/strategy.js';
import { leaderRoutes } from './routes/leader.js';
import { mainlineRoutes } from './routes/mainline.js';
import { quantRoutes } from './routes/quant.js';
import { titleRoutes } from './routes/title.js';
import { brokerRoutes } from './routes/broker.js';
import { newsRoutes } from './routes/news.js';
import { reportRoutes } from './routes/report.js';
import { chatRoutes } from './routes/chat.js';
import { decisionRoutes } from './routes/decision.js';
import { weeklyPlanRoutes } from './routes/weekly_plan.js';
import { alphaRadarRoutes } from './routes/alpha_radar.js';
import { openaiCompatRoutes } from './routes/openai_compat.js';

const ALLOWED_SCHEMES = new Set(['http', 'https', 'tauri', 'karios-desktop']);
const LOCAL_HOSTS = new Set(['localhost', '127.0.0.1', '[::1]', '::1']);
const DEFAULT_ALLOWED_PUBLIC_ORIGINS = [
  'https://karios.it-t.xyz',
  'https://agent.it-t.xyz',
];
const MUTATING_METHODS = new Set(['POST', 'PUT', 'PATCH', 'DELETE']);

function normalizeOrigin(origin: string): string | null {
  const candidate = origin.trim();
  if (!candidate) return null;
  let parsed: URL;
  try {
    parsed = new URL(candidate);
  } catch {
    return null;
  }
  const scheme = parsed.protocol.replace(/:$/, '').toLowerCase();
  if (!ALLOWED_SCHEMES.has(scheme) || !parsed.hostname) return null;
  if (parsed.username || parsed.password) return null;
  if (parsed.pathname !== '' && parsed.pathname !== '/') return null;
  if (parsed.search || parsed.hash) return null;
  const host = parsed.hostname.toLowerCase();
  const port = parsed.port ? Number(parsed.port) : null;
  const defaultPort = scheme === 'http' ? 80 : scheme === 'https' ? 443 : null;
  if (port !== null && port === defaultPort) {
    return `${scheme}://${host}`;
  }
  return port !== null ? `${scheme}://${host}:${port}` : `${scheme}://${host}`;
}

function allowedPublicOrigins(): Set<string> {
  const raw = process.env.KARIOS_ALLOWED_ORIGINS;
  if (raw === undefined) {
    return new Set(DEFAULT_ALLOWED_PUBLIC_ORIGINS);
  }
  const origins = new Set<string>();
  for (const item of raw.split(',')) {
    const normalized = normalizeOrigin(item);
    if (
      normalized !== null &&
      (normalized.startsWith('http://') || normalized.startsWith('https://'))
    ) {
      origins.add(normalized);
    }
  }
  return origins;
}

function isLocalOrigin(origin: string): boolean {
  const normalized = normalizeOrigin(origin);
  if (normalized === null) return false;
  const parsed = new URL(normalized);
  const scheme = parsed.protocol.replace(/:$/, '').toLowerCase();
  if (scheme === 'tauri' || scheme === 'karios-desktop') return true;
  if (scheme !== 'http' && scheme !== 'https') return false;
  const host = parsed.hostname.toLowerCase().replace(/^\[|\]$/g, '');
  return LOCAL_HOSTS.has(host) || LOCAL_HOSTS.has(`[${host}]`);
}

export function isAllowedOrigin(origin: string): boolean {
  if (isLocalOrigin(origin)) return true;
  const normalized = normalizeOrigin(origin);
  if (normalized === null) return false;
  const scheme = new URL(normalized).protocol.replace(/:$/, '').toLowerCase();
  if (scheme !== 'http' && scheme !== 'https') return false;
  return allowedPublicOrigins().has(normalized);
}

export const app = new Hono();
app.use(
  '*',
  cors({
    origin: (origin) => (origin && isAllowedOrigin(origin) ? origin : null),
  }),
);
// Reject state-changing requests from untrusted origins (same contract as
// data-sync-service's LocalOriginGuardMiddleware). Requests without an Origin
// header (CLI / local server-to-server) pass through.
app.use('*', async (c, next) => {
  if (MUTATING_METHODS.has(c.req.method.toUpperCase())) {
    const origin = c.req.header('origin');
    if (origin && !isAllowedOrigin(origin)) {
      return c.json({ error: 'Non-local origin rejected' }, 403);
    }
  }
  await next();
});

app.onError((err, c) => {
  console.error('AI service error:', err);
  const message = err instanceof Error ? err.message : String(err);
  const stack =
    process.env.NODE_ENV !== 'production' && err instanceof Error ? (err.stack ?? null) : null;
  return c.json({ error: 'Internal server error', message, stack }, 500);
});

app.get('/healthz', (c) => c.json({ ok: true }));

app.route('/config', configRoutes);
app.route('/strategy', strategyRoutes);
app.route('/leader', leaderRoutes);
app.route('/mainline', mainlineRoutes);
app.route('/quant', quantRoutes);
app.route('/title', titleRoutes);
app.route('/extract/broker', brokerRoutes);
app.route('/news', newsRoutes);
app.route('/report', reportRoutes);
app.route('/chat', chatRoutes);
app.route('/decision', decisionRoutes);
app.route('/weekly-plan', weeklyPlanRoutes);
app.route('/alpha-radar', alphaRadarRoutes);
app.route('/v1', openaiCompatRoutes);

export default app;
