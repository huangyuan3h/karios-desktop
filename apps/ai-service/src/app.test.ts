import { describe, expect, it } from 'vitest';
import { app } from './app.js';

describe('app health check', () => {
  it('GET /healthz returns ok', async () => {
    const res = await app.request('/healthz');
    expect(res.status).toBe(200);
    const json = await res.json();
    expect(json).toEqual({ ok: true });
  });
});

describe('app error handling', () => {
  it('returns 404 for unknown routes', async () => {
    const res = await app.request('/unknown-route');
    expect(res.status).toBe(404);
  });
});

const ALLOWED_ORIGINS = [
  'http://localhost:1420',
  'http://127.0.0.1:4311',
  'tauri://localhost',
  'karios-desktop://localhost',
  'https://karios.it-t.xyz',
  'https://agent.it-t.xyz',
];

describe('CORS origin allowlist', () => {
  it.each(ALLOWED_ORIGINS)('allows %s', async (origin) => {
    const res = await app.request('/healthz', { headers: { Origin: origin } });
    expect(res.status).toBe(200);
    expect(res.headers.get('access-control-allow-origin')).toBe(origin);
  });

  it.each([
    'https://evil.example',
    'https://karios.it-t.xyz.evil.com',
    'http://localhost.evil.com',
    'http://karios.it-t.xyz',
  ])('does not allow %s', async (origin) => {
    const res = await app.request('/healthz', { headers: { Origin: origin } });
    expect(res.status).toBe(200);
    expect(res.headers.get('access-control-allow-origin')).toBeNull();
  });

  it('honors KARIOS_ALLOWED_ORIGINS', async () => {
    const prev = process.env.KARIOS_ALLOWED_ORIGINS;
    process.env.KARIOS_ALLOWED_ORIGINS =
      'https://custom.example.com, https://second.example.com:8443';
    try {
      const custom = await app.request('/healthz', {
        headers: { Origin: 'https://custom.example.com' },
      });
      expect(custom.headers.get('access-control-allow-origin')).toBe(
        'https://custom.example.com',
      );
      const second = await app.request('/healthz', {
        headers: { Origin: 'https://second.example.com:8443' },
      });
      expect(second.headers.get('access-control-allow-origin')).toBe(
        'https://second.example.com:8443',
      );
      const spoof = await app.request('/healthz', {
        headers: { Origin: 'https://custom.example.com.evil.com' },
      });
      expect(spoof.headers.get('access-control-allow-origin')).toBeNull();
    } finally {
      if (prev === undefined) {
        delete process.env.KARIOS_ALLOWED_ORIGINS;
      } else {
        process.env.KARIOS_ALLOWED_ORIGINS = prev;
      }
    }
  });
});

describe('mutating request origin guard', () => {
  it('rejects a mutating request from a disallowed origin with 403', async () => {
    const res = await app.request('/config/profiles', {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        Origin: 'https://evil.example',
      },
      body: JSON.stringify({}),
    });
    expect(res.status).toBe(403);
  });

  it('passes through a mutating request without an Origin header', async () => {
    const res = await app.request('/config/profiles', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({}),
    });
    expect(res.status).toBe(400);
  });

  it.each(ALLOWED_ORIGINS)('allows a mutating request from %s', async (origin) => {
    const res = await app.request('/config/profiles', {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        Origin: origin,
      },
      body: JSON.stringify({}),
    });
    expect(res.status).toBe(400);
  });

  it('keeps GET requests readable with a disallowed origin', async () => {
    const res = await app.request('/healthz', {
      headers: { Origin: 'https://evil.example' },
    });
    expect(res.status).toBe(200);
  });
});

describe('report routes', () => {
  it('POST /report/investment-daily returns 400 for invalid body', async () => {
    const res = await app.request('/report/investment-daily', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({}),
    });
    expect(res.status).toBe(400);
  });
});
