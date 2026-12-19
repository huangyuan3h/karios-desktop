import { afterEach, describe, expect, it, vi } from 'vitest';

import { DATA_SYNC_BASE_URL } from '@/lib/endpoints';
import { fetchSystemEvents } from './systemEvents';

describe('fetchSystemEvents', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('uses the tunnel-aware DATA_SYNC_BASE_URL', async () => {
    const fetchMock = vi
      .fn()
      .mockResolvedValue(
        new Response(JSON.stringify({ ok: true, events: [{ id: 1 }] }), { status: 200 }),
      );
    vi.stubGlobal('fetch', fetchMock);
    const events = await fetchSystemEvents(10);
    expect(events).toHaveLength(1);
    expect(fetchMock).toHaveBeenCalledWith(
      `${DATA_SYNC_BASE_URL}/api/health/system-events?limit=10`,
      { cache: 'no-store' },
    );
  });

  it('throws on non-2xx responses instead of returning an empty list', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue(new Response('down', { status: 503, statusText: 'Unavailable' })),
    );
    await expect(fetchSystemEvents()).rejects.toThrow(/503/);
  });
});
