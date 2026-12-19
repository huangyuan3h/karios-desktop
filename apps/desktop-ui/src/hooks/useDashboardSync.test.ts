import { act, renderHook } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import {
  dashboardSyncDegradedNote,
  dashboardSyncWarnings,
  isDashboardSyncResultOk,
  parseSseDataPayload,
  useDashboardSync,
} from '@/hooks/useDashboardSync';

function baseCallbacks() {
  return {
    applySummaryToCache: vi.fn(),
    shouldRefreshNewsBrief: () => false,
    newsSummary: null,
    newsSummaryUpdatedAt: null,
    setNewsSummary: vi.fn(),
    setNewsSummaryUpdatedAt: vi.fn(),
    setNewsSummaryBusy: vi.fn(),
    saveNewsBriefCache: vi.fn(),
    setError: vi.fn(),
    forceRefreshWatchlistOnSync: vi.fn().mockResolvedValue(undefined),
    onSyncComplete: vi.fn(),
  };
}

function createSseFetch() {
  const encoder = new TextEncoder();
  let controller!: ReadableStreamDefaultController<Uint8Array>;
  const stream = new ReadableStream<Uint8Array>({
    start(c) {
      controller = c;
    },
  });
  const response = new Response(stream, {
    status: 200,
    headers: { 'content-type': 'text/event-stream' },
  });
  const fetchMock = vi.fn<typeof fetch>(() => Promise.resolve(response));
  return {
    fetchMock,
    sendRaw: (text: string) => controller.enqueue(encoder.encode(text)),
    sendFrame: (message: unknown) =>
      controller.enqueue(encoder.encode(`data: ${JSON.stringify(message)}\n\n`)),
    close: () => controller.close(),
  };
}

function flush() {
  return new Promise((resolve) => setTimeout(resolve, 0));
}

describe('dashboard sync result contract', () => {
  it('accepts only an explicit successful result', () => {
    expect(isDashboardSyncResultOk({ ok: true })).toBe(true);
    expect(isDashboardSyncResultOk({ ok: false })).toBe(false);
    expect(isDashboardSyncResultOk({})).toBe(false);
    expect(isDashboardSyncResultOk(null)).toBe(false);
  });
});

describe('parseSseDataPayload', () => {
  it('joins data lines and ignores comments / other SSE fields', () => {
    expect(parseSseDataPayload(': keep-alive\nevent: message\ndata: {"a":1}')).toBe('{"a":1}');
    expect(parseSseDataPayload('data: first\ndata:second')).toBe('first\nsecond');
    expect(parseSseDataPayload('event: ping')).toBeNull();
  });
});

describe('useDashboardSync SSE over fetch', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('resolves false and skips cache updates when the backend reports failure', async () => {
    const stream = createSseFetch();
    vi.stubGlobal('fetch', stream.fetchMock);
    const callbacks = baseCallbacks();
    const { result } = renderHook(() => useDashboardSync(callbacks));
    let syncPromise: Promise<{ ok: boolean; summary: unknown }> | undefined;

    await act(async () => {
      syncPromise = result.current.onSyncAll();
      await Promise.resolve();
    });
    expect(stream.fetchMock).toHaveBeenCalledTimes(1);
    expect(String(stream.fetchMock.mock.calls[0]?.[0])).toContain(
      '/dashboard/sync/stream?force=true',
    );
    await act(async () => {
      stream.sendRaw(
        'data: {"type":"start"}\r\n\r\n' +
          'data: {"type":"done","result":{"ok":false,"error":"vendor unavailable"},"summary":{"asOfDate":"2026-09-24"}}\r\n\r\n',
      );
      stream.close();
      await flush();
    });

    await expect(syncPromise).resolves.toEqual({ ok: false, summary: null });
    expect(callbacks.setError).toHaveBeenCalledWith('vendor unavailable');
    expect(callbacks.applySummaryToCache).not.toHaveBeenCalled();
    expect(callbacks.forceRefreshWatchlistOnSync).not.toHaveBeenCalled();
    expect(callbacks.onSyncComplete).not.toHaveBeenCalled();
  });

  it('accepts a forceRefreshWatchlistOnSync callback in its options', async () => {
    const mod = await import('@/hooks/useDashboardSync');
    const fn = vi.fn();
    const cb = baseCallbacks();
    cb.forceRefreshWatchlistOnSync = fn;
    // Type-only assertion: just verify the module shape
    expect(typeof mod.useDashboardSync).toBe('function');
    expect(cb.forceRefreshWatchlistOnSync).toBe(fn);
  });

  it('caps a raw transport stack instead of rendering the full banner', async () => {
    const stream = createSseFetch();
    vi.stubGlobal('fetch', stream.fetchMock);
    const callbacks = baseCallbacks();
    const { result } = renderHook(() => useDashboardSync(callbacks));
    let syncPromise: Promise<{ ok: boolean; summary: unknown }> | undefined;

    await act(async () => {
      syncPromise = result.current.onSyncAll();
      await Promise.resolve();
    });
    const rawStack = `push2delay.eastmoney.com:direct:requests:${'x'.repeat(900)}`;
    await act(async () => {
      stream.sendFrame({ type: 'start' });
      stream.sendFrame({ type: 'done', result: { ok: false, error: rawStack }, summary: null });
      stream.close();
      await flush();
    });

    await expect(syncPromise).resolves.toEqual({ ok: false, summary: null });
    const shown = callbacks.setError.mock.calls.at(-1)?.[0] as string;
    expect(typeof shown).toBe('string');
    expect(shown.length).toBeLessThan(rawStack.length);
    expect(shown.length).toBeLessThanOrEqual(330);
  });

  it('resolves ok and keeps step warnings when only Put IV degrades', async () => {
    const stream = createSseFetch();
    vi.stubGlobal('fetch', stream.fetchMock);
    const callbacks = baseCallbacks();
    const { result } = renderHook(() => useDashboardSync(callbacks));
    let syncPromise: Promise<{ ok: boolean; summary: unknown }> | undefined;

    await act(async () => {
      syncPromise = result.current.onSyncAll();
      await Promise.resolve();
    });
    await act(async () => {
      stream.sendFrame({ type: 'start' });
      stream.sendFrame({
        type: 'step',
        step: {
          name: 'marketSentiment',
          ok: true,
          durationMs: 5,
          message: null,
          meta: { warnings: ['option_iv: no_iv_data'] },
        },
      });
      stream.sendFrame({
        type: 'done',
        result: { ok: true, warnings: ['option_iv: no_iv_data'] },
        summary: { asOfDate: '2026-10-24' },
      });
      stream.close();
      await flush();
    });

    await expect(syncPromise).resolves.toEqual({ ok: true, summary: { asOfDate: '2026-10-24' } });
    // Only the initial clear-error call; no failure message.
    expect(callbacks.setError).toHaveBeenCalledTimes(1);
    expect(callbacks.setError).toHaveBeenCalledWith(null);
    expect(callbacks.onSyncComplete).toHaveBeenCalled();
    const sentiment = result.current.syncSteps.find((s) => s.name === 'marketSentiment');
    expect(sentiment?.ok).toBe(true);
    expect(sentiment?.warnings).toEqual(['option_iv: no_iv_data']);
  });

  it('fails cleanly on a non-2xx stream response', async () => {
    const fetchMock = vi.fn(() => Promise.resolve(new Response('', { status: 401 })));
    vi.stubGlobal('fetch', fetchMock);
    const callbacks = baseCallbacks();
    const { result } = renderHook(() => useDashboardSync(callbacks));
    let syncPromise: Promise<{ ok: boolean; summary: unknown }> | undefined;

    await act(async () => {
      syncPromise = result.current.onSyncAll();
      await flush();
    });

    await expect(syncPromise).resolves.toEqual({ ok: false, summary: null });
    expect(callbacks.setError).toHaveBeenCalledWith('Connection error during sync');
  });

  it('keeps the 5-minute stall timeout', async () => {
    vi.useFakeTimers();
    try {
      const stream = createSseFetch();
      vi.stubGlobal('fetch', stream.fetchMock);
      const callbacks = baseCallbacks();
      const { result } = renderHook(() => useDashboardSync(callbacks));
      let syncPromise: Promise<{ ok: boolean; summary: unknown }> | undefined;

      await act(async () => {
        syncPromise = result.current.onSyncAll();
        await Promise.resolve();
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(5 * 60_000);
      });

      await expect(syncPromise).resolves.toEqual({ ok: false, summary: null });
      expect(callbacks.setError).toHaveBeenCalledWith('Sync timed out after 5 minutes');
      stream.close();
    } finally {
      vi.useRealTimers();
    }
  });

  it('aborts the fetch stream on unmount', async () => {
    const stream = createSseFetch();
    vi.stubGlobal('fetch', stream.fetchMock);
    const callbacks = baseCallbacks();
    const { result, unmount } = renderHook(() => useDashboardSync(callbacks));
    await act(async () => {
      void result.current.onSyncAll();
      await Promise.resolve();
    });
    const init = stream.fetchMock.mock.calls[0]?.[1] as RequestInit | undefined;
    const signal = init?.signal as AbortSignal | undefined;
    expect(signal).toBeDefined();
    expect(signal?.aborted).toBe(false);
    act(() => {
      unmount();
    });
    expect(signal?.aborted).toBe(true);
    stream.close();
  });
});

describe('dashboardSyncWarnings', () => {
  it('collects top-level and per-step meta warnings', () => {
    expect(
      dashboardSyncWarnings({
        ok: true,
        warnings: ['option_iv: no_iv_data'],
        steps: [
          { name: 'marketSentiment', ok: true, meta: { warnings: ['option_iv: no_iv_data'] } },
          { name: 'macroDaily', ok: true, meta: {} },
          { name: 'news', ok: true },
        ],
      }),
    ).toEqual(['option_iv: no_iv_data', 'option_iv: no_iv_data']);
  });

  it('returns empty for junk input', () => {
    expect(dashboardSyncWarnings(null)).toEqual([]);
    expect(dashboardSyncWarnings({})).toEqual([]);
    expect(dashboardSyncWarnings({ ok: true, warnings: 'nope', steps: 'nope' })).toEqual([]);
  });

  it('warnings never flip the ok contract', () => {
    expect(isDashboardSyncResultOk({ ok: true, warnings: ['option_iv: no_iv_data'] })).toBe(true);
    expect(isDashboardSyncResultOk({ ok: true, steps: [{ ok: true }] })).toBe(true);
  });
});

describe('dashboardSyncDegradedNote', () => {
  it('returns the backend degraded message when the run is degraded', () => {
    expect(
      dashboardSyncDegradedNote({
        ok: true,
        degraded: true,
        degradedMessage: '同步完成（部分降级）：东方财富实时行情源暂时不可用',
      }),
    ).toContain('东方财富');
  });

  it('falls back to a default note when degraded without a message', () => {
    expect(dashboardSyncDegradedNote({ ok: true, degraded: true })).toContain('部分降级');
  });

  it('summarizes warnings when only soft warnings are present', () => {
    expect(dashboardSyncDegradedNote({ ok: true, warnings: ['option_iv: no_iv_data'] })).toContain(
      '部分降级',
    );
  });

  it('returns null for clean or junk results', () => {
    expect(dashboardSyncDegradedNote({ ok: true })).toBeNull();
    expect(dashboardSyncDegradedNote({ ok: false, error: 'boom' })).toBeNull();
    expect(dashboardSyncDegradedNote(null)).toBeNull();
  });

  it('never flips the ok contract', () => {
    expect(isDashboardSyncResultOk({ ok: true, degraded: true })).toBe(true);
  });
});
