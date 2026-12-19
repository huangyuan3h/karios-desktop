import { act, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import {
  AUTOMATION_POLL_MS,
  AUTOMATION_WINDOW_RECHECK_MS,
  automationPendingQueryKey,
  automationPendingQueryOptions,
  useAutomationPollWindow,
} from './automation';

vi.mock('@/lib/watchlist-automation', () => ({
  fetchAutomationPending: vi.fn(),
  fetchAutomationLatest: vi.fn(),
  isAutomationPollWindow: vi.fn(() => true),
}));

import { isAutomationPollWindow } from '@/lib/watchlist-automation';

describe('automationPendingQueryKey', () => {
  it('returns stable pending key', () => {
    expect(automationPendingQueryKey()).toEqual(['watchlist', 'automation', 'pending']);
  });
});

describe('automationPendingQueryOptions', () => {
  it('uses stable query key and poll interval staleTime', () => {
    const options = automationPendingQueryOptions();
    expect(options.queryKey).toEqual(automationPendingQueryKey());
    expect(options.staleTime).toBe(AUTOMATION_POLL_MS);
    expect(typeof options.queryFn).toBe('function');
  });
});

describe('useAutomationPollWindow', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    vi.mocked(isAutomationPollWindow).mockReturnValue(false);
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.clearAllMocks();
  });

  it('re-evaluates the poll window periodically without a reload', async () => {
    const { result } = renderHook(() => useAutomationPollWindow());
    expect(result.current).toBe(false);
    vi.mocked(isAutomationPollWindow).mockReturnValue(true);
    await act(async () => {
      vi.advanceTimersByTime(AUTOMATION_WINDOW_RECHECK_MS);
    });
    expect(result.current).toBe(true);
  });
});
