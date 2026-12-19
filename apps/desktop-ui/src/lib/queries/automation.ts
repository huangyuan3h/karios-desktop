'use client';

import * as React from 'react';
import { useQuery } from '@tanstack/react-query';

import {
  fetchAutomationLatest,
  fetchAutomationPending,
  isAutomationPollWindow,
} from '@/lib/watchlist-automation';

export const AUTOMATION_POLL_MS = 60_000;
export const AUTOMATION_WINDOW_RECHECK_MS = 60_000;

/** Live-updating after-hours poll window so a tab opened early starts polling at 17:30. */
export function useAutomationPollWindow(): boolean {
  const [open, setOpen] = React.useState(() => isAutomationPollWindow());
  React.useEffect(() => {
    const check = () => setOpen(isAutomationPollWindow());
    check();
    const timer = window.setInterval(check, AUTOMATION_WINDOW_RECHECK_MS);
    return () => window.clearInterval(timer);
  }, []);
  return open;
}

export function automationPendingQueryKey() {
  return ['watchlist', 'automation', 'pending'] as const;
}

export function automationPendingQueryOptions() {
  return {
    queryKey: automationPendingQueryKey(),
    queryFn: () => fetchAutomationPending(),
    staleTime: AUTOMATION_POLL_MS,
  };
}

export function useAutomationPendingQuery() {
  const windowOpen = useAutomationPollWindow();
  return useQuery({
    ...automationPendingQueryOptions(),
    enabled: windowOpen,
    refetchInterval: windowOpen ? AUTOMATION_POLL_MS : false,
    refetchIntervalInBackground: false,
  });
}

export function automationLatestQueryKey() {
  return ['watchlist', 'automation', 'latest'] as const;
}

/**
 * OPT-209: the backend auto-applies pool runs, so the client watches the latest
 * *applied* run and refreshes the registry when a new one lands.
 */
export function useAutomationLatestQuery() {
  const windowOpen = useAutomationPollWindow();
  return useQuery({
    queryKey: automationLatestQueryKey(),
    queryFn: () => fetchAutomationLatest(),
    staleTime: AUTOMATION_POLL_MS,
    enabled: windowOpen,
    refetchInterval: windowOpen ? AUTOMATION_POLL_MS : false,
    refetchIntervalInBackground: false,
  });
}
