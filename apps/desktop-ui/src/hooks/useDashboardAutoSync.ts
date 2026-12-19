'use client';

import * as React from 'react';

import { isShanghaiSyncWindow } from '@/lib/market-hours';
import { dashboardAutoSyncIntervalMs } from '@/lib/queries/intervals';

export const DASHBOARD_WINDOW_RECHECK_MS = 60_000;

export type DashboardAutoSyncOptions = {
  /** Heavy sync entry (e.g. useDashboardSync.onSyncAll). Never called overlapping. */
  onSync: () => Promise<unknown>;
  /** When true the current tick is skipped (sync already running). */
  busy: boolean;
  /** Master switch, default true. */
  enabled?: boolean;
};

/**
 * While the Dashboard page is mounted and the Shanghai sync/quote window is
 * open, run the dashboard data sync on a timer — no human click needed.
 *
 * - Trading hours: 90s · after-hours quote window (until 20:00): 3min.
 * - Off-hours: no timer at all (no spam).
 * - Mounting inside the window triggers one catch-up sync shortly after mount.
 * - Never overlaps: ticks while `busy` are skipped.
 */
export function useDashboardAutoSync({ onSync, busy, enabled = true }: DashboardAutoSyncOptions) {
  const onSyncRef = React.useRef(onSync);
  const busyRef = React.useRef(busy);
  React.useEffect(() => {
    onSyncRef.current = onSync;
  });
  React.useEffect(() => {
    busyRef.current = busy;
  });

  const [lastAutoSyncAt, setLastAutoSyncAt] = React.useState<string | null>(null);

  React.useEffect(() => {
    if (!enabled) return;

    let disposed = false;
    let active = false;
    let period: number | false = false;
    let kickoffTimer: number | null = null;
    let syncTimer: number | null = null;

    const clearSyncTimers = () => {
      if (kickoffTimer !== null) {
        window.clearTimeout(kickoffTimer);
        kickoffTimer = null;
      }
      if (syncTimer !== null) {
        window.clearInterval(syncTimer);
        syncTimer = null;
      }
    };

    const runOnce = () => {
      if (disposed || busyRef.current) return;
      if (!isShanghaiSyncWindow()) return;
      void Promise.resolve()
        .then(() => onSyncRef.current())
        .then(
          () => {
            if (!disposed) setLastAutoSyncAt(new Date().toISOString());
          },
          () => {
            if (!disposed) setLastAutoSyncAt(new Date().toISOString());
          },
        );
    };

    /**
     * Re-evaluate the Shanghai sync/quote window and (re)arm timers. A tab
     * opened before 09:30 or 17:30 picks up the window once it opens without
     * requiring a page reload.
     */
    const evaluateWindow = () => {
      const open = Boolean(isShanghaiSyncWindow());
      const nextPeriod = open ? dashboardAutoSyncIntervalMs() : false;
      if (!open || nextPeriod === false) {
        if (active) {
          active = false;
          period = false;
          clearSyncTimers();
        }
        return;
      }
      if (!active) {
        active = true;
        period = nextPeriod;
        // Catch-up shortly after entering the window so opening #/dashboard
        // in-window syncs without clicking (lets first paint finish first).
        kickoffTimer = window.setTimeout(runOnce, 2000);
        syncTimer = window.setInterval(runOnce, nextPeriod);
        return;
      }
      if (nextPeriod !== period) {
        period = nextPeriod;
        if (syncTimer !== null) window.clearInterval(syncTimer);
        syncTimer = window.setInterval(runOnce, nextPeriod);
      }
    };

    evaluateWindow();
    const windowTimer = window.setInterval(evaluateWindow, DASHBOARD_WINDOW_RECHECK_MS);
    return () => {
      disposed = true;
      clearSyncTimers();
      window.clearInterval(windowTimer);
    };
  }, [enabled]);

  return { lastAutoSyncAt };
}
