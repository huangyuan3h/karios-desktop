'use client';

import { DATA_SYNC_BASE_URL } from '@/lib/endpoints';

export type SystemEvent = {
  id: number;
  eventType: string;
  severity: 'high' | 'low';
  title: string;
  detail: string;
  payload: Record<string, unknown>;
  dedupeKey: string;
  resolved: boolean;
  createdAt: string;
};

export async function fetchSystemEvents(limit = 50): Promise<SystemEvent[]> {
  const r = await fetch(`${DATA_SYNC_BASE_URL}/api/health/system-events?limit=${limit}`, {
    cache: 'no-store',
  });
  if (!r.ok) {
    const txt = await r.text().catch(() => '');
    throw new Error(
      `system events failed: ${r.status} ${r.statusText}${txt ? `: ${txt}` : ''}`.trim(),
    );
  }
  const j = await r.json();
  return (j.events ?? []) as SystemEvent[];
}

export async function resolveSystemEvent(id: number): Promise<boolean> {
  const r = await fetch(`${DATA_SYNC_BASE_URL}/api/health/system-events/${id}/resolve`, {
    method: 'POST',
  });
  return r.ok;
}
