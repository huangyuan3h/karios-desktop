import { render, screen } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { SystemEventsPanel } from './SystemEventsPanel';

const { fetchSystemEvents, resolveSystemEvent } = vi.hoisted(() => ({
  fetchSystemEvents: vi.fn(),
  resolveSystemEvent: vi.fn(),
}));
vi.mock('@/lib/queries/systemEvents', () => ({ fetchSystemEvents, resolveSystemEvent }));

function renderPanel() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={qc}>
      <SystemEventsPanel />
    </QueryClientProvider>,
  );
}

describe('SystemEventsPanel', () => {
  beforeEach(() => {
    fetchSystemEvents.mockReset();
    resolveSystemEvent.mockReset();
  });

  it('renders an explicit error state instead of claiming the system is clean', async () => {
    fetchSystemEvents.mockRejectedValue(new Error('system events failed: 503'));
    renderPanel();
    expect(await screen.findByText(/系统事件加载失败/)).toBeDefined();
    expect(screen.getByText(/system events failed: 503/)).toBeDefined();
    expect(screen.queryByText(/系统干净/)).toBeNull();
  });

  it('renders the clean state only after a successful empty response', async () => {
    fetchSystemEvents.mockResolvedValue([]);
    renderPanel();
    expect(await screen.findByText(/暂无未处理事件 — 系统干净/)).toBeDefined();
  });
});
