import { render, screen } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { MobileWebhookPage } from './MobileWebhookPage';

const { apiDeleteJson, apiGetJson, apiPostJson } = vi.hoisted(() => ({
  apiDeleteJson: vi.fn(),
  apiGetJson: vi.fn(),
  apiPostJson: vi.fn(),
}));
vi.mock('@/lib/api/client', () => ({ apiDeleteJson, apiGetJson, apiPostJson }));

const SUB = {
  id: 1,
  url: 'https://hook.example.com/karios',
  secret: 'abc',
  eventTypes: ['job_failed'],
  enabled: true,
  createdAt: '2026-12-01T00:00:00Z',
};

function renderPage() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={qc}>
      <MobileWebhookPage />
    </QueryClientProvider>,
  );
}

describe('MobileWebhookPage', () => {
  beforeEach(() => {
    apiDeleteJson.mockReset();
    apiGetJson.mockReset();
    apiPostJson.mockReset();
  });

  it('reads the backend { ok, items } contract', async () => {
    apiGetJson.mockResolvedValue({ ok: true, items: [SUB] });
    renderPage();
    expect(await screen.findByText(SUB.url)).toBeDefined();
    expect(screen.getByText(/cron 失败/)).toBeDefined();
  });

  it('falls back to legacy { subscriptions } payloads', async () => {
    apiGetJson.mockResolvedValue({ subscriptions: [SUB] });
    renderPage();
    expect(await screen.findByText(SUB.url)).toBeDefined();
  });
});
