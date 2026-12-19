import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { MobileNewsPage } from './MobileNewsPage';

const { apiPatchJson, apiPostJson } = vi.hoisted(() => ({
  apiPatchJson: vi.fn(),
  apiPostJson: vi.fn(),
}));
vi.mock('@/lib/api/client', () => ({ apiPatchJson, apiPostJson }));

const newsMocks = vi.hoisted(() => ({
  invalidateNewsPageQueries: vi.fn(),
}));
vi.mock('@/lib/queries/news', () => ({
  useNewsItemsQuery: () => ({
    data: {
      items: [
        {
          id: 'n1',
          title: '重要新闻标题',
          link: 'https://example.com/n1',
          summary: null,
          publishedAt: new Date().toISOString(),
          isRead: false,
          isImportant: false,
        },
      ],
    },
    isLoading: false,
  }),
  invalidateNewsPageQueries: newsMocks.invalidateNewsPageQueries,
}));

function renderPage() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={qc}>
      <MobileNewsPage />
    </QueryClientProvider>,
  );
}

describe('MobileNewsPage', () => {
  beforeEach(() => {
    apiPatchJson.mockReset();
    apiPostJson.mockReset();
    apiPostJson.mockResolvedValue({ updated: true });
    newsMocks.invalidateNewsPageQueries.mockReset();
  });

  it('marks important news with POST to match the backend route', async () => {
    renderPage();
    fireEvent.click(screen.getByRole('button', { name: '标记重要' }));
    await waitFor(() =>
      expect(apiPostJson).toHaveBeenCalledWith('/api/news/items/n1/important', { important: true }),
    );
    expect(apiPatchJson).not.toHaveBeenCalled();
  });
});
