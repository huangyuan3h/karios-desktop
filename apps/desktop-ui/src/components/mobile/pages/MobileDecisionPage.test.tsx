import { render, screen, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { MobileDecisionPage } from './MobileDecisionPage';

const decisionMocks = vi.hoisted(() => ({
  createDecisionSession: vi.fn(),
  fetchDecisionMessages: vi.fn(),
  appendDecisionMessage: vi.fn(),
}));
vi.mock('@/lib/queries/decision', () => ({
  createDecisionSession: decisionMocks.createDecisionSession,
  fetchDecisionMessages: decisionMocks.fetchDecisionMessages,
  appendDecisionMessage: decisionMocks.appendDecisionMessage,
  decisionMessagesQueryKey: (id: number) => ['decision', 'messages', id],
}));

function renderPage() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={qc}>
      <MobileDecisionPage />
    </QueryClientProvider>,
  );
}

describe('MobileDecisionPage', () => {
  beforeEach(() => {
    window.localStorage.clear();
    decisionMocks.createDecisionSession.mockReset();
    decisionMocks.fetchDecisionMessages.mockReset();
    decisionMocks.appendDecisionMessage.mockReset();
    decisionMocks.createDecisionSession.mockResolvedValue({
      id: 42,
      title: '决策主线程',
      modelProfile: null,
      systemPrompt: null,
      createdAt: '',
      lastActiveAt: '',
      messageCount: 0,
    });
    decisionMocks.fetchDecisionMessages.mockResolvedValue([]);
  });

  it('auto-creates and persists a thread when none exists in localStorage', async () => {
    renderPage();
    await waitFor(() =>
      expect(decisionMocks.createDecisionSession).toHaveBeenCalledWith({ title: '决策主线程' }),
    );
    await waitFor(() => expect(window.localStorage.getItem('karios.decision.threadId')).toBe('42'));
    expect(await screen.findByText(/点上方快捷问题/)).toBeDefined();
  });

  it('reuses an existing thread without creating a new session', async () => {
    window.localStorage.setItem('karios.decision.threadId', '7');
    renderPage();
    await waitFor(() => expect(decisionMocks.fetchDecisionMessages).toHaveBeenCalledWith(7));
    expect(decisionMocks.createDecisionSession).not.toHaveBeenCalled();
  });
});
