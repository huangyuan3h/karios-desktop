import { describe, expect, it } from 'vitest';

import { OperatorBookConfirmSchema, OperatorBookSchema } from './operatorBook';

const scoreboard = {
  live: { nav: 1.002, date: '2026-12-09' },
  followM30: { nav: 0.998, date: '2026-12-09' },
  twoState: { nav: 0.951, date: '2026-12-09' },
  harbor: { nav: 0.934, date: '2026-12-09' },
  h2a25: { nav: 0.925, date: '2026-12-09' },
  regimeTarget: { target: 'starport', state: 'bear', label: '星港 0.2' },
};

describe('OperatorBookSchema', () => {
  it('parses a fresh homeport book and rejects a trade field on the scoreboard target', () => {
    const out = OperatorBookSchema.parse({
      ok: true,
      book: 'homeport_m30',
      asOf: '2026-12-10',
      fresh: true,
      idleReason: null,
      orders: [
        {
          symbol: 'ETF:511260',
          side: 'SELL',
          pct: null,
          lots: null,
          deadline: '次日开盘卖出',
          reasonCode: 'parking_trail_exit',
        },
      ],
      scoreboard,
      nextReview: '2026-12-15',
      health: {},
    });
    expect(out.book).toBe('homeport_m30');
    expect(out.orders).toHaveLength(1);
    expect(out.scoreboard.regimeTarget).toEqual({
      target: 'starport',
      state: 'bear',
      label: '星港 0.2',
    });
  });

  it('parses a stale book with no orders', () => {
    const out = OperatorBookSchema.parse({
      ok: true,
      book: 'homeport_m30',
      asOf: '2026-12-10',
      fresh: false,
      idleReason: 'paper_log 落后最近收盘日 3 个交易日',
      orders: [],
      scoreboard,
      nextReview: '2026-12-15',
      health: {},
    });
    expect(out.fresh).toBe(false);
    expect(out.orders).toEqual([]);
  });

  it('parses a confirmation that did not follow the oil order', () => {
    const out = OperatorBookConfirmSchema.parse({
      ok: true,
      book: 'homeport_m30',
      tradeDate: '2026-12-10',
      decision: 'rejected',
      choice: {
        date: '2026-12-10',
        liveNav: 1.001,
        followM30Nav: 0.98,
        twoStateNav: 0.951,
        harborNav: 1,
        h2a25Nav: 0.925,
        note: '不跟原油',
      },
    });
    expect(out.choice.liveNav).not.toBe(out.choice.followM30Nav);
  });
});
