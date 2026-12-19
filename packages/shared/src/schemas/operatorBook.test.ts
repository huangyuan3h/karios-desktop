import { describe, expect, it } from 'vitest';

import { OperatorBookConfirmSchema, OperatorBookSchema } from './operatorBook';

const health = {
  panel1430: {
    ok: true,
    detail: '14:30 面板 2026-12-10 覆盖率 0.8',
    date: '2026-12-10',
    coverage: 0.8,
    minCoverage: 0.2,
  },
  pool: { ok: true, detail: '自选池来自一次已应用且未跳过的运行', skipped: false, applied: true },
  parking: { ok: true, detail: '停车镜像已对齐', aligned: true },
  paperLog: { ok: true, detail: 'paper_log 最后 2026-12-10', date: '2026-12-10' },
};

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
      health,
      extraHint: 'ignored by older readers',
    });
    expect(out.book).toBe('homeport_m30');
    expect(out.orders).toHaveLength(1);
    expect(out.scoreboard.regimeTarget).toEqual({
      target: 'starport',
      state: 'bear',
      label: '星港 0.2',
    });
  });

  it('parses M30 leg/px fields and still accepts legacy orders without them', () => {
    const out = OperatorBookSchema.parse({
      ok: true,
      book: 'homeport_m30',
      asOf: '2026-12-10',
      fresh: true,
      idleReason: null,
      orders: [
        {
          symbol: 'ETF:511260',
          side: 'BUY',
          pct: 3,
          lots: 300,
          deadline: '月频再平衡',
          reasonCode: 'b3_rebalance',
          leg: 'b3_bond',
          px: 135.9,
        },
        {
          symbol: 'CN:600519',
          side: 'SELL',
          pct: 7,
          lots: 100,
          deadline: '次日开盘卖出',
          reasonCode: 's3_exit',
          leg: 's3_stock',
          px: null,
        },
        {
          symbol: 'ETF:513350',
          side: 'SELL',
          pct: null,
          lots: null,
          deadline: '次日开盘卖出',
          reasonCode: 'parking_trail_exit',
        },
      ],
      scoreboard,
      nextReview: '2026-12-15',
      health,
    });
    expect(out.orders.map((o) => o.leg)).toEqual(['b3_bond', 's3_stock', undefined]);
    expect(out.orders[0].px).toBe(135.9);
    expect(out.orders[2].px).toBeUndefined();
  });

  it('parses real backend payload with scoreboard health, warnings and freshness', () => {
    const out = OperatorBookSchema.parse({
      ok: true,
      book: 'homeport_m30',
      asOf: '2026-12-18',
      fresh: false,
      action: 'not_ready',
      idleReason: '链路未就绪：14:30 面板日期不是今日',
      orders: [],
      executable: [],
      withheld: { reason: '链路未就绪', orders: [] },
      scoreboard: {
        ...scoreboard,
        live: { nav: 1.05, date: '2026-12-09' },
        asOf: '2026-12-09',
        stale: true,
      },
      scoreboardAsOf: '2026-12-09',
      scoreboardStale: true,
      warnings: ['choice_paper_log 落后（scoreboard 2026-12-09，期望 2026-12-18）'],
      nextReview: '2026-12-15',
      health: {
        ...health,
        scoreboard: {
          ok: false,
          detail: 'choice_paper_log 落后（scoreboard 2026-12-09，期望 2026-12-18）',
          date: '2026-12-09',
          expectedDate: '2026-12-18',
          stale: true,
        },
        warnings: ['choice_paper_log 落后（scoreboard 2026-12-09，期望 2026-12-18）'],
      },
    });
    expect(out.scoreboardStale).toBe(true);
    expect(out.scoreboardAsOf).toBe('2026-12-09');
    expect(out.scoreboard.asOf).toBe('2026-12-09');
    expect(out.scoreboard.stale).toBe(true);
    expect(out.warnings).toHaveLength(1);
    expect(out.health.scoreboard?.stale).toBe(true);
    expect(out.health.scoreboard?.expectedDate).toBe('2026-12-18');
    expect(out.health.warnings).toHaveLength(1);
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
      health: {
        ...health,
        panel1430: {
          ...health.panel1430,
          ok: false,
          date: '2026-12-09',
          detail: '14:30 面板日期不是今日（面板 2026-12-09，收盘 2026-12-10）',
        },
      },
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
