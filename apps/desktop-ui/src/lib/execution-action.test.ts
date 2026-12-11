import { describe, expect, it } from 'vitest';

import type { ExecutionGate } from '@karios/shared';

import {
  BUY_SCORE_MIN,
  buildSectorExposureByIndustry,
  buildSleeveExposureByMarket,
  buildSleeveExposurePct,
  checkExecutionTimeLock,
  countHeldMissingPositionPct,
  deriveActionCard,
  deriveTriggerAndTrail,
  deriveEtfFallbackStop,
  evaluateHeldTrimGates,
  evaluateNewEntryGates,
  isCorrelationClusterBlocked,
  formatSleeveBudgetLabel,
  isAtOrOverPositionSizeCap,
  isDefenseSector,
  isHeldMissingPositionPct,
  isHeldPosition,
  isSectorConcentrationBlocked,
  isSleeveCapBlocked,
  marketOfSymbol,
  parsePositionRangeHintMaxPct,
  resolveDefensiveHardStop,
  sleeveExposureForSymbol,
  suggestFireSizePct,
} from './execution-action';
import type { MainlineAllowSet } from './hot-industry-picks';

const attackGate: ExecutionGate = {
  mode: 'ATTACK',
  allowNewEntries: true,
  marketRegime: 'Strong',
  indexLight: 'green',
  srvLevel: 'Stable',
  srvOverlapCount: 3,
  downCount: 1000,
  reasons: ['REGIME_STRONG'],
  positionRangeHint: '50%-60%',
  satelliteNote: 'ok',
};

// OPT-105: fixed-line scenario gate — Diverging keeps the fixed -5%/-8%
// stops (only Strong switches to the ATR line), same ATTACK mode.
const attackGateFixed: ExecutionGate = {
  ...attackGate,
  marketRegime: 'Diverging',
};

const holdGate: ExecutionGate = {
  ...attackGate,
  mode: 'HOLD_ONLY',
  allowNewEntries: false,
  marketRegime: 'Diverging',
  reasons: ['REGIME_DIVERGING'],
};

const defendGate: ExecutionGate = {
  ...attackGate,
  mode: 'DEFEND',
  allowNewEntries: false,
  marketRegime: 'Weak',
  indexLight: 'red',
  srvLevel: 'Extreme_High',
  srvOverlapCount: 0,
  reasons: ['SRV_EXTREME_HIGH'],
  positionRangeHint: '0%-10%',
  satelliteNote: '防守优先',
};

/** Fixed Shanghai wall-clock for TimeLock-sensitive tests (ISO with +08:00). */
function shanghaiAt(hour: number, minute: number): Date {
  const hh = String(hour).padStart(2, '0');
  const mm = String(minute).padStart(2, '0');
  return new Date(`2026-07-22T${hh}:${mm}:00+08:00`);
}

/** Inside V6.2 unlock window under Weak/DEFEND. */
const unlockedNow = shanghaiAt(14, 31);

function allowSet(names: Array<[string, 'MOMENTUM' | '5D_TOP3']>): MainlineAllowSet {
  const byName = new Map(names);
  return { ready: true, names: new Set(names.map(([n]) => n)), byName };
}

describe('deriveTriggerAndTrail', () => {
  it('arms chandelier when pnl >= 10% and has atr/peak', () => {
    const out = deriveTriggerAndTrail({
      hardStop: 10,
      costPrice: 10,
      maxPrice: 12,
      current: 11.5,
      atr14: 0.5,
    });
    expect(out.trailArmed).toBe(true);
    expect(out.trailStop).toBeCloseTo(11, 6);
    expect(out.exitStop).toBeCloseTo(11, 6);
    expect(out.trigger).toBeCloseTo(11, 6);
  });

  it('uses hardStop only when not armed', () => {
    const out = deriveTriggerAndTrail({
      hardStop: 9.5,
      costPrice: 10,
      maxPrice: 10.5,
      current: 10.2,
      atr14: 0.4,
    });
    expect(out.trailArmed).toBe(false);
    expect(out.exitStop).toBe(9.5);
    expect(out.trigger).toBe(9.5);
  });
});

describe('evaluateNewEntryGates', () => {
  it('blocks defense sectors', () => {
    expect(isDefenseSector('银行')).toBe(true);
    expect(isDefenseSector('电力设备')).toBe(false);
    expect(isDefenseSector('电力')).toBe(true);
    expect(
      evaluateNewEntryGates({
        industryName: '股份制银行',
        mainlineAllow: allowSet([['股份制银行', '5D_TOP3']]),
      }).why,
    ).toBe('DEFENSE_SECTOR_BLOCK');
  });

  it('blocks missing industry', () => {
    expect(
      evaluateNewEntryGates({
        industryName: null,
        mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
      }).why,
    ).toBe('MISSING_INDUSTRY');
  });

  it('blocks when mainline data unavailable', () => {
    expect(
      evaluateNewEntryGates({
        industryName: '半导体',
        mainlineAllow: { ready: false, names: new Set(), byName: new Map() },
      }).why,
    ).toBe('MAINLINE_DATA_UNAVAILABLE');
  });

  it('blocks intraday surge before mainline check', () => {
    expect(
      evaluateNewEntryGates({
        industryName: '半导体',
        mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
        intradayChgPct: 6.1,
      }).why,
    ).toBe('INTRADAY_SURGE_BLOCK');
  });

  it('blocks gap-up in Weak before mainline check', () => {
    expect(
      evaluateNewEntryGates({
        industryName: '半导体',
        mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
        gapUp: true,
        marketRegime: 'Weak',
        now: unlockedNow,
      }).why,
    ).toBe('GAP_UP_WEAK_BLOCK');
  });

  it('surge takes priority over gap-up weak', () => {
    expect(
      evaluateNewEntryGates({
        industryName: '半导体',
        mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
        intradayChgPct: 6.1,
        gapUp: true,
        marketRegime: 'Weak',
        now: unlockedNow,
      }).why,
    ).toBe('INTRADAY_SURGE_BLOCK');
  });

  it('TIP-007 allows 6–9% surge for ATTACK + B_momentum + pre-spike score≥85', () => {
    const r = evaluateNewEntryGates({
      industryName: '半导体',
      mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
      intradayChgPct: 6.5,
      gateMode: 'ATTACK',
      buyMode: 'B_momentum',
      trendOk: true,
      // Displayed score after Anti-Spike −20; gate restores spike penalty.
      score: 80,
      scoreParts: { penalty_intraday_spike: -20 },
    });
    expect(r.ok).toBe(true);
    expect(r.why).toBe('MOMENTUM_SURGE_ALLOW');
  });

  it('TIP-007 still blocks >9% even when momentum eligible', () => {
    expect(
      evaluateNewEntryGates({
        industryName: '半导体',
        mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
        intradayChgPct: 9.1,
        gateMode: 'ATTACK',
        buyMode: 'B_momentum',
        trendOk: true,
        score: 90,
      }).why,
    ).toBe('INTRADAY_SURGE_BLOCK');
  });

  it('TIP-007 does not allow surge for A_pullback or score 80', () => {
    expect(
      evaluateNewEntryGates({
        industryName: '半导体',
        mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
        intradayChgPct: 6.5,
        gateMode: 'ATTACK',
        buyMode: 'A_pullback',
        trendOk: true,
        score: 90,
      }).why,
    ).toBe('INTRADAY_SURGE_BLOCK');
    expect(
      evaluateNewEntryGates({
        industryName: '半导体',
        mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
        intradayChgPct: 6.5,
        gateMode: 'ATTACK',
        buyMode: 'B_momentum',
        trendOk: true,
        score: 80,
      }).why,
    ).toBe('INTRADAY_SURGE_BLOCK');
  });
});

describe('ETF no-industry passthrough', () => {
  it('evaluateNewEntryGates passes ETF without industry/mainline', () => {
    const r = evaluateNewEntryGates({
      industryName: null,
      mainlineAllow: null,
      isEtf: true,
      gateMode: 'ATTACK',
    });
    expect(r.ok).toBe(true);
    expect(r.tag).toBeNull();
    expect(r.why).toBe('ETF_DIRECT');
  });

  it('ETF still respects sleeve cap and time lock', () => {
    const blocked = evaluateNewEntryGates({
      industryName: null,
      mainlineAllow: null,
      isEtf: true,
      gateMode: 'ATTACK',
      sleeveExposurePct: 60,
      positionRangeHint: '50%-60%',
    });
    expect(blocked.why).toBe('SLEEVE_CAP_BLOCK');

    const locked = evaluateNewEntryGates({
      industryName: null,
      mainlineAllow: null,
      isEtf: true,
      gateMode: 'ATTACK',
      now: shanghaiAt(10, 0),
    });
    expect(locked.ok).toBe(true);
    expect(locked.why).toBe('ETF_DIRECT');
  });

  it('deriveActionCard marks BUY for flat ETF with score+buy under attack', () => {
    const card = deriveActionCard({
      symbol: 'ETF:510300',
      gate: attackGate,
      trendok: { score: BUY_SCORE_MIN, buyAction: 'buy', stopLossPrice: 3.8 },
      position: { symbol: 'ETF:510300' },
      currentPrice: 4.0,
      mainlineAllow: null,
    });
    expect(card.action).toBe('BUY');
    expect(card.why).toBe('ETF_DIRECT');
    expect(card.mainlineOk).toBe(false);
  });

  it('held ETF is not trimmed for missing industry / mainline fade', () => {
    const card = deriveActionCard({
      symbol: 'ETF:510050',
      gate: attackGate,
      trendok: { score: 0, buyAction: 'avoid' },
      position: { symbol: 'ETF:510050', positionPct: 5, costPrice: 3.0, entryDate: '2026-07-01' },
      currentPrice: 3.0,
      mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).not.toBe('MAINLINE_FADE');
    expect(card.why).not.toBe('MISSING_INDUSTRY');
  });

  it('OPT-097: held position ignores mainline-fade trim (S-3 exits only)', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: { score: 0, buyAction: 'avoid', values: { emIndustry: '白酒' } },
      position: { symbol: 'CN:600000', positionPct: 5, costPrice: 10, entryDate: '2026-07-01' },
      currentPrice: 10,
      mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
    });
    expect(card.action).toBe('HOLD');
  });
});

describe('ETF exit behavior (rule isolation: TRIM over EXIT)', () => {
  const etfHeld = (over: Partial<Parameters<typeof deriveActionCard>[0]> = {}) =>
    deriveActionCard({
      symbol: 'ETF:510050',
      gate: attackGate,
      trendok: null,
      position: {
        symbol: 'ETF:510050',
        positionPct: 5,
        costPrice: 3.0,
        maxPrice: 3.8,
        entryDate: '2026-07-01',
      },
      currentPrice: 3.6,
      mainlineAllow: null,
      ...over,
    });

  it('deriveEtfFallbackStop derives drawdown stop from cost and armed peak', () => {
    // pnl 26.7% >= 10% → peak trail engaged: max(current*0.95, cost*0.95, peak*0.93)
    expect(deriveEtfFallbackStop({ costPrice: 3.0, maxPrice: 4.0, current: 3.8 })).toBeCloseTo(
      3.72,
      5,
    );
    // no profit → cost floor only
    expect(deriveEtfFallbackStop({ costPrice: 3.0, maxPrice: 3.05, current: 3.0 })).toBeCloseTo(
      2.85,
      5,
    );
    // missing cost → null (cannot derive a meaningful stop)
    expect(deriveEtfFallbackStop({ costPrice: null, maxPrice: 4.0, current: 3.0 })).toBeNull();
  });

  it('OPT-097: ETF + stale exit_now (no price breach) stays HOLD', () => {
    // Structure signals (exit_now) are NOT exits anymore — S-3 price rules
    // (stop/trail lines) are the only exit authority for held positions.
    // Price 3.7 sits above the trail line (max 3.8 - 2*ATR 0.1 = 3.6).
    const card = etfHeld({
      trendok: {
        score: 60,
        stopLossPrice: 3.2,
        stopLossParts: {
          exit_now: true,
          exit_reasons: ['trend_structure_break:close_below_ema20'],
          atr14: 0.1,
        },
      },
      currentPrice: 3.7,
    });
    expect(card.action).toBe('HOLD');
  });

  it('ETF trail-stop touch without hard-stop breach → TRIM/TRAIL_STOP_TRIM', () => {
    // pnl 20%, peak 3.8, atr14 0.1 → trailStop = 3.8 - 0.2 = 3.6 == current
    const card = etfHeld({
      trendok: {
        score: 70,
        stopLossPrice: 3.2,
        stopLossParts: { atr14: 0.1 },
      },
      currentPrice: 3.6,
    });
    expect(card.trailArmed).toBe(true);
    expect(card.trailStop).toBeCloseTo(3.6, 5);
    expect(card.action).toBe('TRIM');
    expect(card.why).toBe('TRAIL_STOP_TRIM');
  });

  it('ETF hard-stop breach → EXIT/HARD_STOP_HIT', () => {
    const card = etfHeld({
      trendok: {
        score: 70,
        stopLossPrice: 3.2,
        stopLossParts: { atr14: 0.1 },
      },
      currentPrice: 3.1,
    });
    expect(card.action).toBe('EXIT');
    expect(card.why).toBe('HARD_STOP_HIT');
  });

  it('ETF fallback stop (no trendok stop) → ruleType ETF_FALLBACK, touch → TRIM/ETF_FALLBACK_TRIM', () => {
    const card = etfHeld({
      currentPrice: 2.8,
    });
    expect(card.ruleType).toBe('ETF_FALLBACK');
    // fallback stop = min(max(2.8*0.95, 3.0*0.95), 2.8) = 2.8 → current touches it
    expect(card.hardStop).toBeCloseTo(2.8, 5);
    expect(card.action).toBe('TRIM');
    expect(card.why).toBe('ETF_FALLBACK_TRIM');
  });

  it('ETF fallback derived from armed peak when trendok data missing', () => {
    const card = etfHeld({
      currentPrice: 3.8,
    });
    expect(card.ruleType).toBe('ETF_FALLBACK');
    // max(current*0.95=3.61, cost*0.95=2.85, peak*0.93=3.534) = 3.61
    expect(card.hardStop).toBeCloseTo(3.61, 5);
    // current 3.8 > fallback stop → no touch → HOLD (not a false exit)
    expect(card.action).toBe('HOLD');
  });

  it('stock TRIGGER_HIT stays EXIT (individual logic unchanged)', () => {
    const card = deriveActionCard({
      symbol: 'CN:002821',
      gate: attackGate,
      trendok: {
        score: 70,
        trendOk: true,
        buyAction: 'wait',
        stopLossPrice: 100,
        stopLossParts: {},
        values: { emIndustry: '化学制药' },
      },
      position: {
        symbol: 'CN:002821',
        positionPct: 7,
        costPrice: 110,
        maxPrice: 112,
        entryDate: '2026-07-17',
      },
      currentPrice: 95,
      mainlineAllow: null,
      todaySh: '2026-07-18',
    });
    expect(card.action).toBe('EXIT');
    expect(card.why).toBe('TRIGGER_HIT');
  });
});

describe('deriveActionCard', () => {
  const mainline = allowSet([
    ['半导体', '5D_TOP3'],
    ['AI应用', 'MOMENTUM'],
  ]);

  it('marks BUY when attack + buy + score + mainline', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('BUY');
    expect(card.why).toBe('MAINLINE_5D_TOP3');
    expect(card.mainlineOk).toBe(true);
    expect(isHeldPosition({ symbol: 'CN:600000' })).toBe(false);
  });

  it('downgrades BUY to WATCH when not mainline', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: 90,
        buyAction: 'buy',
        stopLossPrice: 9,
        values: { emIndustry: '白酒' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('NOT_MAINLINE');
    expect(card.mainlineOk).toBe(false);
  });

  it('uses SECTOR_OUTFLOW_BLOCK when not mainline and all sectors outflow', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: 90,
        buyAction: 'buy',
        stopLossPrice: 9,
        values: { emIndustry: '白酒' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      sectorOutflowBlock: true,
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('SECTOR_OUTFLOW_BLOCK');
  });

  it('marks PURGE for flat low-score TrendOK=no', () => {
    const card = deriveActionCard({
      symbol: 'CN:603019',
      gate: attackGate,
      trendok: {
        score: 0,
        trendOk: false,
        buyAction: 'avoid',
        buyZoneHigh: 55,
        values: { emIndustry: '白酒' },
      },
      position: { symbol: 'CN:603019', positionPct: 0 },
      currentPrice: 50,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('PURGE');
    expect(card.why).toBe('PURGE_GC');
    expect(card.entryTrigger).toBe(55);
    expect(card.exitStop).toBeNull();
    expect(card.distPct).toBeCloseTo(((55 - 50) / 50) * 100, 6);
  });

  it('exempts PURGE to WATCH_SILENT for Alpha Max Grade S regardless of catalystScore', () => {
    const card = deriveActionCard({
      symbol: 'CN:603019',
      gate: attackGate,
      trendok: {
        score: 0,
        trendOk: false,
        buyAction: 'avoid',
        buyZoneHigh: 55,
        values: { emIndustry: '白酒' },
      },
      position: { symbol: 'CN:603019', positionPct: 0 },
      currentPrice: 50,
      mainlineAllow: mainline,
      catalyst: { maxGrade: 'S', catalystScore: 99.7 },
    });
    expect(card.action).toBe('WATCH_SILENT');
    expect(card.why).toBe('ALPHA_S_WATCH');
  });

  it('keeps WATCH_SILENT for Alpha S even when catalystScore is low or null', () => {
    const low = deriveActionCard({
      symbol: 'CN:002230',
      gate: attackGate,
      trendok: {
        score: 10,
        trendOk: false,
        buyAction: 'avoid',
        values: { emIndustry: '软件开发' },
      },
      position: { symbol: 'CN:002230', positionPct: 0 },
      currentPrice: 40,
      mainlineAllow: mainline,
      catalyst: { maxGrade: 'S', catalystScore: 0 },
    });
    expect(low.action).toBe('WATCH_SILENT');
    expect(low.why).toBe('ALPHA_S_WATCH');

    const missing = deriveActionCard({
      symbol: 'CN:002230',
      gate: attackGate,
      trendok: {
        score: 10,
        trendOk: false,
        buyAction: 'avoid',
        values: { emIndustry: '软件开发' },
      },
      position: { symbol: 'CN:002230', positionPct: 0 },
      currentPrice: 40,
      mainlineAllow: mainline,
      catalyst: { maxGrade: 'S', catalystScore: null },
    });
    expect(missing.action).toBe('WATCH_SILENT');
    expect(missing.why).toBe('ALPHA_S_WATCH');
  });

  it('still PURGEs when Max Grade is not S', () => {
    const card = deriveActionCard({
      symbol: 'CN:002230',
      gate: attackGate,
      trendok: {
        score: 10,
        trendOk: false,
        buyAction: 'avoid',
        values: { emIndustry: '软件开发' },
      },
      position: { symbol: 'CN:002230', positionPct: 0 },
      currentPrice: 40,
      mainlineAllow: mainline,
      catalyst: { maxGrade: 'A', catalystScore: 99 },
    });
    expect(card.action).toBe('PURGE');
  });

  it('blocks EXIT with T1_LOCK when entryDate is today', () => {
    const card = deriveActionCard({
      symbol: 'CN:002821',
      gate: attackGate,
      trendok: {
        score: 70,
        trendOk: true,
        buyAction: 'wait',
        stopLossPrice: 100,
        stopLossParts: {},
        values: { emIndustry: '化学制药' },
      },
      position: {
        symbol: 'CN:002821',
        positionPct: 7,
        costPrice: 110,
        entryDate: '2026-07-18',
      },
      currentPrice: 95,
      mainlineAllow: mainline,
      todaySh: '2026-07-18',
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).toBe('T1_LOCK');
    // OPT-099: held S-3 hard stop = cost × (1-5%) = 110 × 0.95
    expect(card.exitStop).toBe(104.5);
  });

  it('allows EXIT next calendar day after entryDate', () => {
    const card = deriveActionCard({
      symbol: 'CN:002821',
      gate: attackGate,
      trendok: {
        score: 70,
        trendOk: true,
        buyAction: 'wait',
        stopLossPrice: 100,
        stopLossParts: {},
        values: { emIndustry: '化学制药' },
      },
      position: {
        symbol: 'CN:002821',
        positionPct: 7,
        costPrice: 110,
        entryDate: '2026-07-17',
      },
      currentPrice: 95,
      mainlineAllow: mainline,
      todaySh: '2026-07-18',
    });
    expect(card.action).toBe('EXIT');
    expect(card.why).toBe('TRIGGER_HIT');
  });

  it('EXITs on max_hold (60 calendar days) even above the stop lines (OPT-099)', () => {
    const card = deriveActionCard({
      symbol: 'CN:002821',
      gate: attackGate,
      trendok: {
        score: 70,
        trendOk: true,
        buyAction: 'wait',
        stopLossPrice: 100,
        stopLossParts: {},
        values: { emIndustry: '化学制药' },
      },
      position: {
        symbol: 'CN:002821',
        positionPct: 7,
        costPrice: 100,
        maxPrice: 120,
        entryDate: '2026-05-01',
      },
      currentPrice: 115,
      mainlineAllow: mainline,
      todaySh: '2026-07-01',
    });
    expect(card.action).toBe('EXIT');
    expect(card.why).toBe('MAX_HOLD');
  });

  it('does not EXIT a flat name or an ETF on the stock max-hold clock', () => {
    const flat = deriveActionCard({
      symbol: 'ETF:510300',
      gate: attackGate,
      trendok: {
        score: 70,
        trendOk: true,
        buyAction: 'wait',
        stopLossPrice: 1,
        stopLossParts: {},
        values: {},
      },
      position: {
        symbol: 'ETF:510300',
        positionPct: 0,
        costPrice: 4.2,
        entryDate: '2026-01-01',
      },
      currentPrice: 4.5,
      mainlineAllow: mainline,
      todaySh: '2026-07-01',
    });
    expect(flat.action).not.toBe('EXIT');

    const parking = deriveActionCard({
      symbol: 'ETF:511260',
      gate: attackGate,
      trendok: {
        score: 70,
        trendOk: true,
        buyAction: 'wait',
        stopLossPrice: 1,
        stopLossParts: {},
        values: {},
      },
      position: {
        symbol: 'ETF:511260',
        positionPct: 12,
        costPrice: 100,
        entryDate: '2026-01-01',
      },
      currentPrice: 115,
      mainlineAllow: mainline,
      todaySh: '2026-07-01',
    });
    expect(parking.action).not.toBe('EXIT');
    expect(parking.why).not.toBe('MAX_HOLD');
  });

  it('holds before 60 calendar days when lines are untouched (OPT-099)', () => {
    const card = deriveActionCard({
      symbol: 'CN:002821',
      gate: attackGate,
      trendok: {
        score: 70,
        trendOk: true,
        buyAction: 'wait',
        stopLossPrice: 100,
        stopLossParts: {},
        values: { emIndustry: '化学制药' },
      },
      position: {
        symbol: 'CN:002821',
        positionPct: 7,
        costPrice: 100,
        maxPrice: 120,
        entryDate: '2026-06-01',
      },
      currentPrice: 115,
      mainlineAllow: mainline,
      todaySh: '2026-07-01',
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).toBe('HOLD');
  });

  it('OPT-105: Strong regime uses the ATR stop line (looser than fixed -5%)', () => {
    // ATR 1.0 / price 9.3 → ATR% ≈ 10.75% → ATR line = 10 × (1-21.5%) ≈ 7.85,
    // while the fixed line would be 9.5. A -7% drawdown (9.3) must HOLD
    // under the ATR line (Strong: don't cut winners).
    const card = deriveActionCard({
      symbol: 'CN:002821',
      gate: attackGate, // Strong
      trendok: {
        score: 70,
        trendOk: true,
        buyAction: 'wait',
        stopLossPrice: 100,
        stopLossParts: { atr14: 1.0 },
        values: { emIndustry: '化学制药' },
      },
      position: {
        symbol: 'CN:002821',
        positionPct: 7,
        costPrice: 10,
        maxPrice: 10,
        entryDate: '2026-06-01',
      },
      currentPrice: 9.3, // -7% from cost — fixed -5% would EXIT
      mainlineAllow: mainline,
      todaySh: '2026-07-18',
    });
    expect(card.action).toBe('HOLD');
    expect(card.hardStop).toBeCloseTo(10 * (1 - (2.0 * (1.0 / 9.3) * 100) / 100), 3);
    expect(card.exitStop).toBeCloseTo(10 * (1 - (2.0 * (1.0 / 9.3) * 100) / 100), 3);
  });

  it('fail-closes EXIT when entryDate is missing', () => {
    const card = deriveActionCard({
      symbol: 'CN:002821',
      gate: attackGate,
      trendok: {
        score: 70,
        trendOk: true,
        buyAction: 'wait',
        stopLossPrice: 100,
        stopLossParts: {},
        values: { emIndustry: '化学制药' },
      },
      position: {
        symbol: 'CN:002821',
        positionPct: 7,
        costPrice: 110,
      },
      currentPrice: 95,
      mainlineAllow: mainline,
      todaySh: '2026-07-18',
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).toBe('ENTRY_DATE_MISSING');
  });

  it('blocks BUY when Entry_Trigger is at or below HardStop', () => {
    const card = deriveActionCard({
      symbol: 'CN:688192',
      gate: attackGate,
      trendok: {
        score: 90,
        trendOk: true,
        buyAction: 'buy',
        buyZoneHigh: 56.89,
        stopLossPrice: 57.6,
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:688192', positionPct: 0 },
      currentPrice: 60,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('ENTRY_BELOW_STOP');
    expect(card.entryTrigger).toBe(56.89);
    expect(card.hardStop).toBe(57.6);
  });

  it('computes held Dist% from Exit_Stop cushion', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: 70,
        trendOk: true,
        buyAction: 'wait',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000', positionPct: 5, costPrice: 10, entryDate: '2026-07-01' },
      currentPrice: 10,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('HOLD');
    // OPT-099: held S-3 hard stop = cost × (1-5%) = 10 × 0.95 (no peak yet)
    expect(card.exitStop).toBe(9.5);
    expect(card.entryTrigger).toBeNull();
    expect(card.distPct).toBeCloseTo(((10 - 9.5) / 10) * 100, 6);
  });

  it('blocks defense sector even if in mainline set', () => {
    const card = deriveActionCard({
      symbol: 'CN:002142',
      gate: attackGate,
      trendok: {
        score: 90,
        buyAction: 'buy',
        stopLossPrice: 9,
        values: { emIndustry: '银行' },
      },
      position: { symbol: 'CN:002142' },
      currentPrice: 30,
      mainlineAllow: allowSet([['银行', '5D_TOP3']]),
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('DEFENSE_SECTOR_BLOCK');
  });

  it('downgrades BUY to WATCH when gate blocks new entries', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: holdGate,
      trendok: {
        score: 90,
        buyAction: 'buy',
        stopLossPrice: 9,
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('GATE_BLOCK_NEW');
  });

  it('OPT-097: held + exit_now without price breach stays HOLD', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: 70,
        buyAction: 'avoid',
        stopLossPrice: 9,
        stopLossParts: { exit_now: true, atr14: 0.2 },
        values: { emIndustry: '白酒' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 5,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('HOLD');
  });

  it('ADD when held + attack + buy + mainline', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: 85,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.2 },
        values: { emIndustry: 'AI应用' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 5,
        maxPrice: 10.5,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.2,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('ADD');
    expect(card.why).toBe('MAINLINE_MOMENTUM');
  });

  it('OPT-097: held position ignores mainline-fade trim', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: 85,
        buyAction: 'buy',
        stopLossPrice: 9,
        values: { emIndustry: '白酒' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 5,
        maxPrice: 10.5,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.2,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('HOLD');
  });

  it('OPT-097: warn_reduce_half no longer trims held position', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: 70,
        buyAction: 'wait',
        stopLossPrice: 9,
        stopLossParts: { warn_reduce_half: true, atr14: 0.2 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 8,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('HOLD');
  });

  it('OPT-097: DEFEND gate no longer trims held position', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: defendGate,
      trendok: {
        score: 90,
        buyAction: 'buy',
        stopLossPrice: 9,
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 5,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('HOLD');
  });

  it('EXIT still beats DEFEND TRIM', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: defendGate,
      trendok: {
        score: 70,
        buyAction: 'avoid',
        stopLossPrice: 9,
        stopLossParts: { exit_now: true },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 5,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('HOLD');
  });

  it('HOLD_ONLY held + still on mainline stays HOLD (no gate TRIM)', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: holdGate,
      trendok: {
        score: 70,
        buyAction: 'wait',
        stopLossPrice: 9,
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 5,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).toBe('GATE_BLOCK_NEW');
  });

  it('OPT-097: HOLD_ONLY held + mainline fade stays HOLD', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: holdGate,
      trendok: {
        score: 70,
        buyAction: 'wait',
        stopLossPrice: 9,
        values: { emIndustry: '白酒' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 5,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('HOLD');
  });

  it('does not mainline-fade TRIM when allow-set not ready', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: 70,
        buyAction: 'wait',
        stopLossPrice: 9,
        values: { emIndustry: '白酒' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 5,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: { ready: false, names: new Set(), byName: new Map() },
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).toBe('HOLD');
  });

  it('blocks BUY to WATCH on intraday surge >6%', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      intradayChgPct: 6.1,
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('INTRADAY_SURGE_BLOCK');
    expect(card.mainlineOk).toBe(true);
  });

  it('TIP-007 BUY with MOMENTUM_SURGE_ALLOW at 6.5%', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: 80,
        scoreParts: { penalty_intraday_spike: -20 },
        trendOk: true,
        buyAction: 'buy',
        buyMode: 'B_momentum',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      intradayChgPct: 6.5,
    });
    expect(card.action).toBe('BUY');
    expect(card.why).toBe('MOMENTUM_SURGE_ALLOW');
  });

  it('TIP-007 still blocks surge under HOLD_ONLY gate', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: holdGate,
      trendok: {
        score: 90,
        trendOk: true,
        buyAction: 'buy',
        buyMode: 'B_momentum',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      intradayChgPct: 6.5,
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('GATE_BLOCK_NEW');
  });

  it('blocks ADD to HOLD on intraday surge (not TRIM)', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 5,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
      intradayChgPct: 6.1,
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).toBe('INTRADAY_SURGE_BLOCK');
  });

  it('allows BUY at exactly 6.0% intraday (strict >)', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      intradayChgPct: 6.0,
    });
    expect(card.action).toBe('BUY');
    expect(card.why).toBe('MAINLINE_5D_TOP3');
  });

  it('does not surge-block when intradayChgPct is null', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      intradayChgPct: null,
    });
    expect(card.action).toBe('BUY');
    expect(card.why).toBe('MAINLINE_5D_TOP3');
  });

  it('EXIT on exit_now ignores intraday surge', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: 70,
        buyAction: 'avoid',
        stopLossPrice: 9,
        stopLossParts: { exit_now: true, atr14: 0.2 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 5,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
      intradayChgPct: 8,
    });
    expect(card.action).toBe('HOLD');
  });

  it('blocks BUY to WATCH on gap-up in Weak', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      gapUp: true,
      marketRegime: 'Weak',
      now: unlockedNow,
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('GAP_UP_WEAK_BLOCK');
    expect(card.mainlineOk).toBe(true);
  });

  it('blocks BUY to WATCH on gap-up in Diverging', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      gapUp: true,
      marketRegime: 'Diverging',
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('GAP_UP_WEAK_BLOCK');
  });

  it('blocks ADD to HOLD on gap-up weak (not TRIM)', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 5,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
      gapUp: true,
      marketRegime: 'Weak',
      now: unlockedNow,
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).toBe('GAP_UP_WEAK_BLOCK');
  });

  it('allows BUY on gap-up in Strong', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      gapUp: true,
      marketRegime: 'Strong',
    });
    expect(card.action).toBe('BUY');
    expect(card.why).toBe('MAINLINE_5D_TOP3');
  });

  it('allows BUY when gapUp false in Weak', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      gapUp: false,
      marketRegime: 'Weak',
      now: unlockedNow,
    });
    expect(card.action).toBe('BUY');
    expect(card.why).toBe('MAINLINE_5D_TOP3');
  });

  it('does not gap-block when gapUp is null', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      gapUp: null,
      marketRegime: 'Weak',
      now: unlockedNow,
    });
    expect(card.action).toBe('BUY');
    expect(card.why).toBe('MAINLINE_5D_TOP3');
  });

  it('surge Why wins over gap-up weak when both fire', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      intradayChgPct: 6.1,
      gapUp: true,
      marketRegime: 'Weak',
      now: unlockedNow,
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('INTRADAY_SURGE_BLOCK');
  });

  it('OPT-097: EXIT on exit_now ignores gap-up weak → HOLD (structure signals not exits)', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: 70,
        buyAction: 'avoid',
        stopLossPrice: 9,
        stopLossParts: { exit_now: true, atr14: 0.2 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 5,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
      gapUp: true,
      marketRegime: 'Weak',
      now: unlockedNow,
    });
    expect(card.action).toBe('HOLD');
  });

  it('blocks ADD to HOLD at positionPct 15% (SIZE_CAP_BLOCK)', () => {
    expect(isAtOrOverPositionSizeCap(15)).toBe(true);
    expect(isAtOrOverPositionSizeCap(14.9)).toBe(false);
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.2 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 15,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).toBe('SIZE_CAP_BLOCK');
  });

  it('allows ADD below size cap at 14.9%', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.2 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 14.9,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('ADD');
    expect(card.why).toBe('MAINLINE_5D_TOP3');
  });

  it('blocks ADD at positionPct 20%', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.2 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 20,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).toBe('SIZE_CAP_BLOCK');
  });

  it('ETF is exempt from the 15% single-name cap (basket, not a single stock)', () => {
    const card = deriveActionCard({
      symbol: 'ETF:513180',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 0.55,
        stopLossParts: { atr14: 0.01 },
      },
      position: {
        symbol: 'ETF:513180',
        costPrice: 0.5,
        positionPct: 27.9,
        maxPrice: 0.56,
        entryDate: '2026-07-01',
      },
      currentPrice: 0.57,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('ADD');
    expect(card.why).toBe('ETF_DIRECT');
  });

  it('fail-open ADD when held via costPrice only (no positionPct)', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.2 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000', costPrice: 10, maxPrice: 11, entryDate: '2026-07-01' },
      currentPrice: 10.5,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('ADD');
    expect(card.why).toBe('MAINLINE_5D_TOP3');
  });

  it('candidate BUY ignores size cap', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('BUY');
    expect(isHeldPosition({ symbol: 'CN:600000' })).toBe(false);
  });

  it('OPT-097: EXIT ignores size cap → HOLD (structure signals not exits)', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: 70,
        buyAction: 'avoid',
        stopLossPrice: 9,
        stopLossParts: { exit_now: true, atr14: 0.2 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 20,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('HOLD');
  });

  it('entryGate failure takes priority over size cap', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.2 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 20,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
      gapUp: true,
      marketRegime: 'Weak',
      now: unlockedNow,
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).toBe('GAP_UP_WEAK_BLOCK');
  });

  it('blocks BUY when sector concentration >= 30%', () => {
    const exposure = buildSectorExposureByIndustry([
      {
        industryName: '半导体',
        position: { symbol: 'CN:1', positionPct: 15, entryDate: '2026-07-01' },
      },
      {
        industryName: '半导体',
        position: { symbol: 'CN:2', positionPct: 15, entryDate: '2026-07-01' },
      },
    ]);
    expect(exposure.get('半导体')).toBe(30);
    expect(isSectorConcentrationBlocked('半导体', exposure)).toBe(true);
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      sectorExposureByIndustry: exposure,
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('SECTOR_CONC_BLOCK');
    expect(card.mainlineOk).toBe(true);
  });

  it('blocks ADD to HOLD on sector concentration (not TRIM)', () => {
    const exposure = new Map([['半导体', 32]]);
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.2 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 10,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
      sectorExposureByIndustry: exposure,
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).toBe('SECTOR_CONC_BLOCK');
  });

  it('allows BUY when sector sum is 29.9%', () => {
    const exposure = new Map([['半导体', 29.9]]);
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      sectorExposureByIndustry: exposure,
    });
    expect(card.action).toBe('BUY');
    expect(card.why).toBe('MAINLINE_5D_TOP3');
  });

  it('does not sector-block when exposure map omitted', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
    });
    expect(card.action).toBe('BUY');
  });

  it('excludes holdings without positionPct from sector sum', () => {
    const exposure = buildSectorExposureByIndustry([
      {
        industryName: '半导体',
        position: { symbol: 'CN:1', costPrice: 10, entryDate: '2026-07-01' },
      },
      {
        industryName: '半导体',
        position: { symbol: 'CN:2', positionPct: 10, entryDate: '2026-07-01' },
      },
    ]);
    expect(exposure.get('半导体')).toBe(10);
    expect(isSectorConcentrationBlocked('半导体', exposure)).toBe(false);
  });

  it('OPT-097: EXIT ignores sector concentration → HOLD (structure signals not exits)', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: 70,
        buyAction: 'avoid',
        stopLossPrice: 9,
        stopLossParts: { exit_now: true, atr14: 0.2 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 10,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
      sectorExposureByIndustry: new Map([['半导体', 40]]),
    });
    expect(card.action).toBe('HOLD');
  });

  it('parses positionRangeHint upper bound', () => {
    expect(parsePositionRangeHintMaxPct('50%-60%')).toBe(60);
    expect(parsePositionRangeHintMaxPct('30%')).toBe(30);
    expect(parsePositionRangeHintMaxPct('0%-10%')).toBe(10);
    expect(parsePositionRangeHintMaxPct('80%-100%')).toBe(100);
    expect(parsePositionRangeHintMaxPct('—')).toBeNull();
    expect(parsePositionRangeHintMaxPct('')).toBeNull();
    expect(parsePositionRangeHintMaxPct(null)).toBeNull();
  });

  it('sums finite positive positionPct for sleeve exposure', () => {
    expect(
      buildSleeveExposurePct([
        { symbol: 'CN:1', positionPct: 20 },
        { symbol: 'CN:2', positionPct: 40 },
        { symbol: 'CN:3', costPrice: 10 },
        { symbol: 'CN:4', positionPct: 0 },
      ]),
    ).toBe(60);
  });

  it('splits sleeve exposure by market (A-share / HK / ETF)', () => {
    const byMarket = buildSleeveExposureByMarket([
      { symbol: 'CN:600000', positionPct: 12.2 },
      { symbol: 'ETF:510300', positionPct: 27.9 },
      { symbol: 'HK:00700', positionPct: 8 },
      { symbol: 'HK:09988', positionPct: 0 },
    ]);
    expect(byMarket.cn).toBeCloseTo(12.2);
    expect(byMarket.etf).toBeCloseTo(27.9);
    expect(byMarket.hk).toBeCloseTo(8);
    expect(byMarket.total).toBeCloseTo(48.1);
    expect(buildSleeveExposureByMarket([{ symbol: 'CN:1', positionPct: 0.1 }])).toEqual({
      cn: 0.1,
      etf: 0,
      hk: 0,
      total: 0.1,
    });
  });

  it('classifies symbol market buckets', () => {
    expect(marketOfSymbol('ETF:513180')).toBe('hk');
    expect(marketOfSymbol('ETF:510300')).toBe('etf');
    expect(marketOfSymbol('hk:00700')).toBe('hk');
    expect(marketOfSymbol('CN:600000')).toBe('cn');
    expect(marketOfSymbol('unknown')).toBe('cn');
  });

  it('sleeve for a symbol is its own market (ETF counts into CN sleeve)', () => {
    const byMarket = buildSleeveExposureByMarket([
      { symbol: 'CN:600000', positionPct: 12.2 },
      { symbol: 'ETF:510300', positionPct: 27.9 },
      { symbol: 'HK:00700', positionPct: 8 },
    ]);
    expect(sleeveExposureForSymbol(byMarket, 'CN:600000')).toBeCloseTo(40.1);
    expect(sleeveExposureForSymbol(byMarket, 'ETF:510300')).toBeCloseTo(40.1);
    expect(sleeveExposureForSymbol(byMarket, 'HK:00700')).toBeCloseTo(8);
  });

  it('HK BUY/ADD is sleeve-capped by the HK bucket, not the CN+ETF total', () => {
    const hkGate: ExecutionGate = {
      ...attackGate,
      positionRangeHint: '0%-10%',
      hkGate: { ...attackGate, positionRangeHint: '30%-40%' },
    };
    const card = deriveActionCard({
      symbol: 'HK:00700',
      gate: hkGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 380,
        stopLossParts: { atr14: 6 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'HK:00700' },
      currentPrice: 400,
      mainlineAllow: mainline,
      // CN+ETF sleeve at 40% would block; HK bucket at 8% must not.
      sleeveExposurePct: 8,
      sectorExposureByIndustry: new Map([['半导体', 10]]),
    });
    expect(card.action).toBe('BUY');
    expect(card.why).toBe('MAINLINE_5D_TOP3');
  });

  it('blocks BUY when sleeve exposure >= hint max', () => {
    expect(isSleeveCapBlocked(60, '50%-60%')).toBe(true);
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      sleeveExposurePct: 60,
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('SLEEVE_CAP_BLOCK');
    expect(card.mainlineOk).toBe(true);
  });

  it('blocks ADD to HOLD on sleeve cap (not TRIM)', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.2 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 10,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
      sleeveExposurePct: 60,
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).toBe('SLEEVE_CAP_BLOCK');
  });

  it('allows BUY when sleeve is under hint max', () => {
    expect(isSleeveCapBlocked(59.9, '50%-60%')).toBe(false);
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      sleeveExposurePct: 59.9,
    });
    expect(card.action).toBe('BUY');
    expect(card.why).toBe('MAINLINE_5D_TOP3');
  });

  it('does not sleeve-block when hint is dash or sleeve omitted', () => {
    const dashGate: ExecutionGate = { ...attackGate, positionRangeHint: '—' };
    const cardDash = deriveActionCard({
      symbol: 'CN:600000',
      gate: dashGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      sleeveExposurePct: 90,
    });
    expect(cardDash.action).toBe('BUY');

    const cardOmit = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
    });
    expect(cardOmit.action).toBe('BUY');
  });

  it('OPT-097: EXIT ignores sleeve cap → HOLD (structure signals not exits)', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: 70,
        buyAction: 'avoid',
        stopLossPrice: 9,
        stopLossParts: { exit_now: true, atr14: 0.2 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 10,
        positionPct: 10,
        maxPrice: 11,
        entryDate: '2026-07-01',
      },
      currentPrice: 10.5,
      mainlineAllow: mainline,
      sleeveExposurePct: 90,
    });
    expect(card.action).toBe('HOLD');
  });

  it('sector concentration wins over sleeve cap in entry order', () => {
    const entry = evaluateNewEntryGates({
      industryName: '半导体',
      mainlineAllow: mainline,
      sectorExposureByIndustry: new Map([['半导体', 35]]),
      sleeveExposurePct: 90,
      positionRangeHint: '50%-60%',
    });
    expect(entry).toEqual({ ok: false, tag: null, why: 'SECTOR_CONC_BLOCK' });
  });

  it('counts held names missing positionPct', () => {
    expect(
      countHeldMissingPositionPct([
        { symbol: 'CN:1', costPrice: 10 },
        { symbol: 'CN:2', costPrice: 10, positionPct: 15 },
        { symbol: 'CN:3' },
        { symbol: 'CN:4', positionPct: 0, costPrice: 8 },
      ]),
    ).toBe(2);
    expect(isHeldMissingPositionPct({ symbol: 'CN:1', costPrice: 10 })).toBe(true);
    expect(isHeldMissingPositionPct({ symbol: 'CN:2', costPrice: 10, positionPct: 15 })).toBe(
      false,
    );
    expect(isHeldMissingPositionPct({ symbol: 'CN:3' })).toBe(false);
  });

  it('formats sleeve budget label with one decimal', () => {
    expect(formatSleeveBudgetLabel(45, '50%-60%')).toBe('卫星仓 45.0%（上限 60%）');
    expect(formatSleeveBudgetLabel(0, '—')).toBe('卫星仓 0.0%（上限 —）');
    expect(formatSleeveBudgetLabel(59.9, '30%')).toBe('卫星仓 59.9%（上限 30%）');
  });

  it('suggests fire size with 5% clip by default', () => {
    expect(
      suggestFireSizePct({
        positionPct: null,
        industryName: '半导体',
        sectorExposureByIndustry: new Map([['半导体', 10]]),
        sleeveExposurePct: 40,
        positionRangeHint: '50%-60%',
      }),
    ).toEqual({ addPct: 5, note: 'clip', stopDistancePct: null });
  });

  it('binds fire size to sleeve room', () => {
    expect(
      suggestFireSizePct({
        positionPct: null,
        industryName: '半导体',
        sectorExposureByIndustry: new Map([['半导体', 10]]),
        sleeveExposurePct: 58,
        positionRangeHint: '50%-60%',
      }),
    ).toEqual({ addPct: 2, note: 'sleeve', stopDistancePct: null });
  });

  it('binds fire size to single-name room on ADD', () => {
    expect(
      suggestFireSizePct({
        positionPct: 12,
        industryName: '半导体',
        sectorExposureByIndustry: new Map([['半导体', 12]]),
        sleeveExposurePct: 20,
        positionRangeHint: '50%-60%',
      }),
    ).toEqual({ addPct: 3, note: 'single', stopDistancePct: null });
  });

  it('attaches suggestAddPct on BUY action card', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      sleeveExposurePct: 40,
      sectorExposureByIndustry: new Map([['半导体', 5]]),
    });
    expect(card.action).toBe('BUY');
    expect(card.suggestAddPct).toBe(5);
    expect(card.suggestSizeNote).toBe('clip');
  });
});

describe('V7.0-02 risk-parity sizing (suggestFireSizePct)', () => {
  const base = {
    positionPct: null,
    industryName: '半导体',
    sectorExposureByIndustry: new Map([['半导体', 0]]),
    sleeveExposurePct: 20,
    positionRangeHint: '50%-60%',
  };
  it('keeps 5% clip for wide-stop names (risk budget not binding)', () => {
    expect(suggestFireSizePct({ ...base, stopDistancePct: 5 })).toEqual({
      addPct: 5,
      note: 'clip',
      stopDistancePct: 5,
    });
  });

  it('shrinks size when stop distance is wide (risk binds)', () => {
    // 0.5% budget / 12% stop = 4.17 → 4.2
    expect(suggestFireSizePct({ ...base, stopDistancePct: 12 })).toEqual({
      addPct: 4.2,
      note: 'risk',
      stopDistancePct: 12,
    });
  });

  it('allows the floor size exactly at RISK_MIN_SIZE_PCT', () => {
    // 0.5 / 20% = 2.5 → allowed
    expect(suggestFireSizePct({ ...base, stopDistancePct: 20 })).toEqual({
      addPct: 2.5,
      note: 'risk',
      stopDistancePct: 20,
    });
  });

  it('rejects the fire when risk size falls below the floor', () => {
    // 0.5 / 25% = 2.0 < 2.5 → null
    expect(suggestFireSizePct({ ...base, stopDistancePct: 25 })).toBeNull();
  });

  it('falls back to 2×ATR% when no stop distance is known', () => {
    // atr14=6 on ref 100 → 12% → risk binds → 4.2
    expect(suggestFireSizePct({ ...base, atr14: 6, referencePrice: 100 })).toEqual({
      addPct: 4.2,
      note: 'risk',
      stopDistancePct: 12,
    });
  });

  it('prefers actual stop distance over ATR fallback', () => {
    // actual stop 6% → riskCap = 8.3 (clip binds); ATR fallback would be 20% → 2.5
    expect(
      suggestFireSizePct({
        ...base,
        stopDistancePct: 6,
        atr14: 10,
        referencePrice: 100,
      }),
    ).toEqual({ addPct: 5, note: 'clip', stopDistancePct: 6 });
  });

  it('still binds to concentration rooms when tighter than risk cap', () => {
    // risk cap = 0.5/0.10 = 5 → sleeve room 2 binds instead
    expect(
      suggestFireSizePct({
        ...base,
        stopDistancePct: 10,
        sleeveExposurePct: 58,
        positionRangeHint: '50%-60%',
      }),
    ).toEqual({ addPct: 2, note: 'sleeve', stopDistancePct: 10 });
  });

  it('does not bind risk on ADD with near-zero cushion (stop above ref)', () => {
    // negative distance → no risk cap → clip
    expect(suggestFireSizePct({ ...base, stopDistancePct: -1 })).toEqual({
      addPct: 5,
      note: 'clip',
      stopDistancePct: null,
    });
  });
});

describe('V7.0-02 risk-parity sizing (deriveActionCard)', () => {
  const mainline = allowSet([['半导体', '5D_TOP3']]);
  it('BUY with wide stop shrinks Suggest% and reports stop distance', () => {
    const card = deriveActionCard({
      symbol: 'CN:688256',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 88,
        buyZoneHigh: 100,
        stopLossParts: { atr14: 4 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:688256' },
      currentPrice: 99,
      mainlineAllow: mainline,
      sleeveExposurePct: 20,
      sectorExposureByIndustry: new Map([['半导体', 0]]),
    });
    expect(card.action).toBe('BUY');
    // stop dist = (100 − 88)/100 = 12% → 0.5/0.12 = 4.166 → 4.2
    expect(card.sizeStopDistancePct).toBeCloseTo(12, 6);
    expect(card.suggestAddPct).toBe(4.2);
    expect(card.suggestSizeNote).toBe('risk');
  });

  it('ADD sizes against exitStop cushion', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGateFixed,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9.2,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: {
        symbol: 'CN:600000',
        costPrice: 9,
        positionPct: 5,
        maxPrice: 10.5,
        entryDate: '2026-08-01',
      },
      currentPrice: 10,
      mainlineAllow: mainline,
      sleeveExposurePct: 20,
      sectorExposureByIndustry: new Map([['半导体', 5]]),
    });
    // OPT-099: held S-3 lines — hard stop = cost×0.95 = 8.55; trail = peak×0.92
    // = 10.5×0.92 = 9.66 (armed from entry); exitStop = max(8.55, 9.66) = 9.66
    // stop dist = (10 − 9.66)/10 = 3.4% → risk cap = 50/3.4 ≈ 14.7 → clip binds
    expect(card.action).toBe('ADD');
    expect(card.sizeStopDistancePct).toBeCloseTo(3.4, 6);
    expect(card.suggestAddPct).toBe(5);
    expect(card.suggestSizeNote).toBe('clip');
  });

  it('BUY with no stop data degrades to clip sizing (ATR fallback unavailable)', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: mainline,
      sleeveExposurePct: 20,
      sectorExposureByIndustry: new Map([['半导体', 0]]),
    });
    expect(card.action).toBe('BUY');
    expect(card.suggestAddPct).toBe(5);
    expect(card.suggestSizeNote).toBe('clip');
  });
});

describe('evaluateHeldTrimGates', () => {
  it('DEFEND trims first', () => {
    expect(
      evaluateHeldTrimGates({
        mode: 'DEFEND',
        industryName: '半导体',
        mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
      }),
    ).toEqual({ trim: true, why: 'GATE_DEFEND' });
  });

  it('exempts GATE_DEFEND trim for defensive whitelist holdings', () => {
    expect(
      evaluateHeldTrimGates({
        mode: 'DEFEND',
        industryName: '石油石化',
        mainlineAllow: allowSet([['石油石化', '5D_TOP3']]),
        exemptDefendTrim: true,
      }),
    ).toEqual({ trim: false, why: null });
  });

  it('mainline fade when ready and industry out', () => {
    expect(
      evaluateHeldTrimGates({
        mode: 'ATTACK',
        industryName: '白酒',
        mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
      }),
    ).toEqual({ trim: true, why: 'MAINLINE_FADE' });
  });
});

describe('V6.2 TimeLock + Defensive Sleeve + Zero-Pos', () => {
  it('1.1 DEFEND 10:30 → WATCH TIME_LOCK_WEAK_REGIME even with Score 95', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: defendGate,
      trendok: {
        score: 95,
        trendOk: true,
        buyAction: 'buy',
        stopLossPrice: 9,
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
      marketRegime: 'Weak',
      now: shanghaiAt(10, 30),
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('TIME_LOCK_WEAK_REGIME');
  });

  it('1.2 DEFEND 14:31 defensive eligible → BUY Suggest%≤5', () => {
    const card = deriveActionCard({
      symbol: 'CN:601857',
      gate: defendGate,
      trendok: {
        score: 75,
        trendOk: true,
        buyAction: 'buy',
        buyZoneHigh: 10.5,
        stopLossPrice: 9,
        values: {
          emIndustry: '石油石化',
          industryFlowReasons: ['industry_flow_5d_top3'],
          ema10: 9.8,
        },
      },
      position: { symbol: 'CN:601857' },
      currentPrice: 10,
      mainlineAllow: allowSet([['石油石化', '5D_TOP3']]),
      marketRegime: 'Weak',
      defensiveSleeveExposurePct: 0,
      now: shanghaiAt(14, 31),
    });
    expect(card.action).toBe('BUY');
    expect(card.why).toBe('DEFENSIVE_SLEEVE_ALLOW');
    expect(card.suggestAddPct).toBe(5);
    expect(card.hardStop).toBeGreaterThanOrEqual(10 * 0.965);
  });

  it('1.3 ATTACK 10:00 skips TimeLock', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        trendOk: true,
        buyAction: 'buy',
        stopLossPrice: 9,
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
      marketRegime: 'Strong',
      now: shanghaiAt(10, 0),
    });
    expect(card.action).toBe('BUY');
    expect(card.why).not.toMatch(/TIME_LOCK|MARKET_CLOSING/);
  });

  it('2.1 semiconductor under DEFEND stays WATCH; oil BUY', () => {
    const semi = deriveActionCard({
      symbol: 'CN:688981',
      gate: defendGate,
      trendok: {
        score: 90,
        trendOk: true,
        buyAction: 'buy',
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:688981' },
      currentPrice: 10,
      mainlineAllow: allowSet([
        ['半导体', '5D_TOP3'],
        ['石油石化', '5D_TOP3'],
      ]),
      marketRegime: 'Weak',
      now: shanghaiAt(14, 31),
    });
    expect(semi.action).toBe('WATCH');
    expect(semi.why).toBe('GATE_BLOCK_NEW');

    const oil = deriveActionCard({
      symbol: 'CN:601857',
      gate: defendGate,
      trendok: {
        score: 75,
        trendOk: true,
        buyZoneHigh: 11,
        values: { emIndustry: '石油石化' },
      },
      position: { symbol: 'CN:601857' },
      currentPrice: 10,
      mainlineAllow: allowSet([['石油石化', '5D_TOP3']]),
      marketRegime: 'Weak',
      defensiveSleeveExposurePct: 0,
      now: shanghaiAt(14, 31),
    });
    expect(oil.action).toBe('BUY');
    expect(oil.why).toBe('DEFENSIVE_SLEEVE_ALLOW');
    expect(oil.suggestAddPct).toBe(5);
  });

  it('2.2 defensive sleeve at 10% → SLEEVE_CAP_BLOCK', () => {
    const card = deriveActionCard({
      symbol: 'CN:601857',
      gate: defendGate,
      trendok: {
        score: 75,
        trendOk: true,
        values: { emIndustry: '石油石化' },
      },
      position: { symbol: 'CN:601857' },
      currentPrice: 10,
      mainlineAllow: allowSet([['石油石化', '5D_TOP3']]),
      marketRegime: 'Weak',
      defensiveSleeveExposurePct: 10,
      now: shanghaiAt(14, 31),
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('SLEEVE_CAP_BLOCK');
  });

  it('3.1 zero-pos clears entryDate/cost so no ENTRY_DATE_MISSING HOLD', () => {
    // Residual cost with Pos%=0 still counts as held (pre-cleanup bug).
    expect(
      isHeldPosition({
        symbol: 'CN:000977',
        positionPct: 0,
        costPrice: 12,
        entryDate: null,
      }),
    ).toBe(true);

    const cleaned = {
      symbol: 'CN:000977',
      positionPct: 0 as number | null,
      costPrice: null as number | null,
      entryDate: null as string | null,
      maxPrice: null as number | null,
    };
    expect(isHeldPosition(cleaned)).toBe(false);
    const card = deriveActionCard({
      symbol: 'CN:000977',
      gate: attackGate,
      trendok: { score: 50, trendOk: true, values: { emIndustry: '半导体' } },
      position: cleaned,
      currentPrice: 11,
      mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
    });
    expect(card.action).not.toBe('HOLD');
    expect(card.why).not.toBe('ENTRY_DATE_MISSING');
  });

  it('3.2 Alpha S → WATCH_SILENT; low score → PURGE after flat', () => {
    const silent = deriveActionCard({
      symbol: 'CN:000977',
      gate: attackGate,
      trendok: { score: 10, trendOk: false, values: { emIndustry: '半导体' } },
      position: { symbol: 'CN:000977', positionPct: 0 },
      currentPrice: 10,
      mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
      catalyst: { maxGrade: 'S' },
    });
    expect(silent.action).toBe('WATCH_SILENT');
    expect(silent.why).toBe('ALPHA_S_WATCH');

    const purge = deriveActionCard({
      symbol: 'CN:000977',
      gate: attackGate,
      trendok: { score: 10, trendOk: false, values: { emIndustry: '半导体' } },
      position: { symbol: 'CN:000977', positionPct: 0 },
      currentPrice: 10,
      mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
    });
    expect(purge.action).toBe('PURGE');
    expect(purge.why).toBe('PURGE_GC');
  });

  it('resolveDefensiveHardStop prefers tighter of EMA10 and -3.5%', () => {
    expect(resolveDefensiveHardStop({ ema10: 9.5, currentPrice: 10 })).toBeCloseTo(9.65, 6);
    expect(resolveDefensiveHardStop({ ema10: 9.8, currentPrice: 10 })).toBeCloseTo(9.8, 6);
    expect(resolveDefensiveHardStop({ ema10: null, currentPrice: 10 })).toBeCloseTo(9.65, 6);
  });

  it('checkExecutionTimeLock MARKET_CLOSING_LOCK after 14:50', () => {
    expect(
      checkExecutionTimeLock({
        now: shanghaiAt(14, 51),
        gateMode: 'DEFEND',
        marketRegime: 'Weak',
      }).why,
    ).toBe('MARKET_CLOSING_LOCK');
  });
});

describe('V6.3 WEAK_ATTACK + TrendOK recovering', () => {
  const weakAttackGate: ExecutionGate = {
    ...attackGate,
    mode: 'WEAK_ATTACK',
    allowNewEntries: true,
    marketRegime: 'Strong',
    srvLevel: 'Extreme_High',
    srvOverlapCount: 0,
    reasons: ['SRV_EXTREME_HIGH', 'INTRADAY_OVERFLOW_OVERRIDE'],
    overflowSector: '电子',
    overflowInflowYi: 726,
    satelliteNote: '极端资金流豁免；允许 5% 先锋仓试探',
  };

  it('WEAK_ATTACK allows BUY with Suggest%≤5', () => {
    const card = deriveActionCard({
      symbol: 'CN:300308',
      gate: weakAttackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        trendOk: true,
        buyAction: 'buy',
        buyZoneHigh: 120,
        stopLossPrice: 100,
        values: { emIndustry: '电子' },
      },
      position: { symbol: 'CN:300308' },
      currentPrice: 110,
      mainlineAllow: allowSet([['电子', 'MOMENTUM']]),
      marketRegime: 'Strong',
      now: shanghaiAt(14, 35),
    });
    expect(card.action).toBe('BUY');
    expect(card.suggestAddPct).toBeLessThanOrEqual(5);
    expect(card.suggestAddPct).toBeGreaterThan(0);
  });

  it('WEAK_ATTACK does not GATE_DEFEND trim', () => {
    expect(
      evaluateHeldTrimGates({
        mode: 'WEAK_ATTACK',
        industryName: '电子',
        mainlineAllow: allowSet([['电子', 'MOMENTUM']]),
      }),
    ).toEqual({ trim: false, why: null });
  });

  it('WEAK_ATTACK after 14:50 → MARKET_CLOSING_LOCK', () => {
    expect(
      checkExecutionTimeLock({
        now: shanghaiAt(14, 51),
        gateMode: 'WEAK_ATTACK',
        marketRegime: 'Strong',
      }).why,
    ).toBe('MARKET_CLOSING_LOCK');
  });

  it('Alpha S recovering unlocks WATCH_SILENT → TREND_RECOVERING', () => {
    const card = deriveActionCard({
      symbol: 'CN:300308',
      gate: defendGate,
      trendok: {
        score: 60,
        trendOk: true,
        trendStatus: 'recovering',
        buyAction: 'avoid',
        values: { emIndustry: '电子' },
      },
      position: { symbol: 'CN:300308' },
      currentPrice: 110,
      catalyst: { maxGrade: 'S', catalystScore: 99 },
      now: shanghaiAt(14, 35),
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('TREND_RECOVERING');
  });

  it('recovering with low score still escapes PURGE via purge-candidate branch', () => {
    const card = deriveActionCard({
      symbol: 'CN:300502',
      gate: defendGate,
      trendok: {
        score: 10,
        trendOk: false,
        trendStatus: 'recovering',
        buyAction: 'avoid',
        values: { emIndustry: '电子' },
      },
      position: { symbol: 'CN:300502' },
      currentPrice: 50,
      catalyst: { maxGrade: 'S' },
      now: shanghaiAt(14, 35),
    });
    expect(card.action).toBe('WATCH');
    expect(card.why).toBe('TREND_RECOVERING');
  });
});

describe('correlation cluster cap (V7.0-01 / L3-P5)', () => {
  it('blocks new entries when the cluster is at/over 30%', () => {
    expect(isCorrelationClusterBlocked(29.9)).toBe(false);
    expect(isCorrelationClusterBlocked(30)).toBe(true);
    expect(isCorrelationClusterBlocked(34.2)).toBe(true);
    expect(isCorrelationClusterBlocked(null)).toBe(false);
    expect(isCorrelationClusterBlocked(undefined)).toBe(false);
  });

  it('returns CORRELATION_CAP_BLOCK for a new BUY in an over-limit cluster', () => {
    const r = evaluateNewEntryGates({
      industryName: '半导体',
      mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
      trendOk: true,
      score: 90,
      clusterExposurePct: 34.2,
    });
    expect(r.ok).toBe(false);
    expect(r.why).toBe('CORRELATION_CAP_BLOCK');
  });

  it('lets entries through when the cluster is under the cap', () => {
    const r = evaluateNewEntryGates({
      industryName: '半导体',
      mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
      trendOk: true,
      score: 90,
      clusterExposurePct: 12.5,
    });
    expect(r.ok).toBe(true);
  });

  it('S-3 candidates skip the cluster + sector caps (user-approved 2026-08-09)', () => {
    const r = evaluateNewEntryGates({
      industryName: '半导体',
      mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
      trendOk: true,
      score: 90,
      clusterExposurePct: 34.2,
      sectorExposureByIndustry: new Map([['半导体', 55]]),
      isS3Candidate: true,
    });
    expect(r.ok).toBe(true);
    expect(r.why).not.toBe('SECTOR_CONC_BLOCK');
    expect(r.why).not.toBe('CORRELATION_CAP_BLOCK');
  });

  it('S-3 candidate Suggest% ignores sector/cluster room but keeps clip', () => {
    const size = suggestFireSizePct({
      industryName: '半导体',
      sectorExposureByIndustry: new Map([['半导体', 60]]),
      roomCorrelation: 0.5,
      isS3Candidate: true,
    });
    expect(size?.addPct).toBe(5);
    expect(size?.note).toBe('clip');
  });

  it('non-S-3 Suggest% still binds sector room', () => {
    const size = suggestFireSizePct({
      industryName: '半导体',
      sectorExposureByIndustry: new Map([['半导体', 29]]),
    });
    expect(size?.addPct).toBe(1);
    expect(size?.note).toBe('sector');
  });

  it('shrinks Suggest% when correlation room binds (note=correlation)', () => {
    const size = suggestFireSizePct({
      positionPct: 0,
      industryName: '半导体',
      sectorExposureByIndustry: new Map([['半导体', 5]]),
      sleeveExposurePct: 0,
      positionRangeHint: '0%-60%',
      roomCorrelation: 2.5, // cluster at 27.5% of 30%
      isEtf: false,
    });
    expect(size).not.toBeNull();
    expect(size!.addPct).toBe(2.5);
    expect(size!.note).toBe('correlation');
  });

  it('ignores correlation room when absent (default Infinity)', () => {
    const size = suggestFireSizePct({
      positionPct: 0,
      industryName: '半导体',
      sectorExposureByIndustry: new Map([['半导体', 0]]),
      sleeveExposurePct: 0,
      positionRangeHint: '0%-60%',
      isEtf: false,
    });
    expect(size!.note).not.toBe('correlation');
  });
});

describe('H4 boundary matrix (2026-08-08 gate)', () => {
  // -- suggestFireSizePct: full / negative room / ETF exemption --
  it('returns null when positionPct is exactly at the 15% single cap (zero room)', () => {
    expect(
      suggestFireSizePct({
        positionPct: 15,
        industryName: '半导体',
        sectorExposureByIndustry: new Map([['半导体', 0]]),
        sleeveExposurePct: 0,
        positionRangeHint: '50%-60%',
      }),
    ).toBeNull();
  });

  it('returns null when positionPct exceeds the single cap (negative single room)', () => {
    expect(
      suggestFireSizePct({
        positionPct: 18,
        industryName: '半导体',
        sectorExposureByIndustry: new Map([['半导体', 0]]),
        sleeveExposurePct: 0,
        positionRangeHint: '50%-60%',
      }),
    ).toBeNull();
  });

  it('returns null when the sector sum already exceeds the 30% cap (negative sector room)', () => {
    expect(
      suggestFireSizePct({
        positionPct: 0,
        industryName: '半导体',
        sectorExposureByIndustry: new Map([['半导体', 35]]),
        sleeveExposurePct: 0,
        positionRangeHint: '50%-60%',
      }),
    ).toBeNull();
  });

  it('returns null when sleeve is exactly at the hint max (zero sleeve room)', () => {
    expect(
      suggestFireSizePct({
        positionPct: 0,
        industryName: '半导体',
        sectorExposureByIndustry: new Map([['半导体', 0]]),
        sleeveExposurePct: 60,
        positionRangeHint: '50%-60%',
      }),
    ).toBeNull();
  });

  it('returns null when sleeve exceeds the hint max (negative sleeve room)', () => {
    expect(
      suggestFireSizePct({
        positionPct: 0,
        industryName: '半导体',
        sectorExposureByIndustry: new Map([['半导体', 0]]),
        sleeveExposurePct: 62,
        positionRangeHint: '50%-60%',
      }),
    ).toBeNull();
  });

  it('returns null when correlation room is negative (cluster over the 30% cap)', () => {
    expect(
      suggestFireSizePct({
        positionPct: 0,
        industryName: '半导体',
        sectorExposureByIndustry: new Map([['半导体', 0]]),
        sleeveExposurePct: 0,
        positionRangeHint: '50%-60%',
        roomCorrelation: -2,
      }),
    ).toBeNull();
  });

  it('rejects tiny room below 0.1 pct points', () => {
    expect(
      suggestFireSizePct({
        positionPct: 0,
        industryName: '半导体',
        sectorExposureByIndustry: new Map([['半导体', 29.95]]),
        sleeveExposurePct: 0,
        positionRangeHint: '50%-60%',
      }),
    ).toBeNull();
  });

  it('ETF is exempt from the single-name cap inside suggestFireSizePct', () => {
    expect(
      suggestFireSizePct({
        positionPct: 14.9, // would be near-zero room for a stock
        industryName: '半导体',
        sectorExposureByIndustry: new Map([['半导体', 0]]),
        sleeveExposurePct: 40,
        positionRangeHint: '50%-60%',
        isEtf: true,
      }),
    ).toEqual({ addPct: 5, note: 'clip', stopDistancePct: null });
  });

  it('note prefers sleeve over clip when both rooms tie at the clip value', () => {
    // roomSleeve = 60 - 55 = 5 === clip → sleeve note (checked before clip).
    expect(
      suggestFireSizePct({
        positionPct: 0,
        industryName: '半导体',
        sectorExposureByIndustry: new Map([['半导体', 0]]),
        sleeveExposurePct: 55,
        positionRangeHint: '50%-60%',
      }),
    ).toEqual({ addPct: 5, note: 'sleeve', stopDistancePct: null });
  });

  it('risk cap exactly equal to clip stays note=clip (risk note requires strictly tighter)', () => {
    // stop distance 10% → riskCap = 0.5/(0.1) = 5 === clip → not labelled risk.
    expect(
      suggestFireSizePct({
        positionPct: 0,
        industryName: '半导体',
        sectorExposureByIndustry: new Map([['半导体', 0]]),
        sleeveExposurePct: 0,
        positionRangeHint: '50%-60%',
        stopDistancePct: 10,
      }),
    ).toEqual({ addPct: 5, note: 'clip', stopDistancePct: 10 });
  });

  // -- stop ratchet: max(hardStop, trailStop) --
  it('ratchet: trailStop above hardStop wins the exit stop', () => {
    // pnl 20% > 10%, peak 12, atr14 0.5 → trailStop = 12 - 1 = 11 > hardStop 8.
    const out = deriveTriggerAndTrail({
      hardStop: 8,
      costPrice: 10,
      maxPrice: 12,
      current: 12,
      atr14: 0.5,
    });
    expect(out.trailArmed).toBe(true);
    expect(out.trailStop).toBe(11);
    expect(out.exitStop).toBe(11);
  });

  it('ratchet: hardStop above trailStop wins the exit stop', () => {
    // trailStop = 12 - 1 = 11 < hardStop 11.5 → exitStop = 11.5 (stop only ratchets up).
    const out = deriveTriggerAndTrail({
      hardStop: 11.5,
      costPrice: 10,
      maxPrice: 12,
      current: 12,
      atr14: 0.5,
    });
    expect(out.trailArmed).toBe(true);
    expect(out.trailStop).toBe(11);
    expect(out.exitStop).toBe(11.5);
  });

  it('trail never arms below +10% pnl even with a peak and ATR', () => {
    const out = deriveTriggerAndTrail({
      hardStop: 9,
      costPrice: 10,
      maxPrice: 10.8,
      current: 10.8,
      atr14: 0.5,
    });
    expect(out.trailArmed).toBe(false);
    expect(out.trailStop).toBeNull();
    expect(out.exitStop).toBe(9);
  });

  it('deriveActionCard: BUY in a nearly-full cluster sizes to correlation room', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000' },
      currentPrice: 10,
      mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
      sleeveExposurePct: 40,
      sectorExposureByIndustry: new Map([['半导体', 5]]),
      clusterExposurePct: 27.5, // room = 2.5 → binds below the 5% clip
    });
    expect(card.action).toBe('BUY');
    expect(card.suggestAddPct).toBe(2.5);
    expect(card.suggestSizeNote).toBe('correlation');
  });

  it('deriveActionCard: ADD is blocked in an over-limit cluster (CORRELATION_CAP_BLOCK)', () => {
    const card = deriveActionCard({
      symbol: 'CN:600000',
      gate: attackGate,
      trendok: {
        score: BUY_SCORE_MIN,
        buyAction: 'buy',
        stopLossPrice: 9,
        stopLossParts: { atr14: 0.3 },
        values: { emIndustry: '半导体' },
      },
      position: { symbol: 'CN:600000', positionPct: 5, costPrice: 10 },
      currentPrice: 10,
      mainlineAllow: allowSet([['半导体', '5D_TOP3']]),
      sleeveExposurePct: 40,
      sectorExposureByIndustry: new Map([['半导体', 5]]),
      clusterExposurePct: 31,
    });
    expect(card.action).toBe('HOLD');
    expect(card.why).toBe('CORRELATION_CAP_BLOCK');
  });
});
