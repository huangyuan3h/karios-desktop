
import { describe, expect, it } from 'vitest';
import { deriveActionCard } from '@/lib/execution-action';

const defendGate = { mode: 'DEFEND' } as never;

function parkingCard(symbol: string, position: Record<string, unknown>, stopLossPrice: number, currentPrice: number) {
  return deriveActionCard({
    symbol,
    gate: defendGate,
    trendok: { score: 50, stopLossPrice, stopLossParts: { atr14: 0.2 } } as never,
    position: { symbol, ...position } as never,
    currentPrice,
    todaySh: '2027-01-01',
  });
}

describe('Harbor parking legs use the 8% trail, not the TrendOK structural stop', () => {
  it('511260 hardStop == currentPrice (clamped structural stop) is not HARD_STOP_HIT', () => {
    const card = parkingCard(
      'ETF:511260',
      { positionPct: 92.65, costPrice: 134.0717, maxPrice: 137.143, entryDate: '2026-09-22' },
      134.704,
      134.704,
    );
    expect(card.action).toBe('HOLD');
    expect(card.why).not.toBe('HARD_STOP_HIT');
    expect(card.hardStop).toBeCloseTo(137.143 * 0.92, 4);
  });

  it('518880 stored structural stop above price is not EXIT while trail is intact', () => {
    const card = parkingCard(
      'ETF:518880',
      { positionPct: 2.29, costPrice: 7.3757, maxPrice: 7.385, entryDate: '2026-12-23' },
      7.406963,
      7.297,
    );
    expect(card.action).toBe('HOLD');
    expect(card.why).not.toBe('HARD_STOP_HIT');
  });

  it('518880 real 8% trail breach still exits', () => {
    const card = parkingCard(
      'ETF:518880',
      { positionPct: 2.29, costPrice: 7.9, maxPrice: 8.0, entryDate: '2026-12-23' },
      7.4,
      7.3,
    );
    expect(card.action).toBe('EXIT');
    expect(card.why).toBe('HARD_STOP_HIT');
  });
});
