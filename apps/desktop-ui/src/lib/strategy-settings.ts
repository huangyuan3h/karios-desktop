'use client';

import * as React from 'react';

import { loadJson, saveJson } from '@/lib/storage';

export type StrategyMode =
  | 'harbor'
  | 'homeport'
  | 'starport'
  | 'starship'
  | 'starship_robust'
  | 'starship_b'
  | 'twin_star';

/** v2 key: the legacy key only ever auto-held 'harbor' (pre-2026-09-14). */
const STORAGE_KEY = 'karios.strategyMode.v2';
const LEGACY_STORAGE_KEY = 'karios.strategyMode';

export const STRATEGY_MODES: readonly StrategyMode[] = [
  'homeport',
  'starship_b',
  'starship_robust',
  'starship',
  'starport',
  'harbor',
  'twin_star',
];

/**
 * Selected strategy (user decision 2026-10-04): 母港 M30 (70% harbor + 30%
 * B3 risk-budget, monthly rebalance) is the baseline and default everywhere.
 * 星舰 B stays selectable but is observation-only (revival needs rolling-40
 * sum positive AND monthly large-cap P&L positive).
 * Display/push only — the selected mode does not rewire order execution.
 */
export const DEFAULT_STRATEGY_MODE: StrategyMode = 'homeport';
/** Book that produces orders (OPT-246). Not the stored mode, not the regime target. */
export const ORDER_BOOK_MODE: StrategyMode = 'homeport';

export const STRATEGY_MODE_LABELS: Record<StrategyMode, string> = {
  harbor: '港湾',
  homeport: '母港',
  starport: '星港',
  starship: '星舰',
  starship_robust: '稳健星舰 H2-a25',
  starship_b: '星舰 B',
  twin_star: '双子星',
};

export const STRATEGY_MODE_TAGS: Record<StrategyMode, string> = {
  harbor: 'Live · 日落',
  homeport: '基线 · M30',
  starport: '均衡 · 数据档',
  starship: '进攻 · 前置未满',
  starship_robust: '现行 canonical · K3 风险',
  starship_b: '观察 · 待复活',
  twin_star: '并行 · 正式',
};

export const STRATEGY_MODE_DESCRIPTIONS: Record<StrategyMode, string> = {
  harbor:
    'S-3 择强核心 + 闲置现金 ETF 停车场。实盘（日落模式：维持运行，不再开发）；live决策由Yuan定。',
  homeport:
    '港湾 70% × B3 风险预算 30%（M30当前基线，回测月初再平衡 5bp/边；跟仓每周一次）。回撤浅、长期年化 21%。候选需三窗全超M30。',
  starport: '母港 × 卫星 0.2 曝露（当前数据验收最大权重）。数据收集默认档。',
  starship:
    '激进对照 = 卫星 + 闲置现金 100% 停 H2 趋势 ETF（2pt 迟滞换仓；long +962.7% / MDD −30.5 / SR 2.14）。卫星执行审计 ✅（容量 ≤5M）；进 Live 前置 = paper 3/20 + 用户风险授权。',
  starship_robust:
    '稳健星舰 H2-a25 = 卫星 + 闲置现金 25% 停 H2 ETF / 75% 停 B3 风险预算（5 资产 inverse-vol 月调）。现行研究/展示 canonical；long +738.5% / MDD −8.4 / SR 3.50，K1/K2/K4/K5 PASS、K3 风险未过。前置 = paper 3/20 + 风险授权。',
  starship_b:
    '星舰 B = 卫星 + 闲置现金 100% 停 {国债+黄金+纳指} 逆波动率（3 腿月频，因果 T−1）。观察档（基线已切M30；重启用需 rolling-40 sum转正 AND 月度大盘P&L转正）；long +669.6% / MDD −5.5 / SR 3.90。停放腿 3 只 ETF，好复制。',
  twin_star:
    '港湾核心 × 卫星 50/50（无仓日 100% 港湾）。五档正式并行档（展示口径，非 Live）；新成本 OOS2 +144.6/train +52.2/valid +24.5/long +299.8。',
};

function isStrategyMode(v: unknown): v is StrategyMode {
  return typeof v === 'string' && (STRATEGY_MODES as readonly string[]).includes(v);
}

/** Stored values from retired modes collapse to the current default. */
export function getStrategyMode(): StrategyMode {
  const v = loadJson<unknown>(STORAGE_KEY, null);
  if (isStrategyMode(v)) return v;
  try {
    window.localStorage.removeItem(LEGACY_STORAGE_KEY);
  } catch {
    // storage unavailable — fall through to the default
  }
  saveJson(STORAGE_KEY, DEFAULT_STRATEGY_MODE);
  return DEFAULT_STRATEGY_MODE;
}

export function setStrategyMode(mode: StrategyMode): void {
  saveJson(STORAGE_KEY, mode);
  pushStrategyModeToServer(mode);
  window.dispatchEvent(new Event('karios:strategy-mode'));
}

/**
 * OPT-223: mirror an **explicit user selection** to the backend so
 * Bark/notification copy is written for the strategy the user is watching.
 * Fire-and-forget — the UI stays usable when the backend is down.
 * Never call this on mount: the backend is the live source of truth and the
 * UI hydrates from it via `pullStrategyModeFromServer`.
 */
export function pushStrategyModeToServer(mode: StrategyMode = getStrategyMode()): void {
  void import('@/lib/api/client')
    .then(({ apiPutJson }) => apiPutJson('/api/settings/strategy-mode', { mode }))
    .catch(() => {
      // best-effort mirror; the backend keeps its current value
    });
}

let pullInFlight: Promise<void> | null = null;

/**
 * Hydrate the UI from the backend on load (backend = live source of truth,
 * 2026-11-12). If the server mode is valid and differs from localStorage,
 * adopt it and notify `useStrategyMode` listeners. A failed/invalid GET keeps
 * localStorage untouched. **Never PUTs** — only an explicit `setStrategyMode`
 * click may write the backend setting.
 *
 * Single in-flight promise: several mounts (or a remount) share one GET.
 */
export function pullStrategyModeFromServer(): Promise<void> {
  if (pullInFlight) return pullInFlight;
  pullInFlight = (async () => {
    try {
      const { apiGetJson } = await import('@/lib/api/client');
      const body = await apiGetJson<{ ok?: boolean; mode?: unknown }>(
        '/api/settings/strategy-mode',
      );
      if (!body || body.ok === false) return;
      const mode = body.mode;
      if (!isStrategyMode(mode)) return;
      const stored = loadJson<unknown>(STORAGE_KEY, null);
      if (stored === mode) return;
      saveJson(STORAGE_KEY, mode);
      window.dispatchEvent(new Event('karios:strategy-mode'));
    } catch {
      // backend unreachable / malformed — keep localStorage, never PUT
    } finally {
      pullInFlight = null;
    }
  })();
  return pullInFlight;
}

export function useStrategyMode(): StrategyMode {
  const [mode, setMode] = React.useState<StrategyMode>(() => getStrategyMode());
  React.useEffect(() => {
    const sync = () => setMode(getStrategyMode());
    window.addEventListener('karios:strategy-mode', sync);
    window.addEventListener('storage', sync);
    return () => {
      window.removeEventListener('karios:strategy-mode', sync);
      window.removeEventListener('storage', sync);
    };
  }, []);
  return mode;
}
