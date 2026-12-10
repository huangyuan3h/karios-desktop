# OPT-184 Live 侧日历过滤残余 · 归档于 2026-12-10

## 当时的目标
- `docs/optimization-checklist.md` OPT-184：恐慌冷却与 RS 20 日窗口不再把港股独有交易日算进 A 股日历。

## 实际做了什么
- `get_panic_cooldown` 改为调用 `backtest_engine._load_calendar(..., "CN")`，与 OPT-183 回测日历同一实现。
- `compute_rs_ranks` 的 as-of 日期和 21 个交易日窗口加上 `ts_code NOT LIKE '%.HK'`。
- 排名池本身不变：窗口内有 K 线的名字（含与 A 股同日交易的港股）仍参与百分位。策略参数未改。

## 验证 / 数据
- `test_panic_cooldown_uses_cn_calendar`
- `test_panic_cooldown_empty_cn_calendar_stays_on_panic_day`
- `test_compute_rs_ranks_window_excludes_hk_sessions`
- 既有 `test_compute_rs_ranks_returns_percentiles` 仍绿。

## 后续影响 / 留给谁
- 冷却结束日和 RS 百分位只在「最近 21 个会话里夹了港股假期」时与旧口径不同；平时两边市场同开，结果不变。
- 未做：`fin_panel` 的全表 `DISTINCT trade_date`（不在本条范围）。
