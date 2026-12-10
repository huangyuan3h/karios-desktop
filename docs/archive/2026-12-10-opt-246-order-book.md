# OPT-246 下单只出自母港 M30 · 归档于 2026-12-10

## 当时的目标

- `docs/optimization-checklist.md` OPT-246
- 月末 2 状态继续给人看，但不做今日买卖，也不回写 `/settings/strategy-mode`

## 实际做了什么

- `order_book_mode()` 固定返回 `homeport`（时间线键 `homeport_m30`）。存储的 `strategy_mode` 仍可被 Settings 读写，但不再驱动操作卡、Bark 14:30 推送和 `/api/notifications`。
- `WatchlistPage` 去掉 `pushStrategyModeToServer(regime target)`。`PortfolioHealthCard` 固定母港。
- `RegimeAutoCard` 改为「记分板 · 本月 2 状态目标」，无买卖。`GET /watchlist/regime-target` 仍只读。
- 回测页、策略目录、时间线各档未删。

## 验证

- 后端：`test_watchlist_regime_target`、`test_settings`、`test_notifications`、`test_satellite_live`，57 passed。
- 前端：WatchlistPage、RegimeAutoCard、strategy-settings、notifications query、NotificationHub，22 passed。
- `ruff check` 覆盖到的改动文件通过。

## 后续

- 下一条是 OPT-247：`paper_log.csv` 收盘后自动补齐。
- OPT-249 再把 agent 读接口收成同一本母港指令。本条没有改 agent 合同。
