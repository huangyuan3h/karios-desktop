# S-3 CN 基线重冻：`light_red_block=True`（2026-12-19）

## 结论

**PASS** — 将 OPT-094 红灯日禁开（`light_red_block`）正式写入冻结 `S3_CONFIG`（仅 CN），
退休 live-only overlay。三窗（OOS2 / train / valid）相对同日关闭态 **+0.0pt 零劣化**；
long **+15.513pt / MDD −2.723pt**；holdout 与 live/paper 对齐（0 笔）。

- 新基线 tag：`s3-cn-baseline-20261219-light-red`
- 版本化基线：`services/data-sync-service/data/backtest_reports/walk_forward_baseline_20261219.json`
- SHA256（前 12 位）：`5b9d88711a8e`
- 上一版基线保留：`walk_forward_baseline_20260921.json`（未改动）

## 动机

live/paper 自 OPT-094 起已经默认开启红灯日禁开（`S3_LIGHT_RED_BLOCK = True`），但冻结
`S3_CONFIG` 中 `light_red_block` 缺省为 False，导致回测与 live/paper 存在
**live-only overlay 漂移**（例如 002406 这类红灯日交易在回测/对账口径里出现差异）。
本次按预注册重冻流程把 `"light_red_block": True` 正式写入冻结 `S3_CONFIG`，让
backtest / paper / live 回到单一真值，且 paper 侧改为从 `S3_CONFIG` 派生，防止再次漂移。

## 方法

1. 数据源：本机 Postgres（只读），`simulate()` 实测；除 `light_red_block` 外不改变任何
   `S3_CONFIG` 字段（`trailing_stop_pct` 保持 CN −8.0 / HK −12.0，`k=0`、`stop_loss_pct`、
   `score_threshold` 等全部不动）。
2. Before/After：同一数据快照下，仅切换 `light_red_block`（False → True）逐窗对照。
3. 固化：写 `light_red_block: True` 到 `S3_CONFIG`（仅 CN，`HK_S3_CONFIG` 不含该字段）后执行：

```bash
PYTHONPATH=src .venv/bin/python scripts/run_walk_forward.py \
  --windows OOS2,train,valid \
  --tag "s3-cn-baseline-20261219-light-red" \
  --save-baseline \
  --json data/backtest_reports/walk_forward_latest_light_red_20261219.json

PYTHONPATH=src .venv/bin/python scripts/run_walk_forward.py \
  --windows long,holdout \
  --tag "s3-cn-light-red-long-holdout-20261219" \
  --json data/backtest_reports/walk_forward_light_red_long_holdout_20261219.json
```

三窗输出与验证过的 AFTER 指标一致（totalNetPnlPct 33.802 / 38.761 / 38.686；
closed 83 / 52 / 16），随后才落盘基线。

## 实测对照（CN，2026-12-19 Asia/Shanghai）

红灯日计数：OOS2=129、train=32、valid=64、long=737、holdout=71。
HK 线不受影响（`light_red_block` 仅 CN）。

| 窗口 | Before total% | After total% | Δpt | Before MDD% | After MDD% | Before Sharpe | After Sharpe | Before closed | After closed | Before winRate | After winRate | Before CAGR% | After CAGR% | Before Calmar | After Calmar |
|------|---------------|--------------|-----|-------------|------------|---------------|--------------|---------------|--------------|----------------|---------------|--------------|--------------|---------------|--------------|
| OOS2 | 33.802 | 33.802 | +0.0 | 14.391 | 14.391 | 1.50 | 1.50 | 83 | 83 | 0.446 | 0.446 | 33.83 | 33.83 | 2.35 | 2.35 |
| train | 38.761 | 38.761 | +0.0 | 11.240 | 11.240 | 2.82 | 2.82 | 52 | 52 | 0.442 | 0.442 | 91.61 | 91.61 | 8.15 | 8.15 |
| valid | 38.686 | 38.686 | +0.0 | 8.881 | 8.881 | 3.20 | 3.20 | 16 | 16 | 0.750 | 0.750 | 111.97 | 111.97 | 12.61 | 12.61 |
| long | 77.713 | 93.226 | +15.513 | 37.485 | 34.762 | 0.68 | 0.86 | 416 | 369 | 0.334 | 0.363 | 12.15 | 14.03 | 0.32 | 0.40 |
| holdout | -0.432 | 0.000 | +0.432 | 0.522 | 0.000 | -1.07 | null | 1 | 0 | 0.000 | null | -0.86 | 0.00 | -1.64 | null |

> 注：与上一份冻结文件 `walk_forward_baseline_20260921.json`（OOS2 +37.3 / train +39.0 /
> valid +38.7）相比，三窗的差异来自 2026-09-21 之后数据/引擎快照的自然漂移，并非本次参数变更；
> 本次变更本身的 before/after 对照为同快照同口径（上表），三窗严格持平。

## 裁决

- 三窗铁律：**PASS** — OOS2 / train / valid 相对关闭态完全一致（0 劣化）。
- 额外窗口：long 收益 +15.513pt、MDD 改善 2.723pt、Sharpe 0.68→0.86、Calmar 0.32→0.40；
  holdout 从 1 笔亏损变为 0 笔（与 live/paper 行为一致，不再有 overlay 漂移）。
- 参数范围：仅 `S3_CONFIG["light_red_block"] = True`（CN only）；其余参数零改动。

## 文件变更

- `services/data-sync-service/src/data_sync_service/service/strategy_config.py`
  — `S3_CONFIG` 增加 `"light_red_block": True`（不加入 `HK_S3_CONFIG`）。
- `services/data-sync-service/src/data_sync_service/service/paper_s3.py`
  — `S3_LIGHT_RED_BLOCK = bool(S3_CONFIG["light_red_block"])`，移除 live-only overlay 注释。
- `services/data-sync-service/data/backtest_reports/walk_forward_baseline.json`
  — 当前指针更新为新基线。
- `services/data-sync-service/data/backtest_reports/walk_forward_baseline_20261219.json`
  — 不可变版本化副本（sha256 `5b9d88711a8e`）。
- `services/data-sync-service/data/backtest_reports/walk_forward_latest_light_red_20261219.json`
  — 三窗本次运行报告。
- `services/data-sync-service/data/backtest_reports/walk_forward_light_red_long_holdout_20261219.json`
  — long/holdout 本次运行报告。
- `services/data-sync-service/tests/test_strategy_config_parity.py`
  — 断言 `S3_CONFIG["light_red_block"] is True` 且与 `paper_s3.S3_LIGHT_RED_BLOCK` 一致、
  `HK_S3_CONFIG` 不含该字段。
- `services/data-sync-service/tests/test_paper_s3.py`
  — 更新红灯日测试注释（不再是 pending re-freeze）。
- `docs/modules/strategy-recipes.md`、`docs/modules/strategy-params.md`
  — 更新 `light_red_block` 真值/变更记录。
- 本文档。
