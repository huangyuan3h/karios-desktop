# OPT-249 Agent 读母港指令 · 归档于 2026-12-10

## 当时的目标

- `docs/optimization-checklist.md` OPT-249
- 给 bot 一个稳定只读：今日只执行母港 M30，五列记分板看得见但不能下单

## 实际做了什么

- `GET /v1/agent/operator-book`。`book` 恒为 `homeport_m30`。存储的策略档只被读过并丢弃。
- `orders` 来自母港 `compose_daily_adjust` 的调整行（标的、方向、比例、有总资金和价格时的整手、截止时点、原因码）。
- `scoreboard` 是实盘、跟母港、2 状态、港湾、H2-a25 的最近净值，外加本月 regime 目标。目标上没有买卖字段。
- `paper_log` 最后日期落后最近收盘日超过 2 个交易日，或母港指令读不出来，则 `fresh=false`、`orders=[]`、`idleReason` 写明原因。
- `health` 留空对象。旧 `/v1/agent/*` 路由未删。

## 验证

- `tests/test_operator_book.py` 与 `tests/test_api.py::test_operator_book_endpoint_shape`，9 passed。
- `packages/shared` 的 `operatorBook.test.ts`，2 passed。

## 后续

- OPT-248 才写入确认。OPT-250 再填 `health`。OPT-251 再改 bot 说明书。
