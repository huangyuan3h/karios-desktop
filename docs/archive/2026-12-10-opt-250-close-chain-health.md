# OPT-250 收盘链健康写进母港合同 · 归档于 2026-12-10

## 当时的目标

- `docs/optimization-checklist.md` OPT-250
- 把收盘链是否可执行写进同一份 operator-book，不另开健康页

## 实际做了什么

- `GET /v1/agent/operator-book` 的 `health` 有四项：`panel1430`、`pool`、`parking`、`paperLog`。
- 14:30 面板日期必须是最近收盘日，覆盖率不低于 `MIN_BREADTH_COVERAGE`（0.2）。自选池必须有一次 `skipped=false` 且已应用的运行。停车镜像看 `sleeve_paper_recon.ok`。`paperLog` 记下最后日期，落后超过 2 个交易日为失败。
- 任一项失败：`fresh=false`，`idleReason` 写第一项失败的原因，`orders=[]`。`book` 仍是 `homeport_m30`。
- 母港操作卡在 `fresh=false` 时显示「今日不动作」和同一句原因，并收起操作清单。

## 验证

- `tests/test_operator_book.py`：面板日期不是今日、自选池运行被跳过，两条都是空订单。12 passed。
- `packages/shared` 的 `operatorBook.test.ts`：填实后的 `health` 可解析，合同上多出的字段不影响 `book` 与 `orders`。
- `PortfolioHealthCard.test.tsx`：合同不新鲜时结论是「今日不动作」，没有操作行。22 passed。

## 后续

- OPT-251 把 bot 说明书改到这份合同：只执行 `orders`，`fresh=false` 就说今日不动作。
