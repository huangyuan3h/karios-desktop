# OPT-248 确认写进现有两本账 · 归档于 2026-12-10

## 当时的目标

- `docs/optimization-checklist.md` OPT-248
- 人确认、改单、推迟或不跟时，写进已有的每日确认和选择账。不改跟随，不新开账本。

## 实际做了什么

- `POST /v1/agent/operator-book/confirm`。状态只允许 `confirmed` / `amended` / `deferred` / `rejected`。
- 决定走 `record_daily_confirm`，`mode` 固定 `homeport`，`kind=daily_confirm`。同一天再确认覆盖，不插第二行。
- `choice_paper_log.csv` 由 `service/choice_paper.py` 补当天一行。`live` 来自确认后的收益；确认且未给实盘收益时，实盘跟着母港。拒绝时两列分开。`two_state` 与 `h2a25` 抄当日 `paper_log`。港湾没有来源时记 0，note 写明缺港湾收益。
- 未收盘或缺利率时，实盘和跟母港都记 0，note 写明，不编造。
- 不写 `/settings/strategy-mode`，不改仓位、止损、权重。

## 验证

- `tests/test_choice_paper.py`：拒绝原油后 `live` 与 `m30_follow` 分叉，2 状态净值等于当日 paper 行；第二次 POST 仍是一行且净值不复利；未收盘与缺利率记 0；settings 写入未被调用。假 symbol，临时 CSV。
- `packages/shared` 的 `operatorBook.test.ts` 增加确认响应形状。

## 后续

- OPT-250 再填 `operator-book.health`。OPT-251 再改 bot 说明书，让它只执行这份合同并调用确认。
