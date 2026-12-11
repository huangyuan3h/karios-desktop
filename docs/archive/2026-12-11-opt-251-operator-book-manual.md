# OPT-251 Bot 说明书改指母港合同 · 归档于 2026-12-11

## 当时的目标

- `docs/optimization-checklist.md` OPT-251
- 让决策 bot 只执行 operator-book，不再从自选或 explain 里发明订单

## 实际做了什么

- `apps/ai-service` 的决策系统说明：只执行 `GET /v1/agent/operator-book` 的 `orders`；`fresh=false` 说今日不动作；确认走 `POST /v1/agent/operator-book/confirm`。
- 五列记分板只回答哪本账更高或更稳，不可执行。改跟随只在复核日由人按 paper 计划决定。
- 权威顺序：冻结出场 → 母港当日指令 → 人已确认的覆盖 → 记分板 → 对话。
- cookbook 文首写明日常只调读和确认。原来的四个业务端点标成原料。
- `docs/modules/downstream-ai-prompt.md` 的权威层级与上面一致。角色口吻未改。`/v1/explain` 仍在。

## 验证

- `apps/ai-service` `decision.test.ts` 12 passed。类型检查通过。

## 后续

- 2026-12-15 只记过程复核（月末切换、日志连续、这一月相对母港的差距）。不改跟随。
