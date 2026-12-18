# Karios Desktop

个人 / 家庭投资**决策工作台**：把策略研究、选股与持仓、回测、执行记账和复盘放在同一个地方。

> **当前状态（2026-12-18 对齐）**
>
> - **默认 / 订单簿基线 = 母港 M30**：S-3 股票核心 + 港湾 ETF 停车场 + B3 风险预算。可重建配方见
>   [`docs/modules/strategy-recipes.md`](./docs/modules/strategy-recipes.md)；冻结的 S-3 参数以
>   `services/data-sync-service/src/data_sync_service/service/strategy_config.py` 为唯一代码真值。
> - **港湾 Harbor** 是 2026-09-13 起的**日落 Live 兼容档**（维持运行、不再开发）；M30 沿用其 S-3
>   核心与 ETF 停车场。
> - **星舰 B、稳健星舰 H2-a25、星港、2 状态 regime** 只用于研究 / 展示 / 人工对照，不接 Live。
> - **Live 不是自动交易**：真实下单由人完成；系统只负责信号、paper 账本、人工确认、提醒与回测。
> - 2026-10-04 之前文档里的“Live = 港湾 / 默认 = 其他档”均视为历史。**Agent 读取当前状态时以
>   `/v1/agent/operator-book`、`/v1/agent/judgment-brief`、`/v1/agent/decision-contract`、
>   `/settings/strategy-mode` 的返回为准；文档冲突时以 API / 代码为准。**

---

## 它现在是什么

- **面向的账户**：家庭资产中的**卫星仓**（专门用来追求更高收益的那部分资金）。房子、宽基 ETF、
  现金等核心仓在系统外配置；信号再强也不等于全家 all-in。
- **每天的使用方式**：人看 Web（Dashboard → Watchlist 的今日操作 → 确认 / 记账 / 复盘）；
  外部 Agent 通过只读 API 读取当前订单簿、判断包和说明。
- **已闭合的闭环**：数据同步 → 因子 / 回测 → S-3 / 母港信号 → Watchlist 今日操作 → paper 账本
  → 人工确认 → 提醒 → 收盘后对账 → 备份。

主要页面（侧边栏）：

- **Dashboard / Watchlist**：今日操作、持仓健康、决策上下文、执行时钟；
- **决策 Agent**：operator book、judgment brief、decision contract；
- **回测 / 因子库**：冻结基线、四窗验证、因子冷库与 S-Gap 观察；
- **Journal / Scheduler / Settings**：执行日志、调度状态、策略显示档位。

> 旧 `Screener / Industry Flow / Market Sentiment / News Brief` 的模块文档已迁到
> [`docs/archive/modules-legacy/`](./docs/archive/modules-legacy/)；其中部分旧页面仍可能保留，
> 但不再代表当前主流程。Tauri 桌面壳已退役（OPT-060），当前形态是浏览器 / PWA。

---

## 项目结构

| 目录 | 说明 |
|------|------|
| `apps/desktop-ui` | Next.js UI（页面 + PWA；运行形态：dev / 静态构建 / Docker） |
| `apps/ai-service` | Node / Hono + Vercel AI SDK，聊天、决策与报告辅助 |
| `services/data-sync-service` | Python FastAPI + APScheduler + Postgres：数据同步、回测、paper、调度 |
| `packages/shared` | 跨层 Zod schema 与 TypeScript 类型 |
| `docs` | 路线图、业务模块真值、回测实验、设计与归档 |

## 开发环境

前置：Node.js 22+、pnpm 9、Python 3.13+、uv、Postgres 16。根目录需要 `.env`
（`DATABASE_URL`、数据源 key 等；不要提交）。

```bash
pnpm install:all
cp .env.example .env                      # 填入本地配置
cd services/data-sync-service
PYTHONPATH=src uv run alembic upgrade head
cd ../..
pnpm dev
```

> `pnpm dev` 是**开发模式**：它会清掉占用 3000/3001/4310/4330 的进程（包括常驻 uvicorn），
> 再以 `--reload` / dev 模式启动。**日常使用不要跑它**；生产运行方式见 docs 中的运维说明。

常用检查：

```bash
pnpm lint
pnpm typecheck
pnpm test
cd services/data-sync-service && uv run pytest -q
```

## 安全与数据

- 数据默认落在本机 Postgres；Web 与 Agent 访问通过网关 / API 边界，不应直接暴露数据库端口。
- 真实账户人工执行；系统不接自动券商下单。
- 密钥只放在本地 `.env` / launchd 环境中，不要写进仓库或文档。

## 更多文档

- [AGENTS.md](./AGENTS.md) — 维护者 / Agent 必读：命名、Alembic、策略变更与验证纪律
- [docs/README.md](./docs/README.md) — 文档总索引；当前路线看 [`docs/todo.md`](./docs/todo.md)
- [docs/modules/strategy-recipes.md](./docs/modules/strategy-recipes.md) — 五档配方与现行口径
- [docs/backtests/README.md](./docs/backtests/README.md) — 回测实验索引与验证纪律
- [docs/optimization-checklist.md](./docs/optimization-checklist.md) — 工程执行清单
- [services/data-sync-service/README.md](./services/data-sync-service/README.md) — 后端 API / DB / 调度
