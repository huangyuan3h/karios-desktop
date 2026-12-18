# AI Agent 集成 Cookbook · 与 Karios `/v1/*` 打通

> **关联 todo**：[`docs/todo.md §14 AI Agent 打通 + Chrome 替代`(../todo.md)（用户 2026-08-01 立）
> **配套**：[`docs/api/openapi.md`(../api/openapi.md)（机器可读 schema）+ [`docs/api/discovery.md`(../api/discovery.md) / [`business.md`(../api/business.md) / [`explain.md`(../api/explain.md) / [`errors.md`(../api/errors.md)
> **契约**：[`docs/designs/api-contract.md`(../designs/api-contract.md)（versioning + 4 stable endpoints）
> **写作日**：2026-08-01
>
> **日常下单（2026-12-11）**：bot 日常只调 operator-book 的读和确认。
>
> - 判断仍以 `GET /v1/agent/judgment-brief` 和 `GET /v1/agent/decision-contract` 为准。
> - `GET /v1/agent/operator-book` 是「今天做什么」的摘要：`not_ready` 链路未就绪，`no_adjustment` 今日无需调整，`pending` 有待执行的买卖。`fresh=false` 不清空 `orders`，止损卖单仍可见。
> - `POST /v1/agent/operator-book/confirm`：讨论之后的确认、改单、推迟或不跟，写入与 `daily_confirm` 同一本账。确认不改仓、不改设置、不下单。
> - `scoreboard` 五列（实盘、跟母港、2 状态、港湾、H2-a25）只回答哪本账更高或更稳，不可执行。
> - 改跟随只在复核日由人按 paper 计划决定。权威顺序：冻结出场 → 母港当日指令 → 人已确认的覆盖 → 记分板 → 对话。
>
> 下面原来的四个业务端点是原料，不是下单依据。

> **本机部署的两道门（2026-12-18）**
>
> - **人类 Web**：`https://karios.it-t.xyz`，使用浏览器里输入的 `X-Karios-Key`（网关密码）。
> - **Agent**：使用 `https://agent.it-t.xyz` + `Authorization: Bearer <KARIOS_AGENT_READ_KEY>`。
>   Agent key 只允许 `GET/HEAD` 的 `/v1/*` 与 `/settings/strategy-mode`；另显式保留
>   `POST /v1/agent/daily-confirm`（确认日志，不改仓）。不放行 `/api/*`、`/ai/*`、`/docs` 或其他写入。
> - 新 key 保存在本机 `~/.karios/agent-read-key`（0600），只给 agent；不要复用网页密码。
>   若仍用旧 `karios.it-t.xyz` + `X-Karios-Key`，那还是网页身份——请迁到 `agent.it-t.xyz`。

---

## 0. TL;DR

**4 步启动**：

```
1. GET  /v1/version              → 拿当前版本号（无须 auth）
2. GET  /v1/schema               → 拿完整 OpenAPI 3.1 JSON，生成 client
3. GET  /v1/errors               → 拿错误码字典（含 recovery_hint）
4. GET  /v1/quota                → 看自己配额还剩多少（auth 后）
```

下面四类是原料，不是下单依据（日常下单只看文首的 operator-book）：

| 场景 | 调用 |
|------|------|
| 拿当前持仓 + 决策 | `GET /v1/watchlist/items` |
| 看某标的解释素材 | `GET /v1/explain/{symbol}` |
| 看市场状态 | `GET /v1/market/snapshot?symbols=...` |
| 回顾近期决策 | `GET /v1/decision-journal/query?since=...` |

**鉴权**：当 `KARIOS_API_KEYS` 在 Karios 端非空时，每个业务 endpoint 要求 `Authorization: Bearer <key>`。

---

## 1. 前置依赖

| 项 | 要求 | 备注 |
|----|------|------|
| **Karios endpoint** | `https://karios.{your-domain}` 或 `http://127.0.0.1:4310`（开发）| 由 Karios 部署方提供 |
| **API Key** | `Bearer <key>` | 1 个 key 通常够；多 AI 助手场景用多 key 隔离（[`openapi.md §5`(../api/openapi.md)） |
| **OpenAPI client** | `openapi-generator` / `openapi-typescript` / 手写 | 见 §7 例子 |
| **Python ≥ 3.10** / **Node ≥ 18** | 推荐 | 见 §7 |

---

## 2. 启动 checklist（4 步 · 5 分钟内完成）

### 步骤 1：版本握手

```bash
curl -sS https://karios.xxx/v1/version | jq
# → {"version":"0.1.0","min_compatible":"0.1.0","released_at":"2026-08-01T..."}
```

**判定**：
- `version` ≥ `min_compatible` → 你的 client 版本兼容
- 不兼容 → 升级 client / 降级 Karios（看 KARIOS_API_VERSION env var）

### 步骤 2：拉 schema 生成 client

```bash
curl -sS https://karios.xxx/v1/schema > karios-openapi.json

# 生成 TypeScript types
npx openapi-typescript karios-openapi.json -o karios-types.ts

# 或 Python
openapi-python-client generate --path karios-openapi.json --custom-template-path ...
```

**理由**：自己手写 client 会和真实 schema 漂移。每次 KARIOS_API_VERSION 升级重跑一次。

### 步骤 3：拉错误字典（启动一次即可）

```bash
curl -sS https://karios.xxx/v1/errors > karios-errors.json
# 存到本地：调用出错时按 code 查 recovery_hint
```

### 步骤 4：首次配额确认

```bash
curl -sS https://karios.xxx/v1/quota \
  -H "Authorization: Bearer $KEY" | jq
# → {"key_label":"...","auth_enabled":true,"windows":{"rpm":{...},"rph":{...},"rpd":{...}}}
```

**建议**：把 §2 的 4 步打包成 client 启动函数（`init()` / `warmup()`），每次重启调一次。

---

## 3. 4 个典型场景

### 场景 A：盘前 8:30 批量 `/v1/explain`

> **目的**：盘前拿当日待拍板清单的解释素材（K-line + industry + score + alpha context）

**调用模式**：

```python
# 1. 拿当前 watchlist
items = await client.get("/v1/watchlist/items")
symbols = [i["symbol"] for i in items["items"] if not i.get("inPosition")]

# 2. 串行调 explain（避免 burst 429）
contexts = []
for sym in symbols:
    try:
        ctx = await client.get(f"/v1/explain/{sym}")
        contexts.append(ctx)
    except QuotaExceeded:
        await asyncio.sleep(60)  # 等 1min
        ctx = await client.get(f"/v1/explain/{sym}")
        contexts.append(ctx)
```

**关键约束**：
- N 个串行 × 100ms = N 秒——**盘前批量场景要用串行**（避免 burst 429）
- N < 30 通常 rpm 够用；N > 50 用并行 + 限流
- 监控 `GET /v1/quota` 看剩余

### 场景 B：盘中 9:30-15:00 轮询 `/v1/market/snapshot`

> **目的**：实时盯紧 watchlist 的 score / price 变化

**调用模式**：

```python
async def watch_market(client, symbols, interval=60):
    while market_open():
        snap = await client.get("/v1/market/snapshot", params={"symbols": ",".join(symbols)})
        for item in snap["items"]:
            on_change(item)  # 你的逻辑：告警 / 写盘
        await asyncio.sleep(interval)
```

**注意**：
- `interval` 别 < 30s（避免 rph 触顶）
- 收盘后停止（用 is_trading_day 判断）
- 价格变化触发动作前，**先调 `/v1/explain/{symbol}` 二次确认**

### 场景 C：盘后 17:00 决策回顾

```python
# 拉当日决策变更
journal = await client.get("/v1/decision-journal/query", params={
    "since": today_iso(),
    "limit": 50,
})
# 生成 AI 日报 / 推 Telegram / 任何你想做的
report = generate_daily_report(journal["items"])
await push_to_telegram(report)  # 你的 AI agent 项目承担
```

### 场景 D：自定义告警（事件驱动）

```python
async def on_action_change(client, action):
    if action == "PURGE" and action["why"] == "ALPHA_S_WATCH":
        # Alpha S 进 pool → 提醒
        ctx = await client.get(f"/v1/explain/{action['symbol']}")
        await notify(f"Alpha S 进池: {action['symbol']} ({ctx['trendOk']['score']})")
```

**触发源**：AI agent 自己轮询 `/v1/watchlist/items` diff；**未来 §14 #3 会提供 webhook**

---

## 3.1 增量写 watchlist（2026-11-11 · 乐乐专用）

> **`POST /watchlist/registry` 是全量替换**：它只保留 posted 列表里的 symbol，
> 其它行会被 `DELETE`（空列表 = 清空整本）。桌面 UI 依赖该契约，**不要**用它做
> 单行更新。Agent 请统一走下面这组接口。

**只读当前注册表（含持仓）**

```bash
curl -s "$BASE/v1/agent/watchlist" | jq '{count, positions: [.positions[].symbol]}'
curl -s "$BASE/v1/agent/watchlist.md"          # 紧凑 Markdown 表（symbol/name/positionPct/costPrice/source）
```

**增量写：只有 `ops` 里显式点名的 symbol 会变，其它行永不删除**

```bash
curl -s -X POST "$BASE/v1/agent/watchlist" -H 'Content-Type: application/json' -d '{
  "reason": "14:30 确认成交后更新持仓",
  "source": "agent",
  "dryRun": false,
  "ops": [
    {"op": "set_position", "symbol": "ETF:511260", "positionPct": 29.07, "costPrice": 134.46},
    {"op": "upsert", "symbol": "CN:000001", "name": "平安银行", "positionPct": 12.5},
    {"op": "remove", "symbol": "ETF:513350"}
  ]
}'
```

| 规则 | 说明 |
|------|------|
| `op` | `upsert`（不存在则插入，存在则合并字段）\| `set_position`（必须已存在，否则 404）\| `remove`（只删该 symbol） |
| `reason` | 必填，1–500 字符 |
| `ops` | 非空，最多 50 条 |
| `positionPct` | 有限数字，服务端 clamp 到 `[0, 100]` 并保留 2 位小数 |
| `dryRun: true` | 返回 would-be 的 `before` / `after` 与整本 `items`，**不写库** |
| 持仓保护 | `remove` 时若该行 `positionPct > 0`，必须显式 `"force": true`，否则 422 |
| 幂等 | `remove` 一个不存在的 symbol → 200 + `applied: false` |
| `placesOrders` | 恒为 `false`：本接口只写账本（pool + 成本/仓位），**不下单** |
| 决策日志 | 不会自动写 `POST /v1/agent/decision-log`，需要时单独调用 |

**流程约束**：14:30 的成交确认仍然先在对话里完成，确认之后才由乐乐把结果写入
watchlist；本接口不会替你拍板，也不改任何策略参数。

> UI 侧提醒：桌面端 WatchlistPage 若还有未保存的本地改动，之后保存仍会走
> `POST /watchlist/registry`（全量替换）并覆盖 agent 刚写入的行——这是本 slice
> 已知的、未修的边界。

---

## 4. 错误处理（生产必读）

### 4.1 401 Unauthorized

| 触发 | 处理 |
|------|------|
| Missing `Authorization` header | 加 header |
| Malformed header | 改 `Bearer <key>` 格式 |
| Unknown key | 检查 key 是否在 `KARIOS_API_KEYS`；联系 Karios 管理员 |
| `KARIOS_API_KEYS` 空 | **不应该发生**——401 表示 Karios 端启用了 auth |

### 4.2 429 Too Many Requests（**最容易踩**）

**关键**：**不要硬编码 sleep 时间**——读 `Retry-After` header。

```python
import asyncio

class QuotaError(Exception):
    def __init__(self, retry_after: int, body: dict):
        self.retry_after = retry_after
        self.body = body
        super().__init__(f"429: retry after {retry_after}s, body={body}")

async def request_with_retry(client, method, path, **kwargs):
    try:
        return await client.request(method, path, **kwargs)
    except HTTPStatusError as e:
        if e.response.status_code == 429:
            retry_after = int(e.response.headers.get("Retry-After", 60))
            await asyncio.sleep(retry_after)
            return await client.request(method, path, **kwargs)
        raise
```

**429 后必做**：调 `GET /v1/quota` 看自己还剩多少；如果频繁 429 → 调高你的 key 的 rpm/rph/rpd 或降频轮询。

### 4.3 5xx Server Error

| HTTP | 处理 |
|------|------|
| 500 | Karios bug；记录 `body.trace_id`（如果有）+ 报告 |
| 502 / 503 / 504 | Karios 重启中或 Tunnel 抖动；**指数 backoff**（1s / 2s / 4s / 8s / 16s 上限）|

### 4.4 Schema mismatch

如果 schema 升级后 client 字段对不上：
- 检查 `/v1/changelog?since=<your_client_version>`
- 检查 `KARIOS_API_VERSION` 是否 bump 了 MAJOR
- 重新跑 §2 步骤 2 重生 client

### 4.5 故障转移（client 视角）

**Karios 不做 HA**（单机 Mac）—— 失败时：
- **盘前批量**：5xx 重试 3 次；都失败则跳过当日（不阻塞 AI agent）
- **盘中轮询**：失败 = 跳过本次；下次 interval 继续
- **盘后回顾**：失败则**当日不生成报告**（明示用户）

> **关键**：AI agent 永远不要**因为 Karios 失败而崩**——Karios 是数据源，**不是真理**。

---

## 5. 配额监控 + 自适应 rate limit

### 5.1 主动监控

```python
# 每小时调一次 /v1/quota
async def quota_watchdog(client):
    while True:
        q = await client.get("/v1/quota")
        for window, info in q["windows"].items():
            used_pct = info["used"] / info["limit"]
            if used_pct > 0.8:
                logger.warning(f"{window} usage {used_pct:.0%}")
        await asyncio.sleep(3600)
```

### 5.2 自适应节流

```python
class AdaptiveThrottle:
    def __init__(self, client, target_rpm=50):
        self.client = client
        self.target_rpm = target_rpm
        self._min_interval = 60 / target_rpm
    
    async def call(self, method, path, **kwargs):
        start = time.monotonic()
        try:
            return await self.client.request(method, path, **kwargs)
        except HTTPStatusError as e:
            if e.response.status_code == 429:
                # 双倍 interval 直到不 429
                self._min_interval *= 2
                raise
        # 成功时缓慢恢复
        self._min_interval = max(self._min_interval * 0.95, 60 / self.target_rpm)
        elapsed = time.monotonic() - start
        await asyncio.sleep(max(0, self._min_interval - elapsed))
```

**不追求完美**：简单 `request_with_retry`（§4.2）已能覆盖 90% 场景。

---

## 6. 长期稳定性保证

| 维度 | 责任方 | 你应该做 |
|------|--------|----------|
| Schema 稳定 | Karios（`KARIOS_API_VERSION`）| 每次启动跑 `GET /v1/changelog?since=<your_version>` |
| API Key 安全 | 你 | 别 commit key；用 secret manager；定期 rotate |
| 错误码兼容 | Karios（不删旧码，加新码）| 不硬编码错误码；读 `/v1/errors` 字典 |
| 配额调整 | Karios 管理员 | 联系 Karios 端改 env var |
| Tunnel 失效 | Karios（Mac 不在线）| 你的 client 必须**容错**（§4.5）—— 失败不崩 |

---

## 7. Client examples

### 7.1 Python（httpx + tenacity）

```python
import asyncio
import os
from httpx import AsyncClient, HTTPStatusError
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

class KariosClient:
    def __init__(self, base_url: str, api_key: str | None = None):
        self.base_url = base_url.rstrip("/")
        self.headers = {}
        if api_key:
            self.headers["Authorization"] = f"Bearer {api_key}"
        self._client = AsyncClient(base_url=self.base_url, headers=self.headers, timeout=10)
    
    async def close(self):
        await self._client.aclose()
    
    @retry(
        retry=retry_if_exception_type(HTTPStatusError),
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=10),
        reraise=True,
    )
    async def _get(self, path: str, params: dict | None = None) -> dict:
        r = await self._client.get(path, params=params)
        if r.status_code == 429:
            retry_after = int(r.headers.get("Retry-After", 60))
            await asyncio.sleep(retry_after)
        r.raise_for_status()
        return r.json()
    
    async def version(self) -> dict:
        return await self._get("/v1/version")
    
    async def schema(self) -> dict:
        return await self._get("/v1/schema")
    
    async def errors(self) -> dict:
        return await self._get("/v1/errors")
    
    async def quota(self) -> dict:
        return await self._get("/v1/quota")
    
    async def watchlist(self) -> dict:
        return await self._get("/v1/watchlist/items")
    
    async def explain(self, symbol: str) -> dict:
        return await self._get(f"/v1/explain/{symbol}")
    
    async def snapshot(self, symbols: list[str]) -> dict:
        return await self._get("/v1/market/snapshot", params={"symbols": ",".join(symbols)})
    
    async def decisions(self, since: str, limit: int = 50) -> dict:
        return await self._get("/v1/decision-journal/query", params={"since": since, "limit": limit})


async def main():
    client = KariosClient(
        base_url=os.getenv("KARIOS_BASE_URL", "http://127.0.0.1:4310"),
        api_key=os.getenv("KARIOS_API_KEY"),
    )
    try:
        # 启动 4 步
        v = await client.version()
        print(f"Karios API {v['version']}")
        await client.schema()  # 缓存到本地
        await client.errors()
        q = await client.quota()
        print(f"Quota: {q}")
        # 盘前场景
        wl = await client.watchlist()
        for item in wl["items"][:5]:
            ctx = await client.explain(item["symbol"])
            print(f"{item['symbol']}: score={ctx['trendOk']['score']}")
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
```

### 7.2 Node.js (TypeScript + undici)

```typescript
import { Client } from 'undici';

interface KariosOptions {
  baseUrl: string;
  apiKey?: string;
}

export class KariosClient {
  private client: Client;
  private headers: Record<string, string>;
  
  constructor(opts: KariosOptions) {
    this.client = new Client(opts.baseUrl, { connectTimeout: 5000, headersTimeout: 10_000 });
    this.headers = opts.apiKey ? { authorization: `Bearer ${opts.apiKey}` } : {};
  }
  
  async close() { await this.client.close(); }
  
  private async get<T>(path: string, params?: Record<string, string>): Promise<T> {
    const qs = params ? '?' + new URLSearchParams(params).toString() : '';
    const { statusCode, headers, body } = await this.client.request({
      method: 'GET',
      path: path + qs,
      headers: this.headers,
    });
    if (statusCode === 429) {
      const retryAfter = parseInt(headers['retry-after'] as string || '60', 10);
      await new Promise(r => setTimeout(r, retryAfter * 1000));
      return this.get(path, params);  // one retry
    }
    if (statusCode >= 500) throw new Error(`Karios ${statusCode}`);
    return body.json() as Promise<T>;
  }
  
  version = () => this.get<{ version: string }>('/v1/version');
  schema = () => this.get<unknown>('/v1/schema');
  errors = () => this.get<unknown>('/v1/errors');
  quota = () => this.get<{ key_label: string; windows: Record<string, unknown> }>('/v1/quota');
  watchlist = () => this.get<{ items: Array<{ symbol: string }> }>('/v1/watchlist/items');
  explain = (symbol: string) => this.get<unknown>(`/v1/explain/${encodeURIComponent(symbol)}`);
  snapshot = (symbols: string[]) =>
    this.get<{ items: unknown[] }>('/v1/market/snapshot', { symbols: symbols.join(',') });
  decisions = (since: string, limit = 50) =>
    this.get<{ items: unknown[] }>('/v1/decision-journal/query', { since, limit: String(limit) });
}
```

---

## 8. Checklist · 上线前

- [ ] 跑完 §2 启动 4 步
- [ ] Python / Node client 单元测试覆盖 4 个核心 endpoint
- [ ] 配额 profile 配置（参考 [`openapi.md §5.3`(../api/openapi.md) `external-ai:sk-XXX:60:1000:10000`）
- [ ] 429 retry + backoff 已实现（§4.2）
- [ ] 5xx 不崩（§4.5）
- [ ] quota watchdog 启动（§5.1）
- [ ] Secret manager / .env 存 API Key，不进 git
- [ ] 监控：429 / 5xx 计数 + 告警
- [ ] 集成测试：跑一次完整盘前 → 盘中 → 盘后流程

---

## 9. Webhook 事件订阅（2026-08-12 · todo §14 #3 · P1）

> **pull 之外补 push**：`/v1/*` 解决"我去拿"，webhook 解决"系统叫我"。
> 决策 Agent / 个人 AI 助手订阅后在事件发生时收到结构化 JSON + HMAC 签名。

### 9.1 事件目录（P1 已启用 · 2026-08-14 全量）

| event_type | 含义 | 触发点 |
|------------|------|--------|
| `job_failed` | 任一同步/cron job 失败（当日按 job 去重一次） | sync_job_record |
| `intraday_drawdown` | open paper 仓跌破入场价 -8%（每票每日一次） | 10-14 点整点巡检 |
| `near_stop` | 持仓接近止损/移动线（每票每日一次） | 操作卡 14:00 / 午间 12:00 brief |
| `candidate_diff` | 当日 S-3 候选新增（候选消失=闸门关闭属正常，不推） | 17:35 候选对比 |
| `recon_missing` | 周对账发现缺票（周一 07:30） | backtest_paper_recon |
| `execution_card` | **14:00 执行卡**：闸门状态 + 买入候选 + 退出持仓（每日一次） | 操作卡 14:00 |
| `audit_issues` | 行为对账发现不符项：买了不该买/该卖没卖/该持没买（每日一次） | 行为对账 18:45 |
| `test` | 连通性测试 | `POST /api/webhook/test` |

### 9.2 订阅管理（本机 API，curl 即可）

```bash
# 1. 创建订阅（secret 自动生成；返回后立即保存）
curl -s -X POST http://127.0.0.1:4330/api/webhook/subscriptions \
  -H 'Content-Type: application/json' \
  -d '{"url":"http://127.0.0.1:8001/hook","event_types":["job_failed","intraday_drawdown"]}'
# → {"ok":true,"subscription":{"id":1,"url":"...","secret":"<hex32>",...}}

# 2. 验证连通（下一分钟投递器发送 test 事件到订阅的所有 url）
curl -s -X POST http://127.0.0.1:4330/api/webhook/test

# 3. 管理
curl -s http://127.0.0.1:4330/api/webhook/subscriptions
curl -s -X DELETE http://127.0.0.1:4330/api/webhook/subscriptions/1
```

**Bark（iPhone 免费推送 · 2026-08-14）**：订阅时带 `"provider":"bark"`，
url 填 `https://api.day.app/<设备key>`——投递器自动把事件格式化成中文
title/body（执行卡/对账/止损等），无需自己写接收端：

```bash
curl -s -X POST http://127.0.0.1:4330/api/webhook/subscriptions \
  -H 'Content-Type: application/json' \
  -d '{"url":"https://api.day.app/<设备key>","event_types":["execution_card","audit_issues","near_stop","intraday_drawdown","candidate_diff","recon_missing","job_failed"],"provider":"bark"}'
```

provider 缺省为 `generic`（原始事件 JSON + HMAC 签名，供自建接收端）。

### 9.3 接收端（Python · 最小示例 + 签名校验）

```python
import hashlib, hmac, json
from http.server import BaseHTTPRequestHandler, HTTPServer

SECRET = "<创建订阅时返回的 hex32>"

class Hook(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        sig = self.headers.get("X-Karios-Signature", "")  # "sha256=<hex>"
        expected = hmac.new(SECRET.encode(), body, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(sig, f"sha256={expected}"):
            self.send_response(401); self.end_headers(); return
        event = json.loads(body)
        print(f"[{event['event_type']}] {event['payload']}")
        self.send_response(200); self.end_headers()

HTTPServer(("127.0.0.1", 8001), Hook).serve_forever()
```

事件体：`{"event_id":..,"event_type":"job_failed","payload":{...},"sent_at":"..."}`。
校验失败请回 401——投递器按失败重试（5/15/60 分钟 ×3 后标 dead）。
投递特征：5s 超时 · 单订阅 30 条/分钟限频 · 失败退避。


---

## 9. 与未来章节的关系

| 项 | 关联 |
|----|------|
| §14 #2 | `/v1/*` 持续稳定保证（合同 SLA / 监控 / 公告机制）|
| §14 #3 | 决策 webhook（AI agent 订阅 Karios 事件，避免轮询）|
| §12 #8 | ego-lite Chrome 替代（Karios 端活，AI agent 端不变）|
| §12 #7 | Docker 一键起（Karios 端 portability）|

---

## 10. FAQ

**Q：Karios 端 schema 升级了我不重生成 client，会发生什么？**
A：schema 加字段不影响；删字段 / 改字段名 → 你代码读 `obj['old_field']` 会 KeyError。建议每 30 天跑一次 `GET /v1/changelog?since=<last_check>`。

**Q：我怎么知道 Karios 端重启过？**
A：连续 5xx + `/v1/version` 返回 200 → 重启好了。否则调 `GET /v1/version` 失败 = Karios 没起来。**当前没有 healthz endpoint；§14 #2 会加**。

**Q：能不能 push 而不是 pull？**
A：能——2026-08-12 起 webhook 事件订阅已上线（§9）：订阅 `job_failed` / `intraday_drawdown`，
HMAC 签名推送，失败自动退避重试。AI agent 仍以 pull（/v1/*）为主，webhook 补"发生时"语义。

**Q：API Key 怎么申请？**
A：Karios 端管理员在 `.env` 加 `KARIOS_API_KEYS="label:secret:rpm:rph:rpd"`（参考 [`openapi.md §4.1`(../api/openapi.md)）。

**Q：能多 agent 共享一个 key 吗？**
A：能，但**不建议**——一个 agent 429 会让另一个 agent 也 429。建议每个 agent 一个 key（`agent-a:sk-x:30:500:5000`、`agent-b:sk-y:30:500:5000`）。
