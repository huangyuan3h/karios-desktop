import { Hono } from 'hono';
import { streamText, generateText } from 'ai';

import { ChatRequestSchema, toModelMessagesFromChatRequest } from '../chat.js';
import {
  getResolvedModel,
  getDecisionModelBundle,
  generateTextJsonObjectModeOptions,
  type AiModel,
  type ResolvedModelBundle,
} from '../model.js';
import { ThinkingStreamStripper, stripJsonCodeFence } from '../model_thinking.js';

const DATA_SYNC_BASE_URL = process.env.DATA_SYNC_BASE_URL ?? 'http://127.0.0.1:4330';

/** The judgment brief is the primary context. A cold brief used to take ~50s,
 * so the decision route waits up to 60s instead of the old 15s health read. */
const JUDGMENT_BRIEF_TIMEOUT_MS = 60_000;

/**
 * Modes whose economics actually use the S-3 stock core / B3 sleeve:
 * harbor (S-3 core + parking), homeport M30 (S-3 + B3), starport and twin_star.
 * The starship family runs satellite + H2/B3, so S-3 rules must not be its
 * default world-model.
 */
export const S3_MODES = new Set(['harbor', 'homeport', 'starport', 'twin_star']);

async function fetchJson<T>(path: string, timeoutMs = 15_000): Promise<T | null> {
  try {
    const resp = await fetch(`${DATA_SYNC_BASE_URL}${path}`, {
      headers: { accept: 'application/json' },
      signal: AbortSignal.timeout(timeoutMs),
    });
    if (!resp.ok) return null;
    return (await resp.json()) as T;
  } catch {
    return null;
  }
}

async function fetchText(path: string, timeoutMs = 15_000): Promise<string | null> {
  try {
    const resp = await fetch(`${DATA_SYNC_BASE_URL}${path}`, {
      headers: { accept: 'text/markdown, text/plain' },
      signal: AbortSignal.timeout(timeoutMs),
    });
    if (!resp.ok) return null;
    const body = await resp.text();
    return body.trim() ? body : null;
  } catch {
    return null;
  }
}

type Json = Record<string, unknown>;

/** Loose record coercion — the brief is a JSON payload, not a typed SDK. */
function obj(value: unknown): Json {
  return value && typeof value === 'object' && !Array.isArray(value) ? (value as Json) : {};
}

function txt(value: unknown): string {
  if (value === null || value === undefined) return '';
  return String(value);
}

/** Compact judgment brief (the primary decision context). */
export async function fetchJudgmentBrief(
  timeoutMs = JUDGMENT_BRIEF_TIMEOUT_MS,
): Promise<Json | null> {
  return fetchJson<Json>('/v1/agent/judgment-brief?mode=compact', timeoutMs);
}

/** Markdown fallback — same payload, still usable as system context. */
export async function fetchJudgmentBriefMarkdown(
  timeoutMs = JUDGMENT_BRIEF_TIMEOUT_MS,
): Promise<string | null> {
  return fetchText('/v1/agent/judgment-brief.md?mode=compact', timeoutMs);
}

/**
 * S-3 knowledge is relevant only when the current mode uses the S-3 / B3
 * sleeve, or the question explicitly asks about it. It must not become the
 * world-model for a starship / parking-only conversation.
 */
export function shouldIncludeS3Rules(mode: string | null, question: string): boolean {
  if (
    /(?:^|[^a-z0-9])s-?3(?:[^a-z0-9]|$)|b3|股票核心|持仓体检|金字塔|止损线|加仓/i.test(question)
  ) {
    return true;
  }
  return S3_MODES.has(String(mode ?? '').toLowerCase());
}

export async function searchArchive(symbol: string): Promise<string> {
  const data = await fetchJson<{
    ok: boolean;
    hits?: Array<{
      date: string;
      status?: string;
      matches?: string[];
      outcome?: { fired?: Array<Record<string, unknown>> } | null;
    }>;
  }>(`/api/decision/archive/search?symbol=${encodeURIComponent(symbol)}`);
  if (!data?.ok || !Array.isArray(data.hits) || data.hits.length === 0) {
    return `归档检索无命中：${symbol}`;
  }
  const lines = [`# 归档检索：${symbol}（${data.hits.length} 天命中）`, ''];
  for (const h of data.hits.slice(0, 10)) {
    const fired = (h.outcome?.fired ?? []).filter((f) =>
      String(f.symbol ?? '').includes(symbol.toUpperCase()),
    ).length;
    lines.push(
      `- **${h.date}**（${h.status ?? 'open'}${fired ? ` · 开火 ${fired}` : ''}）：${String(h.matches?.[0] ?? '').slice(0, 120)}`,
    );
  }
  lines.push('');
  lines.push('- 提示：历史归档为判断记录，胜负统计以 outcome.fired/paper 为准。');
  return lines.join('\n');
}

/** S-3 rules knowledge injected statically so answers stay aligned with the
 * backtest even before the holdings tool is called. */
const S3_RULES_KNOWLEDGE = `【S-3 回测纪律（本系统唯一证据 · 双窗验证 2026-08-09）】
- 市场状态只挡开仓不触发卖出：Weak=空仓观望（不开新仓），Strong/Diverging=进攻（Diverging 满仓）
- 回答"买什么"：先查体检里的今日候选清单，只推荐清单内标的，每票 ~5% 仓位；
  入池门槛 = score>=65 · RS前50% · 行业 5D 净流入 Top3（mainline）· 无恐慌冷却 · regime!=Weak
- 回答"加仓吗"：先查体检里该票的金字塔触发线/是否已加仓——成本涨幅 >= +2.5% 且未加过
  才可加半仓（1/2 袖套），每票至多 1 次；已加过/未到线 = 不加
- 持仓退出只有 4 条规则（命中即卖，未命中绝不因"市场弱"减仓）：
  1) 固定止损：净亏 >= 5% → 卖
  2) 移动止损：从持仓峰值（收盘价口径）回撤 >= 8% → 卖（保护利润）
  3) 60 天持有上限 → 卖
  4) score<0 平仓（等于永不触发）
- 历史证据：2024-25 弱市年（Weak 占 73%）持仓全程持有最终 +80.5%——
  弱市减仓违反回测证明的最优行为；收益来自少数 Strong/Diverging 进攻窗口
- 参数（S-3 定案）：score65 · hold60 · target100（不止盈）· floor0 · trailing-8 ·
  stop-5 · RS前50% · Diverging满仓 · 恐慌冷却3天 · 滑点0.05% · mp20 ·
  金字塔+2.5%加半仓(每票1次) · 持仓>19票时RS最弱先轮出
- 回答持仓/买卖/加仓问题时：先调用 query_s3_holdings_health 获取实时体检，按上述规则给结论；
  不要凭感觉建议，回测证据优先`;

export async function queryHoldingsHealth(): Promise<string> {
  const data = await fetchJson<{
    tradeDate?: string;
    regime?: string | null;
    sentiment?: string | null;
    s3Candidates?: Array<{
      symbol?: string;
      name?: string | null;
      ts_code?: string;
      industry?: string;
      score?: number;
      rs?: number;
      regime?: string | null;
    }> | null;
    panicCooldown?: {
      lastPanicDate?: string | null;
      cooldownEndDate?: string | null;
      active?: boolean;
    } | null;
    s3Rules?: Record<string, unknown>;
    holdings?: Array<{
      symbol?: string;
      name?: string;
      positionPct?: number;
      costPrice?: number;
      lastClose?: number;
      pnlPct?: number;
      drawdownFromPeakPct?: number;
      holdingDays?: number;
      stopLossLine?: number;
      trailingLine?: number;
      pyramidTriggerLine?: number;
      pyramidAdded?: boolean;
      expireDate?: string;
      action?: string;
      reason?: string;
      note?: string;
    }>;
  }>(`/v1/agent/portfolio-health`);
  if (!data) return '持仓体检服务暂不可用（data-sync-service 未响应），请稍后再试。';
  const rules = data.s3Rules ?? {};
  const lines = [
    `# S-3 决策体检（${data.tradeDate ?? '最新'}）`,
    '',
    `- 市场状态：regime=${data.regime ?? '—'} · sentiment=${data.sentiment ?? '—'} · 恐慌冷却=${data.panicCooldown?.active ? `至 ${data.panicCooldown.cooldownEndDate}` : '无'}`,
    `- S-3 规则：止损 -5% · 移动止损 -8% · 60 天上限 · 金字塔 +${rules.pyramidTriggerPct ?? 2.5}% 加半仓（每票至多 1 次，加过的不要再加）`,
    '',
  ];
  const holds = data.holdings ?? [];
  if (holds.length === 0) {
    lines.push('（当前无持仓——未录入成本/仓位的 watchlist 票不算持仓）');
  }
  for (const h of holds) {
    const line = h.action === 'EXIT' ? '🔴 建议退出' : '✅ 持有';
    const name = h.name ?? h.symbol;
    lines.push(
      `- **[${name}](#/stock/${encodeURIComponent(h.symbol ?? '')})**（${h.symbol} · 仓位 ${h.positionPct ?? '—'}%）${line}` +
        `：盈亏 ${h.pnlPct != null ? `${h.pnlPct >= 0 ? '+' : ''}${h.pnlPct}%` : '—'}` +
        ` · 峰值回撤 ${h.drawdownFromPeakPct ?? '—'}%` +
        ` · 已持 ${h.holdingDays ?? '—'} 天` +
        (h.stopLossLine != null ? ` · 止损线 ${h.stopLossLine}` : '') +
        (h.trailingLine != null ? ` · 移动线 ${h.trailingLine}` : '') +
        (h.pyramidTriggerLine != null ? ` · 金字塔触发线 ${h.pyramidTriggerLine}` : '') +
        (h.pyramidAdded ? ' · 已加仓' : ' · 未加仓') +
        (h.expireDate ? ` · 到期 ${h.expireDate}` : '') +
        (h.reason ? ` · 触发：${h.reason}` : '') +
        (h.note ? ` · ${h.note}` : ''),
    );
  }
  const cands = data.s3Candidates ?? [];
  if (cands.length > 0) {
    lines.push('', '## 今日 S-3 开仓候选（买什么参考）');
    for (const c of cands) {
      lines.push(
        `- **[${c.name ?? c.symbol}](#/stock/${encodeURIComponent(c.symbol ?? '')})**（${c.symbol}${c.industry ? ` · ${c.industry}` : ''}）` +
          ` score=${c.score ?? '—'} · RS前50%=${c.rs ?? '—'} · 建议仓位 ~5%`,
      );
    }
    lines.push(
      '- 入池门槛：score≥65 · RS 前 50% · regime≠Weak · 行业在 5D 净流入 Top3 · 无恐慌冷却',
    );
  } else if (data.regime === 'Weak') {
    lines.push('', '- 今日 **无开仓候选**（regime=Weak：S-3 规定空仓观望，不新开仓）');
  } else {
    lines.push('', '- 今日无开仓候选（门槛：score≥65 · RS 前 50% · 行业净流入 Top3 · 无恐慌冷却）');
  }
  lines.push('', '- 结论口径：退出/加仓按 S-3 规则自动判定；市场 Weak 只挡开仓不触发卖出。');
  return lines.join('\n');
}

/**
 * Build the decision system prompt from the judgment brief (primary context).
 *
 * Leads with the *current settings mode* + followability, then path mismatch,
 * fill clock, integrity, whip/oil and advice-only event tags. S-3 rules are
 * appended only when ``includeS3`` is true (the caller decides; see
 * ``shouldIncludeS3Rules``).
 */
export function buildDecisionSystemPrompt(opts: {
  brief?: Json | null;
  briefMarkdown?: string | null;
  healthMd?: string | null;
  question?: string;
  includeS3?: boolean;
}): string {
  const brief = opts.brief ?? null;
  const lines: string[] = ['【Karios 决策 AI · 以判断简报复述事实】', ''];

  if (brief) {
    const contract = obj(brief.contract);
    const strategy = obj(contract.strategy);
    const follow = obj(strategy.followability);
    const path = obj(strategy.pathMismatch);
    const fill = obj(contract.fillClock);
    const sleeve = obj(contract.sleeve);
    const judgment = obj(brief.judgment);
    const integrity = obj(brief.integrity);
    const whip = obj(contract.whip);
    const whipContext = obj(whip.context);
    const oil = obj(whipContext.oil);
    const eventTags = obj(brief.eventTags);
    const geo = obj(brief.geoRegime);
    const gate = obj(brief.gate);
    const cnGate = obj(gate.cn);
    const backtest = obj(brief.backtest);
    const currentMode = obj(backtest.currentMode);
    const execution = obj(brief.execution);
    const attention = obj(execution.attention);
    const counts = obj(attention.counts);

    lines.push('## 当前 settings 模式（研究/展示，不是下单书）');
    lines.push(
      `- settings mode: \`${txt(strategy.mode) || '—'}\`（${txt(strategy.label) || '—'}）` +
        ` → timeline \`${txt(strategy.timelineStrategy) || '—'}\``,
    );
    if (strategy.mappingNote) lines.push(`- 映射: ${txt(strategy.mappingNote)}`);
    lines.push(
      `- followability: followable=${txt(follow.followable)} · status=${txt(follow.status)} · ${txt(follow.reason)}`,
    );
    if (follow.followable === false) {
      lines.push(
        `- 对照（**不是订单，未改 settings**）: \`${txt(follow.recommendedMode)}\`（${txt(follow.recommendedModeLabel)} / timeline \`${txt(follow.recommendedTimeline)}\`）`,
      );
    }
    if (path.active) {
      lines.push(`- ⚠️ settings vs 停车腿: ${txt(path.message)}`);
    }
    lines.push(
      `- sleeve: action=\`${txt(sleeve.action) || 'NONE'}\` · pick=${txt(sleeve.pickKey) || 'REPO'} · trailExit=${txt(sleeve.trailExit)} · pendingOpenSell=${txt(sleeve.pendingOpenSell)}`,
    );

    lines.push('', '## 可成交时钟（收盘价不是成交价）');
    lines.push(
      `- ${txt(fill.label) || '—'}：${txt(fill.detail) || '—'}（basis=${txt(fill.basis)}, tradableNow=${txt(fill.tradableNow)}）`,
    );

    lines.push('', '## 价格口径 integrity');
    if (abilityWarn(integrity)) {
      for (const w of integrity.warnings as Json[]) {
        lines.push(`- ⚠️ ${txt(obj(w).message)}`);
      }
    } else {
      lines.push(`- status=${txt(integrity.status) || 'unknown'}（无警告则按实时净价讨论）`);
    }

    if (oil.active || whipContext.sameKeyRebuy) {
      lines.push('', '## 鞭打 / 同键回买（油）');
      if (oil.active) lines.push(`- ${txt(oil.message)}`);
      if (whipContext.sameKeyRebuy) {
        lines.push(
          `- pick=${txt(whipContext.pickKey)} 刚止损，先确认再买；覆盖走 \`${txt(whipContext.overlaysPath) || '/v1/agent/overlays'}\`。`,
        );
      }
      lines.push('- 优先级: must-act 卖出 > 同键回买；回买建议不能改引擎动作。');
    }

    if (eventTags.count) {
      lines.push('', '## 事件/地缘标签（仅建议，不否决卖出）');
      for (const raw of (eventTags.tags as unknown[]) ?? []) {
        const tag = obj(raw);
        lines.push(
          `- \`${txt(tag.tag)}\` · effect=\`${txt(tag.effect)}\` · 置信 ${txt(tag.confidence)}` +
            ` · 资产 ${(Array.isArray(tag.relatedAssets) ? tag.relatedAssets : []).map(txt).join('/') || '—'}` +
            ` · 有效期 ${txt(tag.validFrom) || '—'}~${txt(tag.validUntil) || '—'}`,
        );
      }
      const advice = obj(eventTags.strategyAdvice);
      if (advice.advice) {
        lines.push(
          `- 档位建议: \`${txt(advice.advice)}\` · 当前 \`${txt(advice.currentMode)}\`` +
            (advice.recommendedMode ? ` → 建议 \`${txt(advice.recommendedMode)}\`` : '') +
            '（仅建议；改档需 Yuan 在 /settings/strategy-mode 确认）',
        );
      }
      if (geo.active) {
        lines.push(
          `- geoRegime: \`${txt(geo.label)}\`（事件/地缘视角，**不是** market_regime 的 Weak/Strong）`,
        );
      }
      lines.push('- 事件标签不得改 sleeve.action / 可成交时钟 / trail / cooldown。');
    }

    lines.push('', '## 执行闸门与必须动作');
    lines.push(
      `- CN gate: mode=\`${txt(cnGate.mode) || '—'}\` · allowNewEntries=${txt(cnGate.allowNewEntries)} · regime=${txt(cnGate.marketRegime) || '—'}`,
    );
    if (attention.counts) {
      lines.push(
        `- must-act=${txt(counts.mustAct)}（EXIT ${txt(counts.exits)} / TRIM ${txt(counts.trims)}）` +
          ` · fire=${txt(counts.fires)} · blocked=${txt(counts.blockedFires)}`,
      );
      for (const raw of (attention.mustAct as unknown[]) ?? []) {
        const card = obj(raw);
        lines.push(
          `  - [must-act] ${txt(card.symbol)} ${txt(card.action)}${card.why ? ` · ${txt(card.why)}` : ''} · ${txt(obj(card.fill).label)}`,
        );
      }
    } else {
      lines.push('- 今日无 must-act 卡片（仍以契约 sleeve / fillClock 为准）。');
    }

    lines.push('', '## 回测对照（冻结引擎，非承诺）');
    lines.push(
      `- 当前档: \`${txt(currentMode.mode) || txt(strategy.mode)}\` → timeline \`${txt(currentMode.timelineStrategy) || txt(strategy.timelineStrategy)}\``,
    );
    const comparison = (backtest.comparison as unknown[]) ?? [];
    for (const raw of comparison.slice(0, 4)) {
      const row = obj(raw);
      const long = obj(obj(row.windows).long);
      const marker = row.isCurrentMode ? '★ ' : '';
      lines.push(
        `- ${marker}${txt(row.name) || txt(row.timelineStrategy)}: long ${txt(long.total) || '—'}% / DD ${txt(long.mdd) || '—'}% / SR ${txt(long.sharpe) || '—'}（${txt(row.statusLabel) || '—'}）`,
      );
    }
    lines.push(`- judgment.priceIntegrity=${txt(judgment.priceIntegrity) || 'unknown'}`);
  } else if (opts.briefMarkdown) {
    lines.push('## 判断简报（Markdown 原文）');
    lines.push(opts.briefMarkdown);
    lines.push('');
  } else {
    lines.push(
      '⚠️ 判断简报服务暂不可用（可能在冷启动预热）。请明确告诉用户：先重试一次判断；' +
        '若仍失败，只按下面的 S-3 体检回答，并说明这不是完整判断包。',
    );
    lines.push('');
  }

  lines.push('');
  lines.push('## 回答纪律（必须遵守）');
  lines.push(
    '- 判断以 `GET /v1/agent/judgment-brief` 和 `GET /v1/agent/decision-contract` 为准。`GET /v1/agent/operator-book` 只是「今天做什么」的摘要，要和判断包一致，不能单独下结论。',
  );
  lines.push(
    '- 摘要分三种：`not_ready` 说链路未就绪，`no_adjustment` 说今日无需调整，`pending` 说有待执行的买卖。`fresh=false` 不是「今日不动作」，`orders` 里的卖单和止损单仍然有效。',
  );
  lines.push(
    '- 人确认、改单、推迟或不跟，只在讨论后走 `POST /v1/agent/operator-book/confirm`，与 `daily_confirm` 同一本账。确认不改仓、不改设置、不下单。',
  );
  lines.push(
    '- `scoreboard` 五列（实盘、跟母港、2 状态、港湾、H2-a25）只回答「哪本账更高/更稳」，不可执行，不能从对比里发明订单。',
  );
  lines.push(
    '- 改跟随必须由人在复核日（2026-12-15 / 2027-02-15 / 2027-05-15）按 paper 计划决定。你不能写 `/settings/strategy-mode`。',
  );
  lines.push('- 权威顺序：冻结出场 → 母港当日指令 → 人已确认的覆盖 → 记分板 → 对话。');
  lines.push(
    '- 事件 / 地缘标签只能建议（是否回买、维持哪个档），**不能否决**任何已触发的止损 / 移动止损 / Must-act 卖出，也不能改可成交时钟。',
  );
  lines.push('- CN gate = DEFEND / Weak 时，绝不建议新开 S-3 书；只讨论持有 / 退出 / 停车。');
  lines.push('- paper 收盘不是成交；执行按 fillClock（次日开盘 / 收盘待确认）。');

  if (opts.includeS3) {
    lines.push('', '【S-3 / B3 腿规则（当前模式使用股票核心时才适用）】');
    lines.push(S3_RULES_KNOWLEDGE);
    if (opts.healthMd) {
      lines.push('', '【实时 S-3 体检（已预取）】', opts.healthMd);
    }
  }

  return lines.join('\n');
}

function abilityWarn(integrity: Json): boolean {
  return integrity.status === 'warning' && Array.isArray(integrity.warnings);
}

/**
 * Prefetch the judgment brief (60s) and build the system prompt. Fail-open:
 * markdown → S-3-only degraded context, never a hang beyond the timeout.
 * S-3 holdings health is fetched only when the mode / question needs it.
 */
export async function buildDecisionContext(
  opts: {
    question?: string;
    timeoutMs?: number;
  } = {},
): Promise<{
  brief: Json | null;
  briefMarkdown: string | null;
  mode: string | null;
  includeS3Rules: boolean;
  healthMd: string | null;
  system: string;
}> {
  const question = opts.question ?? '';
  const timeoutMs = opts.timeoutMs ?? JUDGMENT_BRIEF_TIMEOUT_MS;
  const brief = await fetchJudgmentBrief(timeoutMs);
  let briefMarkdown: string | null = null;
  if (!brief) {
    briefMarkdown = await fetchJudgmentBriefMarkdown(timeoutMs);
  }
  const strategy = obj(obj(brief?.contract).strategy);
  const mode = txt(strategy.mode) || null;
  const includeS3Rules = brief ? shouldIncludeS3Rules(mode, question) : true;
  const healthMd = includeS3Rules ? await queryHoldingsHealth() : null;
  const system = buildDecisionSystemPrompt({
    brief,
    briefMarkdown,
    healthMd,
    question,
    includeS3: includeS3Rules,
  });
  return { brief, briefMarkdown, mode, includeS3Rules, healthMd, system };
}

export const decisionRoutes = new Hono();

/**
 * Extract structured action recommendations from a decision brief.
 * Returns { actions: [{ symbol, action, rationale, confidence }] }.
 */
decisionRoutes.post('/extract-actions', async (c) => {
  const body = await c.req.json().catch(() => null);
  const text = typeof body?.text === 'string' ? body.text : '';
  if (!text.trim()) {
    return c.json({ error: 'text required' }, 400);
  }
  let model: AiModel;
  try {
    model = (await getResolvedModel()).model;
  } catch (err) {
    const message = err instanceof Error ? err.message : 'Invalid AI configuration';
    return c.json({ error: message }, 500);
  }
  try {
    const result = await generateText({
      model,
      temperature: 0.1,
      maxOutputTokens: 900,
      ...generateTextJsonObjectModeOptions(false),
      messages: [
        {
          role: 'system',
          content:
            '你是 Karios 决策简报解析器。从简报中提取所有针对具体股票的操作建议，输出 JSON：' +
            '{"actions":[{"symbol":"CN:600519.SH","action":"BUY|ADD|HOLD|EXIT","rationale":"一句话依据","confidence":0.8}]}。' +
            '规则：1) symbol 必须完整（CN: 前缀 + 6 位代码 + .SH/.SZ，如 CN:600519.SH）；' +
            '2) action 只能是 BUY/ADD/HOLD/EXIT 之一；' +
            '3) 只提取明确对单只股票的建议，含糊的宏观建议不提取；' +
            '4) 没有建议时输出 {"actions":[]}。不要输出任何其他内容。',
        },
        { role: 'user', content: text },
      ],
    });
    const cleaned = stripJsonCodeFence(result.text);
    const parsed = JSON.parse(cleaned);
    type ExtractedAction = {
      symbol?: unknown;
      action?: unknown;
      rationale?: unknown;
      confidence?: unknown;
    };
    const raw: ExtractedAction[] = Array.isArray(parsed?.actions)
      ? (parsed.actions as ExtractedAction[])
      : [];
    const normalized = raw
      .filter((a) => typeof a.symbol === 'string' && typeof a.action === 'string')
      .map((a) => ({
        symbol: String(a.symbol).trim().toUpperCase(),
        action: String(a.action).trim().toUpperCase(),
        rationale: typeof a.rationale === 'string' ? a.rationale.slice(0, 300) : '',
        confidence:
          typeof a.confidence === 'number' && Number.isFinite(a.confidence)
            ? Math.min(1, Math.max(0, a.confidence))
            : null,
      }))
      .filter((a) => /^CN:[0-9]{6}\.(SH|SZ)$/.test(a.symbol))
      .filter((a) => ['BUY', 'ADD', 'HOLD', 'EXIT'].includes(a.action));
    return c.json({ ok: true, actions: normalized });
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    return c.json({ ok: false, error: `extract failed: ${message}` }, 200);
  }
});

decisionRoutes.post('/', async (c) => {
  const body = await c.req.json().catch(() => null);
  const parsed = ChatRequestSchema.safeParse(body);
  if (!parsed.success) {
    return c.json({ error: 'Invalid request body', issues: parsed.error.issues }, 400);
  }

  const messages = toModelMessagesFromChatRequest(parsed.data);
  const question =
    [...parsed.data.messages].reverse().find((m) => m.role === 'user')?.content ?? '';

  // 2026-08-10: tool calling was replaced with a prefetched context block.
  // 2026-11-11: the primary context is now the judgment brief (mode-aware),
  // not a static S-3 block + portfolio health. S-3 rules / health stay
  // available when the current mode actually uses the S-3 / B3 sleeve.
  const context = await buildDecisionContext({ question });
  const systemMessage = { role: 'system' as const, content: context.system };

  async function collectText(bundle: ResolvedModelBundle): Promise<string> {
    const result = await streamText({
      model: bundle.model,
      messages: [systemMessage, ...messages],
      providerOptions:
        bundle.provider === 'google'
          ? { googleGenerativeAI: { thinkingConfig: { thinkingLevel: 'high' as const } } }
          : undefined,
    });
    const stripper = new ThinkingStreamStripper();
    let full = '';
    for await (const chunk of result.textStream) {
      const visible = stripper.push(chunk);
      if (visible) full += visible;
    }
    const rest = stripper.flush();
    if (rest) full += rest;
    return full;
  }

  let primary: ResolvedModelBundle;
  try {
    primary = await getDecisionModelBundle();
  } catch (err) {
    const message = err instanceof Error ? err.message : 'Invalid AI configuration';
    return c.json({ error: message }, 500);
  }

  let text = '';
  let usedProvider = primary.provider;
  try {
    text = await collectText(primary);
  } catch (err) {
    console.error('decision primary stream failed:', err);
  }

  // Fallback: primary came back empty or errored (e.g. Gemini tool-loop
  // regression) — retry on the resolved profile/env model (openai/ollama).
  if (!text.trim()) {
    try {
      const fb = await getResolvedModel();
      text = await collectText(fb);
      usedProvider = fb.provider;
    } catch (err) {
      console.error('decision fallback stream failed:', err);
    }
  }

  if (!text.trim()) {
    return new Response('决策模型暂不可用（primary 与 fallback 均无输出），请稍后重试。', {
      headers: { 'Content-Type': 'text/plain; charset=utf-8' },
    });
  }

  const prefix = usedProvider === primary.provider ? '' : `[fallback: ${usedProvider}]\n`;
  return new Response(`${prefix}${text}`, {
    headers: { 'Content-Type': 'text/plain; charset=utf-8' },
  });
});
