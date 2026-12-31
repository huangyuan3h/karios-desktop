from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI  # type: ignore[import-not-found]
from fastapi.middleware.cors import CORSMiddleware  # type: ignore[import-not-found]

from .api.alpha_radar_routes import router as alpha_radar_router
from .api.backtest_routes import router as backtest_router
from .api.broker_routes import router as broker_router
from .api.commodity_routes import router as commodity_router
from .api.dashboard_routes import router as dashboard_router
from .api.decision_routes import router as decision_router

# OPT-045 Phase A: 4 stable discovery endpoints (no auth — must be reachable
# before any API key can be issued).
from .api.discovery_routes import router as discovery_router
from .api.execution_journal_routes import router as execution_journal_router
from .api.factor_routes import router as factor_router
from .api.health_routes import router as health_router
from .api.industry_flow_routes import router as industry_flow_router
from .api.journal_routes import router as journal_router
from .api.market_sentiment_routes import router as market_sentiment_router
from .api.news_routes import router as news_router
from .api.notifications_routes import router as notifications_router

# RESTRUCTURE PR1 (2026-10-03): read-only combo-tier plan (no orders, no params).
from .api.portfolio_routes import router as portfolio_router
from .api.query_routes import router as query_router
from .api.research_routes import router as research_router
from .api.settings_routes import router as settings_router
from .api.sync_routes import router as sync_router
from .api.system_prompts_routes import router as system_prompts_router
from .api.trade_review_routes import router as trade_review_router
from .api.user_trades_routes import router as user_trades_router

# P0 2026-11-10: agent decision contract + overlays + decision log.
from .api.v1_agent_routes import router as v1_agent_router

# OPT-045 Phase B / OPT-046: 3 read-only business endpoints under /v1/*.
# Auth is opt-in (no-op when KARIOS_API_KEYS is empty).
from .api.v1_business_routes import router as v1_business_router

# OPT-047 Phase C: /v1/explain/{symbol} — comprehensive context pack.
from .api.v1_explain_routes import router as v1_explain_router

# OPT-051 §12 #5: /v1/quota — per-API-key usage snapshot.
from .api.v1_quota_routes import router as v1_quota_router
from .api.watchlist_routes import router as watchlist_router
from .api.webhook_routes import router as webhook_router
from .clients.tushare_pool import ensure_domestic_no_proxy
from .scheduler import create_scheduler

ensure_domestic_no_proxy()


@asynccontextmanager
async def lifespan(app: FastAPI):
    scheduler = create_scheduler()
    scheduler.start()

    # OPT-152 follow-up: warm the heavy default timelines in a background
    # thread so the first UI hit after a restart lands on a warm cache
    # instead of timing out on a 2+ min cold rebuild.
    def _warm() -> None:
        try:
            from .api.backtest_routes import warm_default_timelines

            warm_default_timelines()
        except Exception:  # noqa: BLE001
            pass

    # 2026-11-10 speed pass: the first agent judgment-brief read after a
    # restart used to pay ~53s. Build it once in the background so 乐乐 /
    # Sync & Copy land on a warm cache. Fail-open (warmup never blocks start).
    def _warm_agent_brief() -> None:
        try:
            from .service.agent_brief import warm_judgment_brief

            warm_judgment_brief(reason="startup")
        except Exception:  # noqa: BLE001
            pass

    import threading

    threading.Thread(target=_warm, name="timeline-warmup", daemon=True).start()
    threading.Thread(target=_warm_agent_brief, name="judgment-brief-warmup", daemon=True).start()
    yield
    scheduler.shutdown(wait=False)


app = FastAPI(
    lifespan=lifespan,
    title="Karios /v1/* API",
    version="0.1.0",
    description=(
        "OpenAI-compatible /v1/* surface for the Karios investment desktop. "
        "Designed for an external AI assistant: discovery endpoints first "
        "(`/v1/version`, `/v1/schema`, `/v1/errors`, `/v1/changelog`), then "
        "read-only business data (`/v1/market/snapshot`, `/v1/watchlist/items`, "
        "`/v1/decision-journal/query`, `/v1/paper-trades`, `/v1/paper-trades/stats`), "
        "comprehensive context (`/v1/explain/{symbol}`), and self-inspection "
        "(`/v1/quota`). Auth is opt-in via `Authorization: Bearer <key>` when "
        "`KARIOS_API_KEYS` is set; otherwise all routes are open. "
        "See `docs/api/README.md` for the human-readable index."
    ),
    openapi_tags=[
        {"name": "v1:discovery", "description": "Stable discovery endpoints (no auth required)."},
        {
            "name": "v1:business",
            "description": "Read-only business data (market, watchlist, journal, paper-trades).",
        },
        {"name": "v1:explain", "description": "Comprehensive context pack for a single symbol."},
        {"name": "v1:quota", "description": "Per-API-key quota usage snapshot."},
        {
            "name": "v1:agent",
            "description": "Agent decision contract, overlays and minimal decision log.",
        },
    ],
)
from .api.security import _allowed_public_origins  # noqa: E402

# Explicit CORS allowlist: local desktop origins (any port), Tauri schemes,
# and the allowlisted public Web origins (defaults + KARIOS_ALLOWED_ORIGINS).
_LOCAL_ORIGIN_REGEX = (
    r"^(?:https?://(?:localhost|127\.0\.0\.1|\[::1\])(?::\d{1,5})?"
    r"|tauri://[^\s/]+|karios-desktop://[^\s/]+)$"
)


class _DynamicOriginCORSMiddleware(CORSMiddleware):
    """CORSMiddleware whose public allowlist reads env at request time."""

    def is_allowed_origin(self, origin: str) -> bool:
        if origin in _allowed_public_origins():
            return True
        return bool(
            self.allow_origin_regex is not None and self.allow_origin_regex.fullmatch(origin)
        )


app.add_middleware(
    _DynamicOriginCORSMiddleware,
    allow_origins=sorted(_allowed_public_origins()),
    allow_origin_regex=_LOCAL_ORIGIN_REGEX,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)
# H10: reject state-changing requests from non-local web origins
# (added after CORSMiddleware → outermost, so it also covers preflight-eligible
#  methods while OPTIONS passes through untouched).
from .api.security import LocalOriginGuardMiddleware  # noqa: E402

app.add_middleware(LocalOriginGuardMiddleware)
# OPT-051: parse KARIOS_API_KEYS once at app load so the quota dependency
# doesn't re-read the env var on every request.
from .api.key_quota import keys_from_env  # noqa: E402

app.state.api_keys = keys_from_env()

app.include_router(query_router)
app.include_router(sync_router)
app.include_router(system_prompts_router)
app.include_router(dashboard_router)
app.include_router(journal_router)
app.include_router(execution_journal_router)
app.include_router(health_router)
app.include_router(trade_review_router)
app.include_router(broker_router)
app.include_router(industry_flow_router)
app.include_router(market_sentiment_router)
app.include_router(news_router)
app.include_router(alpha_radar_router)
app.include_router(watchlist_router)
app.include_router(factor_router)
app.include_router(research_router)
app.include_router(user_trades_router)
# OPT-045 Phase A: discovery router (4 stable endpoints, no auth).
# Phase B will add a separate /v1/* business router that depends on
# api.auth.require_api_key.
app.include_router(discovery_router)
app.include_router(notifications_router)
app.include_router(settings_router)
app.include_router(backtest_router)
app.include_router(decision_router)
app.include_router(webhook_router)
app.include_router(commodity_router)
# OPT-045 Phase B / OPT-046: read-only business endpoints under /v1/*.
app.include_router(v1_business_router)
# P0 2026-11-10: agent decision contract + overlays + decision log.
app.include_router(v1_agent_router)
# OPT-047 Phase C: /v1/explain/{symbol}.
app.include_router(v1_explain_router)
# OPT-051 §12 #5: /v1/quota.
app.include_router(v1_quota_router)
# RESTRUCTURE PR1 (2026-10-03): read-only combo-tier plan.
app.include_router(portfolio_router)
