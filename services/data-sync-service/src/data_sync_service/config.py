from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv

ROOT_ENV_PATH = Path(__file__).resolve().parents[4] / ".env"


def _load_env() -> None:
    if ROOT_ENV_PATH.exists():
        # override=True: the repo root .env is the single source of truth.
        # Without it, a stale/empty TU_SHARE_API_KEY in the parent shell env
        # shadows the .env value (observed 2026-08-10: hk_basic_sync /
        # macro_daily silently empty-keyed despite .env being correct).
        load_dotenv(ROOT_ENV_PATH, override=True)


@dataclass(frozen=True)
class Settings:
    database_url: str
    db_host: str
    db_port: int
    db_user: str
    db_password: str
    db_name: str
    tu_share_api_key: str
    # OPT-124: pooled tushare tokens. New TUSHARE_TOKEN (comma-separated)
    # wins; legacy single TU_SHARE_API_KEY falls back to a 1-key pool so
    # unconfigured-multi-key behaviour is identical to before.
    tushare_tokens: tuple[str, ...]
    ai_service_base_url: str
    # OPT-045: OpenAI 兼容 /v1/* + AI 助手可发现性
    karios_api_version: str
    karios_api_keys: tuple[str, ...]


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    _load_env()

    db_host = os.getenv("DB_HOST", "localhost")
    db_port = int(os.getenv("DB_PORT", "5432"))
    db_user = os.getenv("DB_USER", "admin")
    db_password = os.getenv("DB_PASSWORD", "admin123")
    db_name = os.getenv("DB_NAME", "karios-desktop")
    tu_share_api_key = os.getenv("TU_SHARE_API_KEY", "")

    # OPT-124: multi-token rotation. TUSHARE_TOKEN="keyA,keyB" enables the
    # pool; otherwise the legacy single key behaves as a 1-key pool.
    tushare_token_raw = os.getenv("TUSHARE_TOKEN", "").strip()
    if tushare_token_raw:
        tushare_tokens = tuple(k for k in (c.strip() for c in tushare_token_raw.split(",")) if k)
    else:
        tushare_tokens = (tu_share_api_key,) if tu_share_api_key.strip() else ()
    ai_service_base_url = os.getenv("AI_SERVICE_BASE_URL", "http://127.0.0.1:4310").rstrip("/")

    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        database_url = f"postgresql://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}"

    # OPT-045: API version + optional API Key list (comma-separated, empty = auth disabled).
    # New format ``label:secret:rpm:rph:rpd`` exposes the secret (parts[1]) as
    # the bearer token; legacy colon-free entries stay verbatim.
    karios_api_version = os.getenv("KARIOS_API_VERSION", "0.1.0")
    karios_api_keys_raw = os.getenv("KARIOS_API_KEYS", "").strip()
    karios_api_keys_list: list[str] = []
    for entry in karios_api_keys_raw.split(","):
        item = entry.strip()
        if not item:
            continue
        if ":" in item:
            parts = item.split(":")
            if len(parts) >= 2 and parts[1].strip():
                karios_api_keys_list.append(parts[1].strip())
            continue
        karios_api_keys_list.append(item)
    karios_api_keys = tuple(karios_api_keys_list)

    return Settings(
        database_url=database_url,
        db_host=db_host,
        db_port=db_port,
        db_user=db_user,
        db_password=db_password,
        db_name=db_name,
        tu_share_api_key=tu_share_api_key,
        tushare_tokens=tushare_tokens,
        ai_service_base_url=ai_service_base_url,
        karios_api_version=karios_api_version,
        karios_api_keys=karios_api_keys,
    )
