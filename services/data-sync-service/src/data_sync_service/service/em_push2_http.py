"""Shared HTTP helper for East Money push2 APIs.

Egress policy (2026-08-20, hardened 2026-10-12):
- DIRECT-first for all eastmoney fetches. System proxies (HTTP_PROXY /
  HTTPS_PROXY / ALL_PROXY / http_proxy / ...) are ALWAYS bypassed on the
  direct path (requests ``proxies={"http": None, ...}``, curl ``--noproxy``,
  urllib null-``ProxyHandler``) — a local 127.0.0.1:7890 ClashX-style proxy
  must never silently capture eastmoney traffic.
- ``EASTMONEY_PROXY`` is opt-in ONLY: set it manually when the direct line is
  confirmed blocked; it is the sole proxy ever used, and only as a fallback
  after direct fails. Leave it unset for default direct-only behavior.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

# Scripts (backfill / healthcheck) run outside FastAPI — load the repo root
# .env so EASTMONEY_PROXY / EASTMONEY_COOKIE are available even when
# get_settings() was never called. Mirrors industry_fund_flow.py.
from dotenv import load_dotenv  # noqa: E402

from data_sync_service.service import em_breaker

load_dotenv(Path(__file__).resolve().parents[5] / ".env")

_PROXY = os.environ.get("EASTMONEY_PROXY", "").strip()
_COOKIE = os.environ.get("EASTMONEY_COOKIE", "").strip()

# Once the proxy exit is confirmed down (302/502/connect errors), skip it
# for subsequent requests in this process — retrying a dead proxy on every
# page of a paginated fetch costs seconds per page (option_iv fetches 8+
# pages, each trying 6 backends). Reset on success so a recovered proxy
# is picked back up. Never read without a lock held by the caller.
_PROXY_DEGRADED = False

# When BOTH the proxy and direct connection fail with network-level errors
# (RemoteDisconnected / empty body) for several consecutive calls, eastmoney
# is throttling/banning this IP (2026-08-09 and 2026-08-17 events). Once
# latched, em_get_json fails fast so dashboard sync steps don't burn 30-60s
# retrying; the next day's process (or a later success) clears it.
_EM_BLOCKED = False
_EM_BLOCKED_AT: float = 0.0
_EM_FAIL_STREAK = 0
_EM_BLOCK_COOLDOWN_SECONDS = 15 * 60

#: Failure substrings that mean the local process/proxy broke — not an
#: East Money IP ban. Matching is case-insensitive on the joined error list.
_LOCAL_TRANSPORT_SIGNALS: tuple[str, ...] = (
    "too many open files",
    "errno 24",
    "emfile",
    "enfile",
    "proxyerror",
    "unable to connect to proxy",
    "cannot connect to proxy",
)


def _is_local_transport_error(errors: list[str]) -> bool:
    """True when failure strings indicate local FD exhaustion or a dead proxy."""
    blob = " ".join(str(e) for e in errors).lower()
    return any(sig in blob for sig in _LOCAL_TRANSPORT_SIGNALS)


def breaker_status() -> dict[str, Any]:
    """Process breaker snapshot for the health endpoint (OPT-126).

    Never raises; pure read of module state.
    """
    try:
        latched = bool(_EM_BLOCKED)
        remaining = 0
        if latched:
            remaining = max(0, int(_EM_BLOCK_COOLDOWN_SECONDS - (time.time() - _EM_BLOCKED_AT)))
            if remaining <= 0:
                latched = False  # cooldown elapsed; next call unlatches
        return {
            "ban_latched": latched,
            "cooldown_remaining_s": remaining,
            "fail_streak": int(_EM_FAIL_STREAK),
            "proxy_degraded": bool(_PROXY_DEGRADED),
        }
    except Exception:  # noqa: BLE001
        return {
            "ban_latched": False,
            "cooldown_remaining_s": 0,
            "fail_streak": 0,
            "proxy_degraded": False,
        }


def breaker_scope_status(cooldown_s: float = _EM_BLOCK_COOLDOWN_SECONDS) -> dict[str, Any]:
    """Per-host/path breaker detail (2026-11-06).

    ``breaker_status()`` keeps its legacy four-key contract (and legacy module
    globals) for existing callers/tests. The production latch is path-scoped
    in :mod:`em_breaker`; the health banner merges both views.
    """
    try:
        return em_breaker.snapshot(cooldown_s=cooldown_s)
    except Exception:  # noqa: BLE001
        return {
            "ban_latched": False,
            "cooldown_remaining_s": 0,
            "fail_streak": 0,
            "latched_scopes": [],
            "scopes": {},
        }


def _em_headers(referer: str) -> dict[str, str]:
    parsed = urllib.parse.urlparse(referer)
    origin = (
        f"{parsed.scheme}://{parsed.netloc}"
        if parsed.scheme and parsed.netloc
        else "https://quote.eastmoney.com"
    )
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json,text/plain,*/*",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "Cache-Control": "no-cache",
        "Pragma": "no-cache",
        "Referer": referer,
        "Origin": origin,
        "Sec-Fetch-Dest": "empty",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Site": "same-site",
        "Connection": "keep-alive",
    }
    # 2026-08-09: eastmoney IP-ban (caused by the fund-flow backfill storm)
    # rejects the home line; a proxy exit node + fingerprint cookie restores
    # access (same recipe as industry_fund_flow._eastmoney_board_fund_flow_daykline).
    if _COOKIE:
        headers["Cookie"] = _COOKIE
    return headers


def _json_dict_from_text(text: str, *, source: str) -> dict[str, Any]:
    body = str(text or "").strip()
    if not body:
        raise RuntimeError(f"{source}_empty_body")
    try:
        j = json.loads(body)
    except json.JSONDecodeError as e:
        preview = body[:160].replace("\n", " ")
        raise RuntimeError(f"{source}_invalid_json:{e.msg}:{preview}") from e
    if not isinstance(j, dict):
        raise RuntimeError(f"{source}_non_object_json:{type(j).__name__}")
    return j


def _curl_get_json(
    url: str, *, params: dict[str, str], referer: str, timeout: float, use_proxy: bool = True
) -> dict[str, Any]:
    full_url = f"{url}?{urllib.parse.urlencode(params)}"
    headers = _em_headers(referer)
    args = ["curl", "-sS", "--compressed", "-w", "\n%{http_code}"]
    if use_proxy and _PROXY:
        args += ["-x", _PROXY]
    else:
        # Direct path: never let a system HTTP(S)_PROXY (e.g. 127.0.0.1:7890)
        # capture this request — curl honours proxy env vars by default.
        args += ["--noproxy", "*"]
    for name, value in headers.items():
        args.extend(["-H", f"{name}: {value}"])
    args.append(full_url)
    proc = subprocess.run(
        args,
        capture_output=True,
        text=True,
        timeout=max(5, int(timeout)),
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip() or "curl_failed")
    stdout = proc.stdout or ""
    body, sep, status = stdout.rpartition("\n")
    if not sep:
        body = stdout
        status = "000"
    if status and status.isdigit() and int(status) >= 400:
        preview = body[:160].replace("\n", " ")
        raise RuntimeError(f"curl_http_{status}:{preview}")
    return _json_dict_from_text(body, source="curl")


def _urllib_get_json(
    url: str, *, params: dict[str, str], referer: str, timeout: float, use_proxy: bool = True
) -> dict[str, Any]:
    full_url = f"{url}?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(full_url, headers=_em_headers(referer))
    if use_proxy and _PROXY:
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": _PROXY, "https": _PROXY})
        )
    else:
        # Direct path: null ProxyHandler so system HTTP(S)_PROXY env vars
        # (macOS _scproxy included) are bypassed — plain urlopen() would
        # honour them and route eastmoney via the local proxy exit.
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(req, timeout=timeout) as resp:
        raw = resp.read()
        status = getattr(resp, "status", 200)
    if int(status) >= 400:
        preview = raw[:160].decode("utf-8", errors="replace").replace("\n", " ")
        raise RuntimeError(f"urllib_http_{status}:{preview}")
    return _json_dict_from_text(raw.decode("utf-8", errors="replace"), source="urllib")


def _em_get_json_no_proxy(url, *, params, referer, timeout):
    """Try all three backends with the proxy disabled (direct connection)."""
    errors: list[str] = []
    try:
        import requests  # type: ignore[import-not-found]

        resp = requests.get(
            url,
            params=params,
            headers=_em_headers(referer),
            timeout=timeout,
            proxies={"http": None, "https": None},
        )
        if resp.status_code >= 400:
            preview = resp.text[:160].replace("\n", " ")
            raise RuntimeError(f"http_{resp.status_code}:{preview}")
        j = resp.json()
        if not isinstance(j, dict):
            raise RuntimeError(f"non_object_json:{type(j).__name__}")
        return j
    except Exception as e:  # noqa: BLE001
        errors.append(f"requests:{e}")
    try:
        return _curl_get_json(url, params=params, referer=referer, timeout=timeout, use_proxy=False)
    except Exception as e:  # noqa: BLE001
        errors.append(f"curl:{e}")
    try:
        return _urllib_get_json(
            url, params=params, referer=referer, timeout=timeout, use_proxy=False
        )
    except Exception as e:  # noqa: BLE001
        errors.append(f"urllib:{e}")
    raise RuntimeError("; ".join(errors[-3:]))


def em_get_json(
    url: str,
    *,
    params: dict[str, str],
    referer: str,
    timeout: float = 25.0,
) -> dict[str, Any]:
    global _PROXY_DEGRADED, _EM_BLOCKED, _EM_BLOCKED_AT, _EM_FAIL_STREAK
    errors: list[str] = []
    # 2026-11-06: the real circuit breaker is path-scoped (em_breaker). A
    # clist/push2his outage must not fail-fast-ban healthy routes such as
    # push2 stock/get or reportapi. The legacy globals below are kept as an
    # explicit process-wide override (tests/operator emergency only); they are
    # no longer written by the failure path.
    scope = em_breaker.scope_for(url)
    em_breaker.check(scope, cooldown_s=_EM_BLOCK_COOLDOWN_SECONDS)
    if _EM_BLOCKED:
        if time.time() - _EM_BLOCKED_AT < _EM_BLOCK_COOLDOWN_SECONDS:
            # Legacy global latch (explicit operator/test override).
            raise RuntimeError(f"{em_breaker.LATCH_ERROR_PREFIX}:{scope}")
        # A long-lived uvicorn must be allowed to retry after the external
        # rate limit cools down; do not require a process restart.
        _EM_BLOCKED = False
        _EM_FAIL_STREAK = 0
        em_breaker.record_success(scope)
        _PROXY_DEGRADED = False

    # 2026-08-20: DIRECT connection is the primary path for ALL eastmoney
    # fetches — the ClashX proxy exit IP is eastmoney-blocked (502 nginx) while
    # the local broadband IP is clean (todo §19 finding; option_iv broke for a
    # week on the proxy). Proxy is only a last-resort fallback if direct fails.
    try:
        result = _em_get_json_no_proxy(url, params=params, referer=referer, timeout=timeout)
        _EM_FAIL_STREAK = 0
        em_breaker.record_success(scope)
        _PROXY_DEGRADED = False
        return result
    except Exception as e:  # noqa: BLE001
        errors.append(f"direct:{e}")

    use_proxy = bool(_PROXY) and not _PROXY_DEGRADED
    if use_proxy:
        try:
            import requests  # type: ignore[import-not-found]

            proxies: dict[str, str] = {"http": _PROXY, "https": _PROXY}
            resp = requests.get(
                url,
                params=params,
                headers=_em_headers(referer),
                timeout=timeout,
                proxies=proxies,
            )
            if resp.status_code >= 400:
                preview = resp.text[:160].replace("\n", " ")
                raise RuntimeError(f"http_{resp.status_code}:{preview}")
            j = resp.json()
            if not isinstance(j, dict):
                raise RuntimeError(f"non_object_json:{type(j).__name__}")
            _PROXY_DEGRADED = False
            _EM_FAIL_STREAK = 0
            em_breaker.record_success(scope)
            _EM_BLOCKED = False
            return j
        except Exception as e:  # noqa: BLE001
            errors.append(f"requests_proxy:{e}")

        try:
            result = _curl_get_json(url, params=params, referer=referer, timeout=timeout)
            _PROXY_DEGRADED = False
            _EM_FAIL_STREAK = 0
            em_breaker.record_success(scope)
            return result
        except Exception as e:  # noqa: BLE001
            errors.append(f"curl_proxy:{e}")

        try:
            result = _urllib_get_json(url, params=params, referer=referer, timeout=timeout)
            _PROXY_DEGRADED = False
            _EM_FAIL_STREAK = 0
            em_breaker.record_success(scope)
            return result
        except Exception as e:  # noqa: BLE001
            errors.append(f"urllib_proxy:{e}")

        # All proxy attempts failed — mark degraded so later calls skip proxy.
        _PROXY_DEGRADED = True

    # Local FD/proxy failures must not masquerade as an East Money IP ban.
    if not _is_local_transport_error(errors):
        _EM_FAIL_STREAK += 1
        em_breaker.record_failure(
            scope,
            threshold=3,
            cooldown_s=_EM_BLOCK_COOLDOWN_SECONDS,
        )

    raise RuntimeError("; ".join(errors[-3:]))
