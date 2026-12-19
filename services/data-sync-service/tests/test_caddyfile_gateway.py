"""Gateway Caddyfile contract tests for the dedicated agent door."""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
CADDYFILE = REPO_ROOT / "scripts" / "caddy" / "Caddyfile"


def _matcher_body(name: str) -> str:
    text = CADDYFILE.read_text(encoding="utf-8")
    match = re.search(
        rf"@{re.escape(name)}\s*\{{(?P<body>(?:[^{{}}]|\{{[^{{}}]*\}})*)\}}",
        text,
    )
    assert match is not None, f"matcher @{name} not found in Caddyfile"
    return match.group("body")


def test_agent_confirm_allows_both_confirmation_endpoints() -> None:
    body = _matcher_body("agent_confirm")
    assert re.search(r"(?m)^\s*method\s+POST\s*$", body)
    assert re.search(
        r'(?m)^\s*header\s+Authorization\s+"Bearer \{\$KARIOS_AGENT_READ_KEY\}"\s*$',
        body,
    )
    path_match = re.search(r"(?m)^\s*path\s+(.+?)\s*$", body)
    assert path_match is not None
    paths = path_match.group(1).split()
    assert set(paths) == {
        "/v1/agent/daily-confirm",
        "/v1/agent/operator-book/confirm",
    }
    assert len(paths) == 2


def test_agent_door_still_returns_403_fallback() -> None:
    text = CADDYFILE.read_text(encoding="utf-8")
    door = text.split("http://:8444", 1)[1]
    assert re.search(r"(?m)^\s*respond\s+403\s*$", door)
