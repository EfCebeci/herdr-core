#!/usr/bin/env python3
"""Zero-token passive rate-limit probe reading local Codex session JSONL logs.

Reads the newest token_count/rate_limits event from $CODEX_HOME/sessions or
~/.codex/sessions and emits the vendor-neutral JSON contract expected by
`hc schedule`. Never makes network or LLM API calls.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime
from pathlib import Path


def sessions_root() -> Path:
    codex_home = os.environ.get("CODEX_HOME")
    base = Path(codex_home) if codex_home else Path.home() / ".codex"
    return base / "sessions"


def parse_iso_epoch(ts: str | None) -> int | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return int(dt.timestamp())
    except ValueError:
        return None


def find_latest_rate_limits(root: Path) -> tuple[dict | None, int | None]:
    if not root.is_dir():
        return None, None
    files = sorted(root.rglob("*.jsonl"), key=lambda p: p.stat().st_mtime, reverse=True)
    for path in files[:20]:
        try:
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            continue
        for raw in reversed(lines):
            if '"rate_limits"' not in raw:
                continue
            try:
                obj = json.loads(raw)
            except json.JSONDecodeError:
                continue
            payload = obj.get("payload")
            if obj.get("type") == "event_msg" and isinstance(payload, dict):
                rl = payload.get("rate_limits")
                if isinstance(rl, dict):
                    return rl, parse_iso_epoch(obj.get("timestamp"))
    return None, None


def main() -> int:
    try:
        rl, observed_at = find_latest_rate_limits(sessions_root())
    except OSError as exc:
        print(json.dumps({"status": "unknown", "error": str(exc)}))
        return 0

    if rl is None:
        print(
            json.dumps(
                {
                    "status": "ok",
                    "observed_at_epoch": None,
                    "window_active": False,
                    "resets_at_epoch": None,
                    "secondary_used_percent": None,
                    "secondary_resets_at_epoch": None,
                }
            )
        )
        return 0

    primary = rl.get("primary") or {}
    secondary = rl.get("secondary") or {}
    primary_used = primary.get("used_percent")
    resets_at = primary.get("resets_at")
    window_active = bool(resets_at is not None or (isinstance(primary_used, (int, float)) and primary_used > 0))

    out = {
        "status": "ok",
        "observed_at_epoch": observed_at,
        "window_active": window_active,
        "resets_at_epoch": int(resets_at) if resets_at is not None else None,
        "secondary_used_percent": float(secondary["used_percent"])
        if secondary.get("used_percent") is not None
        else None,
        "secondary_resets_at_epoch": int(secondary["resets_at"])
        if secondary.get("resets_at") is not None
        else None,
    }
    print(json.dumps(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
