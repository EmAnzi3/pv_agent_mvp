"""Outcome of each source in the last run (data/source_status.json, local, not published).

A source that is offline does not stop the pipeline and its projects stay in the database: without this the
stale rows look fresh (Toscana ATOS offline for weeks, SI-VVI empty from a non-Italian address)."""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

STATUS_PATH = Path("data/source_status.json")


def record(source: str, items: int, error: str = "", path: Path = STATUS_PATH) -> dict:
    """No items counts as «not read»: every source of the radar always has some project to return."""
    try:
        status = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        status = {}
    now = datetime.now().isoformat(timespec="seconds")
    old = status.get(source) or {}
    ok = not error and items > 0
    status[source] = {"ok": ok, "items": items, "last_run": now, "last_ok": now if ok else old.get("last_ok", ""),
                      "reason": "" if ok else (error or "nessun progetto restituito")}
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(status, ensure_ascii=False, indent=1), encoding="utf-8")
    return status[source]


def readable(exc: Exception) -> str:
    text = f"{type(exc).__name__}: {exc}"
    if "offline" in text.lower():
        return "sito offline"
    if any(w in text for w in ("ConnectTimeout", "ReadTimeout", "timed out", "ConnectionError")):
        return "sito non raggiungibile"
    return text[:160]
